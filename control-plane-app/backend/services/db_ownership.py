"""Shared table ownership in the Lakebase database.

The app's service principal and the discovery job (a different identity) both run
``CREATE INDEX IF NOT EXISTS`` / ``ALTER TABLE ... ADD COLUMN IF NOT EXISTS`` on the
same tables. Postgres checks ownership before "if not exists", so whichever identity
didn't create a table gets "must be owner" (SQLSTATE 42501) on every start or run.

Fix: a NOLOGIN group role, ``acp_owner``, owns every table and both identities are
members of it. An ownership check passes for any member of the owning role. Each
identity can only give away what it owns, so each side hands over its own tables:

* the sync job (wf02) creates the role, adds every identity that owns tables in the
  schema as a member, grants schema rights, and hands over its own tables;
* the app hands over its own tables at startup (``grant_members=False``).

Everything fails open: if the role is missing or can't be used, nothing changes
and the old warnings continue. Keep in sync with the copy in
``workflows/02_sync_to_lakebase.py`` (notebooks can't import this package).
"""
import logging
from typing import Any, Dict

from psycopg2 import sql

logger = logging.getLogger(__name__)

SHARED_OWNER = "acp_owner"

# Tables, partitioned tables, views, materialized views, standalone sequences.
# Indexes and OWNED BY sequences follow their table.
_RELKINDS = {"r": "TABLE", "p": "TABLE", "v": "VIEW", "m": "MATERIALIZED VIEW", "S": "SEQUENCE"}


def _one(cur, query, params=None):
    cur.execute(query, params)
    row = cur.fetchone()
    return row[0] if row else None


def ensure_shared_owner(conn, grant_members: bool = False) -> Dict[str, Any]:
    """Make ``acp_owner`` own this identity's tables in the current schema.

    ``conn`` is a psycopg2 connection; each step commits or rolls back on its own.
    Returns a small report (also logged).
    """
    report: Dict[str, Any] = {"role": SHARED_OWNER, "created": False, "members_added": [],
                              "handed_over": 0, "skipped": None}
    cur = conn.cursor()
    try:
        exists = _one(cur, "SELECT 1 FROM pg_roles WHERE rolname = %s", (SHARED_OWNER,))
        if not exists and grant_members:
            try:
                cur.execute(sql.SQL("CREATE ROLE {} NOLOGIN").format(sql.Identifier(SHARED_OWNER)))
                conn.commit()
                exists = True
                report["created"] = True
            except Exception as exc:
                conn.rollback()
                report["skipped"] = f"cannot create role: {exc}".strip()
                return report
        if not exists:
            report["skipped"] = "role does not exist yet (the sync job creates it)"
            return report

        schema = _one(cur, "SELECT current_schema()")
        if grant_members:
            # Every identity that owns a table here, plus this one, joins the group.
            cur.execute(
                """SELECT DISTINCT pg_get_userbyid(c.relowner)
                   FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace
                   WHERE n.nspname = %s AND c.relkind IN ('r', 'p', 'v', 'm', 'S')""",
                (schema,),
            )
            owners = {r[0] for r in cur.fetchall()} | {_one(cur, "SELECT current_user")}
            owners.discard(SHARED_OWNER)
            # Postgres 16+: each membership has its own INHERIT option, defaulting to the
            # member role's attribute (Databricks roles can be NOINHERIT). Grant it explicitly;
            # re-granting also upgrades an existing membership.
            pg16 = int(_one(cur, "SHOW server_version_num") or 0) >= 160000
            report["pg_version"] = _one(cur, "SHOW server_version")
            grant = "GRANT {} TO {} WITH INHERIT TRUE" if pg16 else "GRANT {} TO {}"
            for role in sorted(owners):
                if _one(cur, "SELECT pg_has_role(%s, %s, 'USAGE')", (role, SHARED_OWNER)):
                    continue
                try:
                    cur.execute(sql.SQL(grant).format(sql.Identifier(SHARED_OWNER), sql.Identifier(role)))
                    conn.commit()
                    report["members_added"].append(role)
                except Exception as exc:
                    conn.rollback()
                    logger.warning("shared owner: cannot add %s: %s", role, exc)
            try:
                cur.execute(sql.SQL("GRANT USAGE, CREATE ON SCHEMA {} TO {}").format(
                    sql.Identifier(schema), sql.Identifier(SHARED_OWNER)))
                conn.commit()
            except Exception as exc:
                conn.rollback()
                logger.warning("shared owner: schema grant failed: %s", exc)

        # USAGE = this identity *inherits* the role's rights (not just member of it). Only
        # then is handing over safe: a NOINHERIT member would lose rights on its own tables.
        if not _one(cur, "SELECT pg_has_role(current_user, %s, 'USAGE')", (SHARED_OWNER,)):
            report["skipped"] = "this identity does not inherit the role's rights (yet)"
            try:  # why: the role's own INHERIT flag and the membership's options
                report["rolinherit"] = _one(cur, "SELECT rolinherit FROM pg_roles WHERE rolname = current_user")
                cur.execute("""SELECT m.inherit_option, m.set_option FROM pg_auth_members m
                               WHERE m.roleid = (SELECT oid FROM pg_roles WHERE rolname = %s)
                                 AND m.member = (SELECT oid FROM pg_roles WHERE rolname = current_user)""",
                            (SHARED_OWNER,))
                report["membership"] = [list(r) for r in cur.fetchall()]
            except Exception:
                conn.rollback()
            return report

        cur.execute(
            """SELECT c.relname, c.relkind
               FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace
               LEFT JOIN pg_depend d ON d.objid = c.oid AND d.deptype IN ('a', 'i') AND c.relkind = 'S'
               WHERE n.nspname = %s AND c.relowner = (SELECT oid FROM pg_roles WHERE rolname = current_user)
                 AND c.relkind IN ('r', 'p', 'v', 'm', 'S') AND d.objid IS NULL
               ORDER BY c.relname""",
            (schema,),
        )
        for relname, relkind in cur.fetchall():
            kind = _RELKINDS[relkind]
            try:
                cur.execute(sql.SQL("ALTER {} {}.{} OWNER TO {}").format(
                    sql.SQL(kind), sql.Identifier(schema), sql.Identifier(relname), sql.Identifier(SHARED_OWNER)))
                conn.commit()
                report["handed_over"] += 1
            except Exception as exc:
                conn.rollback()
                logger.warning("shared owner: cannot hand over %s: %s", relname, exc)
        return report
    finally:
        cur.close()
        logger.info("Lakebase shared owner: %s", report)


def ensure_shared_owner_for_app() -> Dict[str, Any]:
    """App startup: hand over the tables the app's service principal owns."""
    from backend.database import DatabasePool
    with DatabasePool.get_connection() as conn:
        try:
            return ensure_shared_owner(conn, grant_members=False)
        finally:
            try:
                conn.rollback()
            except Exception:
                pass

# Databricks notebook source
# MAGIC %md
# MAGIC # Sync Discovered Agents: Delta → Lakebase
# MAGIC
# MAGIC Reads the latest snapshot from the Delta `discovered_agents` table
# MAGIC and upserts into the Lakebase PostgreSQL `discovered_agents` table.
# MAGIC
# MAGIC This runs as the second task in the discovery Workflow, after
# MAGIC `01_discover_agents` has written the Delta table.

# COMMAND ----------

# Dependencies come from the job's `default` environment (databricks.yml): databricks-sdk>=0.172,
# httpx, psycopg2-binary, requests, mlflow. Installing them here again (%pip + restartPython)
# cost ~1 min per task. For an interactive run, attach that environment or %pip install them.

# COMMAND ----------

import json
import os
import psycopg2
from psycopg2.extras import execute_values
from datetime import datetime, timezone

from pyspark.sql import SparkSession

spark = SparkSession.builder.getOrCreate()


def _dedupe(rows, key_idx, prefer=None):
    """Collapse a batch to one row per conflict key before an
    `execute_values(... ON CONFLICT (<key>) DO UPDATE ...)` upsert.

    A single such command must NOT carry the same conflict key twice, or Postgres
    raises CardinalityViolation ("ON CONFLICT DO UPDATE cannot affect row a second
    time") — ON CONFLICT only resolves against *existing* rows, never intra-batch
    duplicates. Row-level upserts that union multiple discovery sources (experiments
    /runs/traces/trace-details/agents) can legitimately produce the same key twice;
    GROUP BY-aggregated upserts are already unique by key and don't need this.

    key_idx: tuple of value-tuple indices forming the conflict key.
    prefer:  optional fn(row)->comparable; higher wins on collision (ties keep the
             last seen). Use to preserve source-precedence (e.g. REST over system).
    """
    out = {}
    for r in rows:
        k = tuple(r[i] for i in key_idx)
        if prefer is None or k not in out or prefer(r) >= prefer(out[k]):
            out[k] = r
    return list(out.values())

# COMMAND ----------

# MAGIC %md
# MAGIC ## Configuration

# COMMAND ----------

dbutils.widgets.text("catalog", "", "Unity Catalog name")
dbutils.widgets.text("schema", "", "Schema name")
dbutils.widgets.text("delta_table", "discovered_agents", "Delta table name")
dbutils.widgets.text("lakebase_dns", "", "Lakebase host (DNS)")
dbutils.widgets.text("lakebase_database", "", "Lakebase database name")
dbutils.widgets.text("lakebase_instance", "", "Lakebase instance name (Provisioned only)")
dbutils.widgets.text("lakebase_endpoint_path", "", "Lakebase endpoint path (Autoscaling only, e.g. projects/<name>/branches/<branch>/endpoints/<endpoint>)")
dbutils.widgets.text("account_id", "", "Databricks account ID")
dbutils.widgets.text("warehouse_id", "", "SQL warehouse ID for system table queries")

CATALOG = dbutils.widgets.get("catalog")
SCHEMA = dbutils.widgets.get("schema")
DELTA_TABLE = f"{CATALOG}.{SCHEMA}.{dbutils.widgets.get('delta_table')}"
LAKEBASE_DNS = dbutils.widgets.get("lakebase_dns")
LAKEBASE_DATABASE = dbutils.widgets.get("lakebase_database")
LAKEBASE_INSTANCE = dbutils.widgets.get("lakebase_instance")
LAKEBASE_ENDPOINT_PATH = dbutils.widgets.get("lakebase_endpoint_path")
ACCOUNT_ID = dbutils.widgets.get("account_id")
WAREHOUSE_ID = dbutils.widgets.get("warehouse_id")

# Set as env var so refresh_workspace_registry can find it
if ACCOUNT_ID:
    os.environ["DATABRICKS_ACCOUNT_ID"] = ACCOUNT_ID

if not CATALOG or not SCHEMA:
    raise ValueError(
        f"catalog and schema must be set via job parameters (got catalog={CATALOG!r}, schema={SCHEMA!r}). "
        "Deploy with: databricks bundle deploy -t <target>"
    )
if not LAKEBASE_DNS:
    raise ValueError(
        f"lakebase_dns must be set via job parameters (got dns={LAKEBASE_DNS!r}). "
        "Deploy with: databricks bundle deploy -t <target>"
    )
if not LAKEBASE_ENDPOINT_PATH and not LAKEBASE_INSTANCE:
    raise ValueError(
        "Either lakebase_endpoint_path (Autoscaling) or lakebase_instance (Provisioned) must be set via job parameters."
    )

print(f"Source Delta table: {DELTA_TABLE}")
print(f"Target Lakebase: {LAKEBASE_DNS}/{LAKEBASE_DATABASE}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Generate Lakebase Credentials

# COMMAND ----------

def get_lakebase_connection():
    """Create a Lakebase PostgreSQL connection.

    Tries the Databricks SDK first (w.database.generate_database_credential),
    then falls back to the REST API if the SDK version is too old.
    """
    from databricks.sdk import WorkspaceClient
    import requests as http_requests
    import uuid

    w = WorkspaceClient()

    # Get current identity for PG username
    me = w.current_user.me()
    pg_user = me.user_name
    print(f"Lakebase user: {pg_user}")

    # Get auth token for REST API calls
    def _get_auth_token():
        try:
            header_factory = w.config.authenticate
            auth_headers = header_factory()
            return auth_headers.get("Authorization", "").replace("Bearer ", "")
        except Exception:
            pass
        try:
            return dbutils.notebook.entry_point.getDbutils().notebook().getContext().apiToken().get()
        except Exception:
            return getattr(w.config, "token", "") or ""

    pg_password = None
    host = w.config.host.rstrip("/")

    # Autoscaling Lakebase: POST /api/2.0/postgres/credentials with explicit endpoint path
    if LAKEBASE_ENDPOINT_PATH:
        try:
            token = _get_auth_token()
            headers = {"Authorization": f"Bearer {token}", "Content-Type": "application/json"}
            cred_resp = http_requests.post(
                f"{host}/api/2.0/postgres/credentials",
                headers=headers,
                json={"endpoint": LAKEBASE_ENDPOINT_PATH},
            )
            cred_resp.raise_for_status()
            pg_password = cred_resp.json().get("token", "")
            if pg_password:
                print(f"Credential generated via Autoscaling API (endpoint={LAKEBASE_ENDPOINT_PATH})")
        except Exception as e:
            print(f"Autoscaling credential generation failed: {e}")

    # Provisioned Lakebase SDK (w.database.generate_database_credential)
    if not pg_password and LAKEBASE_INSTANCE and hasattr(w, "database"):
        try:
            creds = w.database.generate_database_credential(
                instance_names=[LAKEBASE_INSTANCE]
            )
            pg_password = creds.token
            print("Credential generated via Provisioned SDK")
        except Exception as e:
            print(f"Provisioned SDK credential generation failed: {e}")

    # Fallback to Provisioned REST API
    if not pg_password and LAKEBASE_INSTANCE:
        print("Falling back to Provisioned REST API for credential generation")
        token = _get_auth_token()
        headers = {"Authorization": f"Bearer {token}", "Content-Type": "application/json"}
        cred_resp = http_requests.post(
            f"{host}/api/2.0/database/credentials",
            headers=headers,
            json={"instance_names": [LAKEBASE_INSTANCE], "request_id": str(uuid.uuid4())},
        )
        cred_resp.raise_for_status()
        pg_password = cred_resp.json().get("token", "")
        print("Credential generated via Provisioned REST API")

    if not pg_password:
        raise RuntimeError("Could not generate Lakebase credentials via any method")

    print(f"Connecting to Lakebase at: {LAKEBASE_DNS}")

    return psycopg2.connect(
        host=LAKEBASE_DNS,
        port=5432,
        database=LAKEBASE_DATABASE,
        user=pg_user,
        password=pg_password,
        sslmode="require",
        connect_timeout=15,
        options="-c statement_timeout=60000",
    )

# COMMAND ----------

# MAGIC %md
# MAGIC ## Ensure Lakebase Table Exists

# COMMAND ----------

def ensure_lakebase_table(conn):
    """Create the discovered_agents table in Lakebase if it doesn't exist."""
    ddl = """
    CREATE TABLE IF NOT EXISTS discovered_agents (
        agent_id          TEXT PRIMARY KEY,
        workspace_id      TEXT NOT NULL,
        name              TEXT NOT NULL,
        type              TEXT,
        endpoint_name     TEXT,
        endpoint_status   TEXT,
        model_name        TEXT,
        served_entity_name TEXT,
        creator           TEXT,
        description       TEXT DEFAULT '',
        config            JSONB,
        last_synced       TIMESTAMP WITH TIME ZONE DEFAULT NOW(),
        source            TEXT DEFAULT 'api',
        is_extensive      BOOLEAN DEFAULT FALSE,
        workload_class    TEXT,
        subtype           TEXT,
        framework         TEXT,
        interface_task    TEXT,
        uses_llm          BOOLEAN,
        linked_endpoint   TEXT,
        confidence        TEXT,
        classified_by     TEXT,
        classifier_version TEXT,
        raw_signals       TEXT
    );
    ALTER TABLE discovered_agents ADD COLUMN IF NOT EXISTS workload_class TEXT;
    ALTER TABLE discovered_agents ADD COLUMN IF NOT EXISTS subtype TEXT;
    ALTER TABLE discovered_agents ADD COLUMN IF NOT EXISTS framework TEXT;
    ALTER TABLE discovered_agents ADD COLUMN IF NOT EXISTS interface_task TEXT;
    ALTER TABLE discovered_agents ADD COLUMN IF NOT EXISTS uses_llm BOOLEAN;
    ALTER TABLE discovered_agents ADD COLUMN IF NOT EXISTS linked_endpoint TEXT;
    ALTER TABLE discovered_agents ADD COLUMN IF NOT EXISTS confidence TEXT;
    ALTER TABLE discovered_agents ADD COLUMN IF NOT EXISTS classified_by TEXT;
    ALTER TABLE discovered_agents ADD COLUMN IF NOT EXISTS classifier_version TEXT;
    ALTER TABLE discovered_agents ADD COLUMN IF NOT EXISTS raw_signals TEXT;
    CREATE INDEX IF NOT EXISTS idx_da_ws ON discovered_agents (workspace_id);
    CREATE INDEX IF NOT EXISTS idx_da_type ON discovered_agents (type);
    CREATE INDEX IF NOT EXISTS idx_da_workload_class ON discovered_agents (workload_class);
    DROP INDEX IF EXISTS idx_da_name_ws;
    CREATE INDEX IF NOT EXISTS idx_da_name_ws ON discovered_agents (name, workspace_id);
    """
    with conn.cursor() as cur:
        for stmt in ddl.split(";"):
            stmt = stmt.strip()
            if stmt:
                try:
                    cur.execute(stmt)
                except Exception as e:
                    print(f"  DDL warning: {e}")
    conn.commit()
    print("Lakebase table ensured")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Read Delta & Sync

# COMMAND ----------

# Read the latest snapshot from Delta
df = spark.read.table(DELTA_TABLE)
agent_count = df.count()
print(f"Read {agent_count} agents from Delta table")

if agent_count == 0:
    print("No agents to sync — exiting")
    dbutils.notebook.exit(json.dumps({"status": "skipped", "reason": "no_agents", "count": 0}))

# Collect to driver (discovery tables are small — typically < 1000 rows)
rows = df.collect()

# COMMAND ----------

# MAGIC %md
# MAGIC ## Shared table owner (acp_owner)
# MAGIC The app's service principal and this job are different identities; without a shared
# MAGIC owner each one's `CREATE INDEX` / `ALTER TABLE` on the other's tables fails with
# MAGIC "must be owner" (SQLSTATE 42501) on every run. This job (run as the instance owner)
# MAGIC creates the NOLOGIN role `acp_owner`, makes every table owner a member and hands over
# MAGIC its own tables; the app hands over its own at startup. Copy of
# MAGIC `control-plane-app/backend/services/db_ownership.py` — keep in sync. Fails open.

# COMMAND ----------

from psycopg2 import sql as pg_sql
from typing import Any, Dict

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
                cur.execute(pg_sql.SQL("CREATE ROLE {} NOLOGIN").format(pg_sql.Identifier(SHARED_OWNER)))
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
                    cur.execute(pg_sql.SQL(grant).format(pg_sql.Identifier(SHARED_OWNER), pg_sql.Identifier(role)))
                    conn.commit()
                    report["members_added"].append(role)
                except Exception as exc:
                    conn.rollback()
                    print(f"  ⚠️ shared owner: cannot add {role}: {exc}")
            try:
                cur.execute(pg_sql.SQL("GRANT USAGE, CREATE ON SCHEMA {} TO {}").format(
                    pg_sql.Identifier(schema), pg_sql.Identifier(SHARED_OWNER)))
                conn.commit()
            except Exception as exc:
                conn.rollback()
                print(f"  ⚠️ shared owner: schema grant failed: {exc}")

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
                cur.execute(pg_sql.SQL("ALTER {} {}.{} OWNER TO {}").format(
                    pg_sql.SQL(kind), pg_sql.Identifier(schema), pg_sql.Identifier(relname), pg_sql.Identifier(SHARED_OWNER)))
                conn.commit()
                report["handed_over"] += 1
            except Exception as exc:
                conn.rollback()
                print(f"  ⚠️ shared owner: cannot hand over {relname}: {exc}")
        return report
    finally:
        cur.close()
        print(f"Lakebase shared owner: {report}")


_SHARED_OWNER_REPORTS: Dict[str, Any] = {}


def _shared_owner_pass(label: str) -> None:
    try:
        _c = get_lakebase_connection()
        try:
            _SHARED_OWNER_REPORTS[label] = ensure_shared_owner(_c, grant_members=True)
        finally:
            _c.close()
    except Exception as exc:
        _SHARED_OWNER_REPORTS[label] = {"skipped": str(exc)[:300]}
        print(f"  ⚠️ shared owner ({label}) skipped: {exc}")


_shared_owner_pass("start")

# COMMAND ----------

# Connect to Lakebase and sync
conn = get_lakebase_connection()

try:
    ensure_lakebase_table(conn)

    with conn.cursor() as cur:
        # Drop the UNIQUE constraint on (name, workspace_id) that causes conflicts
        # with duplicate names from different discovery sources (e.g. audit log Genie Spaces).
        # Try multiple approaches since it could be an index or a table constraint.
        for drop_sql in [
            "DROP INDEX IF EXISTS idx_da_name_ws",
            "ALTER TABLE discovered_agents DROP CONSTRAINT IF EXISTS idx_da_name_ws",
        ]:
            try:
                cur.execute(drop_sql)
                conn.commit()
                print(f"  Executed: {drop_sql}")
            except Exception as e:
                conn.rollback()
                print(f"  {drop_sql} — skipped: {e}")

        # List remaining indexes/constraints for debugging
        try:
            cur.execute("""
                SELECT indexname, indexdef
                FROM pg_indexes
                WHERE tablename = 'discovered_agents'
            """)
            for row in cur.fetchall():
                print(f"  Index: {row[0]} -> {row[1]}")
        except Exception as e:
            print(f"  Could not list indexes: {e}")

        # Truncate + insert in ONE transaction (do not commit the truncate first):
        # a failed insert must roll back rather than leave discovered_agents empty.
        try:
            cur.execute("TRUNCATE TABLE discovered_agents")
            print("Truncated existing Lakebase discovered_agents")

            # Bulk insert using execute_values with ON CONFLICT to handle
            # duplicate (name, workspace_id) pairs from different discovery sources
            insert_sql = """
            INSERT INTO discovered_agents
                (agent_id, workspace_id, name, type, endpoint_name,
                 endpoint_status, model_name, served_entity_name,
                 creator, description, config, last_synced, source, is_extensive,
                 workload_class, subtype, framework, interface_task, uses_llm,
                 linked_endpoint, confidence, classified_by, classifier_version, raw_signals)
            VALUES %s
            ON CONFLICT (agent_id) DO UPDATE SET
                name = EXCLUDED.name,
                type = EXCLUDED.type,
                endpoint_name = EXCLUDED.endpoint_name,
                endpoint_status = EXCLUDED.endpoint_status,
                model_name = EXCLUDED.model_name,
                served_entity_name = EXCLUDED.served_entity_name,
                creator = EXCLUDED.creator,
                description = EXCLUDED.description,
                config = EXCLUDED.config,
                last_synced = EXCLUDED.last_synced,
                source = EXCLUDED.source,
                is_extensive = EXCLUDED.is_extensive,
                workload_class = EXCLUDED.workload_class,
                subtype = EXCLUDED.subtype,
                framework = EXCLUDED.framework,
                interface_task = EXCLUDED.interface_task,
                uses_llm = EXCLUDED.uses_llm,
                linked_endpoint = EXCLUDED.linked_endpoint,
                confidence = EXCLUDED.confidence,
                classified_by = EXCLUDED.classified_by,
                classifier_version = EXCLUDED.classifier_version,
                raw_signals = EXCLUDED.raw_signals
            """

            # Migration-safe field access (classification columns may be absent if an
            # older Delta snapshot is read before 01 re-runs).
            def _rg(row, field):
                try:
                    return row[field]
                except Exception:
                    return None

            values = []
            now = datetime.now(timezone.utc)
            for r in rows:
                config_val = r.config
                # Ensure config is valid JSON for JSONB column
                if config_val:
                    try:
                        json.loads(config_val)
                    except (json.JSONDecodeError, TypeError):
                        config_val = json.dumps({})
                else:
                    config_val = json.dumps({})

                uses_llm = _rg(r, "uses_llm")
                values.append((
                    r.agent_id,
                    r.workspace_id,
                    r.name,
                    r.type,
                    r.endpoint_name or "",
                    r.endpoint_status or "",
                    r.model_name or "",
                    r.served_entity_name or "",
                    r.creator or "",
                    r.description or "",
                    config_val,
                    now,
                    r.source or "api",
                    bool(r.is_extensive),
                    _rg(r, "workload_class"),
                    _rg(r, "subtype"),
                    _rg(r, "framework"),
                    _rg(r, "interface_task"),
                    (None if uses_llm is None else bool(uses_llm)),
                    _rg(r, "linked_endpoint"),
                    _rg(r, "confidence"),
                    _rg(r, "classified_by"),
                    _rg(r, "classifier_version"),
                    _rg(r, "raw_signals"),
                ))

            # Dedupe on the ON CONFLICT key (agent_id) — after TRUNCATE the ON CONFLICT
            # can only be hit by intra-batch dups, which it can't resolve (see _dedupe).
            values = _dedupe(values, (0,))
            execute_values(cur, insert_sql, values, page_size=100)
            conn.commit()
        except Exception:
            conn.rollback()
            raise

        # Verify
        cur.execute("SELECT COUNT(*) FROM discovered_agents")
        lb_count = cur.fetchone()[0]
        print(f"Synced {lb_count} agents to Lakebase")

finally:
    conn.close()

# COMMAND ----------

# MAGIC %md
# MAGIC ## Sync Summary

# COMMAND ----------

agent_result = {
    "agents_delta_count": agent_count,
    "agents_lakebase_count": len(values),
}
print(json.dumps(agent_result, indent=2))

# COMMAND ----------

# MAGIC %md
# MAGIC # Phase 2: Sync MLflow Observability → Lakebase
# MAGIC
# MAGIC Three data sources:
# MAGIC - **System tables** (`system.mlflow.*`): experiments & runs (account-level, cross-workspace)
# MAGIC - **Delta table** (`observability_traces`): traces discovered by `04_discover_observability` task
# MAGIC
# MAGIC Each row is tagged with `data_source` for attribution.

# COMMAND ----------

import time as _time

# COMMAND ----------

# MAGIC %md
# MAGIC ## SQL Statements API helper (for system tables)

# COMMAND ----------

def _find_warehouse_id():
    """Find a running SQL warehouse. Uses job parameter first, then SDK lookup."""
    if WAREHOUSE_ID:
        print(f"  Using warehouse from parameter: {WAREHOUSE_ID}")
        return WAREHOUSE_ID
    from databricks.sdk import WorkspaceClient as _WRC3
    w = _WRC3()
    try:
        warehouses = list(w.warehouses.list())
        for wh in warehouses:
            if wh.warehouse_type and "SERVERLESS" in str(wh.warehouse_type).upper() and str(wh.state) == "RUNNING":
                print(f"  Found serverless warehouse: {wh.id}")
                return wh.id
        for wh in warehouses:
            if str(wh.state) == "RUNNING":
                print(f"  Found warehouse: {wh.id}")
                return wh.id
    except Exception as exc:
        print(f"  ⚠️  Warehouse lookup failed: {exc}")
    return None


def _all_chunks(resp: dict) -> list:
    """All result rows of a SUCCEEDED INLINE statement, following next_chunk_index.

    INLINE results are paged: the response carries only chunk 0 (~43k rows here) and
    the rest must be fetched from /result/chunks/{i}. Reading only data_array
    silently truncated large results. A failed page raises (the task retries)
    rather than letting a truncated table be written."""
    result = resp.get("result", {}) or {}
    rows = list(result.get("data_array") or [])
    nxt, sid = result.get("next_chunk_index"), resp.get("statement_id")
    if nxt is not None and sid:
        from databricks.sdk import WorkspaceClient  # local: not every notebook imports it at module level
        client = WorkspaceClient().api_client
        while nxt is not None:
            chunk = client.do("GET", f"/api/2.0/sql/statements/{sid}/result/chunks/{nxt}")
            rows.extend(chunk.get("data_array") or [])
            nxt = chunk.get("next_chunk_index")
    expected = (resp.get("manifest") or {}).get("total_row_count")
    if expected is not None and len(rows) != int(expected):
        raise RuntimeError(f"SQL result incomplete: got {len(rows)} of {expected} rows")
    return rows


def _execute_system_sql(sql):
    """Execute SQL via SQL Statements API and return list of dicts."""
    wh_id = _find_warehouse_id()
    if not wh_id:
        print("  ⚠️  No running SQL warehouse found — cannot query system tables")
        return []

    from databricks.sdk import WorkspaceClient as _WRC4
    w = _WRC4()

    body = {
        "warehouse_id": wh_id,
        "statement": sql,
        "wait_timeout": "50s",
        "disposition": "INLINE",
        "format": "JSON_ARRAY",
    }

    try:
        resp_json = w.api_client.do("POST", "/api/2.0/sql/statements", body=body)
    except Exception as exc:
        print(f"  ⚠️  SQL Statements API failed: {exc}")
        return []

    status = resp_json.get("status", {}).get("state", "")
    statement_id = resp_json.get("statement_id", "")

    # Poll if still running
    if status in ("PENDING", "RUNNING") and statement_id:
        for _ in range(20):
            _time.sleep(3)
            try:
                resp_json = w.api_client.do("GET", f"/api/2.0/sql/statements/{statement_id}")
            except Exception:
                continue
            status = resp_json.get("status", {}).get("state", "")
            if status not in ("PENDING", "RUNNING"):
                break

    if status != "SUCCEEDED":
        err = resp_json.get("status", {}).get("error", {})
        print(f"  ⚠️  SQL status: {status} — {err.get('message', '')}")
        return []

    columns = [c["name"] for c in resp_json.get("manifest", {}).get("schema", {}).get("columns", [])]
    rows = _all_chunks(resp_json)
    return [dict(zip(columns, row)) for row in rows]

# COMMAND ----------

# MAGIC %md
# MAGIC ## Phase 2a: System Tables — Experiments & Runs

# COMMAND ----------

print("▸ Querying system.mlflow.experiments_latest via SQL Statements API ...")
try:
    st_experiments = _execute_system_sql("""
        SELECT
            CAST(experiment_id AS STRING) AS experiment_id,
            CAST(workspace_id AS STRING) AS workspace_id,
            name,
            CASE WHEN delete_time IS NULL THEN 'active' ELSE 'deleted' END AS lifecycle_stage,
            CAST(UNIX_TIMESTAMP(COALESCE(update_time, create_time)) * 1000 AS BIGINT) AS last_update_time
        FROM system.mlflow.experiments_latest
        WHERE delete_time IS NULL
        ORDER BY COALESCE(update_time, create_time) DESC
    """)
    for e in st_experiments:
        e["data_source"] = "system_table"
    print(f"  ✅ {len(st_experiments)} experiments from system tables")
except Exception as exc:
    print(f"  ⚠️  system.mlflow.experiments_latest query failed: {exc}")
    st_experiments = []

# COMMAND ----------

# The account's newest runs (Observability › runs list). One experiment's drill-down reads
# observability_experiment_runs (below), live only when that has nothing for it.
OBS_RUNS_CACHE = 5000
print(f"▸ Querying system.mlflow.runs_latest (newest {OBS_RUNS_CACHE}) via SQL Statements API ...")
try:
    st_runs = _execute_system_sql(f"""
        SELECT
            run_id,
            CAST(experiment_id AS STRING) AS experiment_id,
            CAST(workspace_id AS STRING) AS workspace_id,
            status,
            CAST(UNIX_TIMESTAMP(start_time) * 1000 AS BIGINT) AS start_time,
            CAST(UNIX_TIMESTAMP(end_time) * 1000 AS BIGINT) AS end_time,
            created_by AS user_id,
            run_name,
            TO_JSON(tags) AS tags,
            TO_JSON(params) AS params,
            TO_JSON(aggregated_metrics) AS metrics
        FROM system.mlflow.runs_latest
        WHERE delete_time IS NULL
        ORDER BY start_time DESC
        LIMIT {OBS_RUNS_CACHE}
    """)
    for r in st_runs:
        r["data_source"] = "system_table"
    print(f"  ✅ {len(st_runs)} runs from system tables")
except Exception as exc:
    print(f"  ⚠️  system.mlflow.runs_latest query failed: {exc}")
    st_runs = []

# COMMAND ----------

# MAGIC %md
# MAGIC ## Phase 2b: Read Traces from Delta (populated by discover_observability task)

# COMMAND ----------

TRACES_DELTA = f"{CATALOG}.{SCHEMA}.observability_traces"
TRACE_DETAILS_DELTA = f"{CATALOG}.{SCHEMA}.observability_trace_details"
TRACES_UC_OTEL_DELTA = f"{CATALOG}.{SCHEMA}.observability_traces_uc_otel"
TRACE_DETAILS_UC_OTEL_DELTA = f"{CATALOG}.{SCHEMA}.observability_trace_details_uc_otel"
trace_count = 0
trace_detail_count = 0

print(f"▸ Reading traces from Delta: {TRACES_DELTA} ...")
try:
    traces_df = spark.read.table(TRACES_DELTA)
    delta_trace_count = traces_df.count()
    print(f"  ✅ {delta_trace_count} traces in Delta table (default-backend, REST)")
    delta_traces = traces_df.collect()
except Exception as exc:
    print(f"  ⚠️  Could not read traces Delta table: {exc}")
    delta_traces = []
    delta_trace_count = 0

print(f"▸ Reading UC-OTel traces from Delta: {TRACES_UC_OTEL_DELTA} ...")
try:
    uc_traces_df = spark.read.table(TRACES_UC_OTEL_DELTA)
    delta_uc_trace_count = uc_traces_df.count()
    print(f"  ✅ {delta_uc_trace_count} traces in Delta table (Tier 2b: UC OTel)")
    delta_uc_traces = uc_traces_df.collect()
except Exception as exc:
    print(f"  ⚠️  Could not read UC OTel traces Delta table: {exc}")
    delta_uc_traces = []
    delta_uc_trace_count = 0

print(f"▸ Reading trace details from Delta: {TRACE_DETAILS_DELTA} ...")
try:
    details_df = spark.read.table(TRACE_DETAILS_DELTA)
    delta_detail_count = details_df.count()
    print(f"  ✅ {delta_detail_count} trace details in Delta table (default-backend, REST)")
    delta_trace_details = details_df.collect()
except Exception as exc:
    print(f"  ⚠️  Could not read trace details Delta table: {exc}")
    delta_trace_details = []
    delta_detail_count = 0

print(f"▸ Reading UC-OTel trace details from Delta: {TRACE_DETAILS_UC_OTEL_DELTA} ...")
try:
    uc_details_df = spark.read.table(TRACE_DETAILS_UC_OTEL_DELTA)
    delta_uc_detail_count = uc_details_df.count()
    print(f"  ✅ {delta_uc_detail_count} trace details in Delta table (Tier 2b: UC OTel)")
    delta_uc_trace_details = uc_details_df.collect()
except Exception as exc:
    print(f"  ⚠️  Could not read UC OTel trace details Delta table: {exc}")
    delta_uc_trace_details = []
    delta_uc_detail_count = 0

# Combine REST and UC OTel rows for the upsert path below — both go to the
# same Lakebase tables, with `data_source`/`source_type` distinguishing them.
delta_traces = list(delta_traces) + list(delta_uc_traces)
delta_trace_details = list(delta_trace_details) + list(delta_uc_trace_details)
print(f"▸ Combined: {len(delta_traces)} trace rows, {len(delta_trace_details)} detail rows for Lakebase upsert")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Upsert All Observability Data to Lakebase

# COMMAND ----------

obs_conn = get_lakebase_connection()
now = datetime.now(timezone.utc)

all_experiments = st_experiments

# Ensure observability tables
with obs_conn.cursor() as cur:
    for ddl in [
        """CREATE TABLE IF NOT EXISTS observability_experiments (
            experiment_id TEXT NOT NULL, workspace_id TEXT NOT NULL,
            name TEXT, lifecycle_stage TEXT, last_update_time BIGINT,
            artifact_location TEXT, tags JSONB,
            data_source TEXT DEFAULT 'system_table',
            last_synced TIMESTAMP WITH TIME ZONE DEFAULT NOW(),
            PRIMARY KEY (workspace_id, experiment_id))""",
        "CREATE INDEX IF NOT EXISTS idx_oe_ws ON observability_experiments (workspace_id)",
        "ALTER TABLE observability_experiments ADD COLUMN IF NOT EXISTS data_source TEXT DEFAULT 'system_table'",
        "ALTER TABLE observability_experiments ADD COLUMN IF NOT EXISTS tags JSONB",
        """CREATE TABLE IF NOT EXISTS observability_runs (
            run_id TEXT NOT NULL, workspace_id TEXT NOT NULL,
            experiment_id TEXT, status TEXT,
            start_time BIGINT, end_time BIGINT,
            user_id TEXT, run_name TEXT,
            tags JSONB, params JSONB, metrics JSONB,
            data_source TEXT DEFAULT 'system_table',
            last_synced TIMESTAMP WITH TIME ZONE DEFAULT NOW(),
            PRIMARY KEY (workspace_id, run_id))""",
        "CREATE INDEX IF NOT EXISTS idx_or_ws ON observability_runs (workspace_id)",
        "ALTER TABLE observability_runs ADD COLUMN IF NOT EXISTS data_source TEXT DEFAULT 'system_table'",
        "ALTER TABLE observability_runs ADD COLUMN IF NOT EXISTS tags JSONB",
        "ALTER TABLE observability_runs ADD COLUMN IF NOT EXISTS params JSONB",
        "ALTER TABLE observability_runs ADD COLUMN IF NOT EXISTS metrics JSONB",
        """CREATE TABLE IF NOT EXISTS observability_traces (
            request_id TEXT NOT NULL, workspace_id TEXT NOT NULL,
            experiment_id TEXT, trace_name TEXT, state TEXT,
            request_time TEXT, execution_duration BIGINT,
            user_message TEXT, response_preview TEXT, token_usage JSONB,
            model_id TEXT, session_id TEXT, trace_user TEXT, source TEXT,
            tags JSONB, data_source TEXT DEFAULT 'rest_api',
            last_synced TIMESTAMP WITH TIME ZONE DEFAULT NOW(),
            PRIMARY KEY (workspace_id, request_id))""",
        "CREATE INDEX IF NOT EXISTS idx_ot_ws ON observability_traces (workspace_id)",
        "CREATE INDEX IF NOT EXISTS idx_ot_time ON observability_traces (request_time DESC)",
        "ALTER TABLE observability_traces ADD COLUMN IF NOT EXISTS data_source TEXT DEFAULT 'rest_api'",
        """CREATE TABLE IF NOT EXISTS observability_trace_details (
            workspace_id TEXT NOT NULL, request_id TEXT NOT NULL,
            experiment_id TEXT, trace_info JSONB, trace_data JSONB,
            request_raw TEXT, response_raw TEXT,
            size_bytes INTEGER, source_type TEXT,
            cached_at TIMESTAMP WITH TIME ZONE DEFAULT NOW(),
            PRIMARY KEY (workspace_id, request_id))""",
        "CREATE INDEX IF NOT EXISTS idx_otd_ws     ON observability_trace_details (workspace_id)",
        "CREATE INDEX IF NOT EXISTS idx_otd_cached ON observability_trace_details (cached_at DESC)",
        """CREATE TABLE IF NOT EXISTS agent_tool_usage (
            experiment_id TEXT, tool_name TEXT NOT NULL, span_type TEXT NOT NULL,
            call_count BIGINT DEFAULT 0, trace_count BIGINT DEFAULT 0,
            error_count BIGINT DEFAULT 0, total_latency_ms DOUBLE PRECISION DEFAULT 0,
            last_seen TEXT,
            last_synced TIMESTAMP WITH TIME ZONE DEFAULT NOW())""",
        "CREATE INDEX IF NOT EXISTS idx_atu_exp ON agent_tool_usage (experiment_id)",
        # Reconcile the error/latency columns onto pre-existing tables (CREATE IF
        # NOT EXISTS is a no-op when the table already exists). Workflow-owned, so
        # the workflow can ALTER it.
        "ALTER TABLE agent_tool_usage ADD COLUMN IF NOT EXISTS error_count BIGINT DEFAULT 0",
        "ALTER TABLE agent_tool_usage ADD COLUMN IF NOT EXISTS total_latency_ms DOUBLE PRECISION DEFAULT 0",
        """CREATE TABLE IF NOT EXISTS mlflow_registered_models (
            name TEXT NOT NULL, workspace_id TEXT, user_id TEXT,
            last_updated_timestamp BIGINT, creation_timestamp BIGINT,
            description TEXT, aliases JSONB, latest_versions JSONB,
            last_synced TIMESTAMP WITH TIME ZONE DEFAULT NOW(),
            PRIMARY KEY (name))""",
        """CREATE TABLE IF NOT EXISTS mlflow_model_versions (
            name TEXT NOT NULL, version TEXT NOT NULL, workspace_id TEXT,
            user_id TEXT, creation_timestamp BIGINT, last_updated_timestamp BIGINT,
            status TEXT, description TEXT, source TEXT, run_id TEXT, aliases JSONB,
            last_synced TIMESTAMP WITH TIME ZONE DEFAULT NOW(),
            PRIMARY KEY (name, version))""",
        "CREATE INDEX IF NOT EXISTS idx_mmv_name ON mlflow_model_versions (name)",
        """CREATE TABLE IF NOT EXISTS agent_eval_scores (
            experiment_id TEXT, scorer_name TEXT NOT NULL, source_type TEXT,
            assessment_count BIGINT DEFAULT 0, pass_count BIGINT DEFAULT 0,
            fail_count BIGINT DEFAULT 0, pass_rate DOUBLE PRECISION,
            last_seen TEXT,
            last_synced TIMESTAMP WITH TIME ZONE DEFAULT NOW())""",
        "CREATE INDEX IF NOT EXISTS idx_aes_exp ON agent_eval_scores (experiment_id)",
        """CREATE TABLE IF NOT EXISTS ai_audit_summary (
            service_name TEXT NOT NULL, action_name TEXT NOT NULL,
            event_count BIGINT DEFAULT 0, actor_count BIGINT DEFAULT 0,
            error_count BIGINT DEFAULT 0, workspace_count BIGINT DEFAULT 0,
            last_seen TEXT,
            last_synced TIMESTAMP WITH TIME ZONE DEFAULT NOW(),
            PRIMARY KEY (service_name, action_name))""",
        "CREATE INDEX IF NOT EXISTS idx_aas_svc ON ai_audit_summary (service_name)",
        """CREATE TABLE IF NOT EXISTS ai_audit_recent (
            event_time TEXT, service_name TEXT, action_name TEXT, actor TEXT,
            status_code BIGINT, workspace_id TEXT,
            last_synced TIMESTAMP WITH TIME ZONE DEFAULT NOW())""",
    ]:
        # Each statement in its own savepoint — protects against the case
        # where the workflow runs as a non-owner of pre-existing tables (the
        # app's startup helpers create these as the SP). A failure rolls back
        # to the savepoint instead of poisoning the surrounding transaction.
        try:
            cur.execute("SAVEPOINT obs_ddl_sp")
            cur.execute(ddl)
            cur.execute("RELEASE SAVEPOINT obs_ddl_sp")
        except Exception as e:
            try: cur.execute("ROLLBACK TO SAVEPOINT obs_ddl_sp")
            except Exception: pass
            print(f"  DDL warning: {e}")
    obs_conn.commit()
print("✅ Observability tables ensured")

# COMMAND ----------

# Upsert experiments (REST data_source wins on conflict — richer info with tags)
exp_count = 0
if all_experiments:
    exp_values = []
    for exp in all_experiments:
        # REST API returns tags as array of {key, value} objects
        # System table experiments don't have tags
        tags_raw = exp.get("tags", [])
        if isinstance(tags_raw, list):
            # Convert [{key: k, value: v}, ...] to {k: v} dict for JSONB
            tags_dict = {t.get("key", ""): t.get("value", "") for t in tags_raw if isinstance(t, dict)}
            tags_json = json.dumps(tags_dict) if tags_dict else None
        elif isinstance(tags_raw, dict):
            tags_json = json.dumps(tags_raw) if tags_raw else None
        else:
            tags_json = None

        exp_values.append((
            str(exp.get("experiment_id", "")),
            str(exp.get("workspace_id", "")),
            exp.get("name", ""),
            exp.get("lifecycle_stage", ""),
            int(exp.get("last_update_time") or 0),
            exp.get("artifact_location", ""),
            tags_json,
            exp.get("data_source", "system_table"),
            now,
        ))
    # Dedupe on (workspace_id, experiment_id) to guard the upsert against an
    # intra-batch duplicate key. Experiments are single-source today (system tables:
    # all_experiments = st_experiments), so no cross-source precedence is needed;
    # add a `prefer=` here if a REST experiment source is ever unioned in.
    exp_values = _dedupe(exp_values, (1, 0))
    with obs_conn.cursor() as cur:
        execute_values(
            cur,
            """INSERT INTO observability_experiments
               (experiment_id, workspace_id, name, lifecycle_stage, last_update_time, artifact_location, tags, data_source, last_synced)
               VALUES %s
               ON CONFLICT (workspace_id, experiment_id) DO UPDATE SET
                   name = EXCLUDED.name, lifecycle_stage = EXCLUDED.lifecycle_stage,
                   last_update_time = EXCLUDED.last_update_time,
                   artifact_location = EXCLUDED.artifact_location,
                   tags = COALESCE(EXCLUDED.tags, observability_experiments.tags),
                   data_source = EXCLUDED.data_source, last_synced = EXCLUDED.last_synced""",
            exp_values, page_size=1000,
        )
        obs_conn.commit()
        exp_count = len(exp_values)
print(f"✅ Upserted {exp_count} experiments (system_table)")
# Drop experiments this snapshot no longer has (deleted ones) so the cache doesn't grow
# forever — only after a non-empty snapshot, never on a failed read.
if exp_count:
    try:
        with obs_conn.cursor() as cur:
            cur.execute("DELETE FROM observability_experiments WHERE data_source = 'system_table' AND last_synced < %s", (now,))
            print(f"  🧹 {cur.rowcount} stale experiments removed")
        obs_conn.commit()
    except Exception as exc:
        obs_conn.rollback()
        print(f"  ⚠️  stale-experiment cleanup skipped: {exc}")

# COMMAND ----------

# Upsert runs (system table — includes tags, params, metrics)
run_count = 0
if st_runs:
    run_values = []
    for r in st_runs:
        # tags/params/metrics come as JSON strings from SQL or dicts — normalize to JSON strings
        tags_val = r.get("tags", {})
        params_val = r.get("params", {})
        metrics_val = r.get("metrics", [])
        if isinstance(tags_val, str):
            tags_json = tags_val
        else:
            tags_json = json.dumps(tags_val) if tags_val else json.dumps({})
        if isinstance(params_val, str):
            params_json = params_val
        else:
            params_json = json.dumps(params_val) if params_val else json.dumps({})
        if isinstance(metrics_val, str):
            metrics_json = metrics_val
        else:
            metrics_json = json.dumps(metrics_val) if metrics_val else json.dumps([])

        run_values.append((
            r.get("run_id", ""),
            str(r.get("workspace_id", "")),
            str(r.get("experiment_id", "")),
            r.get("status", ""),
            int(r.get("start_time") or 0),
            int(r.get("end_time") or 0) if r.get("end_time") else None,
            r.get("user_id", ""),
            r.get("run_name", ""),
            tags_json,
            params_json,
            metrics_json,
            r.get("data_source", "system_table"),
            now,
        ))
    # Dedupe on (workspace_id, run_id) before the upsert (guards intra-batch dups).
    run_values = _dedupe(run_values, (1, 0))
    with obs_conn.cursor() as cur:
        execute_values(
            cur,
            """INSERT INTO observability_runs
               (run_id, workspace_id, experiment_id, status, start_time, end_time, user_id, run_name, tags, params, metrics, data_source, last_synced)
               VALUES %s
               ON CONFLICT (workspace_id, run_id) DO UPDATE SET
                   experiment_id = EXCLUDED.experiment_id, status = EXCLUDED.status,
                   start_time = EXCLUDED.start_time, end_time = EXCLUDED.end_time,
                   user_id = EXCLUDED.user_id, run_name = EXCLUDED.run_name,
                   tags = EXCLUDED.tags, params = EXCLUDED.params, metrics = EXCLUDED.metrics,
                   data_source = EXCLUDED.data_source, last_synced = EXCLUDED.last_synced""",
            run_values, page_size=1000,
        )
        obs_conn.commit()
        run_count = len(run_values)
print(f"✅ Upserted {run_count} runs (system_table)")
# Keep the cache to this snapshot (the newest runs): drop rows it no longer includes.
if run_count:
    try:
        with obs_conn.cursor() as cur:
            cur.execute("DELETE FROM observability_runs WHERE data_source = 'system_table' AND last_synced < %s", (now,))
            print(f"  🧹 {cur.rowcount} older cached runs removed")
        obs_conn.commit()
    except Exception as exc:
        obs_conn.rollback()
        print(f"  ⚠️  stale-run cleanup skipped: {exc}")

# COMMAND ----------

# Upsert traces (from Delta table populated by discover_observability task)
# We enrich each slim trace row with fields parsed from the matching detail
# row's trace_info JSON — token_usage, user_message, response_preview — so the
# list endpoint surfaces them without an extra JSONB read per row.
trace_count = 0

# Build a lookup of detail rows by request_id (UC traces have empty workspace_id,
# default-backend traces are scoped — request_id is unique enough either way).
details_by_rid: dict = {}
for d in delta_trace_details:
    if d.request_id:
        details_by_rid[d.request_id] = d


def _enrich_from_trace_info(rid: str) -> tuple:
    """Return (token_usage_json, user_message, response_preview) for a trace."""
    d = details_by_rid.get(rid)
    if not d:
        return ("{}", "", "")
    ti_raw = d.trace_info or "{}"
    try:
        ti = json.loads(ti_raw) if isinstance(ti_raw, str) else (ti_raw or {})
    except Exception:
        ti = {}
    meta = ti.get("trace_metadata") or {}
    # token_usage lives under trace_metadata as a JSON-string value
    tu_str = meta.get("mlflow.trace.tokenUsage") or "{}"
    try:
        tu_obj = json.loads(tu_str) if isinstance(tu_str, str) else (tu_str or {})
    except Exception:
        tu_obj = {}
    tu_json = json.dumps(tu_obj) if isinstance(tu_obj, dict) else "{}"
    # Best-effort user message + response preview — populated by the parser for
    # default-backend traces (request_preview tag) and explicitly for UC traces.
    user_msg = ti.get("request_preview") or ""
    if not user_msg:
        # Fallback: pull first user-role text from the parsed request payload
        req_raw = d.request_raw or ""
        try:
            req_parsed = json.loads(req_raw) if req_raw else {}
            for inp in (req_parsed.get("input") or []):
                if isinstance(inp, dict) and inp.get("role") == "user":
                    c = inp.get("content")
                    if isinstance(c, str):
                        user_msg = c; break
                    if isinstance(c, list):
                        for piece in c:
                            if isinstance(piece, dict) and piece.get("text"):
                                user_msg = piece["text"]; break
                        if user_msg: break
        except Exception:
            pass
    resp_preview = ti.get("response_preview") or ""
    return (tu_json, user_msg or "", resp_preview or "")


if delta_traces:
    trace_values = []
    for r in delta_traces:
        rid = r.request_id
        if not rid:
            continue
        token_usage_json, user_msg, resp_preview = _enrich_from_trace_info(rid)
        trace_values.append((
            rid,
            r.workspace_id or "",
            r.experiment_id or "",
            r.trace_name or "",
            r.state or "",
            r.request_time or "",
            r.execution_duration,
            user_msg,
            resp_preview,
            token_usage_json,
            r.model_id or "",
            r.session_id or "",
            r.trace_user or "",
            r.source or "",
            r.tags or "{}",
            r.data_source or "rest_api",
            now,
        ))
    # Dedupe on (workspace_id, request_id) — delta_traces unions the default-backend
    # and UC-OTel Delta tables (UC traces carry empty workspace_id), so the same
    # request_id can appear twice in one batch.
    trace_values = _dedupe(trace_values, (1, 0))
    with obs_conn.cursor() as cur:
        execute_values(
            cur,
            """INSERT INTO observability_traces
               (request_id, workspace_id, experiment_id, trace_name, state,
                request_time, execution_duration, user_message, response_preview,
                token_usage, model_id, session_id, trace_user, source, tags,
                data_source, last_synced)
               VALUES %s
               ON CONFLICT (workspace_id, request_id) DO UPDATE SET
                   trace_name = EXCLUDED.trace_name, state = EXCLUDED.state,
                   request_time = EXCLUDED.request_time, execution_duration = EXCLUDED.execution_duration,
                   user_message = EXCLUDED.user_message, response_preview = EXCLUDED.response_preview,
                   token_usage = EXCLUDED.token_usage, model_id = EXCLUDED.model_id,
                   session_id = EXCLUDED.session_id, trace_user = EXCLUDED.trace_user,
                   source = EXCLUDED.source, tags = EXCLUDED.tags,
                   data_source = EXCLUDED.data_source, last_synced = EXCLUDED.last_synced""",
            trace_values, page_size=100,
        )
        obs_conn.commit()
        trace_count = len(trace_values)
print(f"✅ Upserted {trace_count} traces (from Delta, enriched from trace_info)")

# COMMAND ----------

# Upsert trace details (full spans + payloads) for cross-workspace cache.
# Note: UC-OTel traces have empty workspace_id (UC data is account-level, not
# workspace-scoped); we accept empty workspace_id here since the URI-form
# request_id is globally unique on its own.
if delta_trace_details:
    detail_values = []
    for r in delta_trace_details:
        rid = r.request_id
        if not rid:
            continue
        ws_id = r.workspace_id or ""
        detail_values.append((
            ws_id,
            rid,
            r.experiment_id or "",
            r.trace_info or "{}",
            r.trace_data or "{}",
            r.request_raw or "",
            r.response_raw or "",
            int(r.size_bytes or 0),
            r.source_type or "mlflow_rest",
            now,
        ))
    # Dedupe on (workspace_id, request_id) — delta_trace_details unions the default
    # and UC-OTel detail tables (UC details carry empty workspace_id).
    detail_values = _dedupe(detail_values, (0, 1))
    if detail_values:
        with obs_conn.cursor() as cur:
            execute_values(
                cur,
                """INSERT INTO observability_trace_details
                   (workspace_id, request_id, experiment_id, trace_info, trace_data,
                    request_raw, response_raw, size_bytes, source_type, cached_at)
                   VALUES %s
                   ON CONFLICT (workspace_id, request_id) DO UPDATE SET
                       experiment_id = EXCLUDED.experiment_id,
                       trace_info = EXCLUDED.trace_info,
                       trace_data = EXCLUDED.trace_data,
                       request_raw = EXCLUDED.request_raw,
                       response_raw = EXCLUDED.response_raw,
                       size_bytes = EXCLUDED.size_bytes,
                       source_type = EXCLUDED.source_type,
                       cached_at = EXCLUDED.cached_at""",
                detail_values, page_size=50,
            )
            obs_conn.commit()
            trace_detail_count = len(detail_values)
print(f"✅ Upserted {trace_detail_count} trace details (from Delta)")

# COMMAND ----------

# Sync agent_tool_usage (TOOL/RETRIEVER span rollup from 07_discover_uc_otel_traces).
TOOL_USAGE_DELTA = f"{CATALOG}.{SCHEMA}.agent_tool_usage"
atu_count = 0
print(f"▸ Syncing {TOOL_USAGE_DELTA} → agent_tool_usage ...")
try:
    # Read first, then truncate+insert in ONE transaction (single commit): a failed
    # insert rolls back the truncate rather than leaving the table empty.
    atu_rows = spark.read.table(TOOL_USAGE_DELTA).collect()
    values = [(r.experiment_id, r.tool_name, r.span_type, int(r.call_count or 0),
               int(r.trace_count or 0), int(getattr(r, "error_count", 0) or 0),
               float(getattr(r, "total_latency_ms", 0.0) or 0.0), r.last_seen, now) for r in atu_rows]
    with obs_conn.cursor() as cur:
        cur.execute("TRUNCATE TABLE agent_tool_usage")
        if values:
            execute_values(cur,
                """INSERT INTO agent_tool_usage
                   (experiment_id, tool_name, span_type, call_count, trace_count,
                    error_count, total_latency_ms, last_seen, last_synced)
                   VALUES %s""",
                values, page_size=500)
    obs_conn.commit()
    atu_count = len(values)
    print(f"  ✅ {atu_count} agent tool-usage rows synced")
except Exception as exc:
    obs_conn.rollback()
    print(f"  ⚠️  agent_tool_usage sync failed: {exc}")

# COMMAND ----------

# Sync agent_eval_scores (F7 — MLflow-3 assessment rollup from 07_discover_uc_otel_traces).
EVAL_SCORES_DELTA = f"{CATALOG}.{SCHEMA}.agent_eval_scores"
aes_count = 0
print(f"▸ Syncing {EVAL_SCORES_DELTA} → agent_eval_scores ...")
try:
    # Read first, then truncate+insert in ONE transaction (single commit): a failed
    # insert rolls back the truncate rather than leaving the table empty.
    aes_rows = spark.read.table(EVAL_SCORES_DELTA).collect()
    values = [(r.experiment_id, r.scorer_name, r.source_type,
               int(r.assessment_count or 0), int(r.pass_count or 0), int(r.fail_count or 0),
               float(r.pass_rate) if r.pass_rate is not None else None,
               r.last_seen, now) for r in aes_rows]
    with obs_conn.cursor() as cur:
        cur.execute("TRUNCATE TABLE agent_eval_scores")
        if values:
            execute_values(cur,
                """INSERT INTO agent_eval_scores
                   (experiment_id, scorer_name, source_type, assessment_count,
                    pass_count, fail_count, pass_rate, last_seen, last_synced)
                   VALUES %s""",
                values, page_size=500)
    obs_conn.commit()
    aes_count = len(values)
    print(f"  ✅ {aes_count} agent eval-score rows synced")
except Exception as exc:
    obs_conn.rollback()
    print(f"  ⚠️  agent_eval_scores sync failed: {exc}")

# Sync ai_audit_summary (#8 — per service·action rollup from system.access.audit).
AI_AUDIT_SUMMARY_DELTA = f"{CATALOG}.{SCHEMA}.ai_audit_summary"
aas_count = 0
print(f"▸ Syncing {AI_AUDIT_SUMMARY_DELTA} → ai_audit_summary ...")
try:
    aas_rows = spark.read.table(AI_AUDIT_SUMMARY_DELTA).collect()
    values = [(r.service_name, r.action_name, int(r.event_count or 0), int(r.actor_count or 0),
               int(r.error_count or 0), int(r.workspace_count or 0), r.last_seen, now) for r in aas_rows]
    with obs_conn.cursor() as cur:
        cur.execute("TRUNCATE TABLE ai_audit_summary")
        if values:
            execute_values(cur,
                """INSERT INTO ai_audit_summary
                   (service_name, action_name, event_count, actor_count, error_count,
                    workspace_count, last_seen, last_synced)
                   VALUES %s""",
                values, page_size=500)
    obs_conn.commit()
    aas_count = len(values)
    print(f"  ✅ {aas_count} AI audit-summary rows synced")
except Exception as exc:
    obs_conn.rollback()
    print(f"  ⚠️  ai_audit_summary sync failed: {exc}")

# Sync ai_audit_recent (#8 — capped recent-event feed).
AI_AUDIT_RECENT_DELTA = f"{CATALOG}.{SCHEMA}.ai_audit_recent"
aar_count = 0
print(f"▸ Syncing {AI_AUDIT_RECENT_DELTA} → ai_audit_recent ...")
try:
    aar_rows = spark.read.table(AI_AUDIT_RECENT_DELTA).collect()
    values = [(r.event_time, r.service_name, r.action_name, r.actor,
               int(r.status_code) if r.status_code is not None else None,
               r.workspace_id, now) for r in aar_rows]
    with obs_conn.cursor() as cur:
        cur.execute("TRUNCATE TABLE ai_audit_recent")
        if values:
            execute_values(cur,
                """INSERT INTO ai_audit_recent
                   (event_time, service_name, action_name, actor, status_code,
                    workspace_id, last_synced)
                   VALUES %s""",
                values, page_size=500)
    obs_conn.commit()
    aar_count = len(values)
    print(f"  ✅ {aar_count} AI audit-recent rows synced")
except Exception as exc:
    obs_conn.rollback()
    print(f"  ⚠️  ai_audit_recent sync failed: {exc}")

# Sync mlflow_registered_models (UC registered models from 04_discover_observability).
MODEL_REGISTRY_DELTA = f"{CATALOG}.{SCHEMA}.mlflow_registered_models"
mr_count = 0
print(f"▸ Syncing {MODEL_REGISTRY_DELTA} → mlflow_registered_models ...")
try:
    mr_rows = spark.read.table(MODEL_REGISTRY_DELTA).collect()
    values = [(r.name, r.workspace_id, r.user_id,
               int(r.last_updated_timestamp) if r.last_updated_timestamp is not None else None,
               int(r.creation_timestamp) if r.creation_timestamp is not None else None,
               r.description, r.aliases, r.latest_versions, now) for r in mr_rows]
    with obs_conn.cursor() as cur:
        cur.execute("TRUNCATE TABLE mlflow_registered_models")
        if values:
            execute_values(cur,
                """INSERT INTO mlflow_registered_models
                   (name, workspace_id, user_id, last_updated_timestamp, creation_timestamp,
                    description, aliases, latest_versions, last_synced)
                   VALUES %s""",
                values, page_size=500)
    obs_conn.commit()
    mr_count = len(values)
    print(f"  ✅ {mr_count} registered-model rows synced")
except Exception as exc:
    obs_conn.rollback()
    print(f"  ⚠️  mlflow_registered_models sync failed: {exc}")

# COMMAND ----------

# Sync mlflow_model_versions (all versions per model from 04_discover_observability).
MODEL_VERSIONS_DELTA = f"{CATALOG}.{SCHEMA}.mlflow_model_versions"
mv_count = 0
print(f"▸ Syncing {MODEL_VERSIONS_DELTA} → mlflow_model_versions ...")
try:
    mv_rows = spark.read.table(MODEL_VERSIONS_DELTA).collect()
    values = [(r.name, r.version, r.workspace_id, r.user_id,
               int(r.creation_timestamp) if r.creation_timestamp is not None else None,
               int(r.last_updated_timestamp) if r.last_updated_timestamp is not None else None,
               r.status, r.description, r.source, r.run_id, r.aliases, now) for r in mv_rows]
    with obs_conn.cursor() as cur:
        cur.execute("TRUNCATE TABLE mlflow_model_versions")
        if values:
            execute_values(cur,
                """INSERT INTO mlflow_model_versions
                   (name, version, workspace_id, user_id, creation_timestamp,
                    last_updated_timestamp, status, description, source, run_id, aliases, last_synced)
                   VALUES %s""",
                values, page_size=500)
    obs_conn.commit()
    mv_count = len(values)
    print(f"  ✅ {mv_count} model-version rows synced")
except Exception as exc:
    obs_conn.rollback()
    print(f"  ⚠️  mlflow_model_versions sync failed: {exc}")

# COMMAND ----------

obs_conn.close()

# COMMAND ----------

# MAGIC %md
# MAGIC ## Phase 3: Sync Knowledge Bases (Delta → Lakebase)

# COMMAND ----------

VS_EP_TABLE = f"{CATALOG}.{SCHEMA}.vector_search_endpoints"
VS_IDX_TABLE = f"{CATALOG}.{SCHEMA}.vector_search_indexes"
LB_INST_TABLE = f"{CATALOG}.{SCHEMA}.lakebase_instances"

kb_conn = get_lakebase_connection()
vs_ep_count = 0
vs_idx_count = 0
lb_inst_count = 0

# Ensure tables
with kb_conn.cursor() as cur:
    for ddl in [
        """CREATE TABLE IF NOT EXISTS vector_search_endpoints (
            endpoint_name TEXT PRIMARY KEY, endpoint_id TEXT, status TEXT,
            endpoint_type TEXT, num_indexes INT DEFAULT 0, creator TEXT,
            workspace_id TEXT, created_at TIMESTAMP,
            last_synced TIMESTAMP WITH TIME ZONE DEFAULT NOW())""",
        """CREATE TABLE IF NOT EXISTS vector_search_indexes (
            index_name TEXT NOT NULL, endpoint_name TEXT NOT NULL,
            index_type TEXT, primary_key TEXT, creator TEXT, workspace_id TEXT,
            detailed_state TEXT, indexed_row_count INT DEFAULT 0,
            ready BOOLEAN DEFAULT FALSE, status_message TEXT,
            source_table TEXT, embedding_model TEXT, pipeline_type TEXT,
            last_synced TIMESTAMP WITH TIME ZONE DEFAULT NOW(),
            PRIMARY KEY (endpoint_name, index_name))""",
        """CREATE TABLE IF NOT EXISTS vector_search_health_history (
            endpoint_name TEXT NOT NULL, status TEXT NOT NULL,
            num_indexes INT DEFAULT 0,
            recorded_at TIMESTAMP WITH TIME ZONE DEFAULT NOW())""",
        """CREATE TABLE IF NOT EXISTS lakebase_instances (
            instance_name TEXT PRIMARY KEY, instance_id TEXT, state TEXT,
            capacity TEXT, pg_version TEXT, read_write_dns TEXT, read_only_dns TEXT,
            creator TEXT, created_at TEXT,
            last_synced TIMESTAMP WITH TIME ZONE DEFAULT NOW())""",
    ]:
        try:
            cur.execute(ddl)
        except Exception as e:
            print(f"  DDL warning: {e}")
    kb_conn.commit()
print("✅ Knowledge bases tables ensured")

# COMMAND ----------

# Sync VS endpoints
print(f"▸ Syncing Vector Search endpoints from Delta: {VS_EP_TABLE} ...")
try:
    with kb_conn.cursor() as cur:
        cur.execute("TRUNCATE TABLE vector_search_endpoints")
        cur.execute("TRUNCATE TABLE vector_search_indexes")
        # Don't truncate health_history — it's append-only for uptime tracking
        cur.execute("TRUNCATE TABLE lakebase_instances")
        kb_conn.commit()
    ep_df = spark.read.table(VS_EP_TABLE)
    ep_rows = ep_df.collect()
    if ep_rows:
        with kb_conn.cursor() as cur:
            for r in ep_rows:
                cur.execute(
                    """INSERT INTO vector_search_endpoints
                       (endpoint_name, endpoint_id, status, endpoint_type, num_indexes, creator, created_at, last_synced)
                       VALUES (%s, %s, %s, %s, %s, %s, NULL, NOW())
                       ON CONFLICT (endpoint_name) DO UPDATE SET
                           status = EXCLUDED.status, endpoint_type = EXCLUDED.endpoint_type,
                           num_indexes = EXCLUDED.num_indexes, last_synced = NOW()""",
                    (r.endpoint_name, r.endpoint_id, r.status, r.endpoint_type,
                     r.num_indexes, r.creator))
                # Record health history
                cur.execute(
                    "INSERT INTO vector_search_health_history (endpoint_name, status, num_indexes) VALUES (%s, %s, %s)",
                    (r.endpoint_name, r.status, r.num_indexes))
                vs_ep_count += 1
            kb_conn.commit()
    print(f"  ✅ {vs_ep_count} endpoints synced")
except Exception as exc:
    print(f"  ⚠️  VS endpoints sync failed: {exc}")

# COMMAND ----------

# Sync VS indexes
print(f"▸ Syncing Vector Search indexes from Delta: {VS_IDX_TABLE} ...")
try:
    idx_df = spark.read.table(VS_IDX_TABLE)
    idx_rows = idx_df.collect()
    if idx_rows:
        with kb_conn.cursor() as cur:
            for r in idx_rows:
                cur.execute(
                    """INSERT INTO vector_search_indexes
                       (index_name, endpoint_name, index_type, primary_key, creator,
                        detailed_state, indexed_row_count, ready, status_message,
                        source_table, embedding_model, pipeline_type, last_synced)
                       VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, NOW())
                       ON CONFLICT (endpoint_name, index_name) DO UPDATE SET
                           index_type = EXCLUDED.index_type, detailed_state = EXCLUDED.detailed_state,
                           indexed_row_count = EXCLUDED.indexed_row_count, ready = EXCLUDED.ready,
                           status_message = EXCLUDED.status_message, source_table = EXCLUDED.source_table,
                           embedding_model = EXCLUDED.embedding_model, pipeline_type = EXCLUDED.pipeline_type,
                           last_synced = NOW()""",
                    (r.index_name, r.endpoint_name, r.index_type, r.primary_key,
                     r.creator, r.detailed_state, r.indexed_row_count, r.ready,
                     r.status_message, r.source_table, r.embedding_model, r.pipeline_type))
                vs_idx_count += 1
            kb_conn.commit()
    print(f"  ✅ {vs_idx_count} indexes synced")
except Exception as exc:
    print(f"  ⚠️  VS indexes sync failed: {exc}")

# COMMAND ----------

# Sync Lakebase instances
print(f"▸ Syncing Lakebase instances from Delta: {LB_INST_TABLE} ...")
try:
    lb_df = spark.read.table(LB_INST_TABLE)
    lb_rows = lb_df.collect()
    if lb_rows:
        with kb_conn.cursor() as cur:
            for r in lb_rows:
                cur.execute(
                    """INSERT INTO lakebase_instances
                       (instance_name, instance_id, state, capacity, pg_version,
                        read_write_dns, read_only_dns, creator, created_at, last_synced)
                       VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, NOW())
                       ON CONFLICT (instance_name) DO UPDATE SET
                           state = EXCLUDED.state, capacity = EXCLUDED.capacity,
                           pg_version = EXCLUDED.pg_version, last_synced = NOW()""",
                    (r.instance_name, r.instance_id, r.state, r.capacity,
                     r.pg_version, r.read_write_dns, r.read_only_dns,
                     r.creator, r.created_at))
                lb_inst_count += 1
            kb_conn.commit()
    print(f"  ✅ {lb_inst_count} instances synced")
except Exception as exc:
    print(f"  ⚠️  Lakebase instances sync failed: {exc}")

# COMMAND ----------

kb_conn.close()

# COMMAND ----------

# MAGIC %md
# MAGIC ## Phase 4: Sync KB Billing (Delta → Lakebase)

# COMMAND ----------

# (kb_billing_daily is synced further down, after the incremental helpers it uses.)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Phase 5: Sync User Analytics (Delta → Lakebase)

# COMMAND ----------

UA_DAILY_TABLE = f"{CATALOG}.{SCHEMA}.user_analytics_daily"
UA_HEATMAP_TABLE = f"{CATALOG}.{SCHEMA}.user_analytics_heatmap"

ua_conn = get_lakebase_connection()
ua_daily_count = 0
ua_heatmap_count = 0

# Ensure cache tables
with ua_conn.cursor() as cur:
    for ddl in [
        """CREATE TABLE IF NOT EXISTS user_analytics_daily (
            usage_date      DATE NOT NULL,
            requester       TEXT NOT NULL,
            endpoint_name   TEXT NOT NULL,
            request_count   BIGINT DEFAULT 0,
            total_tokens    BIGINT DEFAULT 0,
            last_synced     TIMESTAMP WITH TIME ZONE DEFAULT NOW(),
            PRIMARY KEY (usage_date, requester, endpoint_name)
        )""",
        "CREATE INDEX IF NOT EXISTS idx_uad_date ON user_analytics_daily (usage_date DESC)",
        "CREATE INDEX IF NOT EXISTS idx_uad_user ON user_analytics_daily (requester)",
        """CREATE TABLE IF NOT EXISTS user_analytics_heatmap (
            dow             INT NOT NULL,
            hour            INT NOT NULL,
            request_count   BIGINT DEFAULT 0,
            period_days     INT DEFAULT 30,
            last_synced     TIMESTAMP WITH TIME ZONE DEFAULT NOW(),
            PRIMARY KEY (dow, hour, period_days)
        )""",
    ]:
        try:
            cur.execute(ddl)
        except Exception as e:
            print(f"  DDL warning: {e}")
    ua_conn.commit()

# COMMAND ----------

# Sync daily activity from Delta
print(f"▸ Syncing user analytics daily from Delta: {UA_DAILY_TABLE} ...")
try:
    with ua_conn.cursor() as cur:
        cur.execute("TRUNCATE TABLE user_analytics_daily")
        cur.execute("TRUNCATE TABLE user_analytics_heatmap")
        ua_conn.commit()
    ua_df = spark.read.table(UA_DAILY_TABLE)
    ua_rows = ua_df.collect()
    if ua_rows:
        values = [(r.usage_date, r.requester, r.endpoint_name, r.request_count, r.total_tokens, now)
                  for r in ua_rows]
        ua_daily_count = len(values)
        with ua_conn.cursor() as cur:
            execute_values(cur,
                """INSERT INTO user_analytics_daily
                   (usage_date, requester, endpoint_name, request_count, total_tokens, last_synced)
                   VALUES %s""",
                values, page_size=500)
            ua_conn.commit()
    print(f"  ✅ {ua_daily_count} daily rows synced")
except Exception as exc:
    print(f"  ⚠️  UA daily sync failed: {exc}")

# COMMAND ----------

# Sync heatmap from Delta
print(f"▸ Syncing heatmap from Delta: {UA_HEATMAP_TABLE} ...")
try:
    hm_df = spark.read.table(UA_HEATMAP_TABLE)
    hm_rows = hm_df.collect()
    if hm_rows:
        values = [(r.dow, r.hour, r.request_count, r.period_days, now) for r in hm_rows]
        ua_heatmap_count = len(values)
        with ua_conn.cursor() as cur:
            execute_values(cur,
                """INSERT INTO user_analytics_heatmap (dow, hour, request_count, period_days, last_synced)
                   VALUES %s""",
                values, page_size=500)
            ua_conn.commit()
    print(f"  ✅ {ua_heatmap_count} heatmap rows synced")
except Exception as exc:
    print(f"  ⚠️  UA heatmap sync failed: {exc}")

# COMMAND ----------

ua_conn.close()

# COMMAND ----------

# MAGIC %md
# MAGIC ## Phase 6: Sync Gateway Usage (Delta → Lakebase)

# COMMAND ----------

GW_DAILY_TABLE = f"{CATALOG}.{SCHEMA}.gateway_usage_daily"
GW_HOURLY_TABLE = f"{CATALOG}.{SCHEMA}.gateway_usage_hourly"

gw_conn = get_lakebase_connection()
gw_daily_count = 0
gw_hourly_count = 0

_gw_ddls = [
    """CREATE TABLE IF NOT EXISTS gateway_usage_daily (
        usage_date      DATE NOT NULL,
        endpoint_name   TEXT NOT NULL,
        requester       TEXT DEFAULT '',
        request_count   BIGINT DEFAULT 0,
        input_tokens    BIGINT DEFAULT 0,
        output_tokens   BIGINT DEFAULT 0,
        error_count     BIGINT DEFAULT 0,
        rate_limited_count BIGINT DEFAULT 0,
        last_synced     TIMESTAMP WITH TIME ZONE DEFAULT NOW(),
        PRIMARY KEY (usage_date, endpoint_name, requester)
    )""",
    """CREATE TABLE IF NOT EXISTS gateway_usage_hourly (
        hour            TEXT NOT NULL,
        endpoint_name   TEXT DEFAULT '',
        request_count   BIGINT DEFAULT 0,
        input_tokens    BIGINT DEFAULT 0,
        output_tokens   BIGINT DEFAULT 0,
        error_count     BIGINT DEFAULT 0,
        rate_limited_count BIGINT DEFAULT 0,
        last_synced     TIMESTAMP WITH TIME ZONE DEFAULT NOW(),
        PRIMARY KEY (hour, endpoint_name)
    )""",
    "CREATE INDEX IF NOT EXISTS idx_gud_date ON gateway_usage_daily (usage_date DESC)",
    "CREATE INDEX IF NOT EXISTS idx_gud_ep ON gateway_usage_daily (endpoint_name)",
    # ADD COLUMN for tables that pre-existed without rate_limited_count
    "ALTER TABLE gateway_usage_daily  ADD COLUMN IF NOT EXISTS rate_limited_count BIGINT DEFAULT 0",
    "ALTER TABLE gateway_usage_hourly ADD COLUMN IF NOT EXISTS rate_limited_count BIGINT DEFAULT 0",
]
# Run each DDL in its own transaction so a single failure cannot abort the
# whole batch (psycopg2 marks the transaction aborted on any error and
# silently no-ops subsequent statements until rollback).
for ddl in _gw_ddls:
    try:
        with gw_conn.cursor() as cur:
            cur.execute(ddl)
        gw_conn.commit()
    except Exception as e:
        gw_conn.rollback()
        print(f"  DDL warning: {e}")

# COMMAND ----------

# Sync daily
print(f"▸ Syncing gateway daily usage from Delta: {GW_DAILY_TABLE} ...")
try:
    with gw_conn.cursor() as cur:
        cur.execute("TRUNCATE TABLE gateway_usage_daily")
        cur.execute("TRUNCATE TABLE gateway_usage_hourly")
        gw_conn.commit()
    gw_df = spark.read.table(GW_DAILY_TABLE)
    gw_rows = gw_df.collect()
    if gw_rows:
        values = [(r.usage_date, r.endpoint_name, r.requester or "",
                   r.request_count, r.input_tokens, r.output_tokens, r.error_count,
                   getattr(r, "rate_limited_count", 0) or 0, now)
                  for r in gw_rows]
        gw_daily_count = len(values)
        with gw_conn.cursor() as cur:
            execute_values(cur,
                """INSERT INTO gateway_usage_daily
                   (usage_date, endpoint_name, requester, request_count, input_tokens, output_tokens, error_count, rate_limited_count, last_synced)
                   VALUES %s""",
                values, page_size=500)
            gw_conn.commit()
    print(f"  ✅ {gw_daily_count} daily rows synced")
except Exception as exc:
    print(f"  ⚠️  Gateway daily sync failed: {exc}")

# COMMAND ----------

# Sync hourly
print(f"▸ Syncing gateway hourly usage from Delta: {GW_HOURLY_TABLE} ...")
try:
    gh_df = spark.read.table(GW_HOURLY_TABLE)
    gh_rows = gh_df.collect()
    if gh_rows:
        values = [(r.hour, r.endpoint_name or "", r.request_count,
                   r.input_tokens, r.output_tokens, r.error_count,
                   getattr(r, "rate_limited_count", 0) or 0, now)
                  for r in gh_rows]
        gw_hourly_count = len(values)
        with gw_conn.cursor() as cur:
            execute_values(cur,
                """INSERT INTO gateway_usage_hourly
                   (hour, endpoint_name, request_count, input_tokens, output_tokens, error_count, rate_limited_count, last_synced)
                   VALUES %s""",
                values, page_size=500)
            gw_conn.commit()
    print(f"  ✅ {gw_hourly_count} hourly rows synced")
except Exception as exc:
    print(f"  ⚠️  Gateway hourly sync failed: {exc}")

# COMMAND ----------

gw_conn.close()

# COMMAND ----------

# MAGIC %md
# MAGIC ## Sync Unity Gateway (v2) usage summary (Delta → Lakebase)
# MAGIC Mirrors `uag_usage_summary` from `11_discover_ai_gateway_usage`.

# COMMAND ----------

UAG_TABLE = f"{CATALOG}.{SCHEMA}.uag_usage_summary"
uag_conn = get_lakebase_connection()
uag_count = 0

with uag_conn.cursor() as cur:
    cur.execute(
        """CREATE TABLE IF NOT EXISTS uag_usage_summary (
            endpoint_name         TEXT NOT NULL,
            request_count         BIGINT DEFAULT 0,
            input_tokens          BIGINT DEFAULT 0,
            output_tokens         BIGINT DEFAULT 0,
            cache_read_tokens     BIGINT DEFAULT 0,
            cache_creation_tokens BIGINT DEFAULT 0,
            p50_latency_ms        BIGINT DEFAULT 0,
            p90_latency_ms        BIGINT DEFAULT 0,
            p95_latency_ms        BIGINT DEFAULT 0,
            p99_latency_ms        BIGINT DEFAULT 0,
            p95_ttfb_ms           BIGINT DEFAULT 0,
            error_count           BIGINT DEFAULT 0,
            unique_users          BIGINT DEFAULT 0,
            max_event_time        TEXT,
            last_synced           TIMESTAMP WITH TIME ZONE DEFAULT NOW(),
            PRIMARY KEY (endpoint_name)
        )""")
    # ADD COLUMN for tables that pre-existed without the p90/p99 percentiles.
    cur.execute("ALTER TABLE uag_usage_summary ADD COLUMN IF NOT EXISTS p90_latency_ms BIGINT DEFAULT 0")
    cur.execute("ALTER TABLE uag_usage_summary ADD COLUMN IF NOT EXISTS p99_latency_ms BIGINT DEFAULT 0")
    uag_conn.commit()

print(f"▸ Syncing {UAG_TABLE} → uag_usage_summary ...")
try:
    with uag_conn.cursor() as cur:
        cur.execute("TRUNCATE TABLE uag_usage_summary")
        uag_conn.commit()
    uag_rows = spark.read.table(UAG_TABLE).collect()
    if uag_rows:
        values = [(r.endpoint_name, int(r.request_count or 0), int(r.input_tokens or 0),
                   int(r.output_tokens or 0), int(r.cache_read_tokens or 0), int(r.cache_creation_tokens or 0),
                   int(r.p50_latency_ms or 0), int(r.p90_latency_ms or 0), int(r.p95_latency_ms or 0),
                   int(r.p99_latency_ms or 0), int(r.p95_ttfb_ms or 0),
                   int(r.error_count or 0), int(r.unique_users or 0), r.max_event_time, now)
                  for r in uag_rows]
        uag_count = len(values)
        with uag_conn.cursor() as cur:
            execute_values(cur,
                """INSERT INTO uag_usage_summary
                   (endpoint_name, request_count, input_tokens, output_tokens, cache_read_tokens,
                    cache_creation_tokens, p50_latency_ms, p90_latency_ms, p95_latency_ms, p99_latency_ms,
                    p95_ttfb_ms, error_count, unique_users, max_event_time, last_synced)
                   VALUES %s
                   ON CONFLICT (endpoint_name) DO UPDATE SET
                       request_count = EXCLUDED.request_count,
                       input_tokens = EXCLUDED.input_tokens,
                       output_tokens = EXCLUDED.output_tokens,
                       cache_read_tokens = EXCLUDED.cache_read_tokens,
                       cache_creation_tokens = EXCLUDED.cache_creation_tokens,
                       p50_latency_ms = EXCLUDED.p50_latency_ms,
                       p90_latency_ms = EXCLUDED.p90_latency_ms,
                       p95_latency_ms = EXCLUDED.p95_latency_ms,
                       p99_latency_ms = EXCLUDED.p99_latency_ms,
                       p95_ttfb_ms = EXCLUDED.p95_ttfb_ms,
                       error_count = EXCLUDED.error_count,
                       unique_users = EXCLUDED.unique_users,
                       max_event_time = EXCLUDED.max_event_time,
                       last_synced = NOW()""",
                values, page_size=500)
            uag_conn.commit()
    print(f"  ✅ {uag_count} UAG usage rows synced")
except Exception as exc:
    print(f"  ⚠️  uag_usage_summary sync failed: {exc}")

# Sync uag_usage_breakdown (agent-vs-human / by model / by api_type)
UAG_BREAKDOWN_TABLE = f"{CATALOG}.{SCHEMA}.uag_usage_breakdown"
uag_bd_count = 0
with uag_conn.cursor() as cur:
    cur.execute(
        """CREATE TABLE IF NOT EXISTS uag_usage_breakdown (
            dimension     TEXT NOT NULL,
            key           TEXT NOT NULL,
            request_count BIGINT DEFAULT 0,
            input_tokens  BIGINT DEFAULT 0,
            output_tokens BIGINT DEFAULT 0,
            cached_tokens BIGINT DEFAULT 0,
            last_synced   TIMESTAMP WITH TIME ZONE DEFAULT NOW(),
            PRIMARY KEY (dimension, key)
        )""")
    uag_conn.commit()
print(f"▸ Syncing {UAG_BREAKDOWN_TABLE} → uag_usage_breakdown ...")
try:
    with uag_conn.cursor() as cur:
        cur.execute("TRUNCATE TABLE uag_usage_breakdown")
        uag_conn.commit()
    bd_rows = spark.read.table(UAG_BREAKDOWN_TABLE).collect()
    if bd_rows:
        values = [(r.dimension, r.key, int(r.request_count or 0), int(r.input_tokens or 0),
                   int(r.output_tokens or 0), int(r.cached_tokens or 0), now)
                  for r in bd_rows]
        uag_bd_count = len(values)
        with uag_conn.cursor() as cur:
            execute_values(cur,
                """INSERT INTO uag_usage_breakdown
                   (dimension, key, request_count, input_tokens, output_tokens, cached_tokens, last_synced)
                   VALUES %s
                   ON CONFLICT (dimension, key) DO UPDATE SET
                       request_count = EXCLUDED.request_count,
                       input_tokens = EXCLUDED.input_tokens,
                       output_tokens = EXCLUDED.output_tokens,
                       cached_tokens = EXCLUDED.cached_tokens,
                       last_synced = NOW()""",
                values, page_size=500)
            uag_conn.commit()
    print(f"  ✅ {uag_bd_count} UAG breakdown rows synced")
except Exception as exc:
    print(f"  ⚠️  uag_usage_breakdown sync failed: {exc}")

# Sync uag_mcp_tool_daily (per-tool MCP activity). tool_name is nullable
# (server-level calls), so no composite PK — full-refresh via TRUNCATE + INSERT.
UAG_MCP_TOOL_TABLE = f"{CATALOG}.{SCHEMA}.uag_mcp_tool_daily"
uag_mcp_count = 0
with uag_conn.cursor() as cur:
    cur.execute(
        """CREATE TABLE IF NOT EXISTS uag_mcp_tool_daily (
            service_name   TEXT NOT NULL,
            tool_name      TEXT,
            server_type    TEXT,
            request_count  BIGINT DEFAULT 0,
            error_count    BIGINT DEFAULT 0,
            unique_users   BIGINT DEFAULT 0,
            max_event_time TEXT,
            last_synced    TIMESTAMP WITH TIME ZONE DEFAULT NOW()
        )""")
    cur.execute("CREATE INDEX IF NOT EXISTS idx_umt_service ON uag_mcp_tool_daily (service_name)")
    uag_conn.commit()
print(f"▸ Syncing {UAG_MCP_TOOL_TABLE} → uag_mcp_tool_daily ...")
try:
    # Read Delta BEFORE truncating: a transient read failure after an early
    # TRUNCATE would otherwise leave the Lakebase cache empty (silent, since
    # this table is EXPECTED-not-REQUIRED in the smoke check).
    mcp_rows = spark.read.table(UAG_MCP_TOOL_TABLE).collect()
    with uag_conn.cursor() as cur:
        cur.execute("TRUNCATE TABLE uag_mcp_tool_daily")
        uag_conn.commit()
    if mcp_rows:
        values = [(r.service_name, r.tool_name, r.server_type, int(r.request_count or 0),
                   int(r.error_count or 0), int(r.unique_users or 0), r.max_event_time, now)
                  for r in mcp_rows]
        uag_mcp_count = len(values)
        with uag_conn.cursor() as cur:
            execute_values(cur,
                """INSERT INTO uag_mcp_tool_daily
                   (service_name, tool_name, server_type, request_count, error_count,
                    unique_users, max_event_time, last_synced)
                   VALUES %s""",
                values, page_size=500)
            uag_conn.commit()
    print(f"  ✅ {uag_mcp_count} UAG MCP tool rows synced")
except Exception as exc:
    uag_conn.rollback()  # clear aborted txn so the next block's DDL doesn't crash
    print(f"  ⚠️  uag_mcp_tool_daily sync failed: {exc}")

# Sync uag_guardrail_daily (guardrail coverage per guarded endpoint).
UAG_GUARDRAIL_TABLE = f"{CATALOG}.{SCHEMA}.uag_guardrail_daily"
uag_gr_count = 0
with uag_conn.cursor() as cur:
    cur.execute(
        """CREATE TABLE IF NOT EXISTS uag_guardrail_daily (
            endpoint_name    TEXT NOT NULL,
            checked_requests BIGINT DEFAULT 0,
            unique_users     BIGINT DEFAULT 0,
            judge_models     TEXT,
            max_event_time   TEXT,
            last_synced      TIMESTAMP WITH TIME ZONE DEFAULT NOW()
        )""")
    cur.execute("CREATE INDEX IF NOT EXISTS idx_ugr_ep ON uag_guardrail_daily (endpoint_name)")
    uag_conn.commit()
print(f"▸ Syncing {UAG_GUARDRAIL_TABLE} → uag_guardrail_daily ...")
try:
    gr_rows = spark.read.table(UAG_GUARDRAIL_TABLE).collect()
    with uag_conn.cursor() as cur:
        cur.execute("TRUNCATE TABLE uag_guardrail_daily")
        uag_conn.commit()
    if gr_rows:
        values = [(r.endpoint_name, int(r.checked_requests or 0), int(r.unique_users or 0),
                   r.judge_models, r.max_event_time, now) for r in gr_rows]
        uag_gr_count = len(values)
        with uag_conn.cursor() as cur:
            execute_values(cur,
                """INSERT INTO uag_guardrail_daily
                   (endpoint_name, checked_requests, unique_users, judge_models, max_event_time, last_synced)
                   VALUES %s""",
                values, page_size=500)
            uag_conn.commit()
    print(f"  ✅ {uag_gr_count} UAG guardrail rows synced")
except Exception as exc:
    uag_conn.rollback()  # clear aborted txn so the next block's DDL doesn't crash
    print(f"  ⚠️  uag_guardrail_daily sync failed: {exc}")

# Sync uag_usage_timeseries_daily (daily requests/tokens for v2 trend charts).
UAG_TIMESERIES_TABLE = f"{CATALOG}.{SCHEMA}.uag_usage_timeseries_daily"
uag_ts_count = 0
with uag_conn.cursor() as cur:
    cur.execute(
        """CREATE TABLE IF NOT EXISTS uag_usage_timeseries_daily (
            usage_date     TEXT NOT NULL,
            request_count  BIGINT DEFAULT 0,
            input_tokens   BIGINT DEFAULT 0,
            output_tokens  BIGINT DEFAULT 0,
            last_synced    TIMESTAMP WITH TIME ZONE DEFAULT NOW(),
            PRIMARY KEY (usage_date)
        )""")
    uag_conn.commit()
print(f"▸ Syncing {UAG_TIMESERIES_TABLE} → uag_usage_timeseries_daily ...")
try:
    ts_rows = spark.read.table(UAG_TIMESERIES_TABLE).collect()
    with uag_conn.cursor() as cur:
        cur.execute("TRUNCATE TABLE uag_usage_timeseries_daily")
        uag_conn.commit()
    if ts_rows:
        values = [(str(r.usage_date), int(r.request_count or 0), int(r.input_tokens or 0),
                   int(r.output_tokens or 0), now) for r in ts_rows]
        uag_ts_count = len(values)
        with uag_conn.cursor() as cur:
            execute_values(cur,
                """INSERT INTO uag_usage_timeseries_daily
                   (usage_date, request_count, input_tokens, output_tokens, last_synced)
                   VALUES %s""",
                values, page_size=500)
            uag_conn.commit()
    print(f"  ✅ {uag_ts_count} UAG time-series rows synced")
except Exception as exc:
    uag_conn.rollback()  # clear aborted txn so the next block's DDL doesn't crash
    print(f"  ⚠️  uag_usage_timeseries_daily sync failed: {exc}")

# Sync uag_coding_agent_usage (coding-agent activity classified by user_agent).
UAG_CODING_AGENT_TABLE = f"{CATALOG}.{SCHEMA}.uag_coding_agent_usage"
uag_ca_count = 0
with uag_conn.cursor() as cur:
    cur.execute(
        """CREATE TABLE IF NOT EXISTS uag_coding_agent_usage (
            coding_agent   TEXT NOT NULL,
            request_count  BIGINT DEFAULT 0,
            unique_users   BIGINT DEFAULT 0,
            active_days    BIGINT DEFAULT 0,
            total_tokens   BIGINT DEFAULT 0,
            max_event_time TEXT,
            last_synced    TIMESTAMP WITH TIME ZONE DEFAULT NOW(),
            PRIMARY KEY (coding_agent))""")
    uag_conn.commit()
print(f"▸ Syncing {UAG_CODING_AGENT_TABLE} → uag_coding_agent_usage ...")
try:
    ca_rows = spark.read.table(UAG_CODING_AGENT_TABLE).collect()
    values = [(r.coding_agent, int(r.request_count or 0), int(r.unique_users or 0),
               int(r.active_days or 0), int(r.total_tokens or 0), r.max_event_time, now) for r in ca_rows]
    with uag_conn.cursor() as cur:
        cur.execute("TRUNCATE TABLE uag_coding_agent_usage")
        if values:
            execute_values(cur,
                """INSERT INTO uag_coding_agent_usage
                   (coding_agent, request_count, unique_users, active_days, total_tokens, max_event_time, last_synced)
                   VALUES %s""",
                values, page_size=500)
    uag_conn.commit()
    uag_ca_count = len(values)
    print(f"  ✅ {uag_ca_count} coding-agent rows synced")
except Exception as exc:
    uag_conn.rollback()
    print(f"  ⚠️  uag_coding_agent_usage sync failed: {exc}")

# Sync uag_throttling_daily (429/5xx per endpoint — reliability signal).
UAG_THROTTLING_TABLE = f"{CATALOG}.{SCHEMA}.uag_throttling_daily"
uag_th_count = 0
with uag_conn.cursor() as cur:
    cur.execute(
        """CREATE TABLE IF NOT EXISTS uag_throttling_daily (
            endpoint_name      TEXT NOT NULL,
            total_requests     BIGINT DEFAULT 0,
            throttled_count    BIGINT DEFAULT 0,
            server_error_count BIGINT DEFAULT 0,
            max_event_time     TEXT,
            last_synced        TIMESTAMP WITH TIME ZONE DEFAULT NOW(),
            PRIMARY KEY (endpoint_name))""")
    cur.execute("CREATE INDEX IF NOT EXISTS idx_uth_ep ON uag_throttling_daily (endpoint_name)")
    uag_conn.commit()
print(f"▸ Syncing {UAG_THROTTLING_TABLE} → uag_throttling_daily ...")
try:
    th_rows = spark.read.table(UAG_THROTTLING_TABLE).collect()
    values = [(r.endpoint_name, int(r.total_requests or 0), int(r.throttled_count or 0),
               int(r.server_error_count or 0), r.max_event_time, now) for r in th_rows]
    with uag_conn.cursor() as cur:
        cur.execute("TRUNCATE TABLE uag_throttling_daily")
        if values:
            execute_values(cur,
                """INSERT INTO uag_throttling_daily
                   (endpoint_name, total_requests, throttled_count, server_error_count, max_event_time, last_synced)
                   VALUES %s""",
                values, page_size=500)
    uag_conn.commit()
    uag_th_count = len(values)
    print(f"  ✅ {uag_th_count} throttling rows synced")
except Exception as exc:
    uag_conn.rollback()
    print(f"  ⚠️  uag_throttling_daily sync failed: {exc}")

# Sync uag_fallback_routing_daily (smart-routing fallback per endpoint).
UAG_FALLBACK_TABLE = f"{CATALOG}.{SCHEMA}.uag_fallback_routing_daily"
uag_fb_count = 0
with uag_conn.cursor() as cur:
    cur.execute(
        """CREATE TABLE IF NOT EXISTS uag_fallback_routing_daily (
            endpoint_name         TEXT NOT NULL,
            total_requests        BIGINT DEFAULT 0,
            fallback_requests     BIGINT DEFAULT 0,
            fallback_recovered    BIGINT DEFAULT 0,
            fallback_destinations TEXT,
            max_event_time        TEXT,
            last_synced           TIMESTAMP WITH TIME ZONE DEFAULT NOW(),
            PRIMARY KEY (endpoint_name))""")
    cur.execute("CREATE INDEX IF NOT EXISTS idx_ufb_ep ON uag_fallback_routing_daily (endpoint_name)")
    uag_conn.commit()
print(f"▸ Syncing {UAG_FALLBACK_TABLE} → uag_fallback_routing_daily ...")
try:
    fb_rows = spark.read.table(UAG_FALLBACK_TABLE).collect()
    values = [(r.endpoint_name, int(r.total_requests or 0), int(r.fallback_requests or 0),
               int(r.fallback_recovered or 0), r.fallback_destinations, r.max_event_time, now) for r in fb_rows]
    with uag_conn.cursor() as cur:
        cur.execute("TRUNCATE TABLE uag_fallback_routing_daily")
        if values:
            execute_values(cur,
                """INSERT INTO uag_fallback_routing_daily
                   (endpoint_name, total_requests, fallback_requests, fallback_recovered,
                    fallback_destinations, max_event_time, last_synced)
                   VALUES %s""",
                values, page_size=500)
    uag_conn.commit()
    uag_fb_count = len(values)
    print(f"  ✅ {uag_fb_count} fallback-routing rows synced")
except Exception as exc:
    uag_conn.rollback()
    print(f"  ⚠️  uag_fallback_routing_daily sync failed: {exc}")

# Sync uag_budget_status (account Budgets API config inventory — F5, read-only).
UAG_BUDGET_TABLE = f"{CATALOG}.{SCHEMA}.uag_budget_status"
uag_budget_count = 0
with uag_conn.cursor() as cur:
    cur.execute(
        """CREATE TABLE IF NOT EXISTS uag_budget_status (
            budget_id         TEXT NOT NULL,
            account_id        TEXT,
            display_name      TEXT,
            enforce           BOOLEAN DEFAULT FALSE,
            alerting          BOOLEAN DEFAULT FALSE,
            min_threshold_usd NUMERIC(18,2),
            max_threshold_usd NUMERIC(18,2),
            time_period       TEXT,
            filter_summary    TEXT,
            is_ai             BOOLEAN DEFAULT FALSE,
            spent_usd         NUMERIC(18,2),
            pct_used          DOUBLE PRECISION,
            discovered_at     TIMESTAMP WITH TIME ZONE,
            last_synced       TIMESTAMP WITH TIME ZONE DEFAULT NOW(),
            PRIMARY KEY (budget_id))""")
    cur.execute("CREATE INDEX IF NOT EXISTS idx_ubs_ai ON uag_budget_status (is_ai)")
    # additive columns for pre-existing tables (workflow-owned, so ALTER is safe here)
    cur.execute("ALTER TABLE uag_budget_status ADD COLUMN IF NOT EXISTS spent_usd NUMERIC(18,2)")
    cur.execute("ALTER TABLE uag_budget_status ADD COLUMN IF NOT EXISTS pct_used DOUBLE PRECISION")
    uag_conn.commit()
print(f"▸ Syncing {UAG_BUDGET_TABLE} → uag_budget_status ...")
try:
    bg_rows = spark.read.table(UAG_BUDGET_TABLE).collect()
    values = [(r.budget_id, r.account_id, r.display_name, bool(r.enforce), bool(r.alerting),
               r.min_threshold_usd, r.max_threshold_usd, r.time_period, r.filter_summary,
               bool(r.is_ai), r.spent_usd, r.pct_used, r.discovered_at, now) for r in bg_rows]
    with uag_conn.cursor() as cur:
        cur.execute("TRUNCATE TABLE uag_budget_status")
        if values:
            execute_values(cur,
                """INSERT INTO uag_budget_status
                   (budget_id, account_id, display_name, enforce, alerting,
                    min_threshold_usd, max_threshold_usd, time_period, filter_summary,
                    is_ai, spent_usd, pct_used, discovered_at, last_synced)
                   VALUES %s""",
                values, page_size=500)
    uag_conn.commit()
    uag_budget_count = len(values)
    print(f"  ✅ {uag_budget_count} budget rows synced")
except Exception as exc:
    uag_conn.rollback()
    print(f"  ⚠️  uag_budget_status sync failed: {exc}")

# Sync serving_endpoints_inventory (account-wide served-entity inventory, read-only).
EP_INV_TABLE = f"{CATALOG}.{SCHEMA}.serving_endpoints_inventory"
ep_inv_count = 0
with uag_conn.cursor() as cur:
    cur.execute(
        """CREATE TABLE IF NOT EXISTS serving_endpoints_inventory (
            served_entity_id        TEXT NOT NULL,
            endpoint_id             TEXT,
            endpoint_name           TEXT,
            workspace_id            TEXT,
            served_entity_name      TEXT,
            entity_type             TEXT,
            entity_name             TEXT,
            entity_version          TEXT,
            provider                TEXT,
            task                    TEXT,
            created_by              TEXT,
            endpoint_config_version INTEGER,
            change_time             TIMESTAMP WITH TIME ZONE,
            discovered_at           TIMESTAMP WITH TIME ZONE,
            last_synced             TIMESTAMP WITH TIME ZONE DEFAULT NOW(),
            PRIMARY KEY (served_entity_id))""")
    cur.execute("CREATE INDEX IF NOT EXISTS idx_sei_ws ON serving_endpoints_inventory (workspace_id)")
    cur.execute("CREATE INDEX IF NOT EXISTS idx_sei_type ON serving_endpoints_inventory (entity_type)")
    uag_conn.commit()
print(f"▸ Syncing {EP_INV_TABLE} → serving_endpoints_inventory ...")
try:
    ei_rows = spark.read.table(EP_INV_TABLE).collect()
    values = [(r.served_entity_id, r.endpoint_id, r.endpoint_name, r.workspace_id,
               r.served_entity_name, r.entity_type, r.entity_name, r.entity_version,
               r.provider, r.task, r.created_by, r.endpoint_config_version,
               r.change_time, r.discovered_at, now) for r in ei_rows]
    with uag_conn.cursor() as cur:
        cur.execute("TRUNCATE TABLE serving_endpoints_inventory")
        if values:
            execute_values(cur,
                """INSERT INTO serving_endpoints_inventory
                   (served_entity_id, endpoint_id, endpoint_name, workspace_id,
                    served_entity_name, entity_type, entity_name, entity_version,
                    provider, task, created_by, endpoint_config_version,
                    change_time, discovered_at, last_synced)
                   VALUES %s""",
                values, page_size=1000)
    uag_conn.commit()
    ep_inv_count = len(values)
    print(f"  ✅ {ep_inv_count} endpoint-inventory rows synced")
except Exception as exc:
    uag_conn.rollback()
    print(f"  ⚠️  serving_endpoints_inventory sync failed: {exc}")

# Sync model_services_inventory (v3 UC model services — account-wide, read-only).
MS_INV_TABLE = f"{CATALOG}.{SCHEMA}.model_services_inventory"
ms_inv_count = 0
with uag_conn.cursor() as cur:
    cur.execute(
        """CREATE TABLE IF NOT EXISTS model_services_inventory (
            full_name           TEXT NOT NULL,
            owner               TEXT,
            supported_api_types TEXT,
            create_time         TEXT,
            discovered_at       TIMESTAMP WITH TIME ZONE,
            last_synced         TIMESTAMP WITH TIME ZONE DEFAULT NOW(),
            PRIMARY KEY (full_name))""")
    uag_conn.commit()
print(f"▸ Syncing {MS_INV_TABLE} → model_services_inventory ...")
try:
    ms_rows = spark.read.table(MS_INV_TABLE).collect()
    values = [(r.full_name, r.owner, r.supported_api_types, r.create_time, r.discovered_at, now) for r in ms_rows]
    with uag_conn.cursor() as cur:
        cur.execute("TRUNCATE TABLE model_services_inventory")
        if values:
            execute_values(cur,
                """INSERT INTO model_services_inventory
                   (full_name, owner, supported_api_types, create_time, discovered_at, last_synced)
                   VALUES %s""",
                values, page_size=500)
    uag_conn.commit()
    ms_inv_count = len(values)
    print(f"  ✅ {ms_inv_count} model-service rows synced")
except Exception as exc:
    uag_conn.rollback()
    print(f"  ⚠️  model_services_inventory sync failed: {exc}")


def _mirror(delta_table: str, pg_table: str, ddl: str, cols: list, page_size: int = 500) -> int:
    """Delta → Lakebase mirror for a small, workflow-owned table: read Delta FIRST,
    then TRUNCATE + INSERT in one transaction (a failed read never empties the
    Lakebase copy). Missing Delta table / any error → rollback, keep previous."""
    print(f"▸ Syncing {delta_table} → {pg_table} ...")
    try:
        with uag_conn.cursor() as cur:
            cur.execute(ddl)
        uag_conn.commit()
        src = spark.read.table(delta_table).collect()
        # getattr default: a Delta table still on an older schema (a newly added column
        # not written yet) syncs with NULLs instead of failing and freezing the copy.
        values = [tuple(getattr(r, c, None) for c in cols) + (now,) for r in src]
        with uag_conn.cursor() as cur:
            cur.execute(f"TRUNCATE TABLE {pg_table}")
            if values:
                execute_values(cur,
                    f"INSERT INTO {pg_table} ({', '.join(cols)}, last_synced) VALUES %s",
                    values, page_size=page_size)
        uag_conn.commit()
        print(f"  ✅ {len(values)} rows synced")
        return len(values)
    except Exception as exc:
        uag_conn.rollback()
        print(f"  ⚠️  {pg_table} sync failed: {exc}")
        return 0


def _billing_refresh_window():
    """('incremental', cutoff) when 09_discover_billing ran incrementally in this job run;
    otherwise ('full', None) — including when this task runs on its own."""
    try:
        mode = dbutils.jobs.taskValues.get(taskKey="discover_billing", key="billing_mode",
                                           default="full", debugValue="full")
        cutoff = dbutils.jobs.taskValues.get(taskKey="discover_billing", key="billing_cutoff",
                                             default="", debugValue="")
    except Exception:
        return "full", None
    return ("incremental", cutoff) if mode == "incremental" and cutoff else ("full", None)


BILLING_SYNC_MODE, BILLING_SYNC_CUTOFF = _billing_refresh_window()
print(f"Billing sync: {BILLING_SYNC_MODE}" + (f" from {BILLING_SYNC_CUTOFF}" if BILLING_SYNC_CUTOFF else ""))


def _first_col(row):
    if row is None:
        return None
    return row[0] if isinstance(row, (tuple, list)) else next(iter(row.values()), None)


def _table_sync_mode(conn, pg_table: str) -> str:
    """Incremental only when 09 ran incrementally AND this Lakebase table exists AND its
    last full sync (stamped in billing_cache_meta) is at least as new as 09's last full
    refresh. Otherwise a 3-day patch would sit on stale or missing data → full sync."""
    if BILLING_SYNC_MODE != "incremental":
        return "full"
    try:
        with conn.cursor() as cur:
            cur.execute("SELECT to_regclass(%s)", (pg_table,))
            if _first_col(cur.fetchone()) is None:
                conn.commit()
                return "full"
            cur.execute("SELECT last_refreshed FROM billing_cache_meta WHERE cache_key = %s",
                        (f"full_sync:{pg_table}",))
            stamped = _first_col(cur.fetchone())
        conn.commit()
    except Exception:
        conn.rollback()
        return "full"
    if stamped is None:
        return "full"
    try:
        last_full = spark.sql(
            f"SELECT MAX(last_full_refresh) FROM {CATALOG}.{SCHEMA}.billing_refresh_state").collect()[0][0]
    except Exception:
        return "full"
    if last_full is not None:
        if last_full.tzinfo is None:
            last_full = last_full.replace(tzinfo=timezone.utc)
        if stamped.tzinfo is None:
            stamped = stamped.replace(tzinfo=timezone.utc)
        if stamped < last_full:
            return "full"
    return "incremental"


def _stamp_full_sync(conn, pg_table: str, rows: int) -> None:
    """Record a successful full sync of pg_table (read by _table_sync_mode)."""
    if not rows:
        return
    try:
        with conn.cursor() as cur:
            cur.execute("""INSERT INTO billing_cache_meta (cache_key, last_refreshed, rows_loaded)
                           VALUES (%s, NOW(), %s)
                           ON CONFLICT (cache_key) DO UPDATE
                           SET last_refreshed = NOW(), rows_loaded = EXCLUDED.rows_loaded""",
                        (f"full_sync:{pg_table}", rows))
        conn.commit()
    except Exception as exc:
        conn.rollback()
        print(f"  ⚠️  full-sync stamp for {pg_table} not written: {exc}")


def _sync_window(conn, delta_table: str, pg_table: str, cols: list, cutoff: str, row_to_tuple=None,
                 page_size: int = 5000) -> int:
    """Incremental Delta → Lakebase: replace only rows with usage_date >= cutoff, in one
    transaction (DELETE + INSERT; readers see the previous rows until it commits)."""
    print(f"▸ Syncing {delta_table} → {pg_table} (days from {cutoff}) ...")
    try:
        conn.rollback()
        src = spark.read.table(delta_table).where(f"usage_date >= '{cutoff}'").collect()
        to_t = row_to_tuple or (lambda r: tuple(getattr(r, c, None) for c in cols) + (now,))
        values = [to_t(r) for r in src]
        with conn.cursor() as cur:
            cur.execute(f"DELETE FROM {pg_table} WHERE usage_date >= %s::date", (cutoff,))
            if values:
                execute_values(cur, f"INSERT INTO {pg_table} ({', '.join(cols)}, last_synced) VALUES %s",
                               values, page_size=page_size)
        conn.commit()
        print(f"  ✅ {len(values)} rows synced")
        return len(values)
    except Exception as exc:
        conn.rollback()
        print(f"  ⚠️  {pg_table} incremental sync failed (previous rows kept): {exc}")
        return 0


def _mirror_swap(delta_table: str, pg_table: str, columns_ddl: str, cols: list,
                 indexes: tuple = (), batch: int = 5000) -> int:
    """Delta → Lakebase for a LARGE table (≈1M+ rows). Streams Delta rows in batches
    (toLocalIterator, not collect) into `<pg_table>_staging`, then swaps it in with a
    rename in one short transaction: readers keep the previous copy while it loads, a
    failed load leaves the previous copy in place, and nothing sits truncated."""
    staging, old = f"{pg_table}_staging", f"{pg_table}_old"
    print(f"▸ Syncing {delta_table} → {pg_table} (staging swap) ...")
    try:
        with uag_conn.cursor() as cur:
            cur.execute(f"DROP TABLE IF EXISTS {staging}")
            cur.execute(f"CREATE TABLE {staging} ({columns_ddl})")
        uag_conn.commit()
        n, buf = 0, []
        insert = f"INSERT INTO {staging} ({', '.join(cols)}, last_synced) VALUES %s"
        for r in spark.read.table(delta_table).toLocalIterator():
            buf.append(tuple(getattr(r, c, None) for c in cols) + (now,))
            if len(buf) >= batch:
                with uag_conn.cursor() as cur:
                    execute_values(cur, insert, buf, page_size=batch)
                uag_conn.commit()
                n += len(buf)
                buf = []
        if buf:
            with uag_conn.cursor() as cur:
                execute_values(cur, insert, buf, page_size=batch)
            uag_conn.commit()
            n += len(buf)
        with uag_conn.cursor() as cur:
            for name, expr in indexes:
                cur.execute(f"CREATE INDEX IF NOT EXISTS {name}_staging ON {staging} {expr}")
            cur.execute(f"DROP TABLE IF EXISTS {old}")
            cur.execute(f"ALTER TABLE IF EXISTS {pg_table} RENAME TO {old}")
            cur.execute(f"ALTER TABLE {staging} RENAME TO {pg_table}")
            for name, _ in indexes:
                cur.execute(f"DROP INDEX IF EXISTS {name}")
                cur.execute(f"ALTER INDEX {name}_staging RENAME TO {name}")
            cur.execute(f"DROP TABLE IF EXISTS {old}")
        uag_conn.commit()
        print(f"  ✅ {n} rows synced")
        return n
    except Exception as exc:
        uag_conn.rollback()
        print(f"  ⚠️  {pg_table} sync failed (previous copy kept): {exc}")
        try:
            with uag_conn.cursor() as cur:
                cur.execute(f"DROP TABLE IF EXISTS {staging}")
            uag_conn.commit()
        except Exception:
            uag_conn.rollback()
        return 0


# kb_billing_daily (Vector Search + Lakebase billing, written by 03_discover_knowledge_bases).
# Incremental like the billing tables: when 03 replaced only the last few days, delete and
# re-insert those days in one transaction; on a full refresh, stream the whole table in
# one transaction (DELETE + INSERT — readers keep the previous rows until it commits,
# unlike the old TRUNCATE-then-load that left the page empty for minutes).
KB_BILLING_DELTA = f"{CATALOG}.{SCHEMA}.kb_billing_daily"
vs_billing_count = 0
lb_billing_count = 0
kb_billing_conn = get_lakebase_connection()
with kb_billing_conn.cursor() as cur:
    for ddl in [
        """CREATE TABLE IF NOT EXISTS kb_billing_daily (
            usage_date          DATE NOT NULL,
            product             TEXT NOT NULL,
            workspace_id        TEXT NOT NULL,
            endpoint_name       TEXT DEFAULT '',
            workload_type       TEXT DEFAULT 'other',
            total_dbus          NUMERIC(18,4) DEFAULT 0,
            total_cost_usd      NUMERIC(18,4) DEFAULT 0,
            last_synced         TIMESTAMP WITH TIME ZONE DEFAULT NOW(),
            PRIMARY KEY (usage_date, product, workspace_id, endpoint_name, workload_type)
        )""",
        "CREATE INDEX IF NOT EXISTS idx_kbd_product ON kb_billing_daily (product)",
        "CREATE INDEX IF NOT EXISTS idx_kbd_ws ON kb_billing_daily (workspace_id)",
        "CREATE INDEX IF NOT EXISTS idx_kbd_date ON kb_billing_daily (usage_date DESC)",
        # full-sync stamps live here (also created with the billing tables below)
        """CREATE TABLE IF NOT EXISTS billing_cache_meta (
            cache_key      TEXT PRIMARY KEY,
            last_refreshed TIMESTAMP WITH TIME ZONE,
            rows_loaded    INTEGER NOT NULL DEFAULT 0
        )""",
    ]:
        try:
            cur.execute(ddl)
            kb_billing_conn.commit()
        except Exception as e:
            kb_billing_conn.rollback()
            print(f"  DDL warning: {e}")


def _kb_sync_mode(conn):
    """('incremental', cutoff) only when 03 replaced a window this run AND this Lakebase
    table's last full sync is at least as new as 03's last full refresh; ('skip', None)
    when 03 wrote nothing (its query failed); otherwise ('full', None)."""
    try:
        mode = dbutils.jobs.taskValues.get(taskKey="discover_knowledge_bases", key="kb_billing_mode",
                                           default="full", debugValue="full")
        cutoff = dbutils.jobs.taskValues.get(taskKey="discover_knowledge_bases", key="kb_billing_cutoff",
                                             default="", debugValue="")
    except Exception:
        return "full", None
    if mode == "none":
        return "skip", None
    if mode != "incremental" or not cutoff:
        return "full", None
    try:
        with conn.cursor() as cur:
            cur.execute("SELECT to_regclass('kb_billing_daily')")
            exists = _first_col(cur.fetchone()) is not None
            cur.execute("SELECT last_refreshed FROM billing_cache_meta WHERE cache_key = %s",
                        ("full_sync:kb_billing_daily",))
            stamped = _first_col(cur.fetchone())
        conn.commit()
    except Exception:
        conn.rollback()
        return "full", None
    if not exists or stamped is None:
        return "full", None
    try:
        last_full = spark.sql(f"SELECT MAX(last_full_refresh) FROM {CATALOG}.{SCHEMA}.kb_refresh_state").collect()[0][0]
    except Exception:
        return "full", None
    if last_full is not None:
        last_full = last_full if last_full.tzinfo else last_full.replace(tzinfo=timezone.utc)
        stamped = stamped if stamped.tzinfo else stamped.replace(tzinfo=timezone.utc)
        if stamped < last_full:
            return "full", None
    return "incremental", cutoff


_KB_COLS = ["usage_date", "product", "workspace_id", "endpoint_name", "workload_type", "total_dbus", "total_cost_usd"]
_kb_row = lambda r: (r.usage_date, r.product, r.workspace_id, r.endpoint_name or "", r.workload_type or "other",
                     float(r.total_dbus or 0), float(r.total_cost_usd or 0), now)
KB_SYNC_MODE, KB_SYNC_CUTOFF = _kb_sync_mode(kb_billing_conn)
print(f"KB billing sync: {KB_SYNC_MODE}" + (f" from {KB_SYNC_CUTOFF}" if KB_SYNC_CUTOFF else ""))
kb_synced = 0
if KB_SYNC_MODE == "incremental":
    kb_synced = _sync_window(kb_billing_conn, KB_BILLING_DELTA, "kb_billing_daily", _KB_COLS,
                             KB_SYNC_CUTOFF, row_to_tuple=_kb_row)
elif KB_SYNC_MODE == "full":
    print(f"▸ Syncing {KB_BILLING_DELTA} → kb_billing_daily (full, streamed, one transaction) ...")
    try:
        kb_billing_conn.rollback()
        _kb_df = spark.read.table(KB_BILLING_DELTA)
        if _kb_df.limit(1).count() == 0:
            print("  ⚠️  kb_billing_daily: Delta is empty — preserving last-good table")
        else:
            _ins = f"INSERT INTO kb_billing_daily ({', '.join(_KB_COLS)}, last_synced) VALUES %s"
            with kb_billing_conn.cursor() as cur:
                cur.execute("DELETE FROM kb_billing_daily")
                buf = []
                for r in _kb_df.toLocalIterator():
                    buf.append(_kb_row(r))
                    if len(buf) >= 5000:
                        execute_values(cur, _ins, buf, page_size=5000)
                        kb_synced += len(buf)
                        buf = []
                if buf:
                    execute_values(cur, _ins, buf, page_size=5000)
                    kb_synced += len(buf)
            kb_billing_conn.commit()
            print(f"  ✅ {kb_synced} KB billing rows synced")
            _stamp_full_sync(kb_billing_conn, "kb_billing_daily", kb_synced)
    except Exception as exc:
        kb_billing_conn.rollback()
        kb_synced = 0
        print(f"  ⚠️  kb_billing_daily sync failed (previous rows kept): {exc}")
else:
    print("  ↺ 03 wrote no KB billing this run — Lakebase copy left as is")
if kb_synced:
    try:
        _cnt = spark.sql(f"""SELECT SUM(CASE WHEN product = 'VECTOR_SEARCH' THEN 1 ELSE 0 END) AS vs,
                                    COUNT(*) AS n FROM {KB_BILLING_DELTA}""").collect()[0]
        vs_billing_count, lb_billing_count = int(_cnt["vs"] or 0), int(_cnt["n"] or 0) - int(_cnt["vs"] or 0)
    except Exception:
        pass
kb_billing_conn.close()


# Unity Gateway services inventory (all service kinds + config) — workflow 15.
gw_services_count = _mirror(
    f"{CATALOG}.{SCHEMA}.gateway_services_inventory", "gateway_services_inventory",
    """CREATE TABLE IF NOT EXISTS gateway_services_inventory (
        full_name               TEXT NOT NULL,
        service_type            TEXT NOT NULL,
        owner                   TEXT,
        comment                 TEXT,
        supported_api_types     TEXT,
        provider_type           TEXT,
        source_connection       TEXT,
        destinations            TEXT,
        rate_limit_count        INT,
        rate_limits             TEXT,
        inference_table         TEXT,
        inference_table_enabled BOOLEAN,
        create_time             TEXT,
        update_time             TEXT,
        updated_by              TEXT,
        suspended               BOOLEAN,
        discovered_at           TIMESTAMP WITH TIME ZONE,
        last_synced             TIMESTAMP WITH TIME ZONE DEFAULT NOW(),
        PRIMARY KEY (full_name, service_type));
    ALTER TABLE gateway_services_inventory ADD COLUMN IF NOT EXISTS suspended BOOLEAN""",
    ["full_name", "service_type", "owner", "comment", "supported_api_types", "provider_type",
     "source_connection", "destinations", "rate_limit_count", "rate_limits", "inference_table",
     "inference_table_enabled", "create_time", "update_time", "updated_by", "suspended", "discovered_at"],
)

# Registered UC skills (every schema) and guardrail policies — workflow 15. Mirrored only
# once wf15 has written them: _mirror creates the Lakebase table before reading Delta, and
# an empty table would tell the app "no skills / no guardrails" instead of "unknown".
_wf15_written = {t: spark.catalog.tableExists(f"{CATALOG}.{SCHEMA}.{t}")
                 for t in ("uc_skills_inventory", "gateway_guardrail_policies")}
for _t, _ok in _wf15_written.items():
    if not _ok:
        print(f"  ↺ {_t}: not discovered yet (wf15) — not mirrored, app shows unknown")

# Usage is uag_skill_usage (wf11).
uc_skills_count = 0 if not _wf15_written["uc_skills_inventory"] else _mirror(
    f"{CATALOG}.{SCHEMA}.uc_skills_inventory", "uc_skills_inventory",
    """CREATE TABLE IF NOT EXISTS uc_skills_inventory (
        full_name      TEXT PRIMARY KEY,
        catalog_name   TEXT,
        schema_name    TEXT,
        bundle_name    TEXT,
        description    TEXT,
        comment        TEXT,
        owner          TEXT,
        created_by     TEXT,
        create_time    TEXT,
        update_time    TEXT,
        finalized      BOOLEAN,
        delta_shared   BOOLEAN,
        discovered_at  TIMESTAMP WITH TIME ZONE,
        last_synced    TIMESTAMP WITH TIME ZONE DEFAULT NOW())""",
    ["full_name", "catalog_name", "schema_name", "bundle_name", "description", "comment", "owner",
     "created_by", "create_time", "update_time", "finalized", "delta_shared", "discovered_at"],
)

# Guardrail policies (UC SERVICE policies) and where they are attached — workflow 15.
guardrail_policies_count = 0 if not _wf15_written["gateway_guardrail_policies"] else _mirror(
    f"{CATALOG}.{SCHEMA}.gateway_guardrail_policies", "gateway_guardrail_policies",
    """CREATE TABLE IF NOT EXISTS gateway_guardrail_policies (
        policy_id           TEXT PRIMARY KEY,
        policy_name         TEXT,
        scope_type          TEXT,
        scope_name          TEXT,
        for_securable_type  TEXT,
        mode                TEXT,
        phases              TEXT,
        rank                INT,
        guardrail           TEXT,
        to_principals       TEXT,
        except_principals   TEXT,
        managed_by          TEXT,
        comment             TEXT,
        created_by          TEXT,
        updated_at          TEXT,
        discovered_at       TIMESTAMP WITH TIME ZONE,
        last_synced         TIMESTAMP WITH TIME ZONE DEFAULT NOW())""",
    ["policy_id", "policy_name", "scope_type", "scope_name", "for_securable_type", "mode", "phases",
     "rank", "guardrail", "to_principals", "except_principals", "managed_by", "comment", "created_by",
     "updated_at", "discovered_at"],
)

# Lakebase databases registered in Unity Catalog, metastore-wide — workflow 03.
lb_uc_catalogs_count = _mirror(
    f"{CATALOG}.{SCHEMA}.lakebase_uc_catalogs", "lakebase_uc_catalogs",
    """CREATE TABLE IF NOT EXISTS lakebase_uc_catalogs (
        catalog_name   TEXT PRIMARY KEY,
        owner          TEXT,
        database_name  TEXT,
        project_id     TEXT,
        branch_id      TEXT,
        workspace_id   TEXT,
        comment        TEXT,
        discovered_at  TIMESTAMP WITH TIME ZONE,
        last_synced    TIMESTAMP WITH TIME ZONE DEFAULT NOW())""",
    ["catalog_name", "owner", "database_name", "project_id", "branch_id", "workspace_id",
     "comment", "discovered_at"],
)

# Per-service usage (system.ai_gateway.usage by service_name) — workflow 11.
uag_service_usage_count = _mirror(
    f"{CATALOG}.{SCHEMA}.uag_service_usage", "uag_service_usage",
    """CREATE TABLE IF NOT EXISTS uag_service_usage (
        service_name    TEXT NOT NULL,
        service_type    TEXT,
        request_count   BIGINT DEFAULT 0,
        error_count     BIGINT DEFAULT 0,
        throttled_count BIGINT DEFAULT 0,
        unique_users    BIGINT DEFAULT 0,
        input_tokens    BIGINT DEFAULT 0,
        output_tokens   BIGINT DEFAULT 0,
        p50_latency_ms  BIGINT DEFAULT 0,
        p95_latency_ms  BIGINT DEFAULT 0,
        max_event_time  TEXT,
        discovered_at   TIMESTAMP WITH TIME ZONE,
        last_synced     TIMESTAMP WITH TIME ZONE DEFAULT NOW(),
        PRIMARY KEY (service_name))""",
    ["service_name", "service_type", "request_count", "error_count", "throttled_count", "unique_users",
     "input_tokens", "output_tokens", "p50_latency_ms", "p95_latency_ms", "max_event_time", "discovered_at"],
)

# endpoint_id → service map (attributes gateway billing to a service) — workflow 11.
uag_endpoint_map_count = _mirror(
    f"{CATALOG}.{SCHEMA}.uag_endpoint_service_map", "uag_endpoint_service_map",
    """CREATE TABLE IF NOT EXISTS uag_endpoint_service_map (
        endpoint_id   TEXT NOT NULL,
        service_name  TEXT,
        service_type  TEXT,
        discovered_at TIMESTAMP WITH TIME ZONE,
        last_synced   TIMESTAMP WITH TIME ZONE DEFAULT NOW(),
        PRIMARY KEY (endpoint_id))""",
    ["endpoint_id", "service_name", "service_type", "discovered_at"],
)

# ── Usage-dashboard parity tables (workflow 11) ──────────────────────────────
_TS = "discovered_at TIMESTAMP WITH TIME ZONE, last_synced TIMESTAMP WITH TIME ZONE DEFAULT NOW()"
_PARITY = [
    # model_creator / est_spend_usd were added later: CREATE TABLE IF NOT EXISTS won't add
    # columns to an existing table, so ALTER them in (idempotent) before the insert.
    ("uag_usage_daily_fact", f"""CREATE TABLE IF NOT EXISTS uag_usage_daily_fact (
        usage_date DATE NOT NULL, workspace_id TEXT, service_type TEXT, service_name TEXT,
        destination_model TEXT, requester_type TEXT, source TEXT, api_type TEXT, auth_mode TEXT,
        model_creator TEXT, request_count BIGINT DEFAULT 0, error_count BIGINT DEFAULT 0, throttled_count BIGINT DEFAULT 0,
        input_tokens BIGINT DEFAULT 0, output_tokens BIGINT DEFAULT 0, cached_tokens BIGINT DEFAULT 0,
        est_spend_usd NUMERIC(18,4) DEFAULT 0, {_TS});
        ALTER TABLE uag_usage_daily_fact ADD COLUMN IF NOT EXISTS model_creator TEXT;
        ALTER TABLE uag_usage_daily_fact ADD COLUMN IF NOT EXISTS est_spend_usd NUMERIC(18,4) DEFAULT 0""",
     ["usage_date", "workspace_id", "service_type", "service_name", "destination_model", "requester_type", "source",
      "api_type", "auth_mode", "model_creator", "request_count", "error_count", "throttled_count", "input_tokens",
      "output_tokens", "cached_tokens", "est_spend_usd", "discovered_at"]),
    ("uag_service_tags", f"""CREATE TABLE IF NOT EXISTS uag_service_tags (
        service_name TEXT NOT NULL, tag_key TEXT NOT NULL, tag_value TEXT, {_TS})""",
     ["service_name", "tag_key", "tag_value", "discovered_at"]),
    ("uag_daily_activity", f"""CREATE TABLE IF NOT EXISTS uag_daily_activity (
        usage_date DATE NOT NULL, active_users BIGINT DEFAULT 0, mcp_requests BIGINT DEFAULT 0,
        mcp_users BIGINT DEFAULT 0, coding_sessions BIGINT DEFAULT 0, coding_users BIGINT DEFAULT 0, {_TS},
        PRIMARY KEY (usage_date))""",
     ["usage_date", "active_users", "mcp_requests", "mcp_users", "coding_sessions", "coding_users", "discovered_at"]),
    ("uag_coding_sessions_daily", f"""CREATE TABLE IF NOT EXISTS uag_coding_sessions_daily (
        usage_date DATE NOT NULL, coding_agent TEXT, surface TEXT, sessions BIGINT DEFAULT 0, users BIGINT DEFAULT 0,
        subagents BIGINT DEFAULT 0, requests BIGINT DEFAULT 0, input_tokens BIGINT DEFAULT 0,
        output_tokens BIGINT DEFAULT 0, reasoning_tokens BIGINT DEFAULT 0, est_cost_usd DOUBLE PRECISION DEFAULT 0, {_TS})""",
     ["usage_date", "coding_agent", "surface", "sessions", "users", "subagents", "requests", "input_tokens",
      "output_tokens", "reasoning_tokens", "est_cost_usd", "discovered_at"]),
    ("uag_coding_sessions_top", f"""CREATE TABLE IF NOT EXISTS uag_coding_sessions_top (
        session_id TEXT NOT NULL, requester TEXT, coding_agent TEXT, surface TEXT, agent_version TEXT,
        reasoning_effort TEXT, models TEXT, first_seen TEXT, last_seen TEXT, requests BIGINT DEFAULT 0,
        subagents BIGINT DEFAULT 0, input_tokens BIGINT DEFAULT 0, output_tokens BIGINT DEFAULT 0,
        reasoning_tokens BIGINT DEFAULT 0, est_cost_usd DOUBLE PRECISION DEFAULT 0, {_TS})""",
     ["session_id", "requester", "coding_agent", "surface", "agent_version", "reasoning_effort", "models",
      "first_seen", "last_seen", "requests", "subagents", "input_tokens", "output_tokens", "reasoning_tokens",
      "est_cost_usd", "discovered_at"]),
    ("uag_service_unit_cost", f"""CREATE TABLE IF NOT EXISTS uag_service_unit_cost (
        service_name TEXT NOT NULL, service_type TEXT, cost_usd DOUBLE PRECISION DEFAULT 0, requests BIGINT DEFAULT 0,
        input_tokens BIGINT DEFAULT 0, output_tokens BIGINT DEFAULT 0, usd_per_1m_tokens DOUBLE PRECISION,
        usd_per_1k_requests DOUBLE PRECISION, {_TS})""",
     ["service_name", "service_type", "cost_usd", "requests", "input_tokens", "output_tokens", "usd_per_1m_tokens",
      "usd_per_1k_requests", "discovered_at"]),
    ("uag_cost_by_service_tag", f"""CREATE TABLE IF NOT EXISTS uag_cost_by_service_tag (
        tag_key TEXT NOT NULL, tag_value TEXT, cost_usd DOUBLE PRECISION DEFAULT 0, services BIGINT DEFAULT 0,
        requests BIGINT DEFAULT 0, {_TS})""",
     ["tag_key", "tag_value", "cost_usd", "services", "requests", "discovered_at"]),
    ("uag_model_performance", f"""CREATE TABLE IF NOT EXISTS uag_model_performance (
        destination_model TEXT NOT NULL, requests BIGINT DEFAULT 0, error_count BIGINT DEFAULT 0,
        throttled_count BIGINT DEFAULT 0, streaming_requests BIGINT DEFAULT 0, p50_latency_ms BIGINT,
        p95_latency_ms BIGINT, p50_ttfb_ms BIGINT, p95_ttfb_ms BIGINT, p50_output_tps DOUBLE PRECISION,
        input_tokens BIGINT DEFAULT 0, cache_read_tokens BIGINT DEFAULT 0, reasoning_tokens BIGINT DEFAULT 0, {_TS})""",
     ["destination_model", "requests", "error_count", "throttled_count", "streaming_requests", "p50_latency_ms",
      "p95_latency_ms", "p50_ttfb_ms", "p95_ttfb_ms", "p50_output_tps", "input_tokens", "cache_read_tokens",
      "reasoning_tokens", "discovered_at"]),
    ("uag_skill_usage", f"""CREATE TABLE IF NOT EXISTS uag_skill_usage (
        skill_name TEXT NOT NULL, loads BIGINT DEFAULT 0, bundle_fetches BIGINT DEFAULT 0, users BIGINT DEFAULT 0,
        last_used TEXT, {_TS})""",
     ["skill_name", "loads", "bundle_fetches", "users", "last_used", "discovered_at"]),
    ("uag_skill_users", f"""CREATE TABLE IF NOT EXISTS uag_skill_users (
        skill_name TEXT NOT NULL, user_name TEXT, loads BIGINT DEFAULT 0, last_used TEXT, {_TS})""",
     ["skill_name", "user_name", "loads", "last_used", "discovered_at"]),
    ("uag_token_efficiency", f"""CREATE TABLE IF NOT EXISTS uag_token_efficiency (
        model TEXT NOT NULL, coding_agent TEXT NOT NULL, requests BIGINT DEFAULT 0, input_tokens BIGINT DEFAULT 0,
        output_tokens BIGINT DEFAULT 0, reasoning_tokens BIGINT DEFAULT 0, cache_read_tokens BIGINT DEFAULT 0,
        cache_creation_tokens BIGINT DEFAULT 0, unique_users BIGINT DEFAULT 0, {_TS},
        PRIMARY KEY (model, coding_agent))""",
     ["model", "coding_agent", "requests", "input_tokens", "output_tokens", "reasoning_tokens",
      "cache_read_tokens", "cache_creation_tokens", "unique_users", "discovered_at"]),
    ("uag_request_tag_coverage", f"""CREATE TABLE IF NOT EXISTS uag_request_tag_coverage (
        service_name TEXT NOT NULL, service_type TEXT NOT NULL DEFAULT '', requests BIGINT DEFAULT 0,
        tagged_requests BIGINT DEFAULT 0, {_TS},
        PRIMARY KEY (service_name, service_type))""",
     ["service_name", "service_type", "requests", "tagged_requests", "discovered_at"]),
    ("uag_request_tag_keys", f"""CREATE TABLE IF NOT EXISTS uag_request_tag_keys (
        tag_key TEXT NOT NULL, requests BIGINT DEFAULT 0, services BIGINT DEFAULT 0, {_TS},
        PRIMARY KEY (tag_key))""",
     ["tag_key", "requests", "services", "discovered_at"]),
    # Smart routing (coding agents) — Unity Gateway › Smart Routing.
    ("uag_smart_routing_daily", f"""CREATE TABLE IF NOT EXISTS uag_smart_routing_daily (
        usage_date DATE NOT NULL, workspace_id TEXT NOT NULL DEFAULT '', coding_agent TEXT NOT NULL,
        routed BOOLEAN NOT NULL DEFAULT FALSE, router_name TEXT NOT NULL DEFAULT '',
        destination_model TEXT NOT NULL DEFAULT '', model_creator TEXT, baseline_model TEXT,
        requests BIGINT DEFAULT 0, tokens BIGINT DEFAULT 0, est_spend_usd DOUBLE PRECISION DEFAULT 0,
        baseline_spend_usd DOUBLE PRECISION, {_TS},
        PRIMARY KEY (usage_date, workspace_id, coding_agent, router_name, destination_model))""",
     ["usage_date", "workspace_id", "coding_agent", "routed", "router_name", "destination_model", "model_creator",
      "baseline_model", "requests", "tokens", "est_spend_usd", "baseline_spend_usd", "discovered_at"]),
    ("uag_smart_routing_activity", f"""CREATE TABLE IF NOT EXISTS uag_smart_routing_activity (
        usage_date DATE NOT NULL, workspace_id TEXT NOT NULL DEFAULT '', coding_agent TEXT NOT NULL,
        sessions BIGINT DEFAULT 0, routed_sessions BIGINT DEFAULT 0, users BIGINT DEFAULT 0,
        routed_users BIGINT DEFAULT 0, {_TS},
        PRIMARY KEY (usage_date, workspace_id, coding_agent))""",
     ["usage_date", "workspace_id", "coding_agent", "sessions", "routed_sessions", "users", "routed_users",
      "discovered_at"]),
    ("uag_smart_routing_totals", f"""CREATE TABLE IF NOT EXISTS uag_smart_routing_totals (
        window_days INT NOT NULL, workspace_id TEXT NOT NULL, coding_agent TEXT NOT NULL,
        sessions BIGINT DEFAULT 0, routed_sessions BIGINT DEFAULT 0, users BIGINT DEFAULT 0,
        routed_users BIGINT DEFAULT 0, {_TS},
        PRIMARY KEY (window_days, workspace_id, coding_agent))""",
     ["window_days", "workspace_id", "coding_agent", "sessions", "routed_sessions", "users", "routed_users",
      "discovered_at"]),
    # Usage Explorer extras (30d, daily): status / MCP method / routing; MCP tools; guardrails.
    ("uag_usage_dims_daily", f"""CREATE TABLE IF NOT EXISTS uag_usage_dims_daily (
        usage_date DATE NOT NULL, workspace_id TEXT NOT NULL DEFAULT '', service_name TEXT NOT NULL DEFAULT '',
        dimension TEXT NOT NULL, key TEXT NOT NULL, request_count BIGINT DEFAULT 0, {_TS},
        PRIMARY KEY (usage_date, workspace_id, service_name, dimension, key))""",
     ["usage_date", "workspace_id", "service_name", "dimension", "key", "request_count", "discovered_at"]),
    ("uag_mcp_tool_usage_daily", f"""CREATE TABLE IF NOT EXISTS uag_mcp_tool_usage_daily (
        usage_date DATE NOT NULL, workspace_id TEXT NOT NULL DEFAULT '', service_name TEXT NOT NULL,
        tool_name TEXT NOT NULL DEFAULT '', server_type TEXT, request_count BIGINT DEFAULT 0,
        error_count BIGINT DEFAULT 0, users BIGINT DEFAULT 0, latency_ms_sum BIGINT DEFAULT 0, {_TS},
        PRIMARY KEY (usage_date, workspace_id, service_name, tool_name))""",
     ["usage_date", "workspace_id", "service_name", "tool_name", "server_type", "request_count", "error_count",
      "users", "latency_ms_sum", "discovered_at"]),
    ("uag_guardrail_usage_daily", f"""CREATE TABLE IF NOT EXISTS uag_guardrail_usage_daily (
        usage_date DATE NOT NULL, workspace_id TEXT NOT NULL DEFAULT '', service_name TEXT NOT NULL DEFAULT '',
        judge_models TEXT, checked_requests BIGINT DEFAULT 0, {_TS},
        PRIMARY KEY (usage_date, workspace_id, service_name))""",
     ["usage_date", "workspace_id", "service_name", "judge_models", "checked_requests", "discovered_at"]),
    # Genie messages per space per day (30d, audit) — Observability › Tool & Asset Usage.
    ("genie_usage_daily", f"""CREATE TABLE IF NOT EXISTS genie_usage_daily (
        usage_date DATE NOT NULL, workspace_id TEXT NOT NULL DEFAULT '', space_id TEXT NOT NULL,
        messages BIGINT DEFAULT 0, follow_up_conversations BIGINT DEFAULT 0, new_conversations BIGINT DEFAULT 0,
        users BIGINT DEFAULT 0, errors BIGINT DEFAULT 0, {_TS},
        PRIMARY KEY (usage_date, workspace_id, space_id))""",
     ["usage_date", "workspace_id", "space_id", "messages", "follow_up_conversations", "new_conversations",
      "users", "errors", "discovered_at"]),
    # Exact UC trace counts per source table / workspace / day over the retention window
    # (workflow 07). The trace list keeps only the newest N per table with details.
    ("observability_trace_daily_uc", f"""CREATE TABLE IF NOT EXISTS observability_trace_daily_uc (
        source_table TEXT NOT NULL, usage_date DATE NOT NULL, workspace_id TEXT NOT NULL DEFAULT '',
        experiment_id TEXT NOT NULL DEFAULT '', data_source TEXT NOT NULL DEFAULT '', traces BIGINT DEFAULT 0,
        errors BIGINT DEFAULT 0, duration_ms_sum BIGINT DEFAULT 0, timed_traces BIGINT DEFAULT 0, {_TS},
        PRIMARY KEY (source_table, usage_date, workspace_id, experiment_id))""",
     ["source_table", "usage_date", "workspace_id", "experiment_id", "data_source", "traces", "errors",
      "duration_ms_sum", "timed_traces", "discovered_at"]),
    # External-model spend per day and workspace (workflow 09): the Overview card follows
    # the date range and the caller's workspace scope.
    ("billing_external_model_spend_daily", f"""CREATE TABLE IF NOT EXISTS billing_external_model_spend_daily (
        usage_date DATE NOT NULL, workspace_id TEXT NOT NULL DEFAULT '', provider TEXT NOT NULL DEFAULT '',
        model TEXT NOT NULL DEFAULT '', endpoint_name TEXT NOT NULL DEFAULT '', call_count BIGINT DEFAULT 0,
        total_cost_usd NUMERIC(18,6) DEFAULT 0, last_seen TEXT, {_TS},
        PRIMARY KEY (usage_date, workspace_id, provider, model, endpoint_name))""",
     ["usage_date", "workspace_id", "provider", "model", "endpoint_name", "call_count", "total_cost_usd",
      "last_seen", "discovered_at"]),
    # Request-level cost (system.ai_gateway.cost) — workflow 11. Daily cost by model × token
    # type (365d), spend per budget, spend by request tag (30d), coverage vs billing, and
    # the date actual spend starts (estimates before).
    ("uag_cost_daily", f"""CREATE TABLE IF NOT EXISTS uag_cost_daily (
        usage_date DATE NOT NULL, workspace_id TEXT NOT NULL DEFAULT '', model TEXT NOT NULL DEFAULT '',
        model_creator TEXT, token_type TEXT NOT NULL DEFAULT '', token_flavor TEXT NOT NULL DEFAULT '',
        service_tier TEXT NOT NULL DEFAULT '', usage_unit TEXT NOT NULL DEFAULT '', charge_type TEXT NOT NULL DEFAULT '',
        billing_origin_product TEXT NOT NULL DEFAULT '', quantity DOUBLE PRECISION DEFAULT 0,
        list_usd DOUBLE PRECISION DEFAULT 0, external_usd DOUBLE PRECISION DEFAULT 0, requests BIGINT DEFAULT 0, {_TS},
        PRIMARY KEY (usage_date, workspace_id, model, token_type, token_flavor, service_tier, usage_unit,
                     charge_type, billing_origin_product));
        CREATE INDEX IF NOT EXISTS idx_ucd_date ON uag_cost_daily (usage_date)""",
     ["usage_date", "workspace_id", "model", "model_creator", "token_type", "token_flavor", "service_tier",
      "usage_unit", "charge_type", "billing_origin_product", "quantity", "list_usd", "external_usd", "requests",
      "discovered_at"]),
    ("uag_cost_budget_daily", f"""CREATE TABLE IF NOT EXISTS uag_cost_budget_daily (
        usage_date DATE NOT NULL, workspace_id TEXT NOT NULL DEFAULT '', budget_id TEXT NOT NULL,
        spend_usd DOUBLE PRECISION DEFAULT 0, requests BIGINT DEFAULT 0, {_TS},
        PRIMARY KEY (usage_date, workspace_id, budget_id))""",
     ["usage_date", "workspace_id", "budget_id", "spend_usd", "requests", "discovered_at"]),
    ("uag_request_tag_spend_daily", f"""CREATE TABLE IF NOT EXISTS uag_request_tag_spend_daily (
        usage_date DATE NOT NULL, workspace_id TEXT NOT NULL DEFAULT '', tag_key TEXT NOT NULL,
        tag_value TEXT NOT NULL DEFAULT '', requests BIGINT DEFAULT 0, tokens BIGINT DEFAULT 0,
        spend_usd DOUBLE PRECISION DEFAULT 0, {_TS},
        PRIMARY KEY (usage_date, workspace_id, tag_key, tag_value))""",
     ["usage_date", "workspace_id", "tag_key", "tag_value", "requests", "tokens", "spend_usd", "discovered_at"]),
    ("uag_cost_coverage_daily", f"""CREATE TABLE IF NOT EXISTS uag_cost_coverage_daily (
        usage_date DATE NOT NULL, workspace_id TEXT NOT NULL DEFAULT '', attributed_usd DOUBLE PRECISION DEFAULT 0,
        external_usd DOUBLE PRECISION DEFAULT 0, billed_usd DOUBLE PRECISION DEFAULT 0,
        billed_gateway_usd DOUBLE PRECISION DEFAULT 0, {_TS},
        PRIMARY KEY (usage_date, workspace_id))""",
     ["usage_date", "workspace_id", "attributed_usd", "external_usd", "billed_usd", "billed_gateway_usd",
      "discovered_at"]),
    ("uag_spend_source", f"""CREATE TABLE IF NOT EXISTS uag_spend_source (
        cost_start DATE, priced BOOLEAN DEFAULT FALSE, {_TS})""",
     ["cost_start", "priced", "discovered_at"]),
    # December 2026 usage fields — workflow 11, 30d daily: budget-denied requests, delegated
    # requests (run_by ≠ run_as), AI Functions (usage, callers, billed spend) and
    # requesters by calling source.
    ("uag_coding_model_daily", f"""CREATE TABLE IF NOT EXISTS uag_coding_model_daily (
        usage_date DATE NOT NULL, workspace_id TEXT NOT NULL DEFAULT '', coding_agent TEXT NOT NULL,
        model TEXT NOT NULL, model_creator TEXT, sessions BIGINT DEFAULT 0, users BIGINT DEFAULT 0,
        requests BIGINT DEFAULT 0, input_tokens BIGINT DEFAULT 0, output_tokens BIGINT DEFAULT 0,
        est_cost_usd DOUBLE PRECISION DEFAULT 0, {_TS},
        PRIMARY KEY (usage_date, workspace_id, coding_agent, model))""",
     ["usage_date", "workspace_id", "coding_agent", "model", "model_creator", "sessions", "users", "requests",
      "input_tokens", "output_tokens", "est_cost_usd", "discovered_at"]),
    ("uag_service_principal_names", f"""CREATE TABLE IF NOT EXISTS uag_service_principal_names (
        application_id TEXT PRIMARY KEY, display_name TEXT, {_TS})""",
     ["application_id", "display_name", "discovered_at"]),
    ("uag_budget_denied_daily", f"""CREATE TABLE IF NOT EXISTS uag_budget_denied_daily (
        usage_date DATE NOT NULL, workspace_id TEXT NOT NULL DEFAULT '', requester TEXT NOT NULL DEFAULT '',
        service_name TEXT NOT NULL DEFAULT '', source TEXT NOT NULL DEFAULT '', requests BIGINT DEFAULT 0,
        last_denied TEXT, {_TS},
        PRIMARY KEY (usage_date, workspace_id, requester, service_name, source))""",
     ["usage_date", "workspace_id", "requester", "service_name", "source", "requests", "last_denied",
      "discovered_at"]),
    ("uag_identity_delegation_daily", f"""CREATE TABLE IF NOT EXISTS uag_identity_delegation_daily (
        usage_date DATE NOT NULL, workspace_id TEXT NOT NULL DEFAULT '', run_by TEXT NOT NULL, run_by_name TEXT,
        run_as TEXT NOT NULL, source TEXT NOT NULL DEFAULT '', service_type TEXT NOT NULL DEFAULT '',
        requests BIGINT DEFAULT 0, last_seen TEXT, {_TS},
        PRIMARY KEY (usage_date, workspace_id, run_by, run_as, source, service_type))""",
     ["usage_date", "workspace_id", "run_by", "run_by_name", "run_as", "source", "service_type", "requests",
      "last_seen", "discovered_at"]),
    ("uag_ai_function_daily", f"""CREATE TABLE IF NOT EXISTS uag_ai_function_daily (
        usage_date DATE NOT NULL, workspace_id TEXT NOT NULL DEFAULT '', function_name TEXT NOT NULL,
        context_type TEXT NOT NULL DEFAULT '', requests BIGINT DEFAULT 0, errors BIGINT DEFAULT 0,
        latency_ms_sum BIGINT DEFAULT 0, latency_count BIGINT DEFAULT 0, p95_latency_ms BIGINT,
        input_tokens BIGINT DEFAULT 0, output_tokens BIGINT DEFAULT 0, pages_ok BIGINT DEFAULT 0,
        pages_failed BIGINT DEFAULT 0, {_TS},
        PRIMARY KEY (usage_date, workspace_id, function_name, context_type))""",
     ["usage_date", "workspace_id", "function_name", "context_type", "requests", "errors", "latency_ms_sum",
      "latency_count", "p95_latency_ms", "input_tokens", "output_tokens", "pages_ok", "pages_failed",
      "discovered_at"]),
    ("uag_ai_function_callers_daily", f"""CREATE TABLE IF NOT EXISTS uag_ai_function_callers_daily (
        usage_date DATE NOT NULL, workspace_id TEXT NOT NULL DEFAULT '', function_name TEXT NOT NULL,
        requester TEXT NOT NULL DEFAULT '', context_type TEXT NOT NULL DEFAULT '', context_id TEXT NOT NULL DEFAULT '',
        requests BIGINT DEFAULT 0, errors BIGINT DEFAULT 0, pages_ok BIGINT DEFAULT 0, last_seen TEXT, {_TS},
        PRIMARY KEY (usage_date, workspace_id, function_name, requester, context_type, context_id))""",
     ["usage_date", "workspace_id", "function_name", "requester", "context_type", "context_id", "requests",
      "errors", "pages_ok", "last_seen", "discovered_at"]),
    ("uag_ai_function_billing_daily", f"""CREATE TABLE IF NOT EXISTS uag_ai_function_billing_daily (
        usage_date DATE NOT NULL, workspace_id TEXT NOT NULL DEFAULT '', function_name TEXT NOT NULL DEFAULT '',
        dbus DOUBLE PRECISION DEFAULT 0, list_usd DOUBLE PRECISION DEFAULT 0, {_TS},
        PRIMARY KEY (usage_date, workspace_id, function_name))""",
     ["usage_date", "workspace_id", "function_name", "dbus", "list_usd", "discovered_at"]),
    ("uag_requester_source_daily", f"""CREATE TABLE IF NOT EXISTS uag_requester_source_daily (
        usage_date DATE NOT NULL, workspace_id TEXT NOT NULL DEFAULT '', requester TEXT NOT NULL,
        source TEXT NOT NULL DEFAULT '', client_name TEXT NOT NULL DEFAULT '', requests BIGINT DEFAULT 0, {_TS},
        PRIMARY KEY (usage_date, workspace_id, requester, source, client_name));
        CREATE INDEX IF NOT EXISTS idx_ursd_date ON uag_requester_source_daily (usage_date)""",
     ["usage_date", "workspace_id", "requester", "source", "client_name", "requests", "discovered_at"]),
    # Daily versions of the AI Gateway window snapshots (workflow 11, 30d / smart-routing
    # users 90d) so every AI Gateway tab follows the page's date range.
    ("uag_model_performance_daily", f"""CREATE TABLE IF NOT EXISTS uag_model_performance_daily (
        usage_date DATE NOT NULL, destination_model TEXT NOT NULL, requests BIGINT DEFAULT 0,
        error_count BIGINT DEFAULT 0, throttled_count BIGINT DEFAULT 0, streaming_requests BIGINT DEFAULT 0,
        tps_requests BIGINT DEFAULT 0, p50_latency_ms BIGINT, p95_latency_ms BIGINT, p50_ttfb_ms BIGINT,
        p95_ttfb_ms BIGINT, p50_output_tps DOUBLE PRECISION, input_tokens BIGINT DEFAULT 0,
        cache_read_tokens BIGINT DEFAULT 0, reasoning_tokens BIGINT DEFAULT 0, {_TS},
        PRIMARY KEY (usage_date, destination_model))""",
     ["usage_date", "destination_model", "requests", "error_count", "throttled_count", "streaming_requests",
      "tps_requests", "p50_latency_ms", "p95_latency_ms", "p50_ttfb_ms", "p95_ttfb_ms", "p50_output_tps",
      "input_tokens", "cache_read_tokens", "reasoning_tokens", "discovered_at"]),
    ("uag_token_efficiency_daily", f"""CREATE TABLE IF NOT EXISTS uag_token_efficiency_daily (
        usage_date DATE NOT NULL, model TEXT NOT NULL DEFAULT '', coding_agent TEXT NOT NULL DEFAULT '',
        requests BIGINT DEFAULT 0, input_tokens BIGINT DEFAULT 0, output_tokens BIGINT DEFAULT 0,
        reasoning_tokens BIGINT DEFAULT 0, cache_read_tokens BIGINT DEFAULT 0, cache_creation_tokens BIGINT DEFAULT 0,
        {_TS},
        PRIMARY KEY (usage_date, model, coding_agent))""",
     ["usage_date", "model", "coding_agent", "requests", "input_tokens", "output_tokens", "reasoning_tokens",
      "cache_read_tokens", "cache_creation_tokens", "discovered_at"]),
    ("uag_request_tag_coverage_daily", f"""CREATE TABLE IF NOT EXISTS uag_request_tag_coverage_daily (
        usage_date DATE NOT NULL, service_name TEXT NOT NULL DEFAULT '', service_type TEXT,
        requests BIGINT DEFAULT 0, tagged_requests BIGINT DEFAULT 0, {_TS},
        PRIMARY KEY (usage_date, service_name))""",
     ["usage_date", "service_name", "service_type", "requests", "tagged_requests", "discovered_at"]),
    ("uag_request_tag_keys_daily", f"""CREATE TABLE IF NOT EXISTS uag_request_tag_keys_daily (
        usage_date DATE NOT NULL, tag_key TEXT NOT NULL, service_name TEXT NOT NULL DEFAULT '',
        requests BIGINT DEFAULT 0, {_TS},
        PRIMARY KEY (usage_date, tag_key, service_name))""",
     ["usage_date", "tag_key", "service_name", "requests", "discovered_at"]),
    ("uag_service_usage_daily", f"""CREATE TABLE IF NOT EXISTS uag_service_usage_daily (
        usage_date DATE NOT NULL, service_name TEXT NOT NULL, service_type TEXT, request_count BIGINT DEFAULT 0,
        error_count BIGINT DEFAULT 0, throttled_count BIGINT DEFAULT 0, input_tokens BIGINT DEFAULT 0,
        output_tokens BIGINT DEFAULT 0, p50_latency_ms BIGINT, p95_latency_ms BIGINT, max_event_time TEXT, {_TS},
        PRIMARY KEY (usage_date, service_name))""",
     ["usage_date", "service_name", "service_type", "request_count", "error_count", "throttled_count",
      "input_tokens", "output_tokens", "p50_latency_ms", "p95_latency_ms", "max_event_time", "discovered_at"]),
    ("uag_endpoint_reliability_daily", f"""CREATE TABLE IF NOT EXISTS uag_endpoint_reliability_daily (
        usage_date DATE NOT NULL, endpoint_name TEXT NOT NULL, total_requests BIGINT DEFAULT 0,
        throttled_count BIGINT DEFAULT 0, server_error_count BIGINT DEFAULT 0, fallback_requests BIGINT DEFAULT 0,
        fallback_recovered BIGINT DEFAULT 0, fallback_destinations TEXT, max_event_time TEXT, {_TS},
        PRIMARY KEY (usage_date, endpoint_name))""",
     ["usage_date", "endpoint_name", "total_requests", "throttled_count", "server_error_count",
      "fallback_requests", "fallback_recovered", "fallback_destinations", "max_event_time", "discovered_at"]),
    ("uag_smart_routing_user_daily", f"""CREATE TABLE IF NOT EXISTS uag_smart_routing_user_daily (
        usage_date DATE NOT NULL, workspace_id TEXT NOT NULL DEFAULT '', coding_agent TEXT NOT NULL,
        requester TEXT NOT NULL, routed BOOLEAN DEFAULT FALSE, {_TS},
        PRIMARY KEY (usage_date, workspace_id, coding_agent, requester));
        CREATE INDEX IF NOT EXISTS idx_usrud_date ON uag_smart_routing_user_daily (usage_date)""",
     ["usage_date", "workspace_id", "coding_agent", "requester", "routed", "discovered_at"]),
    # Performance › status codes / MCP health: requests per day × service × model × status (30d).
    ("uag_status_code_daily", f"""CREATE TABLE IF NOT EXISTS uag_status_code_daily (
        usage_date DATE NOT NULL, service_type TEXT NOT NULL DEFAULT '', service_name TEXT NOT NULL DEFAULT '',
        destination_model TEXT NOT NULL DEFAULT '', status_code INTEGER NOT NULL DEFAULT 0,
        requests BIGINT DEFAULT 0, {_TS},
        PRIMARY KEY (usage_date, service_type, service_name, destination_model, status_code));
        CREATE INDEX IF NOT EXISTS idx_uscd_date ON uag_status_code_daily (usage_date)""",
     ["usage_date", "service_type", "service_name", "destination_model", "status_code", "requests",
      "discovered_at"]),
    # Coding Agents › depth (30d): user-days per harness, session-days, session-days × model.
    ("uag_coding_user_daily", f"""CREATE TABLE IF NOT EXISTS uag_coding_user_daily (
        usage_date DATE NOT NULL, coding_agent TEXT NOT NULL, requester TEXT NOT NULL,
        sessions BIGINT DEFAULT 0, requests BIGINT DEFAULT 0, input_tokens BIGINT DEFAULT 0,
        output_tokens BIGINT DEFAULT 0, cost_usd DOUBLE PRECISION DEFAULT 0, {_TS},
        PRIMARY KEY (usage_date, coding_agent, requester));
        CREATE INDEX IF NOT EXISTS idx_ucud_date ON uag_coding_user_daily (usage_date)""",
     ["usage_date", "coding_agent", "requester", "sessions", "requests", "input_tokens", "output_tokens",
      "cost_usd", "discovered_at"]),
    # (uag_coding_session_daily / uag_coding_session_model_daily, ~83k / ~96k rows, are
    #  mirrored after the legacy daily table below with 5,000-row pages.)
    # Spend per user, 30d (Governance › By Gateway Service).
    ("uag_user_spend", f"""CREATE TABLE IF NOT EXISTS uag_user_spend (
        requester TEXT NOT NULL, workspace_id TEXT NOT NULL, requests BIGINT DEFAULT 0, mcp_requests BIGINT DEFAULT 0,
        input_tokens BIGINT DEFAULT 0, output_tokens BIGINT DEFAULT 0, cache_read_tokens BIGINT DEFAULT 0,
        est_spend_usd DOUBLE PRECISION DEFAULT 0, unpriced_tokens BIGINT DEFAULT 0, active_days BIGINT DEFAULT 0,
        long_ctx_requests BIGINT DEFAULT 0, long_ctx_spend_usd DOUBLE PRECISION DEFAULT 0, first_seen TEXT,
        last_seen TEXT, {_TS},
        PRIMARY KEY (requester, workspace_id))""",
     ["requester", "workspace_id", "requests", "mcp_requests", "input_tokens", "output_tokens", "cache_read_tokens",
      "est_spend_usd", "unpriced_tokens", "active_days", "long_ctx_requests", "long_ctx_spend_usd", "first_seen",
      "last_seen", "discovered_at"]),
    ("uag_user_mix", f"""CREATE TABLE IF NOT EXISTS uag_user_mix (
        requester TEXT NOT NULL, workspace_id TEXT NOT NULL DEFAULT '', destination_model TEXT NOT NULL DEFAULT '',
        service_name TEXT NOT NULL DEFAULT '', service_type TEXT, model_creator TEXT, requests BIGINT DEFAULT 0,
        tokens BIGINT DEFAULT 0, est_spend_usd DOUBLE PRECISION DEFAULT 0, {_TS},
        PRIMARY KEY (requester, workspace_id, destination_model, service_name))""",
     ["requester", "workspace_id", "destination_model", "service_name", "service_type", "model_creator", "requests",
      "tokens", "est_spend_usd", "discovered_at"]),
]
parity_sync_counts = {}
for _tbl, _ddl, _cols in _PARITY:
    parity_sync_counts[_tbl] = _mirror(f"{CATALOG}.{SCHEMA}.{_tbl}", _tbl, _ddl, _cols)

# Migration-readiness / billing tables added with the Unity Gateway v3-only pass.
# Sync via the same _mirror helper (must run before uag_conn.close()).
_GW_COST_COLS = ["usage_date", "workspace_id", "endpoint_id", "sku_name", "run_by", "total_dbus", "total_cost_usd",
                 "discovered_at"]
_GW_MODE = _table_sync_mode(uag_conn, "billing_gateway_cost_daily")
gw_cost_daily_count = _sync_window(
    uag_conn, f"{CATALOG}.{SCHEMA}.billing_gateway_cost_daily", "billing_gateway_cost_daily",
    _GW_COST_COLS, BILLING_SYNC_CUTOFF,
) if _GW_MODE == "incremental" else _mirror(
    f"{CATALOG}.{SCHEMA}.billing_gateway_cost_daily", "billing_gateway_cost_daily",
    """CREATE TABLE IF NOT EXISTS billing_gateway_cost_daily (
        usage_date     DATE          NOT NULL,
        workspace_id   TEXT          NOT NULL,
        endpoint_id    TEXT          NOT NULL,
        sku_name       TEXT          NOT NULL DEFAULT '',
        run_by         TEXT          NOT NULL DEFAULT 'unknown',
        total_dbus     NUMERIC(18,4) NOT NULL DEFAULT 0,
        total_cost_usd NUMERIC(18,4) NOT NULL DEFAULT 0,
        discovered_at  TIMESTAMP WITH TIME ZONE,
        last_synced    TIMESTAMP WITH TIME ZONE DEFAULT NOW(),
        PRIMARY KEY (usage_date, workspace_id, endpoint_id, sku_name, run_by))""",
    ["usage_date", "workspace_id", "endpoint_id", "sku_name", "run_by", "total_dbus", "total_cost_usd",
     "discovered_at"],
)
if _GW_MODE == "full":
    _stamp_full_sync(uag_conn, "billing_gateway_cost_daily", gw_cost_daily_count)

# AI-product spend per user per day (Overview › Cost Overview, any date range) — workflow 09.
# ~1.25M rows for 12 months on a large account → staging swap, not _mirror.
_AI_USER_COLS = ["usage_date", "workspace_id", "product", "principal", "basis", "total_dbus", "total_cost_usd",
                 "discovered_at"]
_AI_MODE = _table_sync_mode(uag_conn, "billing_ai_user_daily")
ai_user_cost_count = _sync_window(
    uag_conn, f"{CATALOG}.{SCHEMA}.billing_ai_user_daily", "billing_ai_user_daily",
    _AI_USER_COLS, BILLING_SYNC_CUTOFF,
) if _AI_MODE == "incremental" else _mirror_swap(
    f"{CATALOG}.{SCHEMA}.billing_ai_user_daily", "billing_ai_user_daily",
    """usage_date     DATE          NOT NULL,
       workspace_id   TEXT          NOT NULL,
       product        TEXT          NOT NULL,
       principal      TEXT          NOT NULL DEFAULT '',
       basis          TEXT          NOT NULL DEFAULT 'none',
       total_dbus     NUMERIC(18,4) NOT NULL DEFAULT 0,
       total_cost_usd NUMERIC(18,4) NOT NULL DEFAULT 0,
       discovered_at  TIMESTAMP WITH TIME ZONE,
       last_synced    TIMESTAMP WITH TIME ZONE DEFAULT NOW()""",
    ["usage_date", "workspace_id", "product", "principal", "basis", "total_dbus", "total_cost_usd", "discovered_at"],
    indexes=(("billing_ai_user_daily_date_idx", "(usage_date)"),),
)
if _AI_MODE == "full":
    _stamp_full_sync(uag_conn, "billing_ai_user_daily", ai_user_cost_count)

# Runs per experiment (Observability › experiment drill-down): each experiment's newest
# EXP_RUNS_PER_EXPERIMENT runs, so opening one reads Lakebase, not system.mlflow live.
# ~200k runs / ~750 MB on a large account (tags / params / metrics JSON), but only ~11k
# runs change a day, so normal runs upsert what changed since the previous sync started
# (minus EXP_RUNS_LATE_MARGIN_H for rows that reach runs_latest late), drop soft-deleted
# runs, and trim the touched experiments back to their newest N. (A deleted run's slot is
# refilled by the next full load, not right away.) A full load (one transaction: readers
# keep the previous rows until it commits) runs when the table is new, empty, or weekly.
# Each successful sync stamps billing_cache_meta 'sync:observability_experiment_runs';
# the app reads runs live when that stamp is old, so a stuck sync can't serve stale runs.
EXP_RUNS_PER_EXPERIMENT = 1000
EXP_RUNS_FULL_EVERY_DAYS = 7
EXP_RUNS_LATE_MARGIN_H = 2
_EXP_RUNS_COLS = ["run_id", "experiment_id", "workspace_id", "status", "start_time", "end_time", "user_id",
                  "run_name", "tags", "params", "metrics", "updated_ms"]
_EXP_RUNS_SELECT = """
    SELECT run_id, CAST(experiment_id AS STRING) AS experiment_id,
           COALESCE(CAST(workspace_id AS STRING), '') AS workspace_id,
           status,
           CAST(UNIX_TIMESTAMP(start_time) * 1000 AS BIGINT) AS start_time,
           CAST(UNIX_TIMESTAMP(end_time) * 1000 AS BIGINT)   AS end_time,
           created_by AS user_id, run_name,
           TO_JSON(tags) AS tags, TO_JSON(params) AS params, TO_JSON(aggregated_metrics) AS metrics,
           CAST(UNIX_TIMESTAMP(COALESCE(update_time, start_time)) * 1000 AS BIGINT) AS updated_ms,
           delete_time IS NOT NULL AS deleted
    FROM system.mlflow.runs_latest"""
exp_runs_count, exp_runs_mode = 0, "skipped"
import time as _t_runs
_t0_runs = _t_runs.time()
try:
    with uag_conn.cursor() as cur:
        cur.execute("""CREATE TABLE IF NOT EXISTS observability_experiment_runs (
            run_id TEXT NOT NULL, experiment_id TEXT NOT NULL, workspace_id TEXT NOT NULL DEFAULT '',
            status TEXT, start_time BIGINT, end_time BIGINT, user_id TEXT, run_name TEXT,
            tags JSONB, params JSONB, metrics JSONB, updated_ms BIGINT,
            last_synced TIMESTAMP WITH TIME ZONE DEFAULT NOW(),
            PRIMARY KEY (workspace_id, run_id))""")
        cur.execute("CREATE INDEX IF NOT EXISTS idx_oer_exp ON observability_experiment_runs "
                    "(experiment_id, start_time DESC)")
        cur.execute("SELECT MAX(updated_ms) FROM observability_experiment_runs")
        hwm = _first_col(cur.fetchone())
        cur.execute("SELECT last_refreshed FROM billing_cache_meta WHERE cache_key = %s",
                    ("full_sync:observability_experiment_runs",))
        stamped = _first_col(cur.fetchone())
        cur.execute("SELECT last_refreshed FROM billing_cache_meta WHERE cache_key = %s",
                    ("sync:observability_experiment_runs",))
        last_sync = _first_col(cur.fetchone())
        cur.execute("SELECT NOW()")
        sync_started = _first_col(cur.fetchone())   # stamped on success: the next run's window
    uag_conn.commit()
    if stamped is not None and stamped.tzinfo is None:
        stamped = stamped.replace(tzinfo=timezone.utc)
    full = (hwm is None or stamped is None
            or (datetime.now(timezone.utc) - stamped).days >= EXP_RUNS_FULL_EVERY_DAYS)
    _ins = (f"INSERT INTO observability_experiment_runs ({', '.join(_EXP_RUNS_COLS)}, last_synced) VALUES %s")

    def _clean(v):
        # Postgres TEXT / JSONB reject NUL (a raw \x00, or \u0000 inside JSON); one such
        # run would otherwise fail every load.
        return v.replace("\x00", "").replace("\\u0000", "") if isinstance(v, str) else v

    _to_t = lambda r: tuple(_clean(getattr(r, c, None)) for c in _EXP_RUNS_COLS) + (now,)  # noqa: E731
    if full:
        exp_runs_mode = "full"
        print(f"▸ Syncing runs per experiment (newest {EXP_RUNS_PER_EXPERIMENT} each, full) ...")
        _df = spark.sql(f"""
            SELECT * FROM (
                SELECT *, ROW_NUMBER() OVER (PARTITION BY experiment_id ORDER BY start_time DESC) AS rn
                FROM ({_EXP_RUNS_SELECT} WHERE delete_time IS NULL AND experiment_id IS NOT NULL)
            ) WHERE rn <= {EXP_RUNS_PER_EXPERIMENT}""")
        _ins_full = _ins + " ON CONFLICT (workspace_id, run_id) DO NOTHING"   # a duplicate source row
        with uag_conn.cursor() as cur:
            cur.execute("DELETE FROM observability_experiment_runs")
            buf = []
            for r in _df.toLocalIterator():
                buf.append(_to_t(r))
                if len(buf) >= 1000:
                    execute_values(cur, _ins_full, buf, page_size=1000)
                    exp_runs_count += len(buf)
                    buf = []
            if buf:
                execute_values(cur, _ins_full, buf, page_size=1000)
                exp_runs_count += len(buf)
        uag_conn.commit()
        _stamp_full_sync(uag_conn, "observability_experiment_runs", exp_runs_count)
    else:
        exp_runs_mode = "incremental"
        # From when the previous sync started (not the newest row's update_time: a run can
        # reach runs_latest after newer ones were already copied), minus a margin.
        base_ms = int(last_sync.timestamp() * 1000) if last_sync is not None else int(hwm)
        since = base_ms - EXP_RUNS_LATE_MARGIN_H * 3600 * 1000
        print(f"▸ Syncing runs per experiment (changed since {since} ms) ...")
        changed = spark.sql(f"{_EXP_RUNS_SELECT} WHERE COALESCE(update_time, start_time) >= timestamp_millis({since}) "
                            "AND experiment_id IS NOT NULL").collect()
        live = [r for r in changed if not r["deleted"]]
        gone = [(r["workspace_id"] or "", r["run_id"]) for r in changed if r["deleted"]]
        touched = sorted({r["experiment_id"] for r in changed if r["experiment_id"]})
        upd = ", ".join(f"{c} = EXCLUDED.{c}" for c in _EXP_RUNS_COLS[1:] if c != "workspace_id")
        with uag_conn.cursor() as cur:
            if live:
                execute_values(cur, _ins + f" ON CONFLICT (workspace_id, run_id) DO UPDATE SET {upd}, "
                               "last_synced = EXCLUDED.last_synced",
                               [_to_t(r) for r in {(r["workspace_id"], r["run_id"]): r for r in live}.values()],
                               page_size=1000)
            if gone:
                execute_values(cur, "DELETE FROM observability_experiment_runs WHERE (workspace_id, run_id) IN (VALUES %s)",
                               gone, page_size=1000)
            if touched:
                cur.execute(f"""
                    DELETE FROM observability_experiment_runs t
                    USING (SELECT workspace_id, run_id FROM (
                               SELECT workspace_id, run_id, ROW_NUMBER() OVER (
                                   PARTITION BY experiment_id ORDER BY start_time DESC NULLS LAST) AS rn
                               FROM observability_experiment_runs WHERE experiment_id = ANY(%s)) x
                           WHERE rn > {EXP_RUNS_PER_EXPERIMENT}) d
                    WHERE t.workspace_id = d.workspace_id AND t.run_id = d.run_id""", (touched,))
        uag_conn.commit()
        exp_runs_count = len(live)
        print(f"  ({len(live)} upserted, {len(gone)} deleted, {len(touched)} experiments trimmed)")
    with uag_conn.cursor() as cur:
        cur.execute("""INSERT INTO billing_cache_meta (cache_key, last_refreshed, rows_loaded) VALUES (%s, %s, %s)
                       ON CONFLICT (cache_key) DO UPDATE
                       SET last_refreshed = EXCLUDED.last_refreshed, rows_loaded = EXCLUDED.rows_loaded""",
                    ("sync:observability_experiment_runs", sync_started, exp_runs_count))
    uag_conn.commit()
    print(f"  ✅ runs per experiment: {exp_runs_mode}, {exp_runs_count} rows in {_t_runs.time() - _t0_runs:.1f}s")
except Exception as exc:
    uag_conn.rollback()
    print(f"  ⚠️  runs per experiment sync failed (previous copy kept): {exc}")

# Requesters per service per day, 90d (Admin › Identity & Access sums any window) — workflow 11.
# ~170k rows on a large account → staging swap, so the page never reads a half-loaded copy.
requester_daily_count = _mirror_swap(
    f"{CATALOG}.{SCHEMA}.uag_requester_service_daily", "uag_requester_service_daily",
    """usage_date    DATE NOT NULL,
       requester     TEXT NOT NULL,
       service_name  TEXT NOT NULL,
       requests      BIGINT DEFAULT 0,
       last_active   TIMESTAMP WITH TIME ZONE,
       discovered_at TIMESTAMP WITH TIME ZONE,
       last_synced   TIMESTAMP WITH TIME ZONE DEFAULT NOW()""",
    ["usage_date", "requester", "service_name", "requests", "last_active", "discovered_at"],
    indexes=(("uag_requester_service_daily_date_idx", "(usage_date)"),),
)
try:
    with uag_conn.cursor() as cur:
        cur.execute("DROP TABLE IF EXISTS billing_ai_user_cost")  # replaced by billing_ai_user_daily
    uag_conn.commit()
except Exception:
    uag_conn.rollback()

# Daily AI audit activity (90d) — Observability › AI Audit chart + table. Written by 07.
ai_audit_daily_service_count = _mirror(
    f"{CATALOG}.{SCHEMA}.ai_audit_daily_service", "ai_audit_daily_service",
    """CREATE TABLE IF NOT EXISTS ai_audit_daily_service (
        usage_date DATE NOT NULL, workspace_id TEXT NOT NULL DEFAULT '', service_name TEXT NOT NULL,
        events BIGINT DEFAULT 0, errors BIGINT DEFAULT 0, actors BIGINT DEFAULT 0,
        discovered_at TIMESTAMP WITH TIME ZONE, last_synced TIMESTAMP WITH TIME ZONE DEFAULT NOW(),
        PRIMARY KEY (usage_date, workspace_id, service_name));
        CREATE INDEX IF NOT EXISTS ai_audit_daily_service_date_idx ON ai_audit_daily_service (usage_date)""",
    ["usage_date", "workspace_id", "service_name", "events", "errors", "actors", "discovered_at"],
    page_size=5000,
)
ai_audit_daily_action_count = _mirror(
    f"{CATALOG}.{SCHEMA}.ai_audit_daily_action", "ai_audit_daily_action",
    """CREATE TABLE IF NOT EXISTS ai_audit_daily_action (
        usage_date DATE NOT NULL, service_name TEXT NOT NULL, action_name TEXT NOT NULL DEFAULT '',
        events BIGINT DEFAULT 0, errors BIGINT DEFAULT 0, actors BIGINT DEFAULT 0, workspaces BIGINT DEFAULT 0,
        discovered_at TIMESTAMP WITH TIME ZONE, last_synced TIMESTAMP WITH TIME ZONE DEFAULT NOW(),
        PRIMARY KEY (usage_date, service_name, action_name))""",
    ["usage_date", "service_name", "action_name", "events", "errors", "actors", "workspaces", "discovered_at"],
    page_size=5000,
)

# Daily legacy requests (90d) — Migration Helper progress trend. Written by 06.
legacy_daily_count = _mirror(
    f"{CATALOG}.{SCHEMA}.legacy_traffic_daily", "legacy_traffic_daily",
    """CREATE TABLE IF NOT EXISTS legacy_traffic_daily (
        usage_date DATE NOT NULL, workspace_id TEXT NOT NULL DEFAULT '', is_pay_per_token BOOLEAN NOT NULL,
        requests BIGINT DEFAULT 0, endpoints BIGINT DEFAULT 0, requesters BIGINT DEFAULT 0,
        discovered_at TIMESTAMP WITH TIME ZONE, last_synced TIMESTAMP WITH TIME ZONE DEFAULT NOW(),
        PRIMARY KEY (usage_date, workspace_id, is_pay_per_token))""",
    ["usage_date", "workspace_id", "is_pay_per_token", "requests", "endpoints", "requesters", "discovered_at"],
)

# Legacy (v1) traffic the gateway did NOT log, last 30d — migration-readiness panel
# on the Legacy AI Gateway tab. Written by 06_discover_gateway_usage.
legacy_traffic_count = _mirror(
    f"{CATALOG}.{SCHEMA}.legacy_endpoint_traffic", "legacy_endpoint_traffic",
    """CREATE TABLE IF NOT EXISTS legacy_endpoint_traffic (
        workspace_id     TEXT    NOT NULL,
        endpoint_name    TEXT    NOT NULL,
        requester        TEXT    NOT NULL DEFAULT 'unknown',
        request_count    BIGINT  NOT NULL DEFAULT 0,
        input_tokens     BIGINT  NOT NULL DEFAULT 0,
        output_tokens    BIGINT  NOT NULL DEFAULT 0,
        first_seen       TEXT,
        last_seen        TEXT,
        is_pay_per_token BOOLEAN NOT NULL DEFAULT FALSE,
        gateway_readable BOOLEAN,
        discovered_at    TIMESTAMP WITH TIME ZONE,
        last_synced      TIMESTAMP WITH TIME ZONE DEFAULT NOW(),
        PRIMARY KEY (workspace_id, endpoint_name, requester))""",
    ["workspace_id", "endpoint_name", "requester", "request_count", "input_tokens", "output_tokens",
     "first_seen", "last_seen", "is_pay_per_token", "gateway_readable", "discovered_at"],
)

# Exact totals for the migration-readiness KPIs (per workspace + '*' account row).
legacy_totals_count = _mirror(
    f"{CATALOG}.{SCHEMA}.legacy_endpoint_traffic_totals", "legacy_endpoint_traffic_totals",
    """CREATE TABLE IF NOT EXISTS legacy_endpoint_traffic_totals (
        workspace_id            TEXT   PRIMARY KEY,
        endpoints               BIGINT NOT NULL DEFAULT 0,
        pay_per_token_endpoints BIGINT NOT NULL DEFAULT 0,
        requesters              BIGINT NOT NULL DEFAULT 0,
        requests                BIGINT NOT NULL DEFAULT 0,
        input_tokens            BIGINT NOT NULL DEFAULT 0,
        output_tokens           BIGINT NOT NULL DEFAULT 0,
        discovered_at           TIMESTAMP WITH TIME ZONE,
        last_synced             TIMESTAMP WITH TIME ZONE DEFAULT NOW())""",
    ["workspace_id", "endpoints", "pay_per_token_endpoints", "requesters", "requests",
     "input_tokens", "output_tokens", "discovered_at"],
)

# Legacy traffic per day × endpoint × caller (90d, ~54k rows) — Migration Helper totals
# over the page's date range. Written by 06_discover_gateway_usage.
legacy_endpoint_daily_count = _mirror(
    f"{CATALOG}.{SCHEMA}.legacy_endpoint_traffic_daily", "legacy_endpoint_traffic_daily",
    """CREATE TABLE IF NOT EXISTS legacy_endpoint_traffic_daily (
        usage_date DATE NOT NULL, workspace_id TEXT NOT NULL DEFAULT '', endpoint_name TEXT NOT NULL,
        requester TEXT NOT NULL DEFAULT 'unknown', is_pay_per_token BOOLEAN NOT NULL DEFAULT FALSE,
        request_count BIGINT NOT NULL DEFAULT 0, input_tokens BIGINT NOT NULL DEFAULT 0,
        output_tokens BIGINT NOT NULL DEFAULT 0, first_seen TEXT, last_seen TEXT,
        discovered_at TIMESTAMP WITH TIME ZONE, last_synced TIMESTAMP WITH TIME ZONE DEFAULT NOW(),
        PRIMARY KEY (usage_date, workspace_id, endpoint_name, requester));
        CREATE INDEX IF NOT EXISTS idx_letd_date ON legacy_endpoint_traffic_daily (usage_date)""",
    ["usage_date", "workspace_id", "endpoint_name", "requester", "is_pay_per_token", "request_count",
     "input_tokens", "output_tokens", "first_seen", "last_seen", "discovered_at"],
    page_size=5000,
)

# Coding Agents › depth: per session-day (~83k rows / 30d) and per session-day × model
# (~96k). Written by 11_discover_ai_gateway_usage; 5,000-row pages like the table above.
coding_session_daily_count = _mirror(
    f"{CATALOG}.{SCHEMA}.uag_coding_session_daily", "uag_coding_session_daily",
    f"""CREATE TABLE IF NOT EXISTS uag_coding_session_daily (
        usage_date DATE NOT NULL, session_id TEXT NOT NULL, coding_agent TEXT, surface TEXT, requester TEXT,
        requests BIGINT DEFAULT 0, input_tokens BIGINT DEFAULT 0, output_tokens BIGINT DEFAULT 0,
        reasoning_tokens BIGINT DEFAULT 0, cost_usd DOUBLE PRECISION DEFAULT 0, subagents BIGINT DEFAULT 0,
        models BIGINT DEFAULT 0, {_TS},
        PRIMARY KEY (usage_date, session_id));
        CREATE INDEX IF NOT EXISTS idx_ucsd_date ON uag_coding_session_daily (usage_date);
        CREATE INDEX IF NOT EXISTS idx_ucsd_session ON uag_coding_session_daily (session_id)""",
    ["usage_date", "session_id", "coding_agent", "surface", "requester", "requests", "input_tokens",
     "output_tokens", "reasoning_tokens", "cost_usd", "subagents", "models", "discovered_at"],
    page_size=5000,
)
coding_session_model_daily_count = _mirror(
    f"{CATALOG}.{SCHEMA}.uag_coding_session_model_daily", "uag_coding_session_model_daily",
    f"""CREATE TABLE IF NOT EXISTS uag_coding_session_model_daily (
        usage_date DATE NOT NULL, session_id TEXT NOT NULL, model TEXT NOT NULL, model_creator TEXT,
        requests BIGINT DEFAULT 0, tokens BIGINT DEFAULT 0, cost_usd DOUBLE PRECISION DEFAULT 0, {_TS},
        PRIMARY KEY (usage_date, session_id, model));
        CREATE INDEX IF NOT EXISTS idx_ucsmd_date ON uag_coding_session_model_daily (usage_date);
        CREATE INDEX IF NOT EXISTS idx_ucsmd_session ON uag_coding_session_model_daily (session_id)""",
    ["usage_date", "session_id", "model", "model_creator", "requests", "tokens", "cost_usd", "discovered_at"],
    page_size=5000,
)
try:
    with uag_conn.cursor() as cur:
        cur.execute("CREATE INDEX IF NOT EXISTS idx_uudf_date ON uag_usage_daily_fact (usage_date)")
        cur.execute("CREATE INDEX IF NOT EXISTS idx_ust_svc ON uag_service_tags (service_name)")
    uag_conn.commit()
except Exception as exc:
    uag_conn.rollback()
    print(f"  index warning: {exc}")

uag_conn.close()

# COMMAND ----------

# MAGIC %md
# MAGIC ## Phase 6b: Sync Retrieval & Memory (Delta → Lakebase)
# MAGIC Mirrors the five aggregates written by `03_discover_knowledge_bases`:
# MAGIC `vs_index_usage_daily`, `vs_index_callers`, `lakebase_health_daily`,
# MAGIC `lakebase_wait_events`, `lakebase_cost_by_project`.
# MAGIC Each block is isolated: DDL and the sync run in their own transaction, so a
# MAGIC failure in one table rolls back only that table.

# COMMAND ----------

rm_conn = get_lakebase_connection()
rm_counts = {
    "vs_index_usage": 0, "vs_index_callers": 0, "vs_errors": 0, "vs_caller_class": 0, "lakebase_health": 0,
    "lakebase_session": 0, "lakebase_errors": 0, "lakebase_top_queries": 0,
    "lakebase_wait_events": 0, "lakebase_cost_by_project": 0,
}


def _ensure_ddl(conn, statements):
    """Run DDL one statement per transaction, so one failure cannot abort the rest."""
    for ddl in statements:
        try:
            with conn.cursor() as cur:
                cur.execute(ddl)
            conn.commit()
        except Exception as e:
            conn.rollback()
            print(f"  DDL warning: {e}")


def _mirror_full_refresh(conn, pg_table, delta_table, insert_sql, row_to_tuple, label):
    """Read Delta FIRST, then TRUNCATE + INSERT in one transaction (same as the uag_* blocks).
    A failed read leaves the last-good Lakebase snapshot untouched."""
    try:
        delta_rows = spark.read.table(delta_table).collect()
        values = [row_to_tuple(r) for r in delta_rows]
        with conn.cursor() as cur:
            cur.execute(f"TRUNCATE TABLE {pg_table}")
            if values:
                execute_values(cur, insert_sql, values, page_size=500)
        conn.commit()
        print(f"  ✅ {len(values)} {label} rows synced")
        return len(values)
    except Exception as exc:
        conn.rollback()
        print(f"  ⚠️  {pg_table} sync failed: {exc}")
        return 0


# Vector Search index usage per (day, workspace, index, action) — drives the usage charts.
VS_USAGE_DELTA = f"{CATALOG}.{SCHEMA}.vs_index_usage_daily"
print(f"▸ Syncing {VS_USAGE_DELTA} → vs_index_usage_daily ...")
_ensure_ddl(rm_conn, [
    """CREATE TABLE IF NOT EXISTS vs_index_usage_daily (
        usage_date       DATE NOT NULL,
        workspace_id     TEXT NOT NULL,
        index_name       TEXT NOT NULL,
        action           TEXT NOT NULL,
        request_count    BIGINT DEFAULT 0,
        error_count      BIGINT DEFAULT 0,
        distinct_callers BIGINT DEFAULT 0,
        last_synced      TIMESTAMP WITH TIME ZONE DEFAULT NOW()
    )""",
    "CREATE INDEX IF NOT EXISTS idx_vsui_ws ON vs_index_usage_daily (workspace_id)",
    "CREATE INDEX IF NOT EXISTS idx_vsui_index ON vs_index_usage_daily (index_name)",
    "CREATE INDEX IF NOT EXISTS idx_vsui_date ON vs_index_usage_daily (usage_date DESC)",
    "ALTER TABLE vs_index_usage_daily ADD COLUMN IF NOT EXISTS throttled_count BIGINT DEFAULT 0",
])
rm_counts["vs_index_usage"] = _mirror_full_refresh(
    rm_conn, "vs_index_usage_daily", VS_USAGE_DELTA,
    """INSERT INTO vs_index_usage_daily
       (usage_date, workspace_id, index_name, action, request_count, error_count, distinct_callers,
        throttled_count, last_synced)
       VALUES %s""",
    lambda r: (str(r.usage_date), r.workspace_id, r.index_name, r.action,
               int(r.request_count or 0), int(r.error_count or 0), int(r.distinct_callers or 0),
               int((r.asDict().get("throttled_count")) or 0), now),
    "VS index usage",
)

# COMMAND ----------

# Top callers per index (drilldown). Capped per index in the workflow.
VS_CALLERS_DELTA = f"{CATALOG}.{SCHEMA}.vs_index_callers"
print(f"▸ Syncing {VS_CALLERS_DELTA} → vs_index_callers ...")
_ensure_ddl(rm_conn, [
    """CREATE TABLE IF NOT EXISTS vs_index_callers (
        workspace_id   TEXT NOT NULL,
        index_name     TEXT NOT NULL,
        caller         TEXT NOT NULL,
        request_count  BIGINT DEFAULT 0,
        error_count    BIGINT DEFAULT 0,
        last_seen      TEXT,
        last_synced    TIMESTAMP WITH TIME ZONE DEFAULT NOW()
    )""",
    "CREATE INDEX IF NOT EXISTS idx_vsc_index ON vs_index_callers (index_name)",
    "CREATE INDEX IF NOT EXISTS idx_vsc_ws ON vs_index_callers (workspace_id)",
])
rm_counts["vs_index_callers"] = _mirror_full_refresh(
    rm_conn, "vs_index_callers", VS_CALLERS_DELTA,
    """INSERT INTO vs_index_callers
       (workspace_id, index_name, caller, request_count, error_count, last_seen, last_synced)
       VALUES %s""",
    lambda r: (r.workspace_id, r.index_name, r.caller, int(r.request_count or 0),
               int(r.error_count or 0), r.last_seen, now),
    "VS index caller",
)

# COMMAND ----------

# Vector Search errors by HTTP status (429 throttling vs real failures).
VS_ERRORS_DELTA = f"{CATALOG}.{SCHEMA}.vs_errors_daily"
print(f"▸ Syncing {VS_ERRORS_DELTA} → vs_errors_daily ...")
_ensure_ddl(rm_conn, [
    """CREATE TABLE IF NOT EXISTS vs_errors_daily (
        usage_date    DATE NOT NULL,
        workspace_id  TEXT NOT NULL,
        action        TEXT NOT NULL,
        status_code   INT NOT NULL,
        error_count   BIGINT DEFAULT 0,
        last_synced   TIMESTAMP WITH TIME ZONE DEFAULT NOW()
    )""",
    "CREATE INDEX IF NOT EXISTS idx_vse_date ON vs_errors_daily (usage_date DESC)",
    "CREATE INDEX IF NOT EXISTS idx_vse_ws ON vs_errors_daily (workspace_id)",
])
if spark.catalog.tableExists(VS_ERRORS_DELTA):
    rm_counts["vs_errors"] = _mirror_full_refresh(
        rm_conn, "vs_errors_daily", VS_ERRORS_DELTA,
        """INSERT INTO vs_errors_daily (usage_date, workspace_id, action, status_code, error_count, last_synced)
           VALUES %s""",
        lambda r: (str(r.usage_date), r.workspace_id, r.action, int(r.status_code or 0),
                   int(r.error_count or 0), now),
        "VS error",
    )

# Who calls Vector Search (User / App / Genie / Service principal) per day.
VS_CC_DELTA = f"{CATALOG}.{SCHEMA}.vs_caller_class_daily"
print(f"▸ Syncing {VS_CC_DELTA} → vs_caller_class_daily ...")
_ensure_ddl(rm_conn, [
    """CREATE TABLE IF NOT EXISTS vs_caller_class_daily (
        usage_date       DATE NOT NULL,
        workspace_id     TEXT NOT NULL,
        caller_class     TEXT NOT NULL,
        request_count    BIGINT DEFAULT 0,
        error_count      BIGINT DEFAULT 0,
        throttled_count  BIGINT DEFAULT 0,
        distinct_callers BIGINT DEFAULT 0,
        last_synced      TIMESTAMP WITH TIME ZONE DEFAULT NOW()
    )""",
    "CREATE INDEX IF NOT EXISTS idx_vscc_date ON vs_caller_class_daily (usage_date DESC)",
    "CREATE INDEX IF NOT EXISTS idx_vscc_ws ON vs_caller_class_daily (workspace_id)",
])
if spark.catalog.tableExists(VS_CC_DELTA):
    rm_counts["vs_caller_class"] = _mirror_full_refresh(
        rm_conn, "vs_caller_class_daily", VS_CC_DELTA,
        """INSERT INTO vs_caller_class_daily
           (usage_date, workspace_id, caller_class, request_count, error_count, throttled_count,
            distinct_callers, last_synced)
           VALUES %s""",
        lambda r: (str(r.usage_date), r.workspace_id, r.caller_class, int(r.request_count or 0),
                   int(r.error_count or 0), int(r.throttled_count or 0), int(r.distinct_callers or 0), now),
        "VS caller class",
    )

# COMMAND ----------

# Lakebase session / transaction health + compute pressure per (day, project, branch).
LB_SESSION_DELTA = f"{CATALOG}.{SCHEMA}.lakebase_session_daily"
print(f"▸ Syncing {LB_SESSION_DELTA} → lakebase_session_daily ...")
_ensure_ddl(rm_conn, [
    """CREATE TABLE IF NOT EXISTS lakebase_session_daily (
        usage_date           DATE NOT NULL,
        workspace_id         TEXT NOT NULL,
        project_id           TEXT DEFAULT '',
        project_name         TEXT DEFAULT '',
        branch_id            TEXT DEFAULT '',
        branch_name          TEXT DEFAULT '',
        xact_commit          BIGINT DEFAULT 0,
        xact_rollback        BIGINT DEFAULT 0,
        deadlocks            BIGINT DEFAULT 0,
        sessions_established BIGINT DEFAULT 0,
        sessions_fatal       BIGINT DEFAULT 0,
        sessions_killed      BIGINT DEFAULT 0,
        sessions_abandoned   BIGINT DEFAULT 0,
        cpu_seconds          DOUBLE PRECISION DEFAULT 0,
        backpressure_seconds DOUBLE PRECISION DEFAULT 0,
        last_synced          TIMESTAMP WITH TIME ZONE DEFAULT NOW()
    )""",
    "CREATE INDEX IF NOT EXISTS idx_lbs_date ON lakebase_session_daily (usage_date DESC)",
    "CREATE INDEX IF NOT EXISTS idx_lbs_ws ON lakebase_session_daily (workspace_id)",
])
if spark.catalog.tableExists(LB_SESSION_DELTA):
    rm_counts["lakebase_session"] = _mirror_full_refresh(
        rm_conn, "lakebase_session_daily", LB_SESSION_DELTA,
        """INSERT INTO lakebase_session_daily
           (usage_date, workspace_id, project_id, project_name, branch_id, branch_name,
            xact_commit, xact_rollback, deadlocks, sessions_established, sessions_fatal,
            sessions_killed, sessions_abandoned, cpu_seconds, backpressure_seconds, last_synced)
           VALUES %s""",
        lambda r: (str(r.usage_date), r.workspace_id, r.project_id or "", r.project_name or "",
                   r.branch_id or "", r.branch_name or "",
                   int(r.xact_commit or 0), int(r.xact_rollback or 0), int(r.deadlocks or 0),
                   int(r.sessions_established or 0), int(r.sessions_fatal or 0),
                   int(r.sessions_killed or 0), int(r.sessions_abandoned or 0),
                   float(r.cpu_seconds or 0), float(r.backpressure_seconds or 0), now),
        "Lakebase session",
    )

# Postgres errors by SQLSTATE.
LB_ERRORS_DELTA = f"{CATALOG}.{SCHEMA}.lakebase_errors_daily"
print(f"▸ Syncing {LB_ERRORS_DELTA} → lakebase_errors_daily ...")
_ensure_ddl(rm_conn, [
    """CREATE TABLE IF NOT EXISTS lakebase_errors_daily (
        usage_date     DATE NOT NULL,
        workspace_id   TEXT NOT NULL,
        project_id     TEXT DEFAULT '',
        project_name   TEXT DEFAULT '',
        branch_name    TEXT DEFAULT '',
        severity       TEXT DEFAULT '',
        sqlstate       TEXT DEFAULT '',
        error_count    BIGINT DEFAULT 0,
        sample_message TEXT DEFAULT '',
        last_synced    TIMESTAMP WITH TIME ZONE DEFAULT NOW()
    )""",
    "CREATE INDEX IF NOT EXISTS idx_lbe_date ON lakebase_errors_daily (usage_date DESC)",
    "CREATE INDEX IF NOT EXISTS idx_lbe_ws ON lakebase_errors_daily (workspace_id)",
])
if spark.catalog.tableExists(LB_ERRORS_DELTA):
    rm_counts["lakebase_errors"] = _mirror_full_refresh(
        rm_conn, "lakebase_errors_daily", LB_ERRORS_DELTA,
        """INSERT INTO lakebase_errors_daily
           (usage_date, workspace_id, project_id, project_name, branch_name, severity, sqlstate,
            error_count, sample_message, last_synced)
           VALUES %s""",
        lambda r: (str(r.usage_date), r.workspace_id, r.project_id or "", r.project_name or "",
                   r.branch_name or "", r.severity or "", r.sqlstate or "", int(r.error_count or 0),
                   r.sample_message or "", now),
        "Lakebase error",
    )

# Heaviest statements per workspace (top N in the workflow).
LB_TOPQ_DELTA = f"{CATALOG}.{SCHEMA}.lakebase_top_queries"
print(f"▸ Syncing {LB_TOPQ_DELTA} → lakebase_top_queries ...")
_ensure_ddl(rm_conn, [
    """CREATE TABLE IF NOT EXISTS lakebase_top_queries (
        workspace_id  TEXT NOT NULL,
        project_id    TEXT DEFAULT '',
        project_name  TEXT DEFAULT '',
        branch_name   TEXT DEFAULT '',
        dbid          TEXT DEFAULT '',
        queryid       TEXT DEFAULT '',
        query         TEXT DEFAULT '',
        calls         BIGINT DEFAULT 0,
        total_exec_ms DOUBLE PRECISION DEFAULT 0,
        rows          BIGINT DEFAULT 0,
        last_synced   TIMESTAMP WITH TIME ZONE DEFAULT NOW()
    )""",
    "CREATE INDEX IF NOT EXISTS idx_lbq_ws ON lakebase_top_queries (workspace_id)",
])
if spark.catalog.tableExists(LB_TOPQ_DELTA):
    rm_counts["lakebase_top_queries"] = _mirror_full_refresh(
        rm_conn, "lakebase_top_queries", LB_TOPQ_DELTA,
        """INSERT INTO lakebase_top_queries
           (workspace_id, project_id, project_name, branch_name, dbid, queryid, query, calls,
            total_exec_ms, rows, last_synced)
           VALUES %s""",
        lambda r: (r.workspace_id, r.project_id or "", r.project_name or "", r.branch_name or "",
                   r.dbid or "", r.queryid or "", r.query or "", int(r.calls or 0),
                   float(r.total_exec_ms or 0), int(r.rows or 0), now),
        "Lakebase top query",
    )

# COMMAND ----------

# Lakebase connections + database size per project/branch/endpoint per day.
LB_HEALTH_DELTA = f"{CATALOG}.{SCHEMA}.lakebase_health_daily"
print(f"▸ Syncing {LB_HEALTH_DELTA} → lakebase_health_daily ...")
_ensure_ddl(rm_conn, [
    """CREATE TABLE IF NOT EXISTS lakebase_health_daily (
        usage_date        DATE NOT NULL,
        workspace_id      TEXT NOT NULL,
        project_id        TEXT DEFAULT '',
        project_name      TEXT DEFAULT '',
        branch_id         TEXT DEFAULT '',
        branch_name       TEXT DEFAULT '',
        endpoint_id       TEXT DEFAULT '',
        endpoint_name     TEXT DEFAULT '',
        avg_connections   DOUBLE PRECISION DEFAULT 0,
        max_connections   BIGINT DEFAULT 0,
        max_db_size_bytes BIGINT DEFAULT 0,
        last_synced       TIMESTAMP WITH TIME ZONE DEFAULT NOW()
    )""",
    "CREATE INDEX IF NOT EXISTS idx_lbh_ws ON lakebase_health_daily (workspace_id)",
    "CREATE INDEX IF NOT EXISTS idx_lbh_project ON lakebase_health_daily (project_id)",
    "CREATE INDEX IF NOT EXISTS idx_lbh_date ON lakebase_health_daily (usage_date DESC)",
])
rm_counts["lakebase_health"] = _mirror_full_refresh(
    rm_conn, "lakebase_health_daily", LB_HEALTH_DELTA,
    """INSERT INTO lakebase_health_daily
       (usage_date, workspace_id, project_id, project_name, branch_id, branch_name,
        endpoint_id, endpoint_name, avg_connections, max_connections, max_db_size_bytes, last_synced)
       VALUES %s""",
    lambda r: (str(r.usage_date), r.workspace_id, r.project_id or "", r.project_name or "",
               r.branch_id or "", r.branch_name or "", r.endpoint_id or "", r.endpoint_name or "",
               float(r.avg_connections or 0), int(r.max_connections or 0),
               int(r.max_db_size_bytes or 0), now),
    "Lakebase health",
)

# COMMAND ----------

# Lakebase wait events (top N per workspace over the window).
LB_WAIT_DELTA = f"{CATALOG}.{SCHEMA}.lakebase_wait_events"
print(f"▸ Syncing {LB_WAIT_DELTA} → lakebase_wait_events ...")
_ensure_ddl(rm_conn, [
    """CREATE TABLE IF NOT EXISTS lakebase_wait_events (
        workspace_id      TEXT NOT NULL,
        project_id        TEXT DEFAULT '',
        project_name      TEXT DEFAULT '',
        branch_name       TEXT DEFAULT '',
        wait_class_name   TEXT DEFAULT 'unknown',
        wait_event_name   TEXT DEFAULT 'unknown',
        wait_event_count  BIGINT DEFAULT 0,
        wait_event_time   DOUBLE PRECISION DEFAULT 0,
        last_synced       TIMESTAMP WITH TIME ZONE DEFAULT NOW()
    )""",
    "CREATE INDEX IF NOT EXISTS idx_lbw_ws ON lakebase_wait_events (workspace_id)",
])
rm_counts["lakebase_wait_events"] = _mirror_full_refresh(
    rm_conn, "lakebase_wait_events", LB_WAIT_DELTA,
    """INSERT INTO lakebase_wait_events
       (workspace_id, project_id, project_name, branch_name, wait_class_name, wait_event_name,
        wait_event_count, wait_event_time, last_synced)
       VALUES %s""",
    lambda r: (r.workspace_id, r.project_id or "", r.project_name or "", r.branch_name or "",
               r.wait_class_name or "unknown", r.wait_event_name or "unknown",
               int(r.wait_event_count or 0), float(r.wait_event_time or 0), now),
    "Lakebase wait event",
)

# COMMAND ----------

# Lakebase cost per project/branch, pre-aggregated per fixed window (7 / 30 / 90 days).
LB_COST_PROJECT_DELTA = f"{CATALOG}.{SCHEMA}.lakebase_cost_by_project"
print(f"▸ Syncing {LB_COST_PROJECT_DELTA} → lakebase_cost_by_project ...")
_ensure_ddl(rm_conn, [
    """CREATE TABLE IF NOT EXISTS lakebase_cost_by_project (
        window_days     INT NOT NULL,
        workspace_id    TEXT NOT NULL,
        project_id      TEXT NOT NULL,
        branch_id       TEXT DEFAULT '',
        total_dbus      DOUBLE PRECISION DEFAULT 0,
        total_cost_usd  DOUBLE PRECISION DEFAULT 0,
        last_synced     TIMESTAMP WITH TIME ZONE DEFAULT NOW()
    )""",
    "CREATE INDEX IF NOT EXISTS idx_lbcp_ws ON lakebase_cost_by_project (workspace_id)",
    "CREATE INDEX IF NOT EXISTS idx_lbcp_project ON lakebase_cost_by_project (project_id)",
    "CREATE INDEX IF NOT EXISTS idx_lbcp_window ON lakebase_cost_by_project (window_days)",
])
rm_counts["lakebase_cost_by_project"] = _mirror_full_refresh(
    rm_conn, "lakebase_cost_by_project", LB_COST_PROJECT_DELTA,
    """INSERT INTO lakebase_cost_by_project
       (window_days, workspace_id, project_id, branch_id, total_dbus, total_cost_usd, last_synced)
       VALUES %s""",
    lambda r: (int(r.window_days), r.workspace_id, r.project_id, r.branch_id or "",
               float(r.total_dbus or 0), float(r.total_cost_usd or 0), now),
    "Lakebase cost by project",
)

rm_conn.close()

# COMMAND ----------

# MAGIC %md
# MAGIC ## Phase 7: Sync Billing (Delta → Lakebase)
# MAGIC
# MAGIC Mirrors the four billing tables populated by `09_discover_billing`:
# MAGIC - `billing_serving_daily`
# MAGIC - `billing_token_daily`
# MAGIC - `billing_product_daily`
# MAGIC - `billing_user_endpoint_daily`
# MAGIC
# MAGIC Also stamps `billing_cache_meta` so the app's `get_cache_status()` surfaces fresh `last_refreshed` timestamps.

# COMMAND ----------

BSD_TABLE  = f"{CATALOG}.{SCHEMA}.billing_serving_daily"
BTD_TABLE  = f"{CATALOG}.{SCHEMA}.billing_token_daily"
BPD_TABLE  = f"{CATALOG}.{SCHEMA}.billing_product_daily"
BUED_TABLE = f"{CATALOG}.{SCHEMA}.billing_user_endpoint_daily"
BUCD_TABLE = f"{CATALOG}.{SCHEMA}.billing_user_cost_daily"
BTAG_TABLE = f"{CATALOG}.{SCHEMA}.billing_cost_by_tag"
BEXT_TABLE = f"{CATALOG}.{SCHEMA}.billing_external_model_spend"

billing_conn = get_lakebase_connection()
bsd_count = 0
btd_count = 0
bpd_count = 0
bued_count = 0
bucd_count = 0
btag_count = 0
bext_count = 0

# Ensure billing tables (idempotent — also created by app's ensure_billing_tables on startup)
with billing_conn.cursor() as cur:
    for ddl in [
        """CREATE TABLE IF NOT EXISTS billing_serving_daily (
            usage_date    DATE          NOT NULL,
            workspace_id  TEXT          NOT NULL,
            endpoint_name TEXT          NOT NULL,
            sku_name      TEXT          NOT NULL DEFAULT '',
            total_dbus    NUMERIC(18,4) NOT NULL DEFAULT 0,
            total_cost_usd NUMERIC(18,4) NOT NULL DEFAULT 0,
            last_synced   TIMESTAMP WITH TIME ZONE DEFAULT NOW(),
            PRIMARY KEY (usage_date, workspace_id, endpoint_name, sku_name)
        )""",
        """CREATE TABLE IF NOT EXISTS billing_token_daily (
            usage_date       DATE    NOT NULL,
            workspace_id     TEXT    NOT NULL,
            endpoint_name    TEXT    NOT NULL,
            request_count    BIGINT  NOT NULL DEFAULT 0,
            input_tokens     BIGINT  NOT NULL DEFAULT 0,
            output_tokens    BIGINT  NOT NULL DEFAULT 0,
            avg_input_tokens NUMERIC(12,2) NOT NULL DEFAULT 0,
            avg_output_tokens NUMERIC(12,2) NOT NULL DEFAULT 0,
            last_synced      TIMESTAMP WITH TIME ZONE DEFAULT NOW(),
            PRIMARY KEY (usage_date, workspace_id, endpoint_name)
        )""",
        """CREATE TABLE IF NOT EXISTS billing_product_daily (
            usage_date              DATE          NOT NULL,
            workspace_id            TEXT          NOT NULL,
            billing_origin_product  TEXT          NOT NULL,
            total_dbus              NUMERIC(18,4) NOT NULL DEFAULT 0,
            total_cost_usd          NUMERIC(18,4) NOT NULL DEFAULT 0,
            last_synced             TIMESTAMP WITH TIME ZONE DEFAULT NOW(),
            PRIMARY KEY (usage_date, workspace_id, billing_origin_product)
        )""",
        """CREATE TABLE IF NOT EXISTS billing_user_endpoint_daily (
            usage_date     DATE    NOT NULL,
            workspace_id   TEXT    NOT NULL,
            endpoint_name  TEXT    NOT NULL,
            user_identity  TEXT    NOT NULL DEFAULT '',
            request_count  BIGINT  NOT NULL DEFAULT 0,
            input_tokens   BIGINT  NOT NULL DEFAULT 0,
            output_tokens  BIGINT  NOT NULL DEFAULT 0,
            last_synced    TIMESTAMP WITH TIME ZONE DEFAULT NOW(),
            PRIMARY KEY (usage_date, workspace_id, endpoint_name, user_identity)
        )""",
        """CREATE TABLE IF NOT EXISTS billing_user_cost_daily (
            usage_date     DATE          NOT NULL,
            workspace_id   TEXT          NOT NULL,
            endpoint_id    TEXT          NOT NULL DEFAULT '',
            endpoint_name  TEXT          NOT NULL DEFAULT '',
            run_by         TEXT          NOT NULL DEFAULT '',
            total_dbus     NUMERIC(18,4) NOT NULL DEFAULT 0,
            total_cost_usd NUMERIC(18,4) NOT NULL DEFAULT 0,
            last_synced    TIMESTAMP WITH TIME ZONE DEFAULT NOW(),
            PRIMARY KEY (usage_date, workspace_id, endpoint_id, run_by)
        )""",
        """CREATE TABLE IF NOT EXISTS billing_cost_by_tag (
            tag_key        TEXT          NOT NULL,
            tag_value      TEXT          NOT NULL,
            total_cost_usd NUMERIC(18,4) NOT NULL DEFAULT 0,
            last_synced    TIMESTAMP WITH TIME ZONE DEFAULT NOW(),
            PRIMARY KEY (tag_key, tag_value)
        )""",
        # billing_external_model_spend is workflow-OWNED (created here, not by the
        # app's ensure_billing_tables — like agent_tool_usage / agent_eval_scores).
        # The workflow therefore owns it and can TRUNCATE/INSERT freely with no
        # owner-side ALTER and no app-restart-before-discovery ordering dependency.
        # last_synced is in the CREATE, so no reconcile ALTER is needed below.
        """CREATE TABLE IF NOT EXISTS billing_external_model_spend (
            provider       TEXT          NOT NULL DEFAULT '',
            model          TEXT          NOT NULL DEFAULT '',
            endpoint_name  TEXT          NOT NULL DEFAULT '',
            call_count     BIGINT        NOT NULL DEFAULT 0,
            total_cost_usd NUMERIC(18,6) NOT NULL DEFAULT 0,
            last_seen      TEXT,
            last_synced    TIMESTAMP WITH TIME ZONE DEFAULT NOW(),
            PRIMARY KEY (provider, model, endpoint_name)
        )""",
        """CREATE TABLE IF NOT EXISTS billing_cache_meta (
            cache_key      TEXT PRIMARY KEY,
            last_refreshed TIMESTAMP WITH TIME ZONE,
            rows_loaded    INTEGER NOT NULL DEFAULT 0
        )""",
        "ALTER TABLE billing_cache_meta ADD COLUMN IF NOT EXISTS value_text TEXT",
        # ALTERs for tables that pre-existed without last_synced — CREATE TABLE
        # IF NOT EXISTS above is a no-op when the table already exists, so these
        # ADD COLUMN statements are needed to bring older schemas up to date.
        "ALTER TABLE billing_serving_daily        ADD COLUMN IF NOT EXISTS last_synced TIMESTAMP WITH TIME ZONE DEFAULT NOW()",
        "ALTER TABLE billing_token_daily          ADD COLUMN IF NOT EXISTS last_synced TIMESTAMP WITH TIME ZONE DEFAULT NOW()",
        "ALTER TABLE billing_product_daily        ADD COLUMN IF NOT EXISTS last_synced TIMESTAMP WITH TIME ZONE DEFAULT NOW()",
        "ALTER TABLE billing_user_endpoint_daily  ADD COLUMN IF NOT EXISTS last_synced TIMESTAMP WITH TIME ZONE DEFAULT NOW()",
        # Reconcile last_synced on billing_cost_by_tag when the workflow owns the
        # table. When the app SP owns it instead, this ALTER is permission-denied
        # (only the owner can ALTER) and rolled back harmlessly — the app's own
        # ensure_billing_tables runs the matching reconcile as the owner.
        "ALTER TABLE billing_cost_by_tag          ADD COLUMN IF NOT EXISTS last_synced TIMESTAMP WITH TIME ZONE DEFAULT NOW()",
        # (no billing_external_model_spend ALTER — workflow-owned, CREATE already has last_synced)
        "CREATE INDEX IF NOT EXISTS idx_bsd_ws  ON billing_serving_daily  (workspace_id)",
        "CREATE INDEX IF NOT EXISTS idx_btd_ws  ON billing_token_daily    (workspace_id)",
        "CREATE INDEX IF NOT EXISTS idx_bpd_ws  ON billing_product_daily  (workspace_id)",
        # Tried and dropped: a (product, date) covering index didn't speed up the
        # Overview's AI-products read. Remove it where a test run created it.
        "DROP INDEX IF EXISTS idx_bpd_product_date",
        "CREATE INDEX IF NOT EXISTS idx_bued_ws ON billing_user_endpoint_daily (workspace_id)",
        "CREATE INDEX IF NOT EXISTS idx_bucd_ws ON billing_user_cost_daily (workspace_id)",
        "CREATE INDEX IF NOT EXISTS idx_btag_key ON billing_cost_by_tag (tag_key)",
    ]:
        # Commit each statement independently: these are all idempotent
        # CREATE/ALTER/INDEX ... IF NOT EXISTS, so one failure must not poison
        # the shared transaction and silently roll back every later statement
        # (that is exactly how the billing_cost_by_tag `last_synced` ALTER got
        # dropped, leaving the sync INSERT to fail on a missing column).
        try:
            cur.execute(ddl)
            billing_conn.commit()
        except Exception as e:
            billing_conn.rollback()
            print(f"  DDL warning: {e}")


def _stamp_cache_meta(conn, cache_key: str, rows_loaded: int) -> None:
    """Update billing_cache_meta so the app's get_cache_status sees fresh timestamps."""
    try:
        with conn.cursor() as c:
            c.execute(
                """INSERT INTO billing_cache_meta (cache_key, last_refreshed, rows_loaded)
                   VALUES (%s, NOW(), %s)
                   ON CONFLICT (cache_key) DO UPDATE
                   SET last_refreshed = NOW(), rows_loaded = EXCLUDED.rows_loaded""",
                (cache_key, rows_loaded),
            )
            conn.commit()
    except Exception as exc:
        print(f"  ⚠️  cache_meta update failed for {cache_key}: {exc}")


def _sync_billing_full_refresh(conn, pg_table, delta_table, insert_sql, row_to_tuple, cache_key, label):
    """Read Delta first, then TRUNCATE + INSERT in one transaction.

    Committing TRUNCATE before collect()/insert used to leave the Lakebase
    table empty (and stamp cache_meta as fresh) when the insert side failed.
    ``pg_table`` is a hardcoded identifier, never user input.
    """
    count = 0
    try:
        conn.rollback()  # clear any aborted transaction from a prior block
        delta_rows = spark.read.table(delta_table).collect()
        values = [row_to_tuple(r) for r in delta_rows]
        count = len(values)
        if count == 0:
            # A zero-row Delta read is almost always an upstream hiccup, not a real
            # "usage went to zero" — and 09 now fails loud on failed/incomplete
            # queries, so a partial result never reaches here. Preserve the last-good
            # Lakebase table instead of TRUNCATE-ing it to empty, and do NOT stamp
            # cache_meta fresh (which would hide the gap). Self-heals next non-empty run.
            conn.rollback()
            print(f"  ⚠️  {pg_table}: Delta read returned 0 rows — preserving last-good table (skipped truncate + cache stamp)")
            return 0
        with conn.cursor() as cur:
            cur.execute(f"TRUNCATE TABLE {pg_table}")
            execute_values(cur, insert_sql, values, page_size=500)
        conn.commit()
    except Exception as exc:
        conn.rollback()
        print(f"  ⚠️  {pg_table} sync failed: {exc}")
        return 0
    print(f"  ✅ {count} {label} synced")
    _stamp_cache_meta(conn, cache_key, count)
    return count


# Sync billing_serving_daily
print(f"▸ Syncing {BSD_TABLE} → billing_serving_daily ...")
bsd_count = _sync_billing_full_refresh(
    billing_conn, "billing_serving_daily", BSD_TABLE,
    """INSERT INTO billing_serving_daily
       (usage_date, workspace_id, endpoint_name, sku_name, total_dbus, total_cost_usd, last_synced)
       VALUES %s
       ON CONFLICT (usage_date, workspace_id, endpoint_name, sku_name) DO UPDATE SET
           total_dbus = EXCLUDED.total_dbus,
           total_cost_usd = EXCLUDED.total_cost_usd,
           last_synced = NOW()""",
    lambda r: (r.usage_date, r.workspace_id, r.endpoint_name, r.sku_name or "",
               float(r.total_dbus or 0), float(r.total_cost_usd or 0), now),
    "serving_daily", "serving-cost rows",
)

# Sync billing_token_daily
print(f"▸ Syncing {BTD_TABLE} → billing_token_daily ...")
btd_count = _sync_billing_full_refresh(
    billing_conn, "billing_token_daily", BTD_TABLE,
    """INSERT INTO billing_token_daily
       (usage_date, workspace_id, endpoint_name, request_count,
        input_tokens, output_tokens, avg_input_tokens, avg_output_tokens, last_synced)
       VALUES %s
       ON CONFLICT (usage_date, workspace_id, endpoint_name) DO UPDATE SET
           request_count = EXCLUDED.request_count,
           input_tokens = EXCLUDED.input_tokens,
           output_tokens = EXCLUDED.output_tokens,
           avg_input_tokens = EXCLUDED.avg_input_tokens,
           avg_output_tokens = EXCLUDED.avg_output_tokens,
           last_synced = NOW()""",
    lambda r: (r.usage_date, r.workspace_id, r.endpoint_name,
               int(r.request_count or 0),
               int(r.input_tokens or 0), int(r.output_tokens or 0),
               float(r.avg_input_tokens or 0), float(r.avg_output_tokens or 0), now),
    "token_daily", "token-usage rows",
)

# Sync billing_product_daily (~4M rows for 12 months on a large account). Incremental runs
# replace only the changed days; a full refresh streams Delta in batches and replaces the
# table with DELETE + INSERT in one transaction (no TRUNCATE lock, readers keep the old
# rows until commit; the table may be app-owned, so no rename swap).
_bpd_row = lambda r: (r.usage_date, r.workspace_id, r.billing_origin_product,
                      float(r.total_dbus or 0), float(r.total_cost_usd or 0), now)
_BPD_COLS = ["usage_date", "workspace_id", "billing_origin_product", "total_dbus", "total_cost_usd"]
_BPD_MODE = _table_sync_mode(billing_conn, "billing_product_daily")
if _BPD_MODE == "incremental":
    bpd_count = _sync_window(billing_conn, BPD_TABLE, "billing_product_daily", _BPD_COLS,
                             BILLING_SYNC_CUTOFF, row_to_tuple=_bpd_row)
else:
    print(f"▸ Syncing {BPD_TABLE} → billing_product_daily (full, streamed) ...")
    bpd_count = 0
    try:
        billing_conn.rollback()
        _bpd_df = spark.read.table(BPD_TABLE)
        if _bpd_df.limit(1).count() == 0:
            print("  ⚠️  billing_product_daily: Delta is empty — preserving last-good table")
        else:
            _ins = (f"INSERT INTO billing_product_daily ({', '.join(_BPD_COLS)}, last_synced) VALUES %s")
            with billing_conn.cursor() as cur:
                cur.execute("DELETE FROM billing_product_daily")
                buf = []
                for r in _bpd_df.toLocalIterator():
                    buf.append(_bpd_row(r))
                    if len(buf) >= 5000:
                        execute_values(cur, _ins, buf, page_size=5000)
                        bpd_count += len(buf)
                        buf = []
                if buf:
                    execute_values(cur, _ins, buf, page_size=5000)
                    bpd_count += len(buf)
            billing_conn.commit()
            print(f"  ✅ {bpd_count} product-cost rows synced")
    except Exception as exc:
        billing_conn.rollback()
        bpd_count = 0
        print(f"  ⚠️  billing_product_daily sync failed (previous rows kept): {exc}")
if bpd_count:
    _stamp_cache_meta(billing_conn, "product_daily", bpd_count)
if _BPD_MODE == "full":
    _stamp_full_sync(billing_conn, "billing_product_daily", bpd_count)

# Sync billing_user_endpoint_daily
print(f"▸ Syncing {BUED_TABLE} → billing_user_endpoint_daily ...")
bued_count = _sync_billing_full_refresh(
    billing_conn, "billing_user_endpoint_daily", BUED_TABLE,
    """INSERT INTO billing_user_endpoint_daily
       (usage_date, workspace_id, endpoint_name, user_identity,
        request_count, input_tokens, output_tokens, last_synced)
       VALUES %s
       ON CONFLICT (usage_date, workspace_id, endpoint_name, user_identity) DO UPDATE SET
           request_count = EXCLUDED.request_count,
           input_tokens = EXCLUDED.input_tokens,
           output_tokens = EXCLUDED.output_tokens,
           last_synced = NOW()""",
    lambda r: (r.usage_date, r.workspace_id, r.endpoint_name,
               r.user_identity or "unknown",
               int(r.request_count or 0),
               int(r.input_tokens or 0), int(r.output_tokens or 0), now),
    "user_endpoint_daily", "user-endpoint rows",
)

# Sync billing_user_cost_daily (actual per-user $ — UAG v2 attribution)
print(f"▸ Syncing {BUCD_TABLE} → billing_user_cost_daily ...")
bucd_count = _sync_billing_full_refresh(
    billing_conn, "billing_user_cost_daily", BUCD_TABLE,
    """INSERT INTO billing_user_cost_daily
       (usage_date, workspace_id, endpoint_id, endpoint_name, run_by,
        total_dbus, total_cost_usd, last_synced)
       VALUES %s
       ON CONFLICT (usage_date, workspace_id, endpoint_id, run_by) DO UPDATE SET
           endpoint_name = EXCLUDED.endpoint_name,
           total_dbus = EXCLUDED.total_dbus,
           total_cost_usd = EXCLUDED.total_cost_usd,
           last_synced = NOW()""",
    lambda r: (r.usage_date, r.workspace_id, r.endpoint_id or "", r.endpoint_name or "",
               r.run_by or "unknown",
               float(r.total_dbus or 0), float(r.total_cost_usd or 0), now),
    "user_cost_daily", "user-cost rows",
)

# Sync billing_cost_by_tag (MODEL_SERVING $ attributed by custom_tag — window aggregate)
print(f"▸ Syncing {BTAG_TABLE} → billing_cost_by_tag ...")
btag_count = _sync_billing_full_refresh(
    billing_conn, "billing_cost_by_tag", BTAG_TABLE,
    """INSERT INTO billing_cost_by_tag
       (tag_key, tag_value, total_cost_usd, last_synced)
       VALUES %s
       ON CONFLICT (tag_key, tag_value) DO UPDATE SET
           total_cost_usd = EXCLUDED.total_cost_usd,
           last_synced = NOW()""",
    lambda r: (r.tag_key or "", r.tag_value or "", float(r.total_cost_usd or 0), now),
    "cost_by_tag", "cost-by-tag rows",
)

# Sync billing_external_model_spend (external LLM $ via Unity Gateway — window aggregate)
print(f"▸ Syncing {BEXT_TABLE} → billing_external_model_spend ...")
bext_count = _sync_billing_full_refresh(
    billing_conn, "billing_external_model_spend", BEXT_TABLE,
    """INSERT INTO billing_external_model_spend
       (provider, model, endpoint_name, call_count, total_cost_usd, last_seen, last_synced)
       VALUES %s
       ON CONFLICT (provider, model, endpoint_name) DO UPDATE SET
           call_count = EXCLUDED.call_count,
           total_cost_usd = EXCLUDED.total_cost_usd,
           last_seen = EXCLUDED.last_seen,
           last_synced = NOW()""",
    lambda r: (r.provider or "", r.model or "", r.endpoint_name or "",
               int(r.call_count or 0), float(r.total_cost_usd or 0), r.last_seen, now),
    "external_model_spend", "external-model-spend rows",
)

billing_conn.close()

# COMMAND ----------

# MAGIC %md
# MAGIC ## Phase 7: ensure app-managed tables
# MAGIC
# MAGIC `tool_registry` and `request_logs` are populated lazily by the deployed
# MAGIC app (Tools page discovery + per-request audit logging). The app's
# MAGIC startup hook tries to `CREATE TABLE IF NOT EXISTS` these on first boot,
# MAGIC but the app's service principal does not always have Lakebase DDL
# MAGIC privileges — when it doesn't, the failure is swallowed in a daemon
# MAGIC thread and the Tools page renders empty with a 500 from `/tools/overview`.
# MAGIC
# MAGIC The workflow run-as identity is `databricks_superuser`, so DDL here is
# MAGIC always safe. Creating the tables upfront makes the app independent of
# MAGIC its own DDL grants.

# COMMAND ----------

print("\n" + "═" * 70)
print("Phase 7: app-managed tables (tool_registry, request_logs, agent_registry, model_registry, gateway_budgets)")
print("═" * 70)

_app_ddls = [
    """CREATE TABLE IF NOT EXISTS tool_registry (
        tool_id         TEXT PRIMARY KEY,
        name            TEXT NOT NULL,
        type            TEXT NOT NULL,
        sub_type        TEXT,
        endpoint_name   TEXT,
        catalog_name    TEXT,
        schema_name     TEXT,
        description     TEXT,
        status          TEXT,
        config          JSONB,
        last_synced     TIMESTAMP WITH TIME ZONE DEFAULT NOW()
    )""",
    "CREATE INDEX IF NOT EXISTS idx_tr_type ON tool_registry (type)",
    """CREATE TABLE IF NOT EXISTS request_logs (
        request_id      TEXT PRIMARY KEY,
        agent_id        TEXT,
        model_id        TEXT,
        user_id         TEXT,
        timestamp       TIMESTAMP WITH TIME ZONE DEFAULT NOW(),
        query_text      TEXT,
        response_text   TEXT,
        latency_ms      NUMERIC(12,2),
        status_code     INTEGER,
        input_tokens    INTEGER DEFAULT 0,
        output_tokens   INTEGER DEFAULT 0,
        cost_usd        NUMERIC(12,6) DEFAULT 0,
        error_message   TEXT,
        endpoint_type   TEXT
    )""",
    "CREATE INDEX IF NOT EXISTS idx_rl_agent ON request_logs (agent_id)",
    "CREATE INDEX IF NOT EXISTS idx_rl_ts    ON request_logs (timestamp DESC)",
    "CREATE INDEX IF NOT EXISTS idx_rl_user  ON request_logs (user_id)",
    # ── agent_registry / model_registry / gateway_budgets ──────────────────
    # App-managed registries. Canonical definition is backend/app_schema.py
    # (APP_REGISTRY_DDL), shared by the app + setup_lakebase_tables.py. This
    # notebook runs on a separate cluster and can't import that module, so these
    # are kept intentionally identical — KEEP IN SYNC with backend/app_schema.py.
    # Ensuring them here lets the smoke check assert them as EXPECTED even when the
    # app hasn't started yet (a fresh, workflow-first deploy).
    """CREATE TABLE IF NOT EXISTS agent_registry (
        agent_id        VARCHAR(255) PRIMARY KEY,
        name            VARCHAR(255) NOT NULL,
        type            VARCHAR(50)  NOT NULL,
        description     TEXT,
        endpoint_name   VARCHAR(255),
        endpoint_type   VARCHAR(50),
        endpoint_status VARCHAR(50),
        app_id          VARCHAR(255),
        app_url         VARCHAR(500),
        version         VARCHAR(50),
        created_at      TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
        updated_at      TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
        created_by      VARCHAR(255),
        tags            JSONB,
        config          JSONB,
        is_active       BOOLEAN DEFAULT TRUE
    )""",
    "CREATE INDEX IF NOT EXISTS idx_agent_registry_type   ON agent_registry(type)",
    "CREATE INDEX IF NOT EXISTS idx_agent_registry_status ON agent_registry(endpoint_status)",
    "CREATE INDEX IF NOT EXISTS idx_agent_registry_active ON agent_registry(is_active)",
    """CREATE TABLE IF NOT EXISTS model_registry (
        model_id      VARCHAR(255) PRIMARY KEY,
        name          VARCHAR(255) NOT NULL,
        version       VARCHAR(50)  NOT NULL,
        model_uri     VARCHAR(500),
        model_type    VARCHAR(50),
        endpoint_name VARCHAR(255),
        endpoint_type VARCHAR(50),
        status        VARCHAR(50),
        created_at    TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
        metrics       JSONB,
        tags          JSONB
    )""",
    "CREATE INDEX IF NOT EXISTS idx_model_registry_name ON model_registry(name)",
    """CREATE TABLE IF NOT EXISTS gateway_budgets (
        budget_id        VARCHAR(36) PRIMARY KEY,
        principal        VARCHAR(255) NOT NULL,
        principal_type   VARCHAR(32)  NOT NULL,
        endpoint_name    VARCHAR(255),
        workspace_id     VARCHAR(64),
        budget_tokens    BIGINT NOT NULL,
        period           VARCHAR(16) NOT NULL DEFAULT 'month',
        alert_at_percent INTEGER NOT NULL DEFAULT 80,
        is_active        BOOLEAN NOT NULL DEFAULT TRUE,
        created_by       VARCHAR(255) NOT NULL,
        created_at       TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
        updated_at       TIMESTAMP DEFAULT CURRENT_TIMESTAMP
    )""",
    "CREATE INDEX IF NOT EXISTS idx_gateway_budgets_principal ON gateway_budgets(principal)",
    "CREATE INDEX IF NOT EXISTS idx_gateway_budgets_endpoint  ON gateway_budgets(endpoint_name) WHERE endpoint_name IS NOT NULL",
    "CREATE INDEX IF NOT EXISTS idx_gateway_budgets_active    ON gateway_budgets(is_active) WHERE is_active = TRUE",
]

app_conn = get_lakebase_connection()
for ddl in _app_ddls:
    try:
        with app_conn.cursor() as cur:
            cur.execute(ddl)
        app_conn.commit()
        print(f"  ✅ {ddl.split()[2:5]}")
    except Exception as e:
        app_conn.rollback()
        print(f"  ⚠️  DDL warning: {e}")
app_conn.close()
print("  Phase 7 complete")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Final Summary

# COMMAND ----------

result = {
    "status": "success",
    **agent_result,
    "observability_experiments": exp_count,
    "observability_runs": run_count,
    "observability_traces": trace_count,
    "observability_trace_details": trace_detail_count,
    "traces_from_delta_default": delta_trace_count,
    "traces_from_delta_uc_otel": delta_uc_trace_count,
    "trace_details_from_delta_default": delta_detail_count,
    "trace_details_from_delta_uc_otel": delta_uc_detail_count,
    "vs_endpoints": vs_ep_count,
    "vs_indexes": vs_idx_count,
    "lakebase_instances": lb_inst_count,
    "lakebase_uc_catalogs": lb_uc_catalogs_count,
    "uc_skills_inventory": uc_skills_count,
    "gateway_guardrail_policies": guardrail_policies_count,
    "kb_billing_vs": vs_billing_count,
    "kb_billing_lakebase": lb_billing_count,
    "ua_daily_rows": ua_daily_count,
    "ua_heatmap_rows": ua_heatmap_count,
    "gw_daily_rows": gw_daily_count,
    "gw_hourly_rows": gw_hourly_count,
    "uag_usage_rows": uag_count,
    "vs_index_usage_rows": rm_counts["vs_index_usage"],
    "vs_index_caller_rows": rm_counts["vs_index_callers"],
    "lakebase_health_rows": rm_counts["lakebase_health"],
    "lakebase_wait_event_rows": rm_counts["lakebase_wait_events"],
    "lakebase_cost_by_project_rows": rm_counts["lakebase_cost_by_project"],
    "billing_serving_daily_rows": bsd_count,
    "billing_token_daily_rows": btd_count,
    "billing_product_daily_rows": bpd_count,
    "billing_user_endpoint_daily_rows": bued_count,
    "billing_user_cost_daily_rows": bucd_count,
    "billing_cost_by_tag_rows": btag_count,
    "billing_external_model_spend_rows": bext_count,
    "synced_at": datetime.now(timezone.utc).isoformat(),
}
# Tables created during this run are handed over too.
_shared_owner_pass("end")
result["shared_owner"] = _SHARED_OWNER_REPORTS

print(json.dumps(result, indent=2))
dbutils.notebook.exit(json.dumps(result))

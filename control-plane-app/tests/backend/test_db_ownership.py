"""Shared owner role for Lakebase tables (fixes 'must be owner' 42501 noise)."""
from psycopg2 import sql

from backend.services import db_ownership as o


class FakeCursor:
    """Answers queries by substring; records every statement (Composed → repr)."""

    def __init__(self, answers, fail_on=()):
        self.answers, self.fail_on, self.log, self._last = answers, fail_on, [], None

    def execute(self, query, params=None):
        text = repr(query) if isinstance(query, sql.Composable) else query
        self.log.append((text, params))
        if any(f in text for f in self.fail_on):
            raise RuntimeError("permission denied")
        # first matching key wins: list specific keys before generic ones
        self._last = next((v for k, v in self.answers if k in text), None)
        if callable(self._last):
            self._last = self._last(params)

    def fetchone(self):
        return self._last[0] if self._last else None

    def fetchall(self):
        return self._last or []

    def close(self):
        pass


class FakeConn:
    def __init__(self, cur):
        self.cur, self.commits, self.rollbacks = cur, 0, 0

    def cursor(self):
        return self.cur

    def commit(self):
        self.commits += 1

    def rollback(self):
        self.rollbacks += 1


def test_app_side_skips_until_the_job_creates_the_role():
    cur = FakeCursor([("FROM pg_roles WHERE rolname", [])])
    rep = o.ensure_shared_owner(FakeConn(cur), grant_members=False)
    assert rep["skipped"].startswith("role does not exist")
    assert not any("CREATE ROLE" in q for q, _ in cur.log)


def test_job_side_creates_role_adds_owners_and_hands_over_its_tables():
    cur = FakeCursor([
        ("SELECT c.relname, c.relkind", [("billing_cost_by_tag", "r"), ("v_spend", "v")]),
        ("FROM pg_roles WHERE rolname", []),
        ("current_schema()", [("public",)]),
        ("SELECT DISTINCT pg_get_userbyid", [("app-sp-uuid",), ("me@x.com",)]),
        ("SELECT current_user", [("me@x.com",)]),
        ("pg_has_role(%s", lambda p: [(False,)]),                 # nobody is a member yet
        ("pg_has_role(current_user", [(True,)]),                  # inherits after the grants
    ])
    conn = FakeConn(cur)
    rep = o.ensure_shared_owner(conn, grant_members=True)
    stmts = [q for q, _ in cur.log]
    assert rep["created"] and rep["members_added"] == ["app-sp-uuid", "me@x.com"]
    assert rep["handed_over"] == 2 and rep["skipped"] is None
    assert any("CREATE ROLE" in q and "acp_owner" in q for q in stmts)
    assert any("ALTER" in q and "VIEW" in q and "v_spend" in q for q in stmts)
    assert not any("REASSIGN" in q for q in stmts)   # would move the database itself too


def test_fails_open_when_role_cannot_be_created():
    cur = FakeCursor([("FROM pg_roles WHERE rolname", [])], fail_on=("CREATE ROLE",))
    conn = FakeConn(cur)
    rep = o.ensure_shared_owner(conn, grant_members=True)
    assert rep["skipped"].startswith("cannot create role") and conn.rollbacks == 1


def test_one_bad_table_does_not_stop_the_rest():
    cur = FakeCursor([
        ("SELECT c.relname, c.relkind", [("a", "r"), ("b", "r")]),
        ("FROM pg_roles WHERE rolname", [(1,)]),
        ("current_schema()", [("public",)]),
        ("pg_has_role(current_user", [(True,)]),
    ], fail_on=("Identifier('a')",))
    rep = o.ensure_shared_owner(FakeConn(cur), grant_members=False)
    assert rep["handed_over"] == 1


def test_no_handover_when_membership_does_not_inherit():
    cur = FakeCursor([
        ("SELECT c.relname, c.relkind", [("a", "r")]),
        ("FROM pg_roles WHERE rolname", [(1,)]),
        ("current_schema()", [("public",)]),
        ("pg_has_role(current_user", [(False,)]),     # member without INHERIT
    ])
    rep = o.ensure_shared_owner(FakeConn(cur), grant_members=False)
    assert rep["handed_over"] == 0 and "inherit" in rep["skipped"]
    assert not any("ALTER" in q for q, _ in cur.log)


def test_pg16_grants_membership_with_inherit_even_if_already_member():
    cur = FakeCursor([
        ("SELECT c.relname, c.relkind", []),
        ("FROM pg_roles WHERE rolname", [(1,)]),
        ("current_schema()", [("public",)]),
        ("SHOW server_version_num", [("160004",)]),
        ("SHOW server_version", [("16.4",)]),
        ("SELECT DISTINCT pg_get_userbyid", [("app-sp",)]),
        ("SELECT current_user", [("me@x.com",)]),
        ("pg_has_role(%s", [(False,)]),              # member, but rights not inherited
        ("pg_has_role(current_user", [(True,)]),
    ])
    rep = o.ensure_shared_owner(FakeConn(cur), grant_members=True)
    grants = [q for q, _ in cur.log if "GRANT" in q and "INHERIT TRUE" in q]
    assert len(grants) == 2 and rep["pg_version"] == "16.4"

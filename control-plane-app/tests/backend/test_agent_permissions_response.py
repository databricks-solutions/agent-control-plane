"""/agents/with-permissions — large lists come back gzipped and unchanged."""
from unittest.mock import patch

CACHE = "backend.services.agent_permissions_cache"


def _rows(n):
    return [{"agent_id": str(i), "name": f"Agent {i}", "type": "genie_space", "endpoint_name": f"ep-{i}",
             "is_cross_workspace": True, "workspace_active": True, "workspace_id": "123",
             "acl": [{"principal": "ana@example.com", "permissions": [{"permission_level": "CAN_RUN"}]}] if i == 0 else [],
             "last_refreshed": "2026-12-08T10:00:00+00:00"} for i in range(n)]


def test_with_permissions_list_is_gzipped_and_intact(app_client):
    rows = _rows(2000)
    with patch("backend.api.agents.get_allowed_workspace_ids", return_value=None), \
         patch(f"{CACHE}.get_cache_status", return_value={"total": 2000, "last_refreshed": None}), \
         patch(f"{CACHE}.get_cached_agent_permissions", return_value=rows) as cached:
        r = app_client.get("/api/v1/agents/with-permissions", headers={"Accept-Encoding": "gzip"})
    assert r.status_code == 200
    assert r.headers.get("content-encoding") == "gzip"
    assert r.json() == rows  # the client decompresses; content is unchanged
    cached.assert_called_once_with(allowed_workspace_ids=None)


def test_responses_are_plain_for_clients_without_gzip(app_client):
    r = app_client.get("/api/v1", headers={"Accept-Encoding": "identity"})
    assert r.status_code == 200 and "content-encoding" not in r.headers
    assert r.json()["message"] == "AI Control Plane API"


def test_remote_token_is_exchanged_once_per_workspace_and_refusals_are_remembered():
    from unittest.mock import MagicMock
    from backend.services import agent_permissions_cache as apc
    refused = MagicMock(status_code=403)
    tokens = {}
    with patch.object(apc.httpx, "post", return_value=refused) as post, \
         patch("backend.services.workspace_registry.get_workspace_host", return_value="https://a.cloud.databricks.com"), \
         patch("backend.services.workspace_registry.is_valid_workspace_host", return_value=True), \
         patch.dict("os.environ", {"DATABRICKS_CLIENT_ID": "id", "DATABRICKS_CLIENT_SECRET": "s"}):
        for i in range(50):
            assert apc._fetch_remote_acl("111", f"ep-{i}", "serving_endpoint", "llm", tokens) == []
    assert post.call_count == 1
    assert tokens == {"https://a.cloud.databricks.com": ""}


def _fake_pool(cursor):
    from contextlib import contextmanager
    from unittest.mock import MagicMock
    conn = MagicMock()
    conn.cursor.return_value.__enter__.return_value = cursor

    @contextmanager
    def get_connection():
        yield conn
    return conn, get_connection


def _refresh_with(agents, conn_ctx, execute_values):
    from backend.services import agent_permissions_cache as apc
    with patch("backend.services.discovery_service.get_all_agents_merged", return_value=agents), \
         patch("backend.services.discovery_service._get_current_workspace_id", return_value="1"), \
         patch.object(apc, "execute_query", return_value=[]), \
         patch("backend.services.workspace_registry.get_workspace_host", return_value=""), \
         patch("backend.database.DatabasePool.get_connection", conn_ctx), \
         patch("psycopg2.extras.execute_values", execute_values):
        apc.refresh_agent_permissions()


def test_refresh_replaces_the_cache_in_one_transaction_one_row_per_agent():
    from unittest.mock import MagicMock
    cur = MagicMock()
    conn, ctx = _fake_pool(cur)
    ev = MagicMock()
    agents = [{"agent_id": "a", "name": "A", "workspace_id": "2"},
              {"agent_id": "a", "name": "A again", "workspace_id": "2"},
              {"agent_id": "b", "name": "B", "workspace_id": "2"}]
    _refresh_with(agents, ctx, ev)
    cur.execute.assert_called_once_with("DELETE FROM agent_permissions_cache")
    values = ev.call_args.args[2]
    assert [v[0] for v in values] == ["a", "b"] and values[0][1] == "A again"
    conn.commit.assert_called_once()
    conn.rollback.assert_not_called()


def test_a_failed_write_rolls_back_and_keeps_the_previous_cache():
    from unittest.mock import MagicMock
    cur = MagicMock()
    conn, ctx = _fake_pool(cur)
    _refresh_with([{"agent_id": "a", "name": "A", "workspace_id": "2"}], ctx,
                  MagicMock(side_effect=Exception("statement timeout")))
    conn.rollback.assert_called_once()
    conn.commit.assert_not_called()


def test_a_refused_workspace_is_not_asked_again_for_a_day():
    import time
    from unittest.mock import MagicMock
    from backend.services import agent_permissions_cache as apc
    apc._refused_until.clear()
    host = "https://a.cloud.databricks.com"
    env = {"DATABRICKS_CLIENT_ID": "id", "DATABRICKS_CLIENT_SECRET": "s"}
    with patch.object(apc.httpx, "post", return_value=MagicMock(status_code=403)) as post, \
         patch("backend.services.workspace_registry.get_workspace_host", return_value=host), \
         patch("backend.services.workspace_registry.is_valid_workspace_host", return_value=True), \
         patch.dict("os.environ", env):
        tokens = apc._known_refusals()
        apc._fetch_remote_acl("111", "ep", "serving_endpoint", "llm", tokens)
        apc._remember_refusals(tokens)
        assert post.call_count == 1
        tokens = apc._known_refusals()                       # next refresh, same day
        apc._fetch_remote_acl("111", "ep", "serving_endpoint", "llm", tokens)
        assert post.call_count == 1                          # not asked again
        apc._refused_until[host] = time.time() - 1           # a day later
        tokens = apc._known_refusals()
        apc._fetch_remote_acl("111", "ep", "serving_endpoint", "llm", tokens)
        assert post.call_count == 2
    apc._refused_until.clear()


def test_a_workspace_that_grants_a_token_is_forgotten_as_refused():
    import time
    from backend.services import agent_permissions_cache as apc
    apc._refused_until.clear()
    apc._refused_until["https://b.cloud.databricks.com"] = time.time() + 999
    apc._remember_refusals({"https://b.cloud.databricks.com": "tok"})
    assert apc._refused_until == {}


def _page(counts, rows=(), **kw):
    from backend.services import agent_permissions_cache as apc
    with patch.object(apc, "maybe_refresh_in_background"), \
         patch.object(apc, "execute_one", return_value=counts) as one, \
         patch.object(apc, "execute_query", return_value=list(rows)) as q:
        out = apc.get_agent_permissions_page(**kw)
    return out, one, q


def test_page_filters_sorts_and_pages_in_sql():
    rows = [{"agent_id": "a", "name": "A", "acl": '[{"principal": "x"}]', "last_refreshed": None}]
    out, one, q = _page({"matched": 25, "total": 14000, "types": ["genie_space", "custom_app"]}, rows,
                        search="50%_off", agent_type="genie_space", ws_filter="offline",
                        sort="acl_count", desc=True, page=1, page_size=10)
    sql, params = q.call_args.args
    assert "name ILIKE %s" in sql and "type = %s" in sql and "workspace_active = FALSE" in sql
    assert "ORDER BY jsonb_array_length(COALESCE(acl, '[]'::jsonb)) DESC" in sql
    assert params[0] == "%50\\%\\_off%" and params[-2:] == (10, 10)          # LIKE wildcards escaped
    assert out["matched"] == 25 and out["total"] == 14000 and out["page"] == 1
    assert out["types"] == ["custom_app", "genie_space"] and out["agents"][0]["acl"] == [{"principal": "x"}]


def test_page_is_clamped_to_the_last_page_and_scoped():
    out, one, q = _page({"matched": 12, "total": 12, "types": []}, allowed_workspace_ids=["7"],
                        page=9, page_size=10)
    sql, params = q.call_args.args
    assert out["page"] == 1 and params[-1] == 10                              # offset of page 1
    assert "workspace_id = ANY(%s)" in sql and ["7"] in list(params)
    assert "workspace_id = ANY(%s)" in one.call_args.args[0]


def test_page_for_a_caller_without_access_skips_the_db():
    out, one, q = _page({}, allowed_workspace_ids=[])
    assert out["agents"] == [] and out["total"] == 0
    one.assert_not_called() and q.assert_not_called()


def test_route_pages_when_asked_and_keeps_the_full_list_otherwise(app_client):
    with patch("backend.api.agents.get_allowed_workspace_ids", return_value=None), \
         patch(f"{CACHE}.get_cache_status", return_value={"total": 5, "last_refreshed": None}), \
         patch(f"{CACHE}.get_agent_permissions_page", return_value={"agents": [], "matched": 0}) as pg, \
         patch(f"{CACHE}.get_cached_agent_permissions", return_value=[{"agent_id": "a"}]) as full:
        r1 = app_client.get("/api/v1/agents/with-permissions",
                            params={"page": 2, "page_size": 25, "search": "x", "sort": "type", "dir": "desc"})
        r2 = app_client.get("/api/v1/agents/with-permissions")
    assert r1.json() == {"agents": [], "matched": 0}
    kw = pg.call_args.kwargs
    assert kw["page"] == 2 and kw["page_size"] == 25 and kw["search"] == "x" and kw["sort"] == "type" and kw["desc"]
    assert r2.json() == [{"agent_id": "a"}] and full.called

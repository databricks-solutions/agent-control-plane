"""Unity Gateway services hub (get_gateway_services) + generalized UC grants."""
from datetime import datetime, timezone
from unittest.mock import patch


def _inv(name, stype="MODEL_SERVICE", **kw):
    row = {"full_name": name, "service_type": stype, "owner": "o", "comment": "", "supported_api_types": "a,b",
           "provider_type": "", "source_connection": "", "destinations": "", "rate_limit_count": 0,
           "rate_limits": "", "inference_table": "", "inference_table_enabled": None, "update_time": None,
           "discovered_at": datetime(2026, 10, 27, tzinfo=timezone.utc)}
    row.update(kw)
    return row


def _use(name, stype="MODEL_SERVICE", req=100, err=5, thr=2):
    return {"service_name": name, "service_type": stype, "request_count": req, "error_count": err,
            "throttled_count": thr, "unique_users": 3, "input_tokens": 10, "output_tokens": 20,
            "p50_latency_ms": 100, "p95_latency_ms": 900, "max_event_time": "2026-10-27"}


def test_merges_inventory_with_traffic_and_traffic_only_services():
    from backend.services import gateway_service as g
    inv = [_inv("cat.sch.m1", rate_limits='[{"key":"RATE_LIMIT_KEY_SERVICE","requests":"300"}]',
                inference_table="cat.sch.m1_payload", inference_table_enabled=True),
           _inv("system.ai.slack", "MCP_SERVICE")]
    use = [_use("cat.sch.m1"), _use("cat.sch.unlisted", req=50, err=0, thr=0)]
    # inventory, guardrail policies, the daily_synced() probe, then the daily traffic
    with patch("backend.database.execute_query", side_effect=[inv, [], [{"x": 1}], use]):
        out = g.get_gateway_services(allowed_workspace_ids=None)

    by = {s["full_name"]: s for s in out["services"]}
    m1 = by["cat.sch.m1"]
    assert m1["request_count"] == 100 and m1["error_rate"] == 5.0 and m1["throttled_count"] == 2
    assert m1["rate_limits"] == [{"key": "RATE_LIMIT_KEY_SERVICE", "requests": "300"}]
    assert m1["supported_api_types"] == ["a", "b"] and m1["in_inventory"] is True
    assert by["system.ai.slack"]["request_count"] is None          # no usage → None, not 0
    assert by["cat.sch.unlisted"]["in_inventory"] is False          # traffic-only service still shown
    assert out["services"][0]["full_name"] == "cat.sch.m1"          # sorted by traffic
    t = out["totals"]
    assert t["services"] == 3 and t["by_type"]["MCP_SERVICE"] == 1
    assert t["with_rate_limits"] == 1 and t["with_inference_table"] == 1 and t["throttled"] == 1
    assert out["traffic_visible"] is True and out["as_of"].startswith("2026-10-27")


def test_scoped_caller_gets_inventory_but_no_traffic():
    from backend.services import gateway_service as g
    with patch("backend.database.execute_query", side_effect=[[_inv("cat.sch.m1")], []]) as q:
        out = g.get_gateway_services(allowed_workspace_ids=["ws1"])
    sqls = [c.args[0] for c in q.call_args_list]
    assert not any("uag_service" in s for s in sqls)               # usage table never read
    assert out["traffic_visible"] is False
    assert out["services"][0]["request_count"] is None


def _pol(pid, scope_type, scope_name, target="MCP_SERVICE", mode="ENFORCE"):
    return {"policy_id": pid, "policy_name": pid, "scope_type": scope_type, "scope_name": scope_name,
            "for_securable_type": target, "mode": mode, "phases": "PRE_CALL", "rank": 1,
            "guardrail": "custom: c.s.fn", "managed_by": "CUSTOMER", "comment": "", "updated_at": None}


def test_suspended_and_guardrail_coverage():
    from backend.services import gateway_service as g
    inv = [_inv("cat.sch.mcp1", "MCP_SERVICE", suspended=True),
           _inv("cat.other.mcp2", "MCP_SERVICE"),
           _inv("cat.sch.m1", "MODEL_SERVICE")]
    pols = [_pol("schema-mcp", "SCHEMA", "cat.sch"),                  # cat.sch.mcp1 only (type filter)
            _pol("svc", "MCP_SERVICE", "cat.other.mcp2"),             # one service
            _pol("ms-any", "METASTORE", "", target=""),               # everything
            _pol("catalog-prefix", "CATALOG", "ca")]                  # "ca" must not match "cat."
    with patch("backend.database.execute_query", side_effect=[inv, pols, [{"x": 1}], []]):
        out = g.get_gateway_services(allowed_workspace_ids=None)
    by = {s["full_name"]: {p["policy_id"] for p in s["guardrail_policies"]} for s in out["services"]}
    assert by == {"cat.sch.mcp1": {"schema-mcp", "ms-any"}, "cat.other.mcp2": {"svc", "ms-any"},
                  "cat.sch.m1": {"ms-any"}}
    assert out["totals"]["suspended"] == 1 and out["totals"]["with_guardrail_policy"] == 3
    counts = {p["policy_id"]: p["services"] for p in out["guardrail_policies"]}
    assert counts == {"schema-mcp": 1, "svc": 1, "ms-any": 3, "catalog-prefix": 0}


def test_unreadable_policies_mean_unknown_not_uncovered():
    from backend.services import gateway_service as g

    def q(sql, *a, **k):
        if "gateway_guardrail_policies" in sql:
            raise Exception("relation does not exist")
        if "gateway_services_inventory" in sql:
            return [_inv("cat.sch.m1")]
        return []
    with patch("backend.database.execute_query", side_effect=q):
        out = g.get_gateway_services(allowed_workspace_ids=None)
    assert out["guardrail_policies"] is None and out["totals"]["with_guardrail_policy"] is None
    assert out["services"][0]["guardrail_policies"] is None and out["services"][0]["suspended"] is False


def test_missing_tables_degrade_to_empty():
    from backend.services import gateway_service as g
    with patch("backend.database.execute_query", side_effect=Exception("relation does not exist")):
        out = g.get_gateway_services(allowed_workspace_ids=None)
    assert out["services"] == [] and out["totals"]["services"] == 0


def test_bad_rate_limit_json_is_tolerated():
    from backend.services import gateway_service as g
    with patch("backend.database.execute_query", side_effect=[[_inv("cat.sch.m1", rate_limits="{not json")], []]):
        out = g.get_gateway_services(allowed_workspace_ids=None)
    assert out["services"][0]["rate_limits"] == []


class TestServiceGrants:
    """gateway_service's service-grant entry points delegate to grants_service."""

    def test_service_type_maps_to_grants_kind(self):
        from backend.services import gateway_service as g
        with patch("backend.services.grants_service.get_grants", return_value={"grants": []}) as get:
            g.get_service_grants("system.ai.slack", "MCP_SERVICE", user_token="tok")
        assert get.call_args.args == ("mcp_service", "system.ai.slack", "tok")

    def test_unknown_type(self):
        from backend.services import gateway_service as g
        assert "unknown service type" in g.get_service_grants("a.b.c", "TABLE")["error"]

    def test_model_service_write_delegates(self):
        from backend.services import gateway_service as g
        with patch("backend.services.grants_service.update_grants", return_value={"ok": True, "via": "user"}) as up:
            assert g.set_model_service_grant("a.b.c", "u@x.com", ["EXECUTE"], [], user_token="tok")["ok"]
        assert up.call_args.args == ("model_service", "a.b.c", "u@x.com", ["EXECUTE"], [], "tok")


def test_legacy_route_aliases_still_resolve(app_client):
    """Old /uag-v2-* paths must keep working for frontends cached mid-deploy."""
    with patch("backend.services.gateway_service.get_unity_usage", return_value={"ok": 1}), \
         patch("backend.services.gateway_service.get_unity_timeseries", return_value={"ok": 2}):
        for path, val in (("/api/v1/gateway/uag-v2-usage", 1), ("/api/v1/gateway/unity-usage", 1),
                          ("/api/v1/gateway/uag-v2-timeseries", 2), ("/api/v1/gateway/unity-timeseries", 2)):
            r = app_client.get(path)
            assert r.status_code == 200 and r.json() == {"ok": val}, path


def test_services_route_passes_caller_scope(app_client):
    """Route wiring: a scoped caller's allow-list reaches the service → no traffic."""
    with patch("backend.api.gateway.get_allowed_workspace_ids", return_value=["ws1"]), \
         patch("backend.database.execute_query", return_value=[]) as q:
        r = app_client.get("/api/v1/gateway/services")
    assert r.status_code == 200
    assert r.json()["traffic_visible"] is False
    # inventory + guardrail policies only — account-wide usage never read
    assert not any("uag_service" in c.args[0] for c in q.call_args_list)


class TestSystemSqlChunking:
    """INLINE statement results are paged; reading only chunk 0 silently truncated
    large results. _execute_system_sql must follow next_chunk_index."""

    class _Api:
        def __init__(self, fail_chunk=False):
            self.fail_chunk, self.paths = fail_chunk, []

        def do(self, method, path, body=None):
            self.paths.append(path)
            if method == "POST":
                return {"statement_id": "s1", "status": {"state": "SUCCEEDED"},
                        "manifest": {"schema": {"columns": [{"name": "a"}]}, "total_row_count": 3},
                        "result": {"data_array": [[1]], "next_chunk_index": 1}}
            if self.fail_chunk:
                raise RuntimeError("chunk fetch failed")
            if path.endswith("/chunks/1"):
                return {"data_array": [[2]], "next_chunk_index": 2}
            return {"data_array": [[3]]}

    def _run(self, api):
        from types import SimpleNamespace
        from backend.services import gateway_service as g
        with patch.object(g, "_get_workspace_client", return_value=SimpleNamespace(api_client=api)), \
             patch.object(g, "_find_warehouse_id", return_value="wh"):
            return g._execute_system_sql("SELECT a")

    def test_follows_all_chunks(self):
        api = self._Api()
        assert self._run(api) == [{"a": 1}, {"a": 2}, {"a": 3}]
        assert api.paths[1:] == ["/api/2.0/sql/statements/s1/result/chunks/1",
                                 "/api/2.0/sql/statements/s1/result/chunks/2"]

    def test_failed_chunk_returns_nothing_not_partial(self):
        assert self._run(self._Api(fail_chunk=True)) == []

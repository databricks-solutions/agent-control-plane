"""Retrieval insights: throttling split, spend vs usage, caller mix."""
from unittest.mock import patch

from backend.services import vector_search_service as v


def _fake(responses):
    """execute_query stub: returns the first response whose key appears in the SQL."""
    def run(sql, params=None):
        for key, rows in responses:
            if key in sql:
                return rows
        return []
    return run


def test_reliability_splits_throttling_from_other_errors():
    rows = [
        ("GROUP BY usage_date ORDER BY", [
            {"usage_date": "2026-11-01", "requests": 100, "queries": 90, "throttled": 8, "errors": 10},
            {"usage_date": "2026-11-02", "requests": 50, "queries": 50, "throttled": 0, "errors": 1},
        ]),
        ("vs_errors_daily", [{"status_code": 429, "action": "queryVectorIndex", "error_count": 8}]),
        ("GROUP BY workspace_id", [{"workspace_id": "w1", "requests": 150, "throttled": 8, "errors": 11}]),
    ]
    with patch.object(v, "execute_query", _fake(rows)):
        out = v.get_vs_reliability(30)
    assert [d["other_errors"] for d in out["daily"]] == [2, 1]
    assert out["totals"] == {"requests": 150, "queries": 140, "throttled": 8, "errors": 11}
    assert out["by_status"][0]["status_code"] == 429
    assert out["by_workspace"][0]["workspace_id"] == "w1"


def test_spend_vs_usage_judges_only_audited_workspaces():
    rows = [
        ("LEFT JOIN audited a", [{"idle_cost": 40.0, "idle_workspaces": 2, "audited_cost": 80.0,
                                  "audited_workspaces": 3, "unaudited_cost": 20.0, "unaudited_workspaces": 5,
                                  "serving_cost": 100.0}]),
        ("COALESCE(SUM(request_count), 0) AS queries", [{"queries": 1600}]),
        ("kb_billing_daily", [
            {"usage_date": "2026-10-01", "cost": 500.0, "ab_cost": 300.0},   # before audit coverage
            {"usage_date": "2026-11-01", "cost": 100.0, "ab_cost": 50.0},
        ]),
        ("vs_index_usage_daily", [{"usage_date": "2026-11-01", "queries": 2000}]),
    ]
    with patch.object(v, "execute_query", _fake(rows)):
        out = v.get_vs_spend_vs_usage(90)
    t = out["totals"]
    assert t["cost"] == 600.0 and abs(t["ab_share"] - 350 / 600) < 1e-9
    assert t["cost_per_1k_queries"] == 50.0          # audited $80 / 1600 audited queries * 1000
    assert (t["unaudited_cost"], t["unaudited_workspaces"]) == (20.0, 5)
    assert t["usage_days"] == 1 and t["usage_from"] == "2026-11-01"
    assert t["idle_cost"] == 40.0 and t["idle_workspaces"] == 2
    assert [d["queries"] for d in out["daily"]] == [0, 2000]


def test_agent_bricks_filter_escapes_percent_for_psycopg():
    assert "'ka-%%'" in v._AB_ENDPOINT_SQL and "'mas-%%'" in v._AB_ENDPOINT_SQL


def test_empty_scope_returns_empty_without_querying():
    with patch.object(v, "execute_query", side_effect=AssertionError("no query expected")):
        assert v.get_vs_reliability(30, allowed_workspace_ids=[])["daily"] == []
        assert v.get_vs_spend_vs_usage(30, allowed_workspace_ids=[])["daily"] == []
        assert v.get_vs_caller_mix(30, allowed_workspace_ids=[])["classes"] == []


def test_routes_respond(app_client):
    with patch.object(v, "execute_query", return_value=[]), \
         patch("backend.api.vector_search.get_allowed_workspace_ids", return_value=None):
        for path in ("reliability", "spend-vs-usage", "caller-mix"):
            r = app_client.get(f"/api/v1/vector-search/usage/{path}", params={"days": 30})
            assert r.status_code == 200, path

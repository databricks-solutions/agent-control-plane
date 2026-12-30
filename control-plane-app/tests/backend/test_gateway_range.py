"""AI Gateway endpoints follow the page's date range (one picker for every tab).

Each range-aware endpoint takes start_date / end_date, reads its daily table over that
window, returns a ``window`` object ({start, end, days, max_days, clamped}), clamps a
start earlier than the history it keeps, and without dates behaves as before (same
default window). Before a daily table is synced it falls back to the old snapshot and
says so (``window.fallback``).
"""
from datetime import date, timedelta
from unittest.mock import patch

SVC = "backend.services.gateway_insights_service"
DB = "backend.database.execute_query"
TODAY = date.today()


def _iso(days_ago: int) -> str:
    return (TODAY - timedelta(days=days_ago)).isoformat()


class _Fake:
    """execute_query stub: records (sql, params); answers by substring, or raises."""
    def __init__(self, answers=None, fail_on=()):
        self.calls, self.answers, self.fail_on = [], answers or {}, fail_on

    def __call__(self, sql, params=None):
        flat = " ".join(sql.split())
        self.calls.append((flat, params or {}))
        if any(f in flat for f in self.fail_on):
            raise Exception("relation does not exist")
        if flat.startswith("SELECT 1 FROM"):   # daily_synced(): synced unless the test fails the table (above)
            return [{"x": 1}]
        for needle, rows in self.answers.items():
            if needle in flat:
                return rows
        return []

    def find(self, needle):
        # Skip the daily_synced() "has rows" probes; tests look at the real reads.
        return [c for c in self.calls if needle in c[0] and not c[0].startswith("SELECT 1 FROM")]


# ── window object ────────────────────────────────────────────────────────────

def test_window_meta_reports_range_history_and_clamping():
    from backend.utils.time_window import resolve_window, window_meta
    w = resolve_window(_iso(9), _iso(0), max_days=30)
    assert window_meta(w, _iso(9), 30) == {"start": _iso(9), "end": _iso(0), "days": 10,
                                          "max_days": 30, "clamped": False}
    w = resolve_window(_iso(89), None, max_days=30)
    meta = window_meta(w, _iso(89), 30)
    assert meta["clamped"] is True and meta["start"] == _iso(29) and meta["days"] == 30
    w = resolve_window(None, None, days=7, max_days=30)   # no dates: default window, never clamped
    assert window_meta(w, None, 30) == {"start": _iso(6), "end": _iso(0), "days": 7, "max_days": 30,
                                       "clamped": False}


# ── Performance › Model Performance ─────────────────────────────────────────

PERF_DAILY = {"FROM uag_model_performance_daily": [
    {"destination_model": "claude", "requests": 100, "error_count": 2, "throttled_count": 1,
     "streaming_requests": 80, "p50_latency_ms": 1234.4, "p95_latency_ms": 5000.6, "p50_ttfb_ms": 300.0,
     "p95_ttfb_ms": None, "p50_output_tps": 55.5, "input_tokens": 900, "cache_read_tokens": 100,
     "reasoning_tokens": 0}]}


def test_model_performance_reads_daily_over_the_range():
    from backend.services import gateway_insights_service as g
    rec = _Fake(PERF_DAILY)
    with patch(f"{SVC}.execute_query", rec):
        out = g.get_model_performance(allowed_workspace_ids=None, start_date=_iso(13), end_date=_iso(0))
    sql, params = rec.find("uag_model_performance_daily")[0]
    assert "usage_date BETWEEN %(lo)s AND %(hi)s" in sql and params == {"lo": TODAY - timedelta(days=13), "hi": TODAY}
    # request-weighted daily percentiles: latency by requests, TTFB by streaming, tps by tps_requests
    assert "SUM(p95_latency_ms::numeric * requests)" in sql and "SUM(p50_ttfb_ms::numeric * streaming_requests)" in sql
    assert "SUM(p50_output_tps::numeric * tps_requests)" in sql
    assert out["window"] == {"start": _iso(13), "end": _iso(0), "days": 14, "max_days": 30, "clamped": False}
    assert out["percentile_method"] == "request-weighted daily"
    m = out["models"][0]
    assert m["p50_latency_ms"] == 1234 and m["p95_latency_ms"] == 5001 and m["p95_ttfb_ms"] is None
    assert m["error_rate"] == 2.0 and m["cache_read_share"] == 10.0
    assert not rec.find("FROM uag_model_performance ORDER")


def test_model_performance_defaults_to_7_days_and_clamps_to_30():
    from backend.services import gateway_insights_service as g
    rec = _Fake(PERF_DAILY)
    with patch(f"{SVC}.execute_query", rec):
        out = g.get_model_performance(allowed_workspace_ids=None)
    assert out["window"]["days"] == 7 and out["window"]["clamped"] is False
    rec = _Fake(PERF_DAILY)
    with patch(f"{SVC}.execute_query", rec):
        out = g.get_model_performance(allowed_workspace_ids=None, start_date=_iso(80))
    assert out["window"]["clamped"] is True and out["window"]["days"] == 30


def test_model_performance_falls_back_to_snapshot_before_daily_sync():
    from backend.services import gateway_insights_service as g
    rec = _Fake({"FROM uag_model_performance ORDER": [{"destination_model": "x", "requests": 5}]},
                fail_on=("uag_model_performance_daily",))
    with patch(f"{SVC}.execute_query", rec):
        out = g.get_model_performance(allowed_workspace_ids=None, start_date=_iso(20))
    assert out["models"][0]["destination_model"] == "x"
    assert out["window"]["fallback"] is True and out["window"]["days"] == 7 and out["window"]["clamped"] is True


# ── Performance › Throttling / Fallback Routing ──────────────────────────────

REL = {"FROM uag_endpoint_reliability_daily": [
    {"endpoint_name": "ep1", "total_requests": 1000, "throttled_count": 50, "server_error_count": 5,
     "fallback_requests": 10, "fallback_recovered": 8, "fallback_destinations": "b, a, b",
     "max_event_time": "2026-12-29 10:00"}]}


def test_throttling_and_fallback_sum_daily_rows_in_range():
    from backend.services import gateway_service as gs
    rec = _Fake(REL)
    with patch(DB, rec):
        th = gs.get_throttling(allowed_workspace_ids=None, start_date=_iso(20), end_date=_iso(1))
        fb = gs.get_fallback_routing(allowed_workspace_ids=None, start_date=_iso(20), end_date=_iso(1))
    th_sql, th_params = rec.find("uag_endpoint_reliability_daily")[0]
    assert "HAVING SUM(throttled_count) + SUM(server_error_count) > 0" in th_sql
    assert th_params == {"lo": TODAY - timedelta(days=20), "hi": TODAY - timedelta(days=1)}
    assert th["totals"]["throttled_count"] == 50 and th["endpoints"][0]["throttle_rate"] == 0.05
    assert th["window"] == {"start": _iso(20), "end": _iso(1), "days": 20, "max_days": 30, "clamped": False}
    assert "HAVING SUM(fallback_requests) > 0" in rec.find("uag_endpoint_reliability_daily")[1][0]
    assert fb["endpoints"][0]["fallback_destinations"] == "a, b" and fb["endpoints"][0]["recovery_rate"] == 0.8
    assert not rec.find("FROM uag_throttling_daily") and not rec.find("FROM uag_fallback_routing_daily")


def test_throttling_totals_cover_every_endpoint_not_just_the_listed_200():
    from backend.services import gateway_service as gs
    many = [{"endpoint_name": f"e{i}", "total_requests": 10, "throttled_count": 1, "server_error_count": 0,
             "fallback_requests": 0, "fallback_recovered": 0, "fallback_destinations": "", "max_event_time": None}
            for i in range(350)]
    with patch(DB, _Fake({"FROM uag_endpoint_reliability_daily": many})):
        th = gs.get_throttling(allowed_workspace_ids=None, start_date=_iso(5))
    assert th["totals"]["endpoints"] == 350 and th["totals"]["throttled_count"] == 350
    assert len(th["endpoints"]) == 200


def test_empty_daily_tables_fall_back_to_the_snapshots():
    """The Lakebase sync creates the daily tables empty before the workflow fills them:
    an empty table must read the old snapshot, not report zero traffic."""
    from backend.services import gateway_insights_service as g, gateway_service as gs

    class _Unsynced(_Fake):
        def __call__(self, sql, params=None):
            if " ".join(sql.split()).startswith("SELECT 1 FROM"):
                return []
            return super().__call__(sql, params)

    rec = _Unsynced({"FROM uag_model_performance ORDER": [{"destination_model": "x", "requests": 5}]})
    with patch(f"{SVC}.execute_query", rec):
        out = g.get_model_performance(allowed_workspace_ids=None, start_date=_iso(20))
    assert out["models"][0]["destination_model"] == "x" and out["window"]["fallback"] is True
    assert not rec.find("usage_date BETWEEN")
    rec = _Unsynced({"FROM uag_throttling_daily": [{"endpoint_name": "old", "total_requests": 4,
                                                    "throttled_count": 1, "server_error_count": 0}]})
    with patch(DB, rec), patch("backend.database.execute_one",
                               return_value={"endpoints": 1, "total_requests": 4, "throttled_count": 1,
                                             "server_error_count": 0, "as_of": None}):
        th = gs.get_throttling(allowed_workspace_ids=None, start_date=_iso(5))
    assert th["endpoints"][0]["endpoint_name"] == "old" and th["window"]["fallback"] is True


def test_throttling_default_window_and_snapshot_fallback():
    from backend.services import gateway_service as gs
    with patch(DB, _Fake(REL)):
        assert gs.get_throttling(allowed_workspace_ids=None)["window"]["days"] == 7
    rec = _Fake({"FROM uag_throttling_daily": [{"endpoint_name": "old", "total_requests": 4,
                                                "throttled_count": 1, "server_error_count": 0}]},
                fail_on=("uag_endpoint_reliability_daily",))
    with patch(DB, rec), patch("backend.database.execute_one",
                               return_value={"endpoints": 1, "total_requests": 4, "throttled_count": 1,
                                             "server_error_count": 0, "as_of": None}):
        out = gs.get_throttling(allowed_workspace_ids=None, start_date=_iso(25))
    assert out["endpoints"][0]["endpoint_name"] == "old" and out["window"]["fallback"] is True


def test_reliability_scoped_caller_is_empty_without_query():
    from backend.services import gateway_service as gs
    rec = _Fake(REL)
    with patch(DB, rec):
        out = gs.get_throttling(allowed_workspace_ids=["ws1"], start_date=_iso(3))
    assert out["endpoints"] == [] and rec.calls == [] and out["window"]["days"] == 4


# ── Services › traffic columns ───────────────────────────────────────────────

def test_services_traffic_follows_range_with_exact_users():
    from backend.services import gateway_service as gs
    rec = _Fake({
        "FROM gateway_services_inventory": [{"full_name": "system.ai.claude", "service_type": "MODEL_SERVICE"}],
        "FROM uag_service_usage_daily": [{"service_name": "system.ai.claude", "service_type": "MODEL_SERVICE",
                                          "request_count": 70, "error_count": 7, "throttled_count": 0,
                                          "input_tokens": 1, "output_tokens": 2, "p50_latency_ms": 900.2,
                                          "p95_latency_ms": 3000.0, "max_event_time": "2026-12-29"}],
        "FROM uag_requester_service_daily": [{"service_name": "system.ai.claude", "unique_users": 12}],
    })
    with patch(DB, rec):
        out = gs.get_gateway_services(allowed_workspace_ids=None, start_date=_iso(29), end_date=_iso(0))
    s = out["services"][0]
    assert s["request_count"] == 70 and s["unique_users"] == 12 and s["error_rate"] == 10.0
    assert s["p50_latency_ms"] == 900
    assert rec.find("uag_service_usage_daily")[0][1] == {"lo": TODAY - timedelta(days=29), "hi": TODAY}
    assert out["window"]["days"] == 30 and not rec.find("FROM uag_service_usage ")


def test_services_default_is_last_7_days():
    from backend.services import gateway_service as gs
    rec = _Fake()
    with patch(DB, rec):
        out = gs.get_gateway_services(allowed_workspace_ids=None)
    assert out["window"]["days"] == 7
    assert rec.find("uag_service_usage_daily")[0][1]["lo"] == TODAY - timedelta(days=6)


# ── Usage › Request Tag Coverage, Performance › Token Efficiency ─────────────

def test_tag_coverage_counts_distinct_services_per_key_over_range():
    from backend.services import gateway_insights_service as g
    rec = _Fake({"FROM uag_request_tag_coverage_daily": [
                    {"service_name": "s1", "service_type": "MODEL_SERVICE", "requests": 10, "tagged_requests": 5}],
                 "FROM uag_request_tag_keys_daily": [{"tag_key": "team", "requests": 5, "services": 1}]})
    with patch(f"{SVC}.execute_query", rec):
        out = g.get_request_tag_coverage(allowed_workspace_ids=None, start_date=_iso(9), end_date=_iso(0))
    assert "COUNT(DISTINCT service_name) AS services" in rec.find("uag_request_tag_keys_daily")[0][0]
    assert out["totals"]["coverage_pct"] == 50.0 and out["tag_keys"][0]["tag_key"] == "team"
    assert out["window"]["days"] == 10


def test_token_efficiency_range_and_default():
    from backend.services import gateway_insights_service as g
    rows = {"GROUP BY model": [{"destination_model": "m", "requests": 2, "input_tokens": 10, "output_tokens": 10,
                                "reasoning_tokens": 5, "cache_read_tokens": 0, "cache_creation_tokens": 0}]}
    rec = _Fake(rows)
    with patch(f"{SVC}.execute_query", rec):
        out = g.get_token_efficiency("codex", allowed_workspace_ids=None, start_date=_iso(4))
    sql, params = rec.find("FROM uag_token_efficiency_daily")[0]
    assert "usage_date BETWEEN" in sql and params["ca"] == "codex" and params["lo"] == TODAY - timedelta(days=4)
    assert out["models"][0]["reasoning_share"] == 50.0 and out["window"]["days"] == 5
    rec = _Fake(rows)
    with patch(f"{SVC}.execute_query", rec):
        assert g.get_token_efficiency(allowed_workspace_ids=None)["window"]["days"] == 30


# ── Smart Routing ────────────────────────────────────────────────────────────

SR = {
    "GROUP BY coding_agent ORDER BY requests DESC": [
        {"coding_agent": "claude-code", "baseline_model": "opus", "requests": 100, "routed_requests": 40,
         "routed_spend": 10.0, "baseline_spend": 30.0, "unpriced_tokens": 0}],
    "FROM uag_smart_routing_totals": [{"sessions": 50, "routed_sessions": 20, "users": 9, "routed_users": 4}],
    "FROM uag_smart_routing_activity WHERE usage_date BETWEEN %(lo)s AND %(hi)s AND coding_agent = %(agent)s AND workspace_id = '*'": [
        {"sessions": 70, "routed_sessions": 30, "users": 15, "routed_users": 6}],
    "FROM uag_smart_routing_user_daily": [{"users": 8, "routed_users": 3}],
}


def test_smart_routing_arbitrary_range_exact_users_summed_sessions():
    from backend.services import gateway_insights_service as g
    rec = _Fake(SR)
    with patch(f"{SVC}.execute_query", rec), patch(f"{SVC}.get_spend_source", return_value={}):
        out = g.get_smart_routing(start_date=_iso(40), end_date=_iso(10), allowed_workspace_ids=None)
    k = out["kpis"]
    assert k["users"] == 8 and k["routed_users"] == 3 and k["users_method"] == "exact"
    assert k["sessions"] == 70 and k["sessions_method"] == "daily_sum" and k["approx_distinct"] is True
    assert out["window"] == {"start": _iso(40), "end": _iso(10), "days": 31, "max_days": 90, "clamped": False}
    assert not rec.find("FROM uag_smart_routing_totals")
    by_agent = rec.find("GROUP BY coding_agent ORDER BY requests DESC")[0]
    assert by_agent[1]["lo"] == TODAY - timedelta(days=40) and by_agent[1]["hi"] == TODAY - timedelta(days=10)


def test_smart_routing_last_30_days_uses_exact_totals():
    from backend.services import gateway_insights_service as g
    rec = _Fake(SR)
    with patch(f"{SVC}.execute_query", rec), patch(f"{SVC}.get_spend_source", return_value={}):
        out = g.get_smart_routing(start_date=_iso(29), end_date=_iso(0), allowed_workspace_ids=None)
    k = out["kpis"]
    assert k["sessions"] == 50 and k["sessions_method"] == "exact" and k["approx_distinct"] is False
    assert k["users"] == 8 and k["users_method"] == "exact"   # user table, exact either way


def test_smart_routing_without_dates_is_unchanged():
    from backend.services import gateway_insights_service as g
    rec = _Fake(SR)
    with patch(f"{SVC}.execute_query", rec), patch(f"{SVC}.get_spend_source", return_value={}):
        out = g.get_smart_routing(days=20, allowed_workspace_ids=None)
    assert out["window_days"] == 30 and out["kpis"]["users"] == 9 and out["kpis"]["sessions"] == 50
    assert not rec.find("uag_smart_routing_user_daily")
    assert rec.find("FROM uag_smart_routing_totals")[0][1]["d"] == 30


def test_smart_routing_clamps_to_90_days():
    from backend.services import gateway_insights_service as g
    with patch(f"{SVC}.execute_query", _Fake(SR)), patch(f"{SVC}.get_spend_source", return_value={}):
        out = g.get_smart_routing(start_date=_iso(200), allowed_workspace_ids=None)
    assert out["window"]["clamped"] is True and out["window"]["days"] == 90


# ── Migration Helper / legacy traffic ────────────────────────────────────────

LEGACY = {
    "GROUP BY workspace_id, endpoint_name ORDER BY request_count DESC": [
        {"workspace_id": "ws1", "endpoint_name": "databricks-claude", "requesters": 2, "request_count": 900,
         "input_tokens": 1, "output_tokens": 1, "last_seen": "2026-12-01", "is_pay_per_token": True}],
    "SELECT COUNT(DISTINCT requester) AS requesters FROM": [{"requesters": 2}],
}


def test_legacy_traffic_daily_source_follows_range_exactly():
    from backend.services import gateway_insights_service as g
    rec = _Fake(LEGACY)
    with patch(f"{SVC}.execute_query", rec):
        out = g.get_legacy_traffic(allowed_workspace_ids=["ws1"], start_date=_iso(59), end_date=_iso(0))
    assert out["legacy_source"] == "daily" and out["window"]["days"] == 60 and out["window_days"] == 60
    assert out["totals"]["requests"] == 900 and out["totals"]["requesters"] == 2
    sql, params = rec.find("legacy_endpoint_traffic_daily")[0]
    assert "usage_date BETWEEN %(lo)s AND %(hi)s AND workspace_id = ANY(%(ws)s)" in sql and params["ws"] == ["ws1"]
    assert not rec.find("legacy_endpoint_traffic_totals")   # daily sums are exact


def test_legacy_traffic_default_is_30_days_and_snapshot_fallback():
    from backend.services import gateway_insights_service as g
    with patch(f"{SVC}.execute_query", _Fake(LEGACY)):
        assert g.get_legacy_traffic(allowed_workspace_ids=None)["window"]["days"] == 30
    rec = _Fake(LEGACY, fail_on=("legacy_endpoint_traffic_daily",))
    with patch(f"{SVC}.execute_query", rec):
        out = g.get_legacy_traffic(allowed_workspace_ids=None, start_date=_iso(80))
    assert out["legacy_source"] == "snapshot" and out["window"]["fallback"] is True
    assert out["window"]["days"] == 30 and out["window"]["clamped"] is True


def test_migration_plan_trend_follows_range_only_with_dates():
    from backend.services import gateway_insights_service as g
    rec = _Fake(LEGACY)
    with patch(f"{SVC}.execute_query", rec):
        out = g.get_migration_plan("week", allowed_workspace_ids=None, start_date=_iso(13), end_date=_iso(0))
    assert out["window"]["days"] == 14
    assert "usage_date BETWEEN %(lo)s AND %(hi)s" in rec.find("FROM legacy_traffic_daily")[0][0]
    assert "usage_date BETWEEN %(lo)s AND %(hi)s" in rec.find("FROM uag_usage_daily_fact")[0][0]
    callers = rec.find("GROUP BY requester ORDER BY requests DESC")[0]
    assert "legacy_endpoint_traffic_daily" in callers[0]
    rec = _Fake(LEGACY)
    with patch(f"{SVC}.execute_query", rec):
        g.get_migration_plan("week", allowed_workspace_ids=None)
    assert "usage_date BETWEEN" not in rec.find("FROM legacy_traffic_daily")[0][0]


# ── routes pass the range through ────────────────────────────────────────────

def test_routes_accept_start_and_end(app_client):
    params = {"start_date": _iso(9), "end_date": _iso(0)}
    with patch("backend.api.gateway.get_allowed_workspace_ids", return_value=None), \
         patch(f"{SVC}.execute_query", _Fake()), patch(DB, _Fake()), \
         patch(f"{SVC}.get_spend_source", return_value={}):
        for path in ("services", "model-performance", "throttling", "fallback-routing", "token-efficiency",
                     "request-tag-coverage", "smart-routing", "migration-plan", "legacy-traffic"):
            r = app_client.get(f"/api/v1/gateway/{path}", params=params)
            assert r.status_code == 200, path
            w = r.json().get("window")
            assert w and w["start"] == _iso(9) and w["end"] == _iso(0) and w["days"] == 10, path

"""AI Gateway › Performance: latency / error trend, HTTP status codes, MCP health.

Each view follows the page range (30 days kept) and grain, is restricted for scoped
callers, and says it isn't available (rather than showing zero) before its daily table
is synced.
"""
from datetime import date, timedelta
from unittest.mock import patch

SVC = "backend.services.gateway_insights_service"
TODAY = date.today()


def _iso(days_ago: int) -> str:
    return (TODAY - timedelta(days=days_ago)).isoformat()


class _Fake:
    """execute_query stub: records (sql, params); answers by substring. The daily_synced()
    "has rows" probe answers synced unless the table is in ``unsynced``."""
    def __init__(self, answers=None, unsynced=()):
        self.calls, self.answers, self.unsynced = [], answers or {}, unsynced

    def __call__(self, sql, params=None):
        flat = " ".join(sql.split())
        if flat.startswith("SELECT 1 FROM"):
            return [] if flat.split()[3] in self.unsynced else [{"x": 1}]
        self.calls.append((flat, params or {}))
        for needle, rows in self.answers.items():
            if needle in flat:
                return rows
        return []

    def find(self, needle):
        return [c for c in self.calls if needle in c[0]]


def _svc():
    from backend.services import gateway_performance_service as p
    return p


# ── status classes ───────────────────────────────────────────────────────────

def test_status_class_buckets():
    p = _svc()
    cases = {200: "ok", 204: "ok", 400: "bad_request", 401: "auth", 403: "auth", 404: "not_found",
             429: "rate_limited", 418: "client_other", 499: "client_other", 500: "server", 503: "server",
             0: "other", None: "other", 302: "other", "x": "other"}
    for code, key in cases.items():
        assert p.status_class(code) == key, code
    assert [c["key"] for c in p.STATUS_CLASSES] == ["ok", "bad_request", "auth", "not_found", "rate_limited",
                                                    "client_other", "server", "other"]


# ── performance trend ────────────────────────────────────────────────────────

PERF = {
    "GROUP BY destination_model ORDER BY requests DESC LIMIT 15": [{"model": "claude", "requests": 90},
                                                                   {"model": "gpt", "requests": 10}],
    "GROUP BY 1 ORDER BY 1": [{"period": "2026-12-28", "requests": 100, "error_count": 5, "throttled_count": 2,
                               "p50_latency_ms": 812.4, "p95_latency_ms": 4000.6, "p50_ttfb_ms": None,
                               "p95_ttfb_ms": 950.0}],
}


def test_performance_trend_shape_rates_and_weighted_percentiles():
    p = _svc()
    rec = _Fake(PERF)
    with patch(f"{SVC}.execute_query", rec):
        out = p.get_performance_trend(None, _iso(9), _iso(0), "week")
    sql, params = rec.find("GROUP BY 1 ORDER BY 1")[0]
    assert "date_trunc('week', usage_date)::date" in sql and params == {"lo": TODAY - timedelta(days=9), "hi": TODAY}
    # latency weighted by requests, TTFB by streaming requests
    assert "SUM(p95_latency_ms::numeric * requests)" in sql and "SUM(p50_ttfb_ms::numeric * streaming_requests)" in sql
    assert out["available"] is True and out["grain"] == "week" and out["percentile_method"] == "request-weighted daily"
    assert out["models"] == [{"model": "claude", "requests": 90}, {"model": "gpt", "requests": 10}]
    t = out["trend"][0]
    assert t == {"period": "2026-12-28", "requests": 100, "error_rate": 5.0, "throttle_rate": 2.0,
                 "p50_latency_ms": 812, "p95_latency_ms": 4001, "p50_ttfb_ms": None, "p95_ttfb_ms": 950}
    assert out["window"] == {"start": _iso(9), "end": _iso(0), "days": 10, "max_days": 30, "clamped": False}


def test_performance_trend_model_filter():
    p = _svc()
    rec = _Fake(PERF)
    with patch(f"{SVC}.execute_query", rec):
        p.get_performance_trend(None, _iso(5), None, "day", model="claude")
    sql, params = rec.find("GROUP BY 1 ORDER BY 1")[0]
    assert "AND destination_model = %(model)s" in sql and params["model"] == "claude"
    assert "(usage_date)::TEXT AS period" in sql   # day grain: no date_trunc


def test_performance_trend_clamps_restricts_and_needs_sync():
    p = _svc()
    with patch(f"{SVC}.execute_query", _Fake(PERF)):
        out = p.get_performance_trend(None, _iso(80), None, "month")
    assert out["window"]["clamped"] is True and out["window"]["start"] == _iso(29) and out["grain"] == "month"
    rec = _Fake(PERF)
    with patch(f"{SVC}.execute_query", rec):
        r = p.get_performance_trend(["ws1"], _iso(5))
    assert r["restricted"] is True and r["trend"] == [] and rec.calls == []
    with patch(f"{SVC}.execute_query", _Fake(PERF, unsynced=("uag_model_performance_daily",))):
        u = p.get_performance_trend(None, _iso(5))
    assert u["available"] is False and u["note"] and u["trend"] == []


# ── status codes ─────────────────────────────────────────────────────────────

STATUS = {
    "AS period, status_code": [
        {"period": "2026-12-28", "status_code": 200, "requests": 90},
        {"period": "2026-12-28", "status_code": 429, "requests": 6},
        {"period": "2026-12-29", "status_code": 503, "requests": 4}],
    "SELECT service_type, status_code": [
        {"service_type": "MODEL_SERVICE", "status_code": 200, "requests": 80},
        {"service_type": "MODEL_SERVICE", "status_code": 429, "requests": 6},
        {"service_type": "MCP_SERVICE", "status_code": 401, "requests": 4},
        {"service_type": "", "status_code": 0, "requests": 10}],
    "destination_model AS model": [
        {"model": "claude", "status_code": 200, "requests": 50},
        {"model": "claude", "status_code": 418, "requests": 50},
        {"model": "gpt", "status_code": 200, "requests": 10}],
    "SELECT service_name, service_type, status_code": [
        {"service_name": "system.ai.slack", "service_type": "MCP_SERVICE", "status_code": 401, "requests": 4},
        {"service_name": "cat.sch.m", "service_type": "MODEL_SERVICE", "status_code": 200, "requests": 80},
        # same service, a few rows with no type: its type is the one carrying most requests
        {"service_name": "cat.sch.m", "service_type": "", "status_code": 500, "requests": 5}],
}


def test_status_codes_shape_classes_and_shares():
    p = _svc()
    rec = _Fake(STATUS)
    with patch(f"{SVC}.execute_query", rec):
        out = p.get_status_codes(None, _iso(6), _iso(0), "day")
    assert out["available"] is True and [c["key"] for c in out["classes"]][0] == "ok"
    assert out["trend"][0]["period"] == "2026-12-28" and out["trend"][0]["ok"] == 90
    assert out["trend"][0]["rate_limited"] == 6 and out["trend"][1]["server"] == 4
    t = out["totals"]
    assert t["requests"] == 100 and t["by_class"]["auth"] == 4 and t["by_class"]["other"] == 10
    assert t["error_rate"] == 10.0                     # 429 + 401 of 100 (0 isn't an error)
    assert out["top_codes"][0] == {"status_code": 200, "requests": 80, "share": 80.0}
    assert {c["status_code"] for c in out["top_codes"]} == {200, 429, 401, 0}
    by_type = {r["service_type"]: r for r in out["by_service_type"]}
    assert set(by_type) == {"MODEL_SERVICE", "MCP_SERVICE", "Other"}   # '' → Other
    assert by_type["MCP_SERVICE"]["error_rate"] == 100.0
    claude = out["by_model"][0]
    assert claude["model"] == "claude" and claude["by_class"]["client_other"] == 50 and claude["error_rate"] == 50.0
    assert out["by_service"][0]["service_name"] == "cat.sch.m"
    assert out["by_service"][0]["service_type"] == "MODEL_SERVICE"   # majority type, not row order
    assert out["by_service"][0]["requests"] == 85
    assert out["by_service"][1]["service_type"] == "MCP_SERVICE"


def test_a_failed_query_is_unavailable_not_zero_traffic():
    p = _svc()

    class _Boom(_Fake):
        def __call__(self, sql, params=None):
            if "destination_model AS model, status_code" in " ".join(sql.split()):   # the by-model query
                raise Exception("statement timeout")
            return super().__call__(sql, params)

    with patch(f"{SVC}.execute_query", _Boom(STATUS)):
        out = p.get_status_codes(None, _iso(6))
    assert out["available"] is False and "couldn't be read" in out["note"]
    assert out["totals"]["requests"] == 0 and out["by_service"] == []


def test_status_codes_service_type_filter():
    p = _svc()
    rec = _Fake(STATUS)
    with patch(f"{SVC}.execute_query", rec):
        out = p.get_status_codes(None, _iso(6), None, "week", service_type="MCP_SERVICE")
    assert out["service_type"] == "MCP_SERVICE"
    assert all("AND service_type = %(st)s" in sql and prm["st"] == "MCP_SERVICE" for sql, prm in rec.calls)
    rec = _Fake(STATUS)
    with patch(f"{SVC}.execute_query", rec):
        p.get_status_codes(None, _iso(6), service_type="Other")
    assert all(prm["st"] == "" for _, prm in rec.calls)
    rec = _Fake(STATUS)
    with patch(f"{SVC}.execute_query", rec):
        o = p.get_status_codes(None, _iso(6), service_type="bogus")   # unknown type = all
    assert o["service_type"] is None and all("%(st)s" not in sql for sql, _ in rec.calls)


def test_status_codes_restricted_and_not_synced():
    p = _svc()
    rec = _Fake(STATUS)
    with patch(f"{SVC}.execute_query", rec):
        assert p.get_status_codes(["ws1"])["restricted"] is True
    assert rec.calls == []
    with patch(f"{SVC}.execute_query", _Fake(STATUS, unsynced=("uag_status_code_daily",))):
        u = p.get_status_codes(None, _iso(3))
    assert u["available"] is False and u["trend"] == [] and u["totals"]["requests"] == 0


# ── MCP health ───────────────────────────────────────────────────────────────

MCP = {
    "GROUP BY service_name ORDER BY requests DESC": [
        {"service_name": "system.ai.web_search", "requests": 1000, "error_count": 300, "throttled_count": 5,
         "p50_latency_ms": 62.2, "p95_latency_ms": 9037.0, "last_seen": "2026-12-30 10:00:00"},
        {"service_name": "system.ai.slack", "requests": 100, "error_count": 0, "throttled_count": 0,
         "p50_latency_ms": 490.0, "p95_latency_ms": 1320.0, "last_seen": None}],
    "COUNT(DISTINCT service_name) AS services": [
        {"services": 2, "requests": 1100, "error_count": 300, "throttled_count": 5,
         "p50_latency_ms": 101.0, "p95_latency_ms": 8335.5}],
    "status_code >= 400": [
        {"service_name": "system.ai.web_search", "status_code": 400, "requests": 200},
        {"service_name": "system.ai.web_search", "status_code": 500, "requests": 60},
        {"service_name": "system.ai.web_search", "status_code": 429, "requests": 5},
        {"service_name": "system.ai.web_search", "status_code": 404, "requests": 1}],
    "service_name = ANY(%(top)s)": [
        {"period": "2026-12-28", "service_name": "system.ai.slack", "requests": 100, "error_count": 0,
         "p95_latency_ms": 1320.0}],
    "GROUP BY 1 ORDER BY 1": [{"period": "2026-12-28", "requests": 1100, "error_count": 300, "p95_latency_ms": 8000.4}],
}


def test_mcp_health_shape_kpis_services_and_trends():
    p = _svc()
    rec = _Fake(MCP)
    with patch(f"{SVC}.execute_query", rec):
        out = p.get_mcp_health(None, _iso(6), _iso(0), "day")
    assert all("service_type = 'MCP_SERVICE'" in sql for sql, _ in rec.calls)
    assert "SUM(p95_latency_ms::numeric * request_count)" in rec.find("GROUP BY service_name ORDER BY")[0][0]
    k = out["kpis"]
    assert k == {"services": 2, "requests": 1100, "error_rate": 27.27, "throttle_rate": 0.45,
                 "p50_latency_ms": 101, "p95_latency_ms": 8336}
    ws = out["services"][0]
    assert ws["service_name"] == "system.ai.web_search" and ws["error_rate"] == 30.0 and ws["p95_latency_ms"] == 9037
    assert ws["top_errors"] == [{"status_code": 400, "requests": 200}, {"status_code": 500, "requests": 60},
                                {"status_code": 429, "requests": 5}]          # top 3 only
    assert out["services"][1]["top_errors"] == [] and out["services"][1]["last_seen"] is None
    assert out["trend"] == [{"period": "2026-12-28", "requests": 1100, "error_rate": 27.27, "p95_latency_ms": 8000}]
    top_sql, top_params = rec.find("service_name = ANY(%(top)s)")[0]
    assert top_params["top"] == ["system.ai.web_search", "system.ai.slack"]
    assert out["service_trend"][0]["service_name"] == "system.ai.slack"
    assert out["percentile_method"] == "request-weighted daily" and out["window"]["days"] == 7


def test_mcp_health_without_status_table_and_before_sync():
    p = _svc()
    with patch(f"{SVC}.execute_query", _Fake(MCP, unsynced=("uag_status_code_daily",))):
        out = p.get_mcp_health(None, _iso(6))
    # None, not []: the breakdown is unavailable, which is not "no error responses"
    assert out["available"] is True and out["services"][0]["top_errors"] is None
    assert out["top_errors_available"] is False
    with patch(f"{SVC}.execute_query", _Fake(MCP, unsynced=("uag_service_usage_daily",))):
        u = p.get_mcp_health(None, _iso(6))
    assert u["available"] is False and u["services"] == [] and u["kpis"]["requests"] == 0
    rec = _Fake(MCP)
    with patch(f"{SVC}.execute_query", rec):
        assert p.get_mcp_health(["ws1"])["restricted"] is True
    assert rec.calls == []


# ── routes ───────────────────────────────────────────────────────────────────

def test_routes_pass_range_grain_and_filters(app_client):
    with patch("backend.api.gateway.get_allowed_workspace_ids", return_value=None), \
         patch(f"{SVC}.execute_query", _Fake({**STATUS, **MCP, **PERF})) as rec:
        r = app_client.get(f"/api/v1/gateway/status-codes?start_date={_iso(6)}&end_date={_iso(0)}"
                           "&grain=week&service_type=MODEL_SERVICE")
        assert r.status_code == 200 and r.json()["grain"] == "week" and r.json()["service_type"] == "MODEL_SERVICE"
        r = app_client.get(f"/api/v1/gateway/performance-trend?start_date={_iso(6)}&model=claude")
        assert r.status_code == 200 and r.json()["model"] == "claude"
        r = app_client.get(f"/api/v1/gateway/mcp-health?start_date={_iso(6)}&grain=month")
        assert r.status_code == 200 and r.json()["grain"] == "month"
        assert app_client.get("/api/v1/gateway/mcp-health?grain=year").status_code == 422
    with patch("backend.api.gateway.get_allowed_workspace_ids", return_value=["ws1"]):
        for path in ("status-codes", "performance-trend", "mcp-health"):
            assert app_client.get(f"/api/v1/gateway/{path}").json()["restricted"] is True

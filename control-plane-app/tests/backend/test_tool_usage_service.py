from datetime import date
from unittest.mock import patch

SVC = "backend.services.tool_usage_service"


class _Rec:
    def __init__(self, answers):
        self.answers, self.calls = answers, []

    def __call__(self, sql, params=None):
        flat = " ".join(sql.split())
        self.calls.append((flat, params or {}))
        for k, v in self.answers.items():
            if k in flat:
                return v
        return []


def test_sections_kpis_trend_and_names():
    from backend.services import tool_usage_service as t
    rec = _Rec({
        "GROUP BY service_name, tool_name": [{"service_name": "s", "tool_name": "search", "server_type": "MANAGED",
                                              "calls": 10, "errors": 1, "lat": 500, "users": 3, "ws": 2}],
        "COUNT(DISTINCT service_name || '|' || tool_name)": [{"calls": 10, "errors": 1, "tools": 1, "services": 1}],
        "GROUP BY index_name": [{"index_name": "c.s.idx", "q": 7, "e": 0, "c": 2, "ws": 1}],
        "COUNT(DISTINCT index_name)": [{"q": 7, "e": 0, "n": 1}],
        "FROM discovered_agents": [{"endpoint_name": "sp1", "name": "Sales Genie"}],
        "GROUP BY space_id": [{"space_id": "sp1", "m": 5, "nc": 2, "e": 0, "u": 4, "ws": "w1"}],
        "COUNT(DISTINCT space_id)": [{"m": 5, "e": 0, "n": 1}],
        "FROM uag_mcp_tool_usage_daily WHERE usage_date BETWEEN %(lo)s AND %(hi)s AND tool_name <> '' GROUP BY 1": [{"k": "2026-11-30", "v": 10}],
        "FROM genie_usage_daily WHERE usage_date BETWEEN %(lo)s AND %(hi)s GROUP BY 1": [{"k": "2026-11-30", "v": 5}],
        "FROM agent_tool_usage": [{"tool_name": "x", "call_count": 3}],
    })
    with patch(f"{SVC}.execute_query", rec):
        out = t.get_tool_usage_overview(grain="week", allowed_workspace_ids=None)
    assert out["mcp_tools"][0]["avg_latency_ms"] == 50 and out["genie_spaces"][0]["name"] == "Sales Genie"
    assert out["kpis"]["mcp_calls"] == 10 and out["kpis"]["index_queries"] == 7 and out["kpis"]["genie_spaces"] == 1
    assert out["trend"] == [{"period": "2026-11-30", "mcp_calls": 10, "index_queries": 0, "genie_messages": 5}]
    assert out["traced_tools"] and out["window"]["days"] <= 30
    assert any("date_trunc('week', usage_date)::date" in c[0] for c in rec.calls)


def test_scoped_and_window_capped():
    from backend.services import tool_usage_service as t
    rec = _Rec({})
    with patch(f"{SVC}.execute_query", rec):
        out = t.get_tool_usage_overview("2025-01-01", None, "day", ["w9", "w1"], allowed_workspace_ids=["w1"])
    dated = [c for c in rec.calls if "usage_date BETWEEN" in c[0]]
    assert dated and all(c[1]["ws"] == ["w1"] for c in dated)
    assert out["window"]["days"] == 30 and out["traced_tools"] == []      # traces rollup is account-wide only
    with patch(f"{SVC}.execute_query", _Rec({})) as _:
        empty = t.get_tool_usage_overview(None, None, "day", ["w9"], allowed_workspace_ids=["w1"])
    assert empty["mcp_tools"] == []


def test_route(app_client):
    with patch("backend.services.tool_usage_service.get_tool_usage_overview", return_value={"ok": 1}) as fn:
        r = app_client.get("/api/v1/mlflow/tool-usage", params={"grain": "month", "workspace_ids": "a,b"})
    assert r.status_code == 200 and fn.call_args.args[2] == "month" and fn.call_args.args[3] == ["a", "b"]

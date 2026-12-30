"""Unity Gateway v3 views: legacy migration readiness, token efficiency, request-tag coverage.

Each reads a Lakebase table that the workflows agent writes. A missing table must give an
empty view with an explanation (available=False), never an error; a real empty table is
available=True with no rows.
"""
from unittest.mock import patch

SVC = "backend.services.gateway_insights_service"


class _Fake:
    """execute_query stub: records (sql, params); answers by substring, or raises."""
    def __init__(self, answers=None, fail_on=(), fail_all=False):
        self.calls, self.answers, self.fail_on, self.fail_all = [], answers or {}, fail_on, fail_all

    def __call__(self, sql, params=None):
        flat = " ".join(sql.split())
        if flat.startswith("SELECT 1 FROM"):   # daily_synced(): daily tables not synced, snapshot path
            return []
        self.calls.append((flat, params or {}))
        if self.fail_all or any(f in flat for f in self.fail_on):
            raise Exception("relation does not exist")
        for needle, rows in self.answers.items():
            if needle in flat:
                return rows
        return []


# ── legacy migration readiness ───────────────────────────────────────────────

LEGACY_ROWS = {
    "GROUP BY workspace_id, endpoint_name": [
        {"workspace_id": "ws1", "endpoint_name": "databricks-claude", "requesters": 2, "request_count": 900,
         "input_tokens": 3000, "output_tokens": 500, "last_seen": "2026-12-01", "is_pay_per_token": True},
        {"workspace_id": "ws1", "endpoint_name": "custom-cpu", "requesters": 1, "request_count": 100,
         "input_tokens": 10, "output_tokens": 5, "last_seen": "2026-11-20", "is_pay_per_token": False},
    ],
    "COUNT(DISTINCT requester) AS requesters FROM": [{"requesters": 3}],
    "ROW_NUMBER() OVER": [
        {"workspace_id": "ws1", "endpoint_name": "databricks-claude", "requester": "ana@x.com",
         "request_count": 700, "last_seen": "2026-12-01"},
        {"workspace_id": "ws1", "endpoint_name": "databricks-claude", "requester": "bo@x.com",
         "request_count": 200, "last_seen": "2026-11-30"},
    ],
}


_NO_DAILY = ("legacy_endpoint_traffic_daily",)  # daily table not synced: the 30-day snapshot path


def test_legacy_traffic_totals_split_and_top_requesters():
    from backend.services import gateway_insights_service as g
    rec = _Fake(LEGACY_ROWS, fail_on=_NO_DAILY)
    with patch(f"{SVC}.execute_query", rec):
        out = g.get_legacy_traffic(allowed_workspace_ids=None)
    assert out["available"] is True and out["scoped"] is False
    assert out["window_days"] == 30
    t = out["totals"]
    assert t == {"endpoints": 2, "requesters": 3, "requests": 1000, "input_tokens": 3010, "output_tokens": 505,
                 "pay_per_token_endpoints": 1, "custom_endpoints": 1}
    claude = out["endpoints"][0]
    assert claude["endpoint_name"] == "databricks-claude" and claude["is_pay_per_token"] is True
    assert claude["last_seen"] == "2026-12-01"
    assert [r["requester"] for r in claude["top_requesters"]] == ["ana@x.com", "bo@x.com"]
    assert out["endpoints"][1]["top_requesters"] == []
    assert out["docs_url"].startswith("https://docs.databricks.com/aws/en/ai-gateway")


def test_legacy_traffic_scoped_caller_only_queries_their_workspaces():
    from backend.services import gateway_insights_service as g
    rec = _Fake(LEGACY_ROWS)
    with patch(f"{SVC}.execute_query", rec):
        out = g.get_legacy_traffic(allowed_workspace_ids=["ws1"])
    assert out["scoped"] is True
    assert rec.calls and all("workspace_id = ANY(%(ws)s)" in sql for sql, _ in rec.calls)
    assert all(p.get("ws") == ["ws1"] for _, p in rec.calls)


def test_legacy_traffic_empty_scope_issues_no_query():
    from backend.services import gateway_insights_service as g
    rec = _Fake(LEGACY_ROWS)
    with patch(f"{SVC}.execute_query", rec):
        out = g.get_legacy_traffic(allowed_workspace_ids=[])
    assert rec.calls == [] and out["endpoints"] == [] and out["available"] is True
    assert out["note"]


def test_legacy_traffic_missing_table_is_explained_empty_state():
    from backend.services import gateway_insights_service as g
    with patch(f"{SVC}.execute_query", _Fake(fail_all=True)):
        out = g.get_legacy_traffic(allowed_workspace_ids=None)
    assert out["available"] is False and out["endpoints"] == []
    assert out["totals"]["endpoints"] == 0
    assert "isn't synced yet" in out["note"]


def test_legacy_traffic_real_empty_table_is_available_with_no_note():
    from backend.services import gateway_insights_service as g
    with patch(f"{SVC}.execute_query", _Fake()):
        out = g.get_legacy_traffic(allowed_workspace_ids=None)
    assert out["available"] is True and out["endpoints"] == [] and out["note"] is None


def test_legacy_traffic_top_requester_table_missing_still_returns_endpoints():
    from backend.services import gateway_insights_service as g
    rec = _Fake(LEGACY_ROWS, fail_on=("ROW_NUMBER() OVER",))
    with patch(f"{SVC}.execute_query", rec):
        out = g.get_legacy_traffic(allowed_workspace_ids=None)
    assert out["available"] is True and len(out["endpoints"]) == 2
    assert all(e["top_requesters"] == [] for e in out["endpoints"])


def test_legacy_traffic_endpoint_rows_capped():
    from backend.services import gateway_insights_service as g
    many = [{"workspace_id": "ws1", "endpoint_name": f"e{i}", "requesters": 1, "request_count": 1,
             "input_tokens": 0, "output_tokens": 0, "last_seen": None, "is_pay_per_token": False}
            for i in range(250)]
    with patch(f"{SVC}.execute_query", _Fake({"GROUP BY workspace_id, endpoint_name": many})):
        out = g.get_legacy_traffic(allowed_workspace_ids=None)
    assert out["totals"]["endpoints"] == 250 and len(out["endpoints"]) == 200


# ── token efficiency ─────────────────────────────────────────────────────────

TOKEN_ROWS = {
    "GROUP BY model": [
        {"destination_model": "gpt-x", "requests": 100, "input_tokens": 800, "output_tokens": 400,
         "reasoning_tokens": 100, "cache_read_tokens": 200, "cache_creation_tokens": 50},
        {"destination_model": "claude-y", "requests": 50, "input_tokens": 0, "output_tokens": 0,
         "reasoning_tokens": 0, "cache_read_tokens": 0, "cache_creation_tokens": 0},
    ],
    "SELECT DISTINCT coding_agent": [{"coding_agent": "claude-code"}, {"coding_agent": "codex"}],
}


def test_token_efficiency_derived_shares_and_totals():
    from backend.services import gateway_insights_service as g
    with patch(f"{SVC}.execute_query", _Fake(TOKEN_ROWS)):
        out = g.get_token_efficiency(allowed_workspace_ids=None)
    assert out["restricted"] is False and out["available"] is True
    assert out["coding_agents"] == ["claude-code", "codex"]
    gpt, claude = out["models"]
    assert gpt["destination_model"] == "gpt-x"
    assert gpt["reasoning_share"] == 25.0          # 100 of 400 output tokens
    assert gpt["cache_read_share"] == 20.0         # 200 / (800 + 200)
    assert gpt["cache_write_tokens"] == 50
    assert gpt["tokens_per_request"] == 12.0       # (800 + 400) / 100
    assert claude["reasoning_share"] is None and claude["cache_read_share"] is None
    assert claude["tokens_per_request"] == 0.0
    t = out["totals"]
    assert (t["requests"], t["reasoning_tokens"], t["cache_read_tokens"]) == (150, 100, 200)
    assert t["reasoning_share"] == 25.0


def test_token_efficiency_coding_agent_filter_is_parameterised():
    from backend.services import gateway_insights_service as g
    rec = _Fake(TOKEN_ROWS)
    with patch(f"{SVC}.execute_query", rec):
        out = g.get_token_efficiency("claude-code'; drop", allowed_workspace_ids=None)
    main = [c for c in rec.calls if "FROM uag_token_efficiency WHERE" in c[0] or "GROUP BY model" in c[0]]
    assert main and "coding_agent = %(ca)s" in main[0][0]
    assert main[0][1]["ca"] == "claude-code'; drop"
    assert out["coding_agent"] == "claude-code'; drop"


def test_token_efficiency_scoped_is_restricted_without_query():
    from backend.services import gateway_insights_service as g
    rec = _Fake(TOKEN_ROWS)
    with patch(f"{SVC}.execute_query", rec):
        out = g.get_token_efficiency(allowed_workspace_ids=["ws1"])
    assert out["restricted"] is True and out["models"] == [] and rec.calls == []


def test_token_efficiency_missing_table_is_unavailable():
    from backend.services import gateway_insights_service as g
    with patch(f"{SVC}.execute_query", _Fake(fail_all=True)):
        out = g.get_token_efficiency(allowed_workspace_ids=None)
    assert out["available"] is False and out["models"] == [] and out["totals"] == {}


def test_token_efficiency_zero_output_has_no_reasoning_share():
    from backend.services import gateway_insights_service as g
    rows = {"GROUP BY model": [{"destination_model": "m", "requests": 1, "input_tokens": 5,
                                           "output_tokens": 0, "reasoning_tokens": 0,
                                           "cache_read_tokens": 0, "cache_creation_tokens": 0}]}
    with patch(f"{SVC}.execute_query", _Fake(rows)):
        out = g.get_token_efficiency(allowed_workspace_ids=None)
    assert out["models"][0]["reasoning_share"] is None and out["models"][0]["cache_read_share"] == 0.0


# ── request-tag coverage ─────────────────────────────────────────────────────

TAG_ROWS = {
    "FROM uag_request_tag_coverage": [
        {"service_name": "c.s.a", "service_type": "MODEL_SERVICE", "requests": 100, "tagged_requests": 90},
        {"service_name": "c.s.b", "service_type": "MCP_SERVICE", "requests": 50, "tagged_requests": 0},
        {"service_name": "c.s.c", "service_type": "MODEL_SERVICE", "requests": 0, "tagged_requests": 0},
        {"service_name": "c.s.d", "service_type": "MODEL_SERVICE", "requests": 40, "tagged_requests": 20},
    ],
    "FROM uag_request_tag_keys": [
        {"tag_key": "team", "requests": 110, "services": 3},
        {"tag_key": "", "requests": 1, "services": 1},
    ],
}


def test_tag_coverage_overall_and_lowest_first():
    from backend.services import gateway_insights_service as g
    with patch(f"{SVC}.execute_query", _Fake(TAG_ROWS)):
        out = g.get_request_tag_coverage(allowed_workspace_ids=None)
    assert out["restricted"] is False and out["available"] is True
    t = out["totals"]
    assert (t["requests"], t["tagged_requests"], t["coverage_pct"]) == (190, 110, 57.9)
    assert t["services"] == 3 and t["untagged_services"] == 1   # zero-request service excluded
    assert [s["service_name"] for s in out["services"]] == ["c.s.b", "c.s.d", "c.s.a"]
    assert out["services"][0]["coverage_pct"] == 0.0
    assert out["tag_keys"] == [{"tag_key": "team", "requests": 110, "services": 3}]


def test_tag_coverage_scoped_is_restricted_without_query():
    from backend.services import gateway_insights_service as g
    rec = _Fake(TAG_ROWS)
    with patch(f"{SVC}.execute_query", rec):
        out = g.get_request_tag_coverage(allowed_workspace_ids=["ws1"])
    assert {k: v for k, v in out.items() if k != "window"} == {
        "restricted": True, "available": False, "totals": {}, "services": [], "tag_keys": []}
    assert rec.calls == []


def test_tag_coverage_missing_table_is_unavailable_empty():
    from backend.services import gateway_insights_service as g
    with patch(f"{SVC}.execute_query", _Fake(fail_all=True)):
        out = g.get_request_tag_coverage(allowed_workspace_ids=None)
    assert out["available"] is False and out["services"] == [] and out["tag_keys"] == []
    assert out["totals"]["coverage_pct"] is None and out["totals"]["services"] == 0


def test_tag_coverage_keys_missing_still_returns_services():
    from backend.services import gateway_insights_service as g
    with patch(f"{SVC}.execute_query", _Fake(TAG_ROWS, fail_on=("FROM uag_request_tag_keys",))):
        out = g.get_request_tag_coverage(allowed_workspace_ids=None)
    assert out["available"] is True and len(out["services"]) == 3 and out["tag_keys"] == []


# ── routes ───────────────────────────────────────────────────────────────────

def test_v3_routes_respect_scope(app_client):
    with patch("backend.api.gateway.get_allowed_workspace_ids", return_value=["ws1"]), \
         patch(f"{SVC}.execute_query", _Fake(LEGACY_ROWS)) as rec:
        r = app_client.get("/api/v1/gateway/legacy-traffic")
        assert r.status_code == 200
        body = r.json()
        assert body["scoped"] is True and body["available"] is True
        assert all(p.get("ws") == ["ws1"] for _, p in rec.calls)

        tc = app_client.get("/api/v1/gateway/token-efficiency")
        assert tc.status_code == 200 and tc.json()["restricted"] is True

        tg = app_client.get("/api/v1/gateway/request-tag-coverage")
        assert tg.status_code == 200 and tg.json()["restricted"] is True


def test_token_efficiency_route_passes_coding_agent_filter(app_client):
    with patch("backend.api.gateway.get_allowed_workspace_ids", return_value=None), \
         patch(f"{SVC}.execute_query", _Fake(TOKEN_ROWS)) as rec:
        r = app_client.get("/api/v1/gateway/token-efficiency", params={"coding_agent": "codex"})
    assert r.status_code == 200
    body = r.json()
    assert body["coding_agent"] == "codex" and body["restricted"] is False
    assert any(p.get("ca") == "codex" for _, p in rec.calls)


def test_v3_routes_account_wide_for_admin(app_client):
    with patch("backend.api.gateway.get_allowed_workspace_ids", return_value=None), \
         patch(f"{SVC}.execute_query", _Fake(TAG_ROWS)):
        r = app_client.get("/api/v1/gateway/request-tag-coverage")
    assert r.status_code == 200
    assert r.json()["restricted"] is False and r.json()["totals"]["requests"] == 190


def test_legacy_traffic_prefers_exact_totals_over_capped_sums():
    """The 30-day snapshot is a capped ranking; KPIs come from legacy_endpoint_traffic_totals."""
    from backend.services import gateway_insights_service as g
    answers = {**LEGACY_ROWS, "FROM legacy_endpoint_traffic_totals": [
        {"endpoints": 3267, "pay_per_token_endpoints": 3000, "requesters": 9000, "requests": 99_000_000,
         "input_tokens": 1, "output_tokens": 2}]}
    rec = _Fake(answers, fail_on=_NO_DAILY)
    with patch(f"{SVC}.execute_query", rec):
        out = g.get_legacy_traffic(allowed_workspace_ids=None)
    assert out["totals"] == {"endpoints": 3267, "requesters": 9000, "requests": 99_000_000, "input_tokens": 1,
                             "output_tokens": 2, "pay_per_token_endpoints": 3000, "custom_endpoints": 267}
    assert any("workspace_id = '*'" in c[0] for c in rec.calls if "legacy_endpoint_traffic_totals" in c[0])

    rec = _Fake(answers, fail_on=_NO_DAILY)
    with patch(f"{SVC}.execute_query", rec):
        g.get_legacy_traffic(allowed_workspace_ids=["ws1"])
    q = [c for c in rec.calls if "legacy_endpoint_traffic_totals" in c[0]][0]
    assert "ANY(%(ws)s)" in q[0] and q[1]["ws"] == ["ws1"]

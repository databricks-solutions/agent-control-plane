"""gateway_insights_service — usage-dashboard parity views."""
from datetime import date, timedelta
from unittest.mock import patch

SVC = "backend.services.gateway_insights_service"


class _Recorder:
    """execute_query stub: records (sql, params); returns canned rows by substring."""
    def __init__(self, answers=None, fail=False):
        self.calls, self.answers, self.fail = [], answers or {}, fail

    def __call__(self, sql, params=None):
        self.calls.append((" ".join(sql.split()), params or {}))
        if self.fail:
            raise Exception("relation does not exist")
        for needle, rows in self.answers.items():
            if needle in sql:
                return rows
        return []


class TestUsageExplorer:
    def test_admin_selection_narrows_and_dates_clamp(self):
        from backend.services import gateway_insights_service as g
        rec = _Recorder({"COUNT(DISTINCT NULLIF(service_name":
                         [{"requests": 200, "errors": 10, "throttled": 4, "input_tokens": 80, "output_tokens": 20,
                           "cached_tokens": 20, "services": 3}]})
        with patch(f"{SVC}.execute_query", rec):
            out = g.get_usage_explorer("2000-01-01", "2999-01-01", ["ws1"], None, None, allowed_workspace_ids=None)
        t = out["totals"]
        assert t["requests"] == 200 and t["error_rate"] == 5.0 and t["cache_share"] == 20.0
        lo, hi = date.fromisoformat(out["filters"]["start_date"]), date.fromisoformat(out["filters"]["end_date"])
        assert lo == date.today() - timedelta(days=g.FACT_DAYS) and hi == date.today()
        sql, params = rec.calls[0]
        assert "workspace_id = ANY(%(ws)s)" in sql and params["ws"] == ["ws1"]

    def test_scoped_caller_cannot_widen_with_selection(self):
        from backend.services import gateway_insights_service as g
        rec = _Recorder()
        with patch(f"{SVC}.execute_query", rec):
            out = g.get_usage_explorer(None, None, ["ws9"], None, None, allowed_workspace_ids=["ws1"])
        assert rec.calls == [] and out["totals"] == {}          # ws9 not allowed → empty, no query

    def test_scoped_caller_defaults_to_own_workspaces(self):
        from backend.services import gateway_insights_service as g
        rec = _Recorder()
        with patch(f"{SVC}.execute_query", rec):
            g.get_usage_explorer(None, None, [], None, None, allowed_workspace_ids=["ws1", "ws2"])
        assert all(c[1].get("ws") in (["ws1", "ws2"], None) for c in rec.calls if "uag_usage_daily_fact f" in c[0])
        assert any(sorted(c[1].get("ws") or []) == ["ws1", "ws2"] for c in rec.calls)

    def test_workspace_options_are_scoped(self):
        """The filter's workspace list must not leak other workspaces' ids to a workspace admin."""
        from backend.services import gateway_insights_service as g
        rec = _Recorder()
        with patch(f"{SVC}.execute_query", rec):
            g.get_usage_explorer(None, None, [], None, None, allowed_workspace_ids=["ws1"])
        opt = [c for c in rec.calls if "SELECT DISTINCT workspace_id" in c[0]]
        assert len(opt) == 1
        assert "workspace_id = ANY(%(ws)s)" in opt[0][0] and opt[0][1]["ws"] == ["ws1"]

    def test_scoped_caller_partial_selection_is_intersected(self):
        from backend.services import gateway_insights_service as g
        rec = _Recorder()
        with patch(f"{SVC}.execute_query", rec):
            g.get_usage_explorer(None, None, ["ws1", "ws9"], None, None, allowed_workspace_ids=["ws1", "ws2"])
        fact = [c for c in rec.calls if "uag_usage_daily_fact f" in c[0]]
        assert fact and all(c[1]["ws"] == ["ws1"] for c in fact)   # ws9 dropped, ws2 not added

    def test_trend_breakdowns_and_top_services_shaping(self):
        from backend.services import gateway_insights_service as g
        rec = _Recorder({
            "COUNT(DISTINCT NULLIF(service_name": [{"requests": 10, "errors": 1, "throttled": 0, "input_tokens": 5,
                                                   "output_tokens": 5, "cached_tokens": 0, "services": 1}],
            "GROUP BY usage_date": [{"usage_date": date(2026, 10, 28), "requests": 10, "errors": 1,
                                     "input_tokens": 5, "output_tokens": 5}],
            "GROUP BY f.auth_mode": [{"k": None, "requests": 7, "tokens": 9, "errors": 0}],
            "GROUP BY service_name": [{"service_name": "c.s.m", "service_type": "MODEL_SERVICE",
                                       "requests": 10, "errors": 1, "tokens": 10}],
        })
        with patch(f"{SVC}.execute_query", rec):
            out = g.get_usage_explorer(None, None, [], None, None, allowed_workspace_ids=None)
        assert out["trend"] == [{"usage_date": "2026-10-28", "requests": 10, "errors": 1, "input_tokens": 5, "output_tokens": 5}]
        assert set(out["breakdowns"]) == set(g._BREAKDOWN_DIMS)
        assert out["breakdowns"]["auth_mode"] == [{"key": "unknown", "requests": 7, "tokens": 9, "errors": 0}]
        assert out["top_services"] == [{"service_name": "c.s.m", "service_type": "MODEL_SERVICE",
                                        "requests": 10, "errors": 1, "tokens": 10}]

    def test_tag_filter_is_parameterised(self):
        from backend.services import gateway_insights_service as g
        rec = _Recorder()
        with patch(f"{SVC}.execute_query", rec):
            g.get_usage_explorer(None, None, [], "team", "x'; DROP TABLE y;--", allowed_workspace_ids=None)
        sql, params = rec.calls[0]
        assert "tag_key = %(tk)s AND tag_value = %(tv)s" in sql and "DROP" not in sql
        assert params["tv"] == "x'; DROP TABLE y;--"

    def test_fails_open(self):
        from backend.services import gateway_insights_service as g
        with patch(f"{SVC}.execute_query", _Recorder(fail=True)):
            out = g.get_usage_explorer(None, None, [], None, None, allowed_workspace_ids=None)
        assert out["totals"]["requests"] == 0 and out["trend"] == [] and out["top_services"] == []


class TestAccountWideViewsSuppressedForScoped:
    def test_all_restricted_without_querying(self):
        from backend.services import gateway_insights_service as g
        rec = _Recorder()
        with patch(f"{SVC}.execute_query", rec):
            for fn in (g.get_daily_activity, g.get_coding_sessions, g.get_model_performance, g.get_skills):
                assert fn(allowed_workspace_ids=["ws1"])["restricted"] is True
        assert rec.calls == []


def test_coding_sessions_rollup():
    from backend.services import gateway_insights_service as g
    daily = [
        {"usage_date": "2026-10-27", "coding_agent": "claude-code", "surface": "cli", "sessions": 5, "users": 3,
         "subagents": 2, "requests": 100, "input_tokens": 10, "output_tokens": 5, "reasoning_tokens": 1, "est_cost_usd": 2.5},
        {"usage_date": "2026-10-28", "coding_agent": "claude-code", "surface": "cli", "sessions": 7, "users": 4,
         "subagents": 1, "requests": 50, "input_tokens": 1, "output_tokens": 1, "reasoning_tokens": 0, "est_cost_usd": 1.0},
        {"usage_date": "2026-10-28", "coding_agent": "codex", "surface": "ucode codex", "sessions": 1, "users": 1,
         "subagents": 0, "requests": 10, "input_tokens": 1, "output_tokens": 1, "reasoning_tokens": 0, "est_cost_usd": 0.5},
    ]
    rec = _Recorder({"FROM uag_coding_sessions_daily": daily, "FROM uag_coding_sessions_top": []})
    with patch(f"{SVC}.execute_query", rec):
        out = g.get_coding_sessions(allowed_workspace_ids=None)
    assert out["totals"] == {"session_days": 13, "requests": 160, "est_cost_usd": 4.0, "reasoning_tokens": 1, "harnesses": 2}
    cc = out["by_harness"][0]
    assert (cc["coding_agent"], cc["requests"], cc["peak_daily_users"]) == ("claude-code", 150, 4)
    assert [t["usage_date"] for t in out["trend"]] == ["2026-10-27", "2026-10-28"]
    assert out["trend"][1]["sessions"] == 8


def test_model_performance_derived_fields():
    from backend.services import gateway_insights_service as g
    rows = [{"destination_model": "m", "requests": 200, "error_count": 10, "throttled_count": 4, "streaming_requests": 50,
             "p50_latency_ms": 100, "p95_latency_ms": 900, "p50_ttfb_ms": 50, "p95_ttfb_ms": 300, "p50_output_tps": 120.5,
             "input_tokens": 300, "cache_read_tokens": 100, "reasoning_tokens": 7}]
    with patch(f"{SVC}.execute_query", _Recorder({"FROM uag_model_performance": rows})):
        m = g.get_model_performance(allowed_workspace_ids=None)["models"][0]
    assert (m["error_rate"], m["throttle_rate"], m["cache_read_share"], m["p50_output_tps"]) == (5.0, 2.0, 25.0, 120.5)


def test_routes_pass_scope(app_client):
    with patch("backend.api.gateway.get_allowed_workspace_ids", return_value=["ws1"]), \
         patch(f"{SVC}.execute_query", _Recorder()) as _:
        for path in ("/api/v1/gateway/coding-sessions",
                     "/api/v1/gateway/model-performance", "/api/v1/gateway/skills", "/api/v1/gateway/daily-activity"):
            r = app_client.get(path)
            assert r.status_code == 200 and r.json()["restricted"] is True, path
        r = app_client.get("/api/v1/gateway/usage-explorer?workspace_ids=ws9")
        assert r.status_code == 200 and r.json()["totals"] == {}


class TestModelCreator:
    """Usage Explorer's model-creator view (columns added by workflow 11)."""

    def _run(self, answers=None, fail=False):
        from unittest.mock import patch
        from backend.services import gateway_insights_service as g
        calls = []
        def fake(sql, params=None):
            flat = " ".join(sql.split())
            calls.append((flat, params))
            if fail and "model_creator" in flat:
                raise Exception('column "model_creator" does not exist')
            for needle, rows in (answers or {}).items():
                if needle in flat:
                    return rows
            return []
        with patch.object(g, "execute_query", fake):
            return g.get_usage_explorer(allowed_workspace_ids=["w1"]), calls

    def test_totals_and_trend_with_spend(self):
        out, calls = self._run({
            "GROUP BY model_creator ORDER BY": [{"creator": "Anthropic", "requests": 10, "tokens": 100, "est_spend_usd": 1.234}],
            "GROUP BY usage_date, model_creator": [{"usage_date": "2026-12-01", "creator": "OpenAI", "requests": 3, "tokens": 9, "est_spend_usd": 0.5}],
        })
        assert out["by_creator"]["totals"] == [{"creator": "Anthropic", "requests": 10, "tokens": 100, "est_spend_usd": 1.23}]
        assert out["by_creator"]["trend"][0]["creator"] == "OpenAI"
        q = [c for c in calls if "GROUP BY model_creator ORDER BY" in c[0]][0]
        assert "f.workspace_id = ANY(%(ws)s)" in q[0] and q[1]["ws"] == ["w1"]  # scoped like the rest
        assert "model_creator" in [d for d in __import__("backend.services.gateway_insights_service", fromlist=["x"])._BREAKDOWN_DIMS]

    def test_missing_columns_do_not_blank_the_view(self):
        out, _ = self._run({"SUM(throttled_count) AS throttled": [{"requests": 5}]}, fail=True)
        assert out["by_creator"] == {"totals": [], "trend": []}
        assert out["totals"]["requests"] == 5


class TestSmartRouting:
    AGENTS = [
        {"coding_agent": "codex", "baseline_model": "gpt-6-1-sol", "requests": 1000, "routed_requests": 100,
         "routed_spend": 30.0, "baseline_spend": 20.0, "unpriced_tokens": 0},
        {"coding_agent": "claude-code", "baseline_model": "claude-opus-5-5", "requests": 9000, "routed_requests": 300,
         "routed_spend": 50.0, "baseline_spend": 80.0, "unpriced_tokens": 500},
        {"coding_agent": "ucode", "baseline_model": "", "requests": 10, "routed_requests": 5,
         "routed_spend": 0.0, "baseline_spend": 0.0, "unpriced_tokens": 900},
        {"coding_agent": "Genie", "baseline_model": "", "requests": 50000, "routed_requests": 0,
         "routed_spend": 0.0, "baseline_spend": 0.0, "unpriced_tokens": 0},
    ]

    def _run(self, answers=None, **kw):
        from backend.services import gateway_insights_service as g
        base = {"GROUP BY coding_agent": self.AGENTS,
                "FROM uag_smart_routing_totals": [{"sessions": 1000, "routed_sessions": 20, "users": 100, "routed_users": 9}]}
        rec = _Recorder({**base, **(answers or {})})
        with patch(f"{SVC}.execute_query", rec):
            return g.get_smart_routing(**kw), rec

    def test_savings_net_of_costlier_routing_and_agents_without_baseline(self):
        out, _ = self._run(allowed_workspace_ids=None)
        k = out["kpis"]
        # claude-code saves 30, codex costs 10 more → net 20 of 100 baseline; ucode / Genie have no baseline
        assert k["est_savings_usd"] == 20.0 and k["pct_saved"] == 20.0
        assert k["routed_requests"] == 405 and k["unpriced_routed_tokens"] == 1400
        assert (k["routed_session_share"], k["routed_user_share"]) == (2.0, 9.0)
        by = {a["coding_agent"]: a for a in out["agents"]}
        assert by["codex"]["est_savings_usd"] == -10.0 and by["ucode"]["est_savings_usd"] is None
        assert out["agents"][-1]["coding_agent"] == "Genie"          # never-routed agents sort last
        assert out["options"]["agents"] == ["codex", "claude-code", "ucode"]
        assert out["opt_out_reported"] is False

    def test_agent_filter_narrows_kpis_and_totals(self):
        out, rec = self._run(coding_agent="codex", allowed_workspace_ids=None)
        assert out["kpis"]["est_savings_usd"] == -10.0 and out["kpis"]["requests"] == 1000
        tot = [c for c in rec.calls if "uag_smart_routing_totals" in c[0]][0]
        assert tot[1]["agent"] == "codex" and "workspace_id = '*'" in tot[0]
        assert out["kpis"]["approx_distinct"] is False
        act = [c for c in rec.calls if "FROM uag_smart_routing_activity WHERE usage_date" in c[0]][0]
        assert act[1]["agent"] == "codex" and "workspace_id = '*'" in act[0]

    def test_daily_activity_reads_rollups_not_sums_of_agents(self):
        out, rec = self._run(allowed_workspace_ids=None)
        act = [c for c in rec.calls if "FROM uag_smart_routing_activity WHERE usage_date" in c[0]][0]
        assert act[1]["agent"] == "*" and "workspace_id = '*'" in act[0]
        opts = [c for c in rec.calls if "SELECT DISTINCT workspace_id FROM uag_smart_routing_activity" in c[0]][0]
        assert "workspace_id <> '*'" in opts[0]

    def test_window_snaps_up(self):
        out, rec = self._run(days=14, allowed_workspace_ids=None)
        assert out["window_days"] == 30
        assert [c for c in rec.calls if "uag_smart_routing_totals" in c[0]][0][1]["d"] == 30

    def test_scoped_caller_sums_own_workspaces(self):
        out, rec = self._run(workspace_ids=["ws1", "ws9"], allowed_workspace_ids=["ws1", "ws2"])
        assert all(c[1].get("ws") in (["ws1"], ["ws1", "ws2"]) for c in rec.calls if "ws" in c[1])
        tot = [c for c in rec.calls if "uag_smart_routing_totals" in c[0]][0]
        assert tot[1]["ws"] == ["ws1"] and out["kpis"]["approx_distinct"] is False
        out2, _ = self._run(allowed_workspace_ids=["ws1", "ws2"])
        assert out2["kpis"]["approx_distinct"] is True

    def test_scoped_caller_cannot_widen(self):
        out, rec = self._run(workspace_ids=["ws9"], allowed_workspace_ids=["ws1"])
        assert rec.calls == [] and out["available"] is False

    def test_weekly_mix_and_routers(self):
        out, _ = self._run({
            "GROUP BY usage_date ORDER BY usage_date": [
                {"usage_date": date(2026, 12, 1), "routed_spend": 5.0, "baseline_spend": 8.0},   # Tue
                {"usage_date": date(2026, 12, 3), "routed_spend": 1.0, "baseline_spend": 2.0},   # Thu, same week
                {"usage_date": date(2026, 11, 29), "routed_spend": 1.0, "baseline_spend": 1.5}],  # Sun, prior week
            "GROUP BY routed, model_creator": [
                {"routed": True, "model_creator": "Open source", "destination_model": "glm-5-3", "requests": 7, "tokens": 70, "est_spend_usd": 0.1},
                {"routed": False, "model_creator": "Anthropic", "destination_model": "claude-opus-5-5", "requests": 90, "tokens": 900, "est_spend_usd": 9.0},
                {"routed": False, "model_creator": "Anthropic", "destination_model": "claude-sonnet-5", "requests": 10, "tokens": 50, "est_spend_usd": 1.0}],
            "GROUP BY router_name": [{"router_name": "task_v3", "requests": 4, "tokens": 40, "routed_spend": 1.0,
                                      "baseline_spend": 3.0, "first_seen": date(2026, 10, 1), "last_seen": date(2026, 12, 2)}],
        }, allowed_workspace_ids=None)
        assert out["weekly"] == [
            {"week": "2026-11-23", "routed_spend_usd": 1.0, "baseline_spend_usd": 1.5, "est_savings_usd": 0.5},
            {"week": "2026-11-30", "routed_spend_usd": 6.0, "baseline_spend_usd": 10.0, "est_savings_usd": 4.0}]
        assert out["model_mix"]["not_routed"] == [{"creator": "Anthropic", "requests": 100, "tokens": 950}]
        assert out["top_routed_models"][0]["destination_model"] == "glm-5-3"
        assert out["routers"][0]["est_savings_usd"] == 2.0 and out["routers"][0]["last_seen"] == "2026-12-02"

    def test_missing_tables_return_empty_shape(self):
        from backend.services import gateway_insights_service as g
        with patch(f"{SVC}.execute_query", _Recorder(fail=True)):
            out = g.get_smart_routing(allowed_workspace_ids=None)
        assert out["available"] is False and out["kpis"] == {} and out["weekly"] == []

    def test_route(self, app_client):
        with patch("backend.api.gateway.get_allowed_workspace_ids", return_value=None), \
             patch(f"{SVC}.execute_query", _Recorder()):
            r = app_client.get("/api/v1/gateway/smart-routing?days=7&coding_agent=codex")
        assert r.status_code == 200 and r.json()["window_days"] == 7 and r.json()["coding_agent"] == "codex"


class TestUserSpend:
    ROWS = [
        {"requester": "a@x.com", "requests": 100, "mcp_requests": 5, "input_tokens": 1000, "output_tokens": 50,
         "cache_read_tokens": 900, "est_spend_usd": 60.0, "unpriced_tokens": 0, "active_days": 20,
         "long_ctx_requests": 2, "long_ctx_spend_usd": 15.0, "last_seen": "2026-12-03"},
        {"requester": "sp-uuid", "requests": 10, "mcp_requests": 0, "input_tokens": 100, "output_tokens": 10,
         "cache_read_tokens": 0, "est_spend_usd": 40.0, "unpriced_tokens": 7, "active_days": 0,
         "long_ctx_requests": 0, "long_ctx_spend_usd": 0.0, "last_seen": "2026-12-01"},
    ]

    def _run(self, answers=None, **kw):
        from backend.services import gateway_insights_service as g
        base = {"FROM uag_user_spend": self.ROWS,
                "FROM billing_gateway_cost_daily": [{"run_by": "a@x.com", "cost": 55.5}],
                "SELECT DISTINCT ON (requester) requester, destination_model": [{"requester": "a@x.com", "k": "claude-opus-5-5"}],
                "SELECT DISTINCT ON (requester) requester, service_name": [{"requester": "a@x.com", "k": "system.ai.claude"}]}
        rec = _Recorder({**base, **(answers or {})})
        with patch(f"{SVC}.execute_query", rec):
            return g.get_user_spend(**kw), rec

    def test_derived_fields_billed_and_top_model(self):
        out, rec = self._run(allowed_workspace_ids=None)
        a, sp = out["users"]
        assert (a["requester"], a["share"], a["avg_daily_usd"], a["cache_hit_rate"]) == ("a@x.com", 60.0, 3.0, 90.0)
        assert a["billed_usd"] == 55.5 and a["top_model"] == "claude-opus-5-5" and a["top_service"] == "system.ai.claude"
        assert sp["billed_usd"] is None and sp["avg_daily_usd"] is None and sp["cache_hit_rate"] == 0.0
        t = out["totals"]
        assert (t["users"], t["est_spend_usd"], t["long_ctx_share"], t["billed_usd"]) == (2, 100.0, 15.0, 55.5)
        main = [c for c in rec.calls if "FROM uag_user_spend" in c[0]][0]
        assert "workspace_id = '*'" in main[0]                    # account-wide view reads the roll-up rows

    def test_scoped_caller_reads_own_workspaces_everywhere(self):
        out, rec = self._run(workspace_ids=["ws1", "ws9"], allowed_workspace_ids=["ws1", "ws2"])
        scoped = [c for c in rec.calls if "uag_user_spend" in c[0] or "billing_gateway_cost_daily" in c[0]
                  or "uag_user_mix" in c[0]]
        assert scoped and all(c[1].get("ws") == ["ws1"] for c in scoped)
        assert out["approx_active_days"] is False
        out2, _ = self._run(allowed_workspace_ids=["ws1", "ws2"])
        assert out2["approx_active_days"] is True

    def test_scoped_caller_cannot_widen(self):
        out, rec = self._run(workspace_ids=["ws9"], allowed_workspace_ids=["ws1"])
        assert rec.calls == [] and out["available"] is False

    def test_missing_table_is_empty(self):
        from backend.services import gateway_insights_service as g
        with patch(f"{SVC}.execute_query", _Recorder(fail=True)):
            out = g.get_user_spend(allowed_workspace_ids=None)
        assert out["available"] is False and out["users"] == []

    def test_detail_is_scoped_and_shaped(self):
        from backend.services import gateway_insights_service as g
        rec = _Recorder({"GROUP BY destination_model": [{"k": "glm-5-3", "requests": 3, "tokens": 30, "est_spend_usd": 0.5, "creator": "Open source"}],
                         "GROUP BY service_name": [{"k": "svc", "requests": 3, "tokens": 30, "est_spend_usd": 0.5, "service_type": "MODEL_SERVICE"}]})
        with patch(f"{SVC}.execute_query", rec):
            out = g.get_user_spend_detail("a@x.com", [], allowed_workspace_ids=["ws1"])
        assert out["models"] == [{"name": "glm-5-3", "requests": 3, "tokens": 30, "est_spend_usd": 0.5, "creator": "Open source"}]
        assert out["services"][0]["service_type"] == "MODEL_SERVICE"
        assert all(c[1]["u"] == "a@x.com" and c[1]["ws"] == ["ws1"] for c in rec.calls)

    def test_routes(self, app_client):
        with patch("backend.api.gateway.get_allowed_workspace_ids", return_value=None), \
             patch(f"{SVC}.execute_query", _Recorder()):
            assert app_client.get("/api/v1/gateway/user-spend").json()["window_days"] == 30
            assert app_client.get("/api/v1/gateway/user-spend/detail?requester=a%40x.com").json()["requester"] == "a@x.com"



class TestUnitEconomicsLive:
    def _run(self, answers, **kw):
        from backend.services import gateway_insights_service as g
        rec = _Recorder(answers)
        with patch(f"{SVC}.execute_query", rec):
            return g.get_unit_economics(**kw), rec

    def test_ratio_uses_days_both_tables_cover(self):
        out, rec = self._run({
            "MIN(usage_date) AS lo": [{"lo": date.today() - timedelta(days=29), "hi": date.today()}],
            "FROM billing_gateway_cost_daily u JOIN": [{"service_name": "svc", "service_type": "MODEL_SERVICE", "cost_usd": 20.0},
                                                       {"service_name": "free", "service_type": "MODEL_SERVICE", "cost_usd": 0}],
            "FROM uag_usage_daily_fact f": [{"service_name": "svc", "requests": 1000, "input_tokens": 1_500_000, "output_tokens": 500_000}],
        }, days=90, allowed_workspace_ids=None)
        assert out["coverage"]["partial"] is True and out["window"]["days"] == 90
        assert out["services"] == [{"service_name": "svc", "service_type": "MODEL_SERVICE", "cost_usd": 20.0,
                                    "requests": 1000, "input_tokens": 1_500_000, "output_tokens": 500_000,
                                    "usd_per_1m_tokens": 10.0, "usd_per_1k_requests": 20.0}]
        cost = [c for c in rec.calls if "billing_gateway_cost_daily" in c[0]][0]
        assert cost[1]["lo"] == date.today() - timedelta(days=29)   # clipped to the fact's first day

    def test_scoped_and_narrowed(self):
        out, rec = self._run({"MIN(usage_date) AS lo": [{"lo": date(2026, 1, 1)}]},
                             workspace_ids=["ws1", "ws9"], allowed_workspace_ids=["ws1", "ws2"])
        assert all(c[1]["ws"] == ["ws1"] for c in rec.calls if "ws" in c[1])
        out2, rec2 = self._run({}, workspace_ids=["ws9"], allowed_workspace_ids=["ws1"])
        assert rec2.calls == [] and out2["services"] == []


class TestTagSpendLive:
    def _run(self, answers=None, **kw):
        from backend.services import gateway_insights_service as g
        rec = _Recorder(answers or {})
        with patch(f"{SVC}.execute_query", rec):
            return g.get_tag_spend(**kw), rec

    def test_options_only_without_key(self):
        out, rec = self._run({"GROUP BY t.tag_key, t.tag_value": [{"tag_key": "team", "tag_value": "search", "services": 2, "cost_usd": 5}]},
                             allowed_workspace_ids=None)
        assert out["options"] == [{"tag_key": "team", "tag_value": "search", "services": 2, "cost_usd": 5.0}]
        assert out["detail"] is None and out["values"] == [] and len(rec.calls) == 1

    def test_key_gives_values(self):
        out, _ = self._run({"GROUP BY t.tag_value": [{"tag_value": "search", "services": 2, "cost_usd": 5}]},
                           tag_key="team", allowed_workspace_ids=None)
        assert out["values"][0] == {"tag_value": "search", "services": 2, "cost_usd": 5.0}

    def test_key_value_gives_breakdown_scoped(self):
        out, rec = self._run({
            "SUM(u.total_cost_usd) AS cost, COUNT(DISTINCT m.service_name)": [{"cost": 12.5, "services": 2, "users": 3}],
            "GROUP BY 1 ORDER BY 1": [{"k": "2026-11-30", "cost": 12.5}],
            "SELECT m.service_name AS k": [{"k": "svc", "cost": 12.5}],
            "SELECT u.workspace_id AS k": [{"k": "ws1", "cost": 12.5}],
            "SELECT u.run_by AS k": [{"k": "a@x.com", "cost": 12.5}],
        }, tag_key="team", tag_value="search", grain="week", allowed_workspace_ids=["ws1"])
        d = out["detail"]
        assert (d["total_cost_usd"], d["services"], d["users"]) == (12.5, 2, 3)
        assert d["trend"] == [{"period": "2026-11-30", "cost_usd": 12.5}] and d["by_user"][0]["user"] == "a@x.com"
        assert all(c[1].get("ws") == ["ws1"] and c[1].get("tv") in (None, "search") for c in rec.calls)
        assert any("date_trunc('week', u.usage_date)::date" in c[0] for c in rec.calls)

    def test_routes(self, app_client):
        with patch("backend.api.gateway.get_allowed_workspace_ids", return_value=None), \
             patch(f"{SVC}.execute_query", _Recorder()):
            assert app_client.get("/api/v1/gateway/tag-spend?tag_key=team&grain=month").json()["tag_key"] == "team"
            assert app_client.get("/api/v1/gateway/unit-economics?start_date=2026-11-01").status_code == 200


def test_usage_explorer_extras_follow_filters():
    from backend.services import gateway_insights_service as g
    rec = _Recorder({
        "COUNT(DISTINCT NULLIF(service_name": [{"requests": 10, "errors": 0, "throttled": 0, "input_tokens": 1,
                                               "output_tokens": 1, "cached_tokens": 0, "services": 1}],
        "f.dimension = 'status_code'": [{"k": "200", "requests": 9}, {"k": "429", "requests": 1}],
        "GROUP BY f.service_name, f.tool_name": [{"service_name": "s", "tool_name": "search", "server_type": "MANAGED",
                                                  "requests": 4, "errors": 1, "peak_users": 2, "lat": 400}],
        "AS tools,": [{"tools": 1, "services": 1, "requests": 4, "errors": 1}],
        "FROM uag_guardrail_usage_daily f": [{"service_name": "s", "judges": "llama-guard", "checked": 3}],
    })
    with patch(f"{SVC}.execute_query", rec):
        out = g.get_usage_explorer(None, None, ["ws1"], "team", "search", allowed_workspace_ids=None)
    assert out["extra_breakdowns"]["status_code"][1] == {"key": "429", "requests": 1}
    t = out["mcp_tools"]["tools"][0]
    assert (t["tool_name"], t["errors"], t["avg_latency_ms"]) == ("search", 1, 100)
    assert out["guardrails"][0]["checked_requests"] == 3
    extras = [c for c in rec.calls if any(x in c[0] for x in ("uag_usage_dims_daily", "uag_mcp_tool_usage_daily", "uag_guardrail_usage_daily"))]
    assert extras and all("f.workspace_id = ANY(%(ws)s)" in c[0] and "uag_service_tags" in c[0] for c in extras)


class TestMigrationPlan:
    def _run(self, allowed=None):
        from backend.services import gateway_insights_service as g
        legacy = {"available": True, "scoped": allowed is not None, "window_days": 30, "totals": {"requests": 120},
                  "endpoints": [
                      {"workspace_id": "w1", "endpoint_name": "databricks-claude-sonnet-4-6", "is_pay_per_token": True, "request_count": 100},
                      {"workspace_id": "w1", "endpoint_name": "databricks-old-model", "is_pay_per_token": True, "request_count": 5},
                      {"workspace_id": "w1", "endpoint_name": "my-openai", "is_pay_per_token": False, "request_count": 10},
                      {"workspace_id": "w1", "endpoint_name": "my-custom", "is_pay_per_token": False, "request_count": 5}],
                  "note": None, "docs_url": "x"}
        rec = _Recorder({
            "FROM serving_endpoints_inventory": [{"workspace_id": "w1", "endpoint_name": "my-openai", "entity_type": "EXTERNAL_MODEL"},
                                                 {"workspace_id": "w1", "endpoint_name": "my-custom", "entity_type": "CUSTOM_MODEL"}],
            "FROM gateway_services_inventory": [{"full_name": "system.ai.claude-sonnet-4-6"}],
            "GROUP BY requester ORDER BY": [{"requester": "a@x.com", "requests": 50, "endpoints": 2, "ppt": 40, "last_seen": "2026-12-02"}],
            # legacy share: per day from the fact's first day (2026-11-30), not per bucket
            "SELECT MIN(usage_date) AS lo FROM uag_usage_daily_fact": [{"lo": "2026-11-30"}],
            "usage_date >= %(fact_lo)s": [{"requests": 10}],
            "FROM legacy_traffic_daily": [{"k": "2026-11-23", "requests": 30, "ppt": 20}, {"k": "2026-11-30", "requests": 10, "ppt": 5}],
            "FROM uag_usage_daily_fact": [{"k": "2026-11-30", "requests": 90}],
        })
        with patch(f"{SVC}.get_legacy_traffic", return_value=legacy), patch(f"{SVC}.execute_query", rec):
            return g.get_migration_plan("week", allowed_workspace_ids=allowed), rec

    def test_statuses_replacements_and_share(self):
        out, rec = self._run()
        by = {p["endpoint_name"]: p for p in out["plan"]}
        assert by["databricks-claude-sonnet-4-6"]["status"] == "switch"
        assert by["databricks-claude-sonnet-4-6"]["replacement"] == "system.ai.claude-sonnet-4-6"
        assert by["databricks-old-model"]["status"] == "no_service" and by["databricks-old-model"]["replacement"] is None
        assert by["my-openai"]["status"] == "provider_service" and by["my-custom"]["status"] == "not_supported"
        assert out["status_summary"][0] == {"status": "switch", "label": "Switch now", "endpoints": 1, "requests": 100}
        assert out["callers"][0]["pay_per_token_requests"] == 40
        assert out["trend"][0]["gateway_requests"] is None and out["trend"][1]["legacy_share"] == 10.0
        assert out["legacy_share"] == 10.0          # only weeks both sources cover
        assert any("date_trunc('week', usage_date)::date" in c[0] for c in rec.calls)

    def test_scoped_reads_are_filtered(self):
        out, rec = self._run(allowed=["w1"])
        scoped = [c for c in rec.calls if any(t in c[0] for t in ("serving_endpoints_inventory", "legacy_endpoint_traffic",
                                                                  "legacy_traffic_daily", "uag_usage_daily_fact"))]
        assert scoped and all(c[1].get("ws") == ["w1"] for c in scoped)


class TestActualCost:
    """Request-level cost (uag_cost_daily / uag_cost_budget_daily / uag_request_tag_spend_daily)."""

    def test_spend_source_needs_priced_flag(self):
        from backend.services import gateway_insights_service as g
        with patch(f"{SVC}.execute_query", _Recorder({"uag_spend_source": [{"cost_start": "2026-12-09", "priced": True}]})):
            assert g.get_spend_source() == {"cost_start": "2026-12-09", "actual": True}
        with patch(f"{SVC}.execute_query", _Recorder({"uag_spend_source": [{"cost_start": "2026-12-09", "priced": False}]})):
            assert g.get_spend_source() == {"cost_start": None, "actual": False}
        with patch(f"{SVC}.execute_query", _Recorder(fail=True)):   # table not synced yet
            assert g.get_spend_source() == {"cost_start": None, "actual": False}

    def test_cost_groups_token_types_and_long_context(self):
        from backend.services import gateway_insights_service as g
        rows = [
            {"period": "2026-12-20", "token_type": "INPUT", "usage_unit": "TOKEN", "token_flavor": "NORMAL",
             "usd": 10, "qty": 1_000_000, "ext": 0},
            {"period": "2026-12-20", "token_type": "CACHE_READ", "usage_unit": "TOKEN", "token_flavor": "LONG_CONTEXT",
             "usd": 5, "qty": 10_000_000, "ext": 1},
            {"period": "2026-12-21", "token_type": None, "usage_unit": "DBU", "token_flavor": None,
             "usd": 5, "qty": 3, "ext": 0},
        ]
        rec = _Recorder({"GROUP BY 1, 2, 3, 4": rows,
                         "uag_cost_coverage_daily": [{"attributed": 20, "billed": 50, "billed_gateway": 20}]})
        with patch(f"{SVC}.execute_query", rec):
            out = g.get_gateway_cost("2026-12-20", "2026-12-21", "day", [], allowed_workspace_ids=None)
        assert out["available"] and out["totals"]["spend_usd"] == 20
        assert out["totals"]["long_ctx_spend_usd"] == 5 and out["totals"]["long_ctx_share"] == 25.0
        types = {t["token_type"]: t for t in out["by_token_type"]}
        assert types["Input"]["usd_per_1m_tokens"] == 10 and types["Cache read"]["share"] == 25.0
        assert types["Batch (DBU)"]["tokens"] == 0          # DBU quantity isn't tokens
        assert [t["period"] for t in out["trend"]] == ["2026-12-20", "2026-12-21"]
        assert out["coverage"] == {"attributed_usd": 20, "billed_usd": 50, "billed_gateway_usd": 20,
                                   "bypassed_usd": 30, "attributed_share": 40.0}

    def test_cost_is_workspace_scoped(self):
        from backend.services import gateway_insights_service as g
        rec = _Recorder()
        with patch(f"{SVC}.execute_query", rec):
            out = g.get_gateway_cost(None, None, "day", ["ws9"], allowed_workspace_ids=["ws1"])
        assert out["available"] is False and not [c for c in rec.calls if "uag_cost_daily" in c[0]]
        rec = _Recorder()
        with patch(f"{SVC}.execute_query", rec):
            g.get_gateway_cost(None, None, "day", [], allowed_workspace_ids=["ws1"])
        cost_calls = [c for c in rec.calls if "uag_cost_daily" in c[0]]
        assert cost_calls and all(c[1]["ws"] == ["ws1"] for c in cost_calls)

    def test_request_tag_spend_keys_and_values(self):
        from backend.services import gateway_insights_service as g
        rec = _Recorder({
            "GROUP BY tag_key": [{"tag_key": "app", "vals": 2, "requests": 9, "tokens": 90, "usd": 3}],
            "GROUP BY tag_value": [{"tag_value": "a", "requests": 6, "tokens": 60, "usd": 2},
                                   {"tag_value": "b", "requests": 3, "tokens": 30, "usd": 1}],
        })
        with patch(f"{SVC}.execute_query", rec):
            out = g.get_request_tag_spend(None, None, [], "app", allowed_workspace_ids=None)
        assert out["keys"][0]["spend_usd"] == 3 and out["values"][0]["share"] == 66.7
        lo = date.fromisoformat(out["window"]["start_date"])
        assert lo >= date.today() - timedelta(days=g.REQUEST_TAG_DAYS)
        vals = [c for c in rec.calls if "GROUP BY tag_value" in c[0]][0]
        assert vals[1]["tk"] == "app"

    def test_budget_spend_joins_names_and_scopes(self):
        from backend.services import gateway_insights_service as g
        rec = _Recorder({
            "GROUP BY s.budget_id ORDER BY": [{"budget_id": "b1", "usd": 12.5, "requests": 4,
                                               "first_day": date(2026, 12, 20), "last_day": date(2026, 12, 21)}],
            "FROM uag_budget_status": [{"budget_id": "b1", "display_name": "Team A", "max_threshold_usd": 100,
                                        "time_period": "MONTH", "enforce": True}],
        })
        with patch(f"{SVC}.execute_query", rec):
            out = g.get_budget_spend(None, None, allowed_workspace_ids=["ws1"])
        b = out["budgets"][0]
        assert b["display_name"] == "Team A" and b["limit_usd"] == 100 and b["enforce"] and b["spend_usd"] == 12.5
        spend_calls = [c for c in rec.calls if "uag_cost_budget_daily" in c[0]]
        assert spend_calls and all(c[1]["ws"] == ["ws1"] for c in spend_calls)
        rec = _Recorder()
        with patch(f"{SVC}.execute_query", rec):
            assert g.get_budget_spend(None, None, allowed_workspace_ids=[])["budgets"] == [] and rec.calls == []


def test_cost_model_names_match_usage_form():
    from backend.services import gateway_insights_service as g
    assert g._model_name("CLAUDE_OPUS_5_5") == "claude-opus-5-5" and g._model_name(None) is None


class TestUsageFields:
    """Budget denials, delegation (run_by ≠ run_as), AI Functions, users by source."""

    def test_budget_denials_share_and_daily(self):
        from backend.services import gateway_insights_service as g
        rec = _Recorder({
            "GROUP BY 1, 2 ORDER BY 1": [{"usage_date": "2026-12-20", "key": "ALLOWED", "n": 90},
                                         {"usage_date": "2026-12-20", "key": "DENIED", "n": 10}],
            "dimension = 'budget_decision' GROUP BY key": [{"key": "ALLOWED", "n": 90}, {"key": "DENIED", "n": 10},
                                                          {"key": "NO_MATCH", "n": 900}],
            "COUNT(DISTINCT requester) AS u": [{"n": 10, "u": 2}],
            "GROUP BY requester ORDER BY": [{"requester": "a@x", "n": 8, "services": 1, "last_denied": "t"}],
        })
        with patch(f"{SVC}.execute_query", rec):
            out = g.get_budget_denials(None, None, allowed_workspace_ids=None)
        assert out["totals"] == {"denied": 10, "allowed": 90, "no_match": 900, "denied_share_of_matched": 10.0,
                                 "requesters": 2}
        assert out["daily"] == [{"usage_date": "2026-12-20", "allowed": 90, "denied": 10}]
        assert out["by_requester"][0] == {"requester": "a@x", "requests": 8, "last_denied": "t", "services": 1,
                                          "requester_name": None}

    def test_usage_fields_are_workspace_scoped(self):
        from backend.services import gateway_insights_service as g
        fns = (g.get_budget_denials, g.get_identity_delegation, g.get_ai_functions, g.get_users_by_source)
        for fn in fns:
            rec = _Recorder()
            with patch(f"{SVC}.execute_query", rec):
                fn(None, None, allowed_workspace_ids=["ws1"])
            assert rec.calls and all(c[1].get("ws") == ["ws1"] for c in rec.calls), fn.__name__
            rec = _Recorder()
            with patch(f"{SVC}.execute_query", rec):
                out = fn(None, None, allowed_workspace_ids=[])
            assert rec.calls == [] and out["scoped"], fn.__name__

    def test_ai_functions_join_billing_and_users(self):
        from backend.services import gateway_insights_service as g
        rec = _Recorder({
            "FROM uag_ai_function_daily WHERE usage_date BETWEEN %(lo)s AND %(hi)s GROUP BY function_name":
                [{"function_name": "AI_PARSE_DOCUMENT", "n": 100, "e": 2, "lat": 5000, "lc": 100, "p95": 120,
                  "pok": 400, "pf": 3, "tokens": 0}],
            "uag_ai_function_billing_daily": [{"function_name": "AI_PARSE_DOCUMENT", "usd": 45.5},
                                              {"function_name": "AI_SEARCH", "usd": 1.0}],
            "GROUP BY function_name": [{"function_name": "AI_PARSE_DOCUMENT", "u": 3}],
        })
        with patch(f"{SVC}.execute_query", rec):
            out = g.get_ai_functions(None, None, allowed_workspace_ids=None)
        f = out["by_function"][0]
        assert f["function_name"] == "AI_PARSE_DOCUMENT" and f["avg_latency_ms"] == 50 and f["users"] == 3
        assert f["billed_usd"] == 45.5 and f["error_rate_pct"] == 2.0 and f["pages_failed"] == 3
        assert out["by_function"][1]["function_name"] == "AI_SEARCH" and out["by_function"][1]["requests"] == 0
        assert out["totals"]["billed_usd"] == 46.5 and out["totals"]["functions"] == 1


def test_coding_sessions_model_mix():
    from backend.services import gateway_insights_service as g
    rec = _Recorder({"FROM uag_coding_model_daily": [
        {"usage_date": date(2026, 12, 20), "coding_agent": "claude-code", "model": "gpt-6-3-astra",
         "model_creator": "OpenAI", "sessions": 3, "requests": 40, "tokens": 900, "usd": 1.23456}]})
    with patch(f"{SVC}.execute_query", rec):
        out = g.get_coding_sessions(allowed_workspace_ids=None)
    assert out["mix"] == [{"usage_date": "2026-12-20", "coding_agent": "claude-code", "model": "gpt-6-3-astra",
                           "model_creator": "OpenAI", "sessions": 3, "requests": 40, "tokens": 900,
                           "est_cost_usd": 1.2346}]
    assert g.get_coding_sessions(allowed_workspace_ids=["ws1"])["mix"] == []


def test_usage_fields_clamp_to_retention_and_coding_reasoning_effort():
    from backend.services import gateway_insights_service as g
    rec = _Recorder()
    with patch(f"{SVC}.execute_query", rec):
        out = g.get_budget_denials("2026-01-01", None, allowed_workspace_ids=None)
    assert out["window"]["days"] <= g.USAGE_FIELDS_DAYS
    rec = _Recorder({"dimension = 'reasoning_effort'": [{"key": "high", "n": 30}, {"key": "low", "n": 10}]})
    with patch(f"{SVC}.execute_query", rec):
        out = g.get_coding_sessions(allowed_workspace_ids=None)
    assert out["reasoning_effort"] == [{"key": "high", "request_count": 30, "share": 75.0},
                                       {"key": "low", "request_count": 10, "share": 25.0}]


class TestSkillsInventory:
    def test_merges_registered_with_usage(self):
        from backend.services import gateway_insights_service as g
        rec = _Recorder({
            "FROM uag_skill_usage": [{"skill_name": "c.s.used", "loads": 9, "bundle_fetches": 2, "users": 3,
                                      "last_used": "2026-12-30"},
                                     {"skill_name": "hidden.s.other", "loads": 4, "bundle_fetches": 0, "users": 1,
                                      "last_used": "2026-12-29"}],
            "FROM uc_skills_inventory": [{"full_name": "c.s.used", "bundle_name": "used", "description": "d",
                                          "owner": "o", "create_time": None, "finalized": True, "delta_shared": True},
                                         {"full_name": "c.s.idle", "bundle_name": "idle", "description": "",
                                          "owner": "o", "create_time": None, "finalized": True, "delta_shared": False}]})
        with patch(f"{SVC}.execute_query", rec):
            out = g.get_skills(allowed_workspace_ids=None)
        by = {s["skill_name"]: s for s in out["skills"]}
        assert by["c.s.used"]["registered"] is True and by["c.s.used"]["delta_shared"] is True
        assert by["hidden.s.other"]["registered"] is False      # loaded, not visible in UC
        assert by["c.s.idle"]["loads"] == 0 and by["c.s.idle"]["registered"] is True
        assert out["inventory_available"] is True and out["registered"] == 2 and out["unused"] == 1

    def test_missing_inventory_is_unknown(self):
        from backend.services import gateway_insights_service as g

        def q(sql, params=None):
            if "uc_skills_inventory" in sql:
                raise Exception("relation does not exist")
            if "FROM uag_skill_usage" in sql:
                return [{"skill_name": "c.s.used", "loads": 1, "bundle_fetches": 0, "users": 1, "last_used": None}]
            return []
        with patch(f"{SVC}.execute_query", q):
            out = g.get_skills(allowed_workspace_ids=None)
        assert out["inventory_available"] is False and out["unused"] is None
        assert out["skills"][0]["registered"] is None

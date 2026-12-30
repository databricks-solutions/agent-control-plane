"""AI Gateway › Coding agents depth (GET /gateway/coding-depth).

Harness families, exact distinct counts done in SQL, per-session medians, the harness
filter, restricted for scoped callers, and "not available" (never zero traffic) when
the tables aren't synced or a query fails.
"""
from unittest.mock import patch

SVC = "backend.services.gateway_insights_service"


class _Fake:
    """execute_query stub: records (sql, params); answers by substring. The daily_synced()
    "has rows" probe answers synced unless the table is in ``unsynced``."""
    def __init__(self, answers=None, unsynced=(), fail=()):
        self.calls, self.answers, self.unsynced, self.fail = [], answers or {}, unsynced, fail

    def __call__(self, sql, params=None):
        flat = " ".join(sql.split())
        if flat.startswith("SELECT 1 FROM"):
            return [] if flat.split()[3] in self.unsynced else [{"x": 1}]
        self.calls.append((flat, params or {}))
        for needle in self.fail:
            if needle in flat:
                raise RuntimeError("boom")
        for needle, rows in self.answers.items():
            if needle in flat:
                return rows
        return []

    def find(self, needle):
        return [c for c in self.calls if needle in c[0]]


def _svc():
    from backend.services import gateway_coding_service as c
    return c


ANSWERS = {
    "cd:totals": [{"users": 3, "requests": 120, "cost_usd": 12.5}],
    "cd:session_totals": [{"sessions": 4, "session_users": 2, "tokens_median": 15000.4, "tokens_p90": 900000.0,
                           "cost_median": 0.25, "cost_p90": 4.5, "subagent_sessions": 1, "subagents": 3}],
    "cd:harness_users": [
        {"harness": "Claude Code", "variants": ["claude-code"], "users": 2, "requests": 100, "tokens": 5000,
         "cost_usd": 12.0},
        {"harness": "GitHub Copilot", "variants": ["copilot", "Github Copilot Chat"], "users": 1, "requests": 20,
         "tokens": 800, "cost_usd": 0.5}],
    "cd:harness_daily": [
        {"usage_date": "2026-12-01", "harness": "Claude Code", "users": 2},
        {"usage_date": "2026-12-02", "harness": "Claude Code", "users": 1},
        {"usage_date": "2026-12-01", "harness": "GitHub Copilot", "users": 1}],
    "cd:harness_sessions": [{"harness": "Claude Code", "sessions": 4, "session_users": 2, "tokens_median": 15000,
                             "tokens_p90": 900000, "cost_median": 0.25, "cost_p90": 4.5,
                             "subagent_sessions": 1, "subagents": 3}],
    "cd:harness_models": [{"harness": "Claude Code", "model": "claude-sonnet", "sessions": 3},
                          {"harness": "Claude Code", "model": "claude-opus", "sessions": 1}],
    "cd:models": [{"model": "claude-sonnet", "model_creator": "Anthropic", "sessions": 3, "users": 2,
                   "requests": 80, "tokens": 4000, "cost_usd": 9.0}],
    "cd:distribution": [{"token_bucket": "10–100K", "cost_bucket": "$0.10–1", "sessions": 3},
                        {"token_bucket": "100K–1M", "cost_bucket": "$1–10", "sessions": 1}],
    "cd:top_users": [{"requester": "a@x.com", "active_days": 2, "requests": 90, "tokens": 4500, "cost_usd": 11.0},
                     {"requester": "sp-123", "active_days": 1, "requests": 30, "tokens": 1300, "cost_usd": 1.5}],
    "cd:trend_total": [{"period": "2026-12-01", "users": 3}, {"period": "2026-12-02", "users": 1}],
    "cd:trend": [{"period": "2026-12-01", "harness": "Claude Code", "users": 2},
                 {"period": "2026-12-01", "harness": "GitHub Copilot", "users": 1},
                 {"period": "2026-12-02", "harness": "Claude Code", "users": 1}],
    "cd:user_sessions": [{"requester": "a@x.com", "sessions": 3}],
    "cd:user_harness": [{"requester": "a@x.com", "harness": "Claude Code", "cost_usd": 11.0, "requests": 90},
                        {"requester": "sp-123", "harness": "GitHub Copilot", "cost_usd": 0.5, "requests": 20},
                        {"requester": "sp-123", "harness": "Claude Code", "cost_usd": 1.0, "requests": 10}],
    "uag_service_principal_names": [{"application_id": "sp-123", "display_name": "ci-bot"}],
}


def _run(answers=ANSWERS, **kw):
    fake = _Fake(answers, unsynced=kw.pop("unsynced", ()), fail=kw.pop("fail", ()))
    with patch(f"{SVC}.execute_query", side_effect=fake):
        out = _svc().get_coding_depth(**kw)
    return out, fake


# ── harness families ────────────────────────────────────────────────────────

def test_harness_family_mapping_case_insensitive():
    c = _svc()
    cases = {"copilot": "GitHub Copilot", "Copilot-CLI": "GitHub Copilot", "Github Copilot Chat": "GitHub Copilot",
             "GITHUB_AUTOPILOT": "GitHub Copilot", "claude-code": "Claude Code", "Claude-Desktop": "Claude Desktop",
             "codex": "Codex", "codex-desktop": "Codex Desktop", "Antigravity-Client": "Antigravity",
             "antigravity": "Antigravity", "gemini": "Gemini CLI", "gemini-cli-mcp-client": "Gemini CLI",
             "vscode-agent-host": "vscode-agent-host", "Cursor": "Cursor"}
    for raw, fam in cases.items():
        assert c.harness_family(raw) == fam, raw


def test_family_sql_lowercases_and_keeps_raw_names():
    sql = _svc()._family_sql("coding_agent")
    assert "LOWER(TRIM(coding_agent))" in sql
    assert "WHEN 'github copilot chat' THEN 'GitHub Copilot'" in sql
    assert sql.endswith("ELSE TRIM(coding_agent) END)")


# ── shape ───────────────────────────────────────────────────────────────────

def test_shape_and_values():
    out, _ = _run(start_date=None, end_date=None, grain="day")
    assert out["available"] is True and out["restricted"] is False and out["harness"] is None
    assert set(out["window"]) >= {"start", "end", "days", "max_days", "clamped"}
    assert out["window"]["max_days"] == 30
    assert set(out) >= {"spend_source", "kpis", "harnesses", "active_users_trend", "sessions_by_model",
                        "distribution", "top_users", "grain"}
    k = out["kpis"]
    assert k["users"] == 3 and k["sessions"] == 4 and k["sessions_per_user"] == 2.0 and k["requests"] == 120
    assert k["tokens_per_session_median"] == 15000 and k["tokens_per_session_p90"] == 900000
    assert k["cost_per_session_median"] == 0.25 and k["cost_per_session_p90"] == 4.5 and k["cost_usd"] == 12.5
    assert k["subagent_session_pct"] == 25.0 and k["subagents_per_session"] == 3.0

    cc = next(h for h in out["harnesses"] if h["harness"] == "Claude Code")
    assert cc["has_sessions"] is True and cc["sessions"] == 4 and cc["sessions_per_user"] == 2.0
    assert cc["peak_daily_users"] == 2 and cc["avg_daily_users"] == 1.5  # 3 user-days over the 2 days with data
    assert cc["models"] == 2 and cc["top_model"] == "claude-sonnet"
    assert cc["tokens_per_session_median"] == 15000 and cc["cost_per_session_p90"] == 4.5
    assert set(cc) == {"harness", "variants", "has_sessions", "users", "avg_daily_users", "peak_daily_users",
                       "sessions", "sessions_per_user", "requests", "tokens", "tokens_per_session_median",
                       "cost_usd", "cost_per_session_median", "cost_per_session_p90", "subagent_session_pct",
                       "models", "top_model"}

    assert out["active_users_trend"] == [
        {"period": "2026-12-01", "total": 3, "Claude Code": 2, "GitHub Copilot": 1},
        {"period": "2026-12-02", "total": 1, "Claude Code": 1, "GitHub Copilot": 0}]
    assert out["sessions_by_model"][0] == {"model": "claude-sonnet", "model_creator": "Anthropic", "sessions": 3,
                                           "users": 2, "requests": 80, "tokens": 4000, "cost_usd": 9.0}
    d = out["distribution"]
    assert [b["bucket"] for b in d["tokens_per_session"]] == ["<10K", "10–100K", "100K–1M", "1–10M", ">10M"]
    assert [b["bucket"] for b in d["cost_per_session"]] == ["<$0.10", "$0.10–1", "$1–10", "$10–100", ">$100"]
    assert [b["sessions"] for b in d["tokens_per_session"]] == [0, 3, 1, 0, 0]
    assert [b["sessions"] for b in d["cost_per_session"]] == [0, 3, 1, 0, 0]

    a, sp = out["top_users"]
    assert a == {"requester": "a@x.com", "requester_name": None, "sessions": 3, "active_days": 2, "requests": 90,
                 "tokens": 4500, "cost_usd": 11.0, "top_harness": "Claude Code"}
    assert sp["requester_name"] == "ci-bot" and sp["sessions"] == 0 and sp["top_harness"] == "Claude Code"


def test_harness_without_session_ids_has_sessions_false():
    out, _ = _run()
    gh = next(h for h in out["harnesses"] if h["harness"] == "GitHub Copilot")
    assert gh["has_sessions"] is False and gh["users"] == 1 and gh["requests"] == 20
    assert gh["variants"] == ["Github Copilot Chat", "copilot"]
    for key in ("sessions_per_user", "tokens_per_session_median", "cost_per_session_median",
                "cost_per_session_p90", "subagent_session_pct"):
        assert gh[key] is None, key


def test_distinct_users_and_percentiles_are_done_in_sql():
    """Users are COUNT(DISTINCT requester) over the whole range (not per-day sums), and
    the medians are PERCENTILE_CONT over per-session totals summed across days."""
    _, fake = _run()
    (tot,) = fake.find("cd:totals")
    assert "COUNT(DISTINCT requester) AS users" in tot[0] and "GROUP BY" not in tot[0]
    (st,) = fake.find("cd:session_totals")
    assert "GROUP BY s.session_id" in st[0] and "SUM(s.input_tokens + s.output_tokens) AS tokens" in st[0]
    assert "PERCENTILE_CONT(0.5) WITHIN GROUP (ORDER BY tokens)" in st[0]
    assert "PERCENTILE_CONT(0.9) WITHIN GROUP (ORDER BY cost_usd)" in st[0]
    (trend,) = fake.find("cd:trend ")
    assert "COUNT(DISTINCT requester) AS users" in trend[0] and trend[1]["top"] == ["Claude Code", "GitHub Copilot"]


def test_trend_folds_beyond_top_8_into_other():
    rows = [{"harness": f"h{i}", "variants": [f"h{i}"], "users": 20 - i, "requests": 1, "tokens": 1, "cost_usd": 0}
            for i in range(10)]
    answers = {**ANSWERS, "cd:harness_users": rows,
               "cd:trend": [{"period": "2026-12-01", "harness": "Other", "users": 2},
                             {"period": "2026-12-01", "harness": "h0", "users": 5}],
               "cd:trend_total": [{"period": "2026-12-01", "users": 6}]}
    out, fake = _run(answers)
    (trend,) = fake.find("cd:trend ")
    assert trend[1]["top"] == [f"h{i}" for i in range(8)] and "ELSE 'Other'" in trend[0]
    row = out["active_users_trend"][0]
    assert row["total"] == 6 and row["Other"] == 2 and row["h0"] == 5 and row["h7"] == 0


def test_harness_filter_narrows_every_query():
    out, fake = _run(harness="Claude Code")
    assert out["harness"] == "Claude Code"
    data = [c for c in fake.calls if "cd:" in c[0]]
    assert data and all(c[1].get("harness") == "Claude Code" and "= %(harness)s" in c[0] for c in data)


def test_restricted_for_scoped_callers():
    out, fake = _run(allowed_workspace_ids=["1"])
    assert out["restricted"] is True and out["harnesses"] == [] and fake.calls == []


def test_not_synced_is_unavailable():
    out, fake = _run(unsynced=("uag_coding_user_daily",))
    assert out["available"] is False and "synced" in out["note"]
    assert out["kpis"]["users"] == 0 and fake.calls == []


def test_empty_session_tables_still_available():
    # sessionless harnesses only (Cursor, Antigravity): the session tables are empty,
    # which is zero sessions, not "not synced"
    out, _ = _run(unsynced=("uag_coding_session_daily", "uag_coding_session_model_daily"))
    assert out["available"] is True


def test_failed_query_is_unavailable_not_zero():
    out, _ = _run(fail=("cd:models",))
    assert out["available"] is False and "couldn't be read" in out["note"]
    assert out["harnesses"] == [] and out["top_users"] == []


def test_route_passes_params():
    from backend.api import gateway
    with patch("backend.services.gateway_coding_service.get_coding_depth", return_value={"ok": 1}) as m, \
            patch.object(gateway, "get_allowed_workspace_ids", return_value=None):
        assert gateway.coding_depth("2026-12-01", "2026-12-10", "week", "Codex", user=object()) == {"ok": 1}
    m.assert_called_once_with(None, "2026-12-01", "2026-12-10", "week", "Codex")

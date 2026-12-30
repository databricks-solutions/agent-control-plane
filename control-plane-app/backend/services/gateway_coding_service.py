"""AI Gateway › Coding agents: depth per harness, model, session and user.

Reads three tables workflow 11 keeps for 30 days:

* ``uag_coding_user_daily``: day × coding_agent × requester. Every request a coding
  agent sent, including those without a session id. Users, requests, tokens and spend
  come from here.
* ``uag_coding_session_daily``: day × session_id. Per-session totals for medians, p90,
  the distributions and subagent use.
* ``uag_coding_session_model_daily``: day × session_id × model. Sessions per model.

Raw ``coding_agent`` values are grouped into harness families (``HARNESS_FAMILIES``,
matched case-insensitively; anything else keeps its raw name). The grouping runs in SQL
so every distinct count is exact across days and variants. A session's totals are summed
over the days it spans inside the range before the median and p90 (PERCENTILE_CONT) are
taken.

Account-wide (no workspace column), so scoped callers get ``restricted``. Before the
tables are synced, or when a query fails, the response says it is unavailable
(``available: False``) instead of showing zero traffic. Queries go through
``gateway_insights_service`` (``_try``, ``daily_synced``) so tests that patch its
``execute_query`` cover them too.
"""
from __future__ import annotations

from typing import Any, Dict, List, Optional, Tuple

from backend.services import gateway_insights_service as gi

HISTORY_DAYS = gi.GATEWAY_DETAIL_DAYS  # 30

USER_TABLE = "uag_coding_user_daily"
SESSION_TABLE = "uag_coding_session_daily"
SESSION_MODEL_TABLE = "uag_coding_session_model_daily"

# Harness family → raw coding_agent values (lower case). vscode-agent-host stays separate:
# its surface ("ucode vscode-agent-host") doesn't show it is Copilot.
HARNESS_FAMILIES: Dict[str, Tuple[str, ...]] = {
    "GitHub Copilot": ("copilot", "copilot-cli", "github copilot chat", "github_autopilot"),
    "Claude Code": ("claude-code",),
    "Claude Desktop": ("claude-desktop",),
    "Codex": ("codex",),
    "Codex Desktop": ("codex-desktop",),
    "Antigravity": ("antigravity", "antigravity-client"),
    "Gemini CLI": ("gemini", "gemini-cli-mcp-client"),
}
_RAW_TO_FAMILY = {raw: fam for fam, raws in HARNESS_FAMILIES.items() for raw in raws}

TREND_TOP = 8          # harnesses drawn in active_users_trend; the rest fold into "Other"
OTHER = "Other"
MODELS_TOP = 50
USERS_TOP = 200

TOKEN_BUCKETS: List[Tuple[str, Optional[float]]] = [
    ("<10K", 10_000), ("10–100K", 100_000), ("100K–1M", 1_000_000), ("1–10M", 10_000_000), (">10M", None)]
COST_BUCKETS: List[Tuple[str, Optional[float]]] = [
    ("<$0.10", 0.10), ("$0.10–1", 1), ("$1–10", 10), ("$10–100", 100), (">$100", None)]


def harness_family(raw: Optional[str]) -> str:
    """The family name for a raw coding_agent value (case-insensitive); others keep their name."""
    v = (raw or "").strip()
    return _RAW_TO_FAMILY.get(v.lower(), v)


def _family_sql(col: str) -> str:
    """SQL twin of ``harness_family`` (static literals from HARNESS_FAMILIES)."""
    whens = " ".join(f"WHEN '{raw}' THEN '{fam}'" for raw, fam in _RAW_TO_FAMILY.items())
    return f"(CASE LOWER(TRIM({col})) {whens} ELSE TRIM({col}) END)"


def _bucket_sql(col: str, buckets: List[Tuple[str, Optional[float]]]) -> str:
    whens = " ".join(f"WHEN {col} < {hi} THEN '{label}'" for label, hi in buckets if hi is not None)
    return f"(CASE {whens} ELSE '{buckets[-1][0]}' END)"


def _window(start_date, end_date, grain):
    from backend.utils.time_window import resolve_window, window_meta
    w = resolve_window(start_date, end_date, days=HISTORY_DAYS, grain=grain, max_days=HISTORY_DAYS)
    return w, window_meta(w, start_date, HISTORY_DAYS)


def _period(grain: str) -> str:
    from backend.utils.time_window import bucket_sql
    return f"({bucket_sql('usage_date', grain)})::TEXT"


def _round(v, digits: int) -> Optional[float]:
    return None if v is None else round(gi._num(v), digits)


def _tok(v) -> Optional[int]:
    return None if v is None else int(round(gi._num(v)))


def _empty_kpis() -> Dict[str, Any]:
    return {"users": 0, "sessions": 0, "sessions_per_user": None, "requests": 0,
            "tokens_per_session_median": None, "tokens_per_session_p90": None,
            "cost_per_session_median": None, "cost_per_session_p90": None, "cost_usd": 0.0,
            "subagent_session_pct": None, "subagents_per_session": None}


def get_coding_depth(allowed_workspace_ids: Optional[List[str]] = None,
                     start_date: Optional[str] = None, end_date: Optional[str] = None,
                     grain: Optional[str] = "day", harness: Optional[str] = None) -> Dict[str, Any]:
    """KPIs, per-harness depth, active users over time, sessions by model, per-session
    token / cost distributions and the top users by spend, over the page range (30 days
    kept). ``harness`` (a family name) narrows every part."""
    w, window = _window(start_date, end_date, grain)
    harness = (harness or "").strip() or None
    base: Dict[str, Any] = {
        "available": True, "restricted": False, "window": window, "grain": w.grain,
        "spend_source": None, "harness": harness, "kpis": _empty_kpis(), "harnesses": [],
        "active_users_trend": [], "sessions_by_model": [],
        "distribution": {"tokens_per_session": [{"bucket": b, "sessions": 0} for b, _ in TOKEN_BUCKETS],
                         "cost_per_session": [{"bucket": b, "sessions": 0} for b, _ in COST_BUCKETS]},
        "top_users": []}
    if allowed_workspace_ids is not None:
        return {**base, "restricted": True}
    # gate on the user table only: the session tables are legitimately empty when every
    # harness in use sends no session id (Cursor, Antigravity), which is zero sessions
    if not gi.daily_synced(USER_TABLE):
        return {**base, "available": False,
                "note": "Coding-agent history isn't synced yet. It fills in after the next discovery run."}
    failed = {**base, "available": False,
              "note": "Coding-agent history couldn't be read just now. Reload in a moment; "
                      "if it persists, check the app logs."}

    fam_u, fam_s = _family_sql("coding_agent"), _family_sql("s.coding_agent")
    p: Dict[str, Any] = {"lo": w.start, "hi": w.end}
    u_where = "usage_date BETWEEN %(lo)s AND %(hi)s"
    s_where = "s.usage_date BETWEEN %(lo)s AND %(hi)s"
    if harness:
        p["harness"] = harness
        u_where += f" AND {fam_u} = %(harness)s"
        s_where += f" AND {fam_s} = %(harness)s"
    # one row per session: totals summed over the days it spans in the range
    sessions_cte = f"""sess AS (
        SELECT s.session_id, MAX({fam_s}) AS harness, MAX(NULLIF(s.requester, '')) AS requester,
               SUM(s.requests) AS requests, SUM(s.input_tokens + s.output_tokens) AS tokens,
               SUM(s.cost_usd) AS cost_usd, MAX(s.subagents) AS subagents
        FROM {SESSION_TABLE} s WHERE {s_where} GROUP BY s.session_id)"""
    stats = """COUNT(*) AS sessions, COUNT(DISTINCT requester) AS session_users,
               PERCENTILE_CONT(0.5) WITHIN GROUP (ORDER BY tokens) AS tokens_median,
               PERCENTILE_CONT(0.9) WITHIN GROUP (ORDER BY tokens) AS tokens_p90,
               PERCENTILE_CONT(0.5) WITHIN GROUP (ORDER BY cost_usd) AS cost_median,
               PERCENTILE_CONT(0.9) WITHIN GROUP (ORDER BY cost_usd) AS cost_p90,
               COUNT(*) FILTER (WHERE subagents > 0) AS subagent_sessions,
               SUM(subagents) FILTER (WHERE subagents > 0) AS subagents"""

    totals = gi._try(f"""/* cd:totals */ SELECT COUNT(DISTINCT requester) AS users, SUM(requests) AS requests,
                                SUM(cost_usd) AS cost_usd
                         FROM {USER_TABLE} WHERE {u_where}""", p, "coding depth totals")
    sess_totals = gi._try(f"""/* cd:session_totals */ WITH {sessions_cte} SELECT {stats} FROM sess""",
                          p, "coding depth session totals")
    by_harness = gi._try(f"""/* cd:harness_users */ SELECT {fam_u} AS harness,
                                    ARRAY_AGG(DISTINCT coding_agent) AS variants,
                                    COUNT(DISTINCT requester) AS users, SUM(requests) AS requests,
                                    SUM(input_tokens + output_tokens) AS tokens, SUM(cost_usd) AS cost_usd
                             FROM {USER_TABLE} WHERE {u_where} GROUP BY 1""", p, "coding depth harness users")
    daily_users = gi._try(f"""/* cd:harness_daily */ SELECT usage_date, {fam_u} AS harness,
                                     COUNT(DISTINCT requester) AS users
                              FROM {USER_TABLE} WHERE {u_where} GROUP BY 1, 2""", p, "coding depth daily users")
    harness_sess = gi._try(f"""/* cd:harness_sessions */ WITH {sessions_cte}
                               SELECT harness, {stats} FROM sess GROUP BY harness""",
                           p, "coding depth harness sessions")
    harness_models = gi._try(f"""/* cd:harness_models */ SELECT {fam_s} AS harness, m.model,
                                        COUNT(DISTINCT m.session_id) AS sessions
                                 FROM {SESSION_MODEL_TABLE} m
                                 JOIN {SESSION_TABLE} s ON s.usage_date = m.usage_date AND s.session_id = m.session_id
                                 WHERE {s_where} GROUP BY 1, 2""", p, "coding depth harness models")
    by_model = gi._try(f"""/* cd:models */ SELECT m.model, MAX(m.model_creator) AS model_creator,
                                  COUNT(DISTINCT m.session_id) AS sessions, COUNT(DISTINCT NULLIF(s.requester, '')) AS users,
                                  SUM(m.requests) AS requests, SUM(m.tokens) AS tokens, SUM(m.cost_usd) AS cost_usd
                           FROM {SESSION_MODEL_TABLE} m
                           JOIN {SESSION_TABLE} s ON s.usage_date = m.usage_date AND s.session_id = m.session_id
                           WHERE {s_where} GROUP BY m.model
                           ORDER BY sessions DESC, cost_usd DESC LIMIT {MODELS_TOP}""", p, "coding depth models")
    dist = gi._try(f"""/* cd:distribution */ WITH {sessions_cte}
                       SELECT {_bucket_sql('tokens', TOKEN_BUCKETS)} AS token_bucket,
                              {_bucket_sql('cost_usd', COST_BUCKETS)} AS cost_bucket, COUNT(*) AS sessions
                       FROM sess GROUP BY 1, 2""", p, "coding depth distribution")
    top = gi._try(f"""/* cd:top_users */ SELECT requester, COUNT(DISTINCT usage_date) AS active_days,
                             SUM(requests) AS requests, SUM(input_tokens + output_tokens) AS tokens,
                             SUM(cost_usd) AS cost_usd
                      FROM {USER_TABLE} WHERE {u_where} GROUP BY requester
                      ORDER BY cost_usd DESC, requests DESC LIMIT {USERS_TOP}""", p, "coding depth top users")
    parts = (totals, sess_totals, by_harness, daily_users, harness_sess, harness_models, by_model, dist, top)
    if any(x is None for x in parts):
        return failed   # never mix real and zero figures on one card

    # ── harnesses ──
    # average over the days that have data, not the whole range (today is partial and
    # the range can start before collection did)
    days = max(len({r.get("usage_date") for r in daily_users}), 1)
    daily: Dict[str, List[int]] = {}
    for r in daily_users:
        daily.setdefault(r.get("harness") or "", []).append(gi._int(r.get("users")))
    sess_by_h = {r.get("harness") or "": r for r in harness_sess}
    models_by_h: Dict[str, List[Tuple[str, int]]] = {}
    for r in harness_models:
        models_by_h.setdefault(r.get("harness") or "", []).append((r.get("model") or "", gi._int(r.get("sessions"))))
    harnesses = []
    for r in by_harness:
        h = r.get("harness") or ""
        s = sess_by_h.get(h) or {}
        n_sess = gi._int(s.get("sessions"))
        has = n_sess > 0
        mods = sorted(models_by_h.get(h, []), key=lambda m: (-m[1], m[0]))
        users_daily = daily.get(h, [])
        harnesses.append({
            "harness": h,
            "variants": sorted({v for v in (r.get("variants") or []) if v}),
            "has_sessions": has,
            "users": gi._int(r.get("users")),
            "avg_daily_users": round(sum(users_daily) / days, 1),
            "peak_daily_users": max(users_daily, default=0),
            "sessions": n_sess,
            "sessions_per_user": _ratio(n_sess, s.get("session_users")) if has else None,
            "requests": gi._int(r.get("requests")),
            "tokens": gi._int(r.get("tokens")),
            "tokens_per_session_median": _tok(s.get("tokens_median")) if has else None,
            "cost_usd": round(gi._num(r.get("cost_usd")), 4),
            "cost_per_session_median": _round(s.get("cost_median"), 4) if has else None,
            "cost_per_session_p90": _round(s.get("cost_p90"), 4) if has else None,
            "subagent_session_pct": gi._pct(gi._int(s.get("subagent_sessions")), n_sess) if has else None,
            "models": len(mods),
            "top_model": mods[0][0] if mods else None,
        })
    harnesses.sort(key=lambda x: (-x["users"], -x["cost_usd"], x["harness"]))

    # ── KPIs ──
    t = totals[0] if totals else {}
    st = sess_totals[0] if sess_totals else {}
    n_sess = gi._int(st.get("sessions"))
    sub_sess = gi._int(st.get("subagent_sessions"))
    kpis = {
        "users": gi._int(t.get("users")),
        "sessions": n_sess,
        "sessions_per_user": _ratio(n_sess, st.get("session_users")),
        "requests": gi._int(t.get("requests")),
        "tokens_per_session_median": _tok(st.get("tokens_median")),
        "tokens_per_session_p90": _tok(st.get("tokens_p90")),
        "cost_per_session_median": _round(st.get("cost_median"), 4),
        "cost_per_session_p90": _round(st.get("cost_p90"), 4),
        "cost_usd": round(gi._num(t.get("cost_usd")), 4),
        "subagent_session_pct": gi._pct(sub_sess, n_sess),
        "subagents_per_session": _ratio(st.get("subagents"), sub_sess),   # per session that used subagents
    }

    # ── active users over time: exact distinct users per bucket, top harnesses + Other ──
    top_h = [h["harness"] for h in harnesses[:TREND_TOP]]
    fold = len(harnesses) > TREND_TOP
    tp = {**p, "top": top_h}
    trend_rows = gi._try(f"""/* cd:trend */ SELECT {_period(w.grain)} AS period,
                                    CASE WHEN {fam_u} = ANY(%(top)s) THEN {fam_u} ELSE '{OTHER}' END AS harness,
                                    COUNT(DISTINCT requester) AS users
                             FROM {USER_TABLE} WHERE {u_where} GROUP BY 1, 2""", tp, "coding depth trend")
    total_rows = gi._try(f"""/* cd:trend_total */ SELECT {_period(w.grain)} AS period,
                                    COUNT(DISTINCT requester) AS users
                             FROM {USER_TABLE} WHERE {u_where} GROUP BY 1 ORDER BY 1""", p, "coding depth trend total")
    if trend_rows is None or total_rows is None:
        return failed
    series = top_h + ([OTHER] if fold else [])
    trend: Dict[str, Dict[str, Any]] = {}
    for r in total_rows:
        per = str(r.get("period"))
        trend[per] = {"period": per, "total": gi._int(r.get("users")), **{k: 0 for k in series}}
    for r in trend_rows:
        per = str(r.get("period"))
        row = trend.setdefault(per, {"period": per, "total": 0, **{k: 0 for k in series}})
        row[r.get("harness") or OTHER] = gi._int(r.get("users"))

    # ── distributions ──
    tok_counts = {b: 0 for b, _ in TOKEN_BUCKETS}
    cost_counts = {b: 0 for b, _ in COST_BUCKETS}
    for r in dist:
        n = gi._int(r.get("sessions"))
        if r.get("token_bucket") in tok_counts:
            tok_counts[r["token_bucket"]] += n
        if r.get("cost_bucket") in cost_counts:
            cost_counts[r["cost_bucket"]] += n

    # ── top users: sessions and top harness for the listed requesters ──
    ids = [r.get("requester") for r in top if r.get("requester")]
    user_sessions: Dict[str, int] = {}
    user_harness: Dict[str, str] = {}
    if ids:
        up = {**p, "ids": ids}
        us = gi._try(f"""/* cd:user_sessions */ SELECT s.requester, COUNT(DISTINCT s.session_id) AS sessions
                         FROM {SESSION_TABLE} s WHERE {s_where} AND s.requester = ANY(%(ids)s)
                         GROUP BY 1""", up, "coding depth user sessions")
        uh = gi._try(f"""/* cd:user_harness */ SELECT requester, {fam_u} AS harness, SUM(cost_usd) AS cost_usd,
                                SUM(requests) AS requests
                         FROM {USER_TABLE} WHERE {u_where} AND requester = ANY(%(ids)s)
                         GROUP BY 1, 2""", up, "coding depth user harness")
        if us is None or uh is None:
            return failed
        user_sessions = {r.get("requester"): gi._int(r.get("sessions")) for r in us}
        best: Dict[str, Tuple[float, int, str]] = {}
        for r in uh:
            key = (gi._num(r.get("cost_usd")), gi._int(r.get("requests")), r.get("harness") or "")
            if key > best.get(r.get("requester"), (-1.0, -1, "")):
                best[r.get("requester")] = key
        user_harness = {k: v[2] for k, v in best.items()}
    names = gi._principal_names(ids)

    return {**base,
            "spend_source": gi.get_spend_source(),
            "kpis": kpis,
            "harnesses": harnesses,
            "active_users_trend": [trend[k] for k in sorted(trend)],
            "sessions_by_model": [{
                "model": r.get("model"), "model_creator": r.get("model_creator"),
                "sessions": gi._int(r.get("sessions")), "users": gi._int(r.get("users")),
                "requests": gi._int(r.get("requests")), "tokens": gi._int(r.get("tokens")),
                "cost_usd": round(gi._num(r.get("cost_usd")), 4)} for r in by_model],
            "distribution": {
                "tokens_per_session": [{"bucket": b, "sessions": tok_counts[b]} for b, _ in TOKEN_BUCKETS],
                "cost_per_session": [{"bucket": b, "sessions": cost_counts[b]} for b, _ in COST_BUCKETS]},
            "top_users": [{
                "requester": r.get("requester"),
                "requester_name": names.get(r.get("requester")),
                "sessions": user_sessions.get(r.get("requester"), 0),
                "active_days": gi._int(r.get("active_days")),
                "requests": gi._int(r.get("requests")),
                "tokens": gi._int(r.get("tokens")),
                "cost_usd": round(gi._num(r.get("cost_usd")), 4),
                "top_harness": user_harness.get(r.get("requester"))} for r in top],
            }


def _ratio(part, whole, digits: int = 2) -> Optional[float]:
    w = gi._num(whole)
    return round(gi._num(part) / w, digits) if w else None

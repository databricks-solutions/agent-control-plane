"""Unity Gateway usage-dashboard parity: filterable usage, coding-agent sessions,
unit economics, spend by service tag, per-model performance and skills.

All reads come from Lakebase tables written by workflow 11
(``11_discover_ai_gateway_usage.py``) from ``system.ai_gateway.usage``,
``system.billing.usage`` (attributed via ``usage_metadata.ai_gateway.endpoint_id``)
and ``system.access.audit`` (skills).

Scoping:
  - ``uag_usage_daily_fact`` carries ``workspace_id`` → filtered to the caller's
    workspaces (so workspace admins see their own usage, not nothing).
  - Every other table here is account-wide with no workspace column → suppressed
    for scoped callers (``restricted: True``), same rule as the other uag_* views.
All functions fail open to an empty shape when a table isn't synced yet.
"""
from __future__ import annotations

import logging
from datetime import date, timedelta
from typing import Any, Dict, List, Optional

from backend.database import execute_query

logger = logging.getLogger(__name__)

FACT_DAYS = 30  # window workflow 11 keeps in uag_usage_daily_fact

_BREAKDOWN_DIMS = ("service_type", "destination_model", "model_creator", "source", "api_type",
                   "requester_type", "auth_mode", "workspace_id")


def _q(sql: str, params: Optional[dict] = None, label: str = "") -> List[Dict[str, Any]]:
    try:
        return execute_query(sql, params or {})
    except Exception as exc:
        logger.warning("%s unavailable: %s", label or "gateway insights query", exc)
        return []


def _num(v) -> float:
    try:
        return float(v or 0)
    except (TypeError, ValueError):
        return 0.0


def _int(v) -> int:
    return int(_num(v))


def _parse_date(v: Optional[str]) -> Optional[date]:
    if not v:
        return None
    try:
        return date.fromisoformat(str(v)[:10])
    except ValueError:
        return None


# ── Filterable usage (Usage tab) ─────────────────────────────────────────────

def get_usage_explorer(
    start_date: Optional[str] = None,
    end_date: Optional[str] = None,
    workspace_ids: Optional[List[str]] = None,
    tag_key: Optional[str] = None,
    tag_value: Optional[str] = None,
    allowed_workspace_ids: Optional[List[str]] = None,
) -> Dict[str, Any]:
    """Usage KPIs, daily trend and breakdowns over ``uag_usage_daily_fact`` with
    date-range, workspace and service-tag filters (the built-in dashboard's filters).

    ``workspace_ids`` (the page selection) is intersected with the caller's scope,
    so it can narrow but never widen. Dates are clamped to the fact's 30-day window.
    """
    today = date.today()
    lo = max(_parse_date(start_date) or today - timedelta(days=7), today - timedelta(days=FACT_DAYS))
    hi = min(_parse_date(end_date) or today, today)
    if lo > hi:
        lo = hi

    selected = [w for w in (workspace_ids or []) if w]
    if allowed_workspace_ids is not None:
        allowed = set(allowed_workspace_ids)
        # keep a deterministic order (the caller's / the selection's), not set order
        scope = [w for w in selected if w in allowed] if selected else list(allowed_workspace_ids)
    else:
        scope = selected or None

    empty = {"filters": {"start_date": lo.isoformat(), "end_date": hi.isoformat(), "window_days": FACT_DAYS},
             "totals": {}, "trend": [], "breakdowns": {}, "top_services": [],
             "by_creator": {"totals": [], "trend": []},
             "extra_breakdowns": {}, "mcp_tools": {"totals": {}, "tools": []}, "guardrails": [],
             "options": {"workspaces": [], "tag_keys": {}}, "scoped": allowed_workspace_ids is not None}
    if scope is not None and not scope:
        return empty

    where = ["f.usage_date BETWEEN %(lo)s AND %(hi)s"]
    params: Dict[str, Any] = {"lo": lo, "hi": hi}
    if scope is not None:
        where.append("f.workspace_id = ANY(%(ws)s)")
        params["ws"] = scope
    if tag_key:
        sub = "SELECT service_name FROM uag_service_tags WHERE tag_key = %(tk)s"
        params["tk"] = tag_key
        if tag_value:
            sub += " AND tag_value = %(tv)s"
            params["tv"] = tag_value
        where.append(f"f.service_name IN ({sub})")
    w = " AND ".join(where)

    totals = _q(f"""SELECT SUM(request_count) AS requests, SUM(error_count) AS errors,
                           SUM(throttled_count) AS throttled, SUM(input_tokens) AS input_tokens,
                           SUM(output_tokens) AS output_tokens, SUM(cached_tokens) AS cached_tokens,
                           COUNT(DISTINCT NULLIF(service_name, '')) AS services
                    FROM uag_usage_daily_fact f WHERE {w}""", params, "usage explorer totals")
    t = totals[0] if totals else {}
    req = _int(t.get("requests"))
    inp, cached = _int(t.get("input_tokens")), _int(t.get("cached_tokens"))
    out = {
        **empty,
        "totals": {
            "requests": req,
            "errors": _int(t.get("errors")),
            "throttled": _int(t.get("throttled")),
            "error_rate": round(_int(t.get("errors")) * 100.0 / req, 2) if req else None,
            "input_tokens": inp,
            "output_tokens": _int(t.get("output_tokens")),
            "cached_tokens": cached,
            "cache_share": round(cached * 100.0 / (inp + cached), 1) if (inp + cached) else None,
            "services": _int(t.get("services")),
        },
    }
    out["trend"] = [
        {"usage_date": str(r["usage_date"]), "requests": _int(r.get("requests")), "errors": _int(r.get("errors")),
         "input_tokens": _int(r.get("input_tokens")), "output_tokens": _int(r.get("output_tokens"))}
        for r in _q(f"""SELECT usage_date, SUM(request_count) AS requests, SUM(error_count) AS errors,
                               SUM(input_tokens) AS input_tokens, SUM(output_tokens) AS output_tokens
                        FROM uag_usage_daily_fact f WHERE {w} GROUP BY usage_date ORDER BY usage_date""",
                    params, "usage explorer trend")
    ]
    for dim in _BREAKDOWN_DIMS:  # fixed allow-list — safe to interpolate
        out["breakdowns"][dim] = [
            {"key": r.get("k") or "unknown", "requests": _int(r.get("requests")),
             "tokens": _int(r.get("tokens")), "errors": _int(r.get("errors"))}
            for r in _q(f"""SELECT f.{dim} AS k, SUM(request_count) AS requests,
                                   SUM(input_tokens + output_tokens) AS tokens, SUM(error_count) AS errors
                            FROM uag_usage_daily_fact f WHERE {w}
                            GROUP BY f.{dim} ORDER BY requests DESC LIMIT 15""", params, f"breakdown {dim}")
        ]
    out["top_services"] = [
        {"service_name": r.get("service_name"), "service_type": r.get("service_type"),
         "requests": _int(r.get("requests")), "errors": _int(r.get("errors")),
         "tokens": _int(r.get("tokens"))}
        for r in _q(f"""SELECT service_name, MAX(service_type) AS service_type, SUM(request_count) AS requests,
                               SUM(error_count) AS errors, SUM(input_tokens + output_tokens) AS tokens
                        FROM uag_usage_daily_fact f WHERE {w} AND service_name <> ''
                        GROUP BY service_name ORDER BY requests DESC LIMIT 20""", params, "top services")
    ]
    # Model creator (Anthropic / OpenAI / Google / xAI / Open source / Other; derived from
    # the model name by workflow 11) with estimated spend. Separate queries: the columns
    # arrive with a later sync, and their absence must not blank the rest of the view.
    creator_totals = _q(f"""SELECT model_creator AS creator, SUM(request_count) AS requests,
                                   SUM(input_tokens + output_tokens) AS tokens, SUM(est_spend_usd) AS est_spend_usd
                            FROM uag_usage_daily_fact f WHERE {w} AND COALESCE(model_creator, '') <> ''
                            GROUP BY model_creator ORDER BY requests DESC""", params, "creator totals")
    creator_trend = _q(f"""SELECT usage_date, model_creator AS creator, SUM(request_count) AS requests,
                                  SUM(input_tokens + output_tokens) AS tokens, SUM(est_spend_usd) AS est_spend_usd
                           FROM uag_usage_daily_fact f WHERE {w} AND COALESCE(model_creator, '') <> ''
                           GROUP BY usage_date, model_creator ORDER BY usage_date""", params, "creator trend")
    out["by_creator"] = {
        "totals": [{"creator": r["creator"], "requests": _int(r.get("requests")), "tokens": _int(r.get("tokens")),
                    "est_spend_usd": round(_num(r.get("est_spend_usd")), 2)}
                   for r in creator_totals if r.get("creator")],
        "trend": [{"usage_date": str(r["usage_date"]), "creator": r["creator"], "requests": _int(r.get("requests")),
                   "tokens": _int(r.get("tokens")), "est_spend_usd": round(_num(r.get("est_spend_usd")), 2)}
                  for r in creator_trend if r.get("creator") and r.get("usage_date")],
    }
    # Status codes, MCP methods and routing outcomes (uag_usage_dims_daily); per-tool MCP
    # activity; guardrail coverage — same filters as everything above. Each is its own
    # query so a table that isn't synced yet only empties its own card.
    for dim in ("status_code", "mcp_method", "route_action"):  # fixed allow-list
        out["extra_breakdowns"][dim] = [
            {"key": r.get("k") or "unknown", "requests": _int(r.get("requests"))}
            for r in _q(f"""SELECT f.key AS k, SUM(f.request_count) AS requests
                            FROM uag_usage_dims_daily f WHERE {w} AND f.dimension = '{dim}'
                            GROUP BY f.key ORDER BY requests DESC LIMIT 15""", params, f"usage dims {dim}")
        ]
    mcp_tot = _q(f"""SELECT COUNT(DISTINCT f.service_name || '|' || f.tool_name) AS tools,
                            COUNT(DISTINCT f.service_name) AS services, SUM(f.request_count) AS requests,
                            SUM(f.error_count) AS errors
                     FROM uag_mcp_tool_usage_daily f WHERE {w}""", params, "mcp tool totals")
    mt = mcp_tot[0] if mcp_tot else {}
    out["mcp_tools"] = {
        "totals": {"tools": _int(mt.get("tools")), "services": _int(mt.get("services")),
                   "requests": _int(mt.get("requests")), "errors": _int(mt.get("errors"))},
        "tools": [
            {"service_name": r.get("service_name"), "tool_name": r.get("tool_name") or None,
             "server_type": r.get("server_type") or None, "requests": _int(r.get("requests")),
             "errors": _int(r.get("errors")), "peak_daily_users": _int(r.get("peak_users")),
             "avg_latency_ms": round(_num(r.get("lat")) / _int(r.get("requests")), 0) if _int(r.get("requests")) else None}
            for r in _q(f"""SELECT f.service_name, f.tool_name, MAX(f.server_type) AS server_type,
                                   SUM(f.request_count) AS requests, SUM(f.error_count) AS errors,
                                   MAX(f.users) AS peak_users, SUM(f.latency_ms_sum) AS lat
                            FROM uag_mcp_tool_usage_daily f WHERE {w}
                            GROUP BY f.service_name, f.tool_name ORDER BY requests DESC LIMIT 200""",
                        params, "mcp tools")
        ],
    }
    out["guardrails"] = [
        {"service_name": r.get("service_name"), "judge_models": r.get("judges"),
         "checked_requests": _int(r.get("checked"))}
        for r in _q(f"""SELECT f.service_name, MAX(f.judge_models) AS judges, SUM(f.checked_requests) AS checked
                        FROM uag_guardrail_usage_daily f WHERE {w}
                        GROUP BY f.service_name ORDER BY checked DESC LIMIT 100""", params, "guardrails")
    ]

    # Filter options: workspaces within the caller's scope; tag keys/values.
    opt_params: Dict[str, Any] = {}
    opt_where = ""
    if allowed_workspace_ids is not None:
        opt_where = "WHERE workspace_id = ANY(%(ws)s)"
        opt_params["ws"] = list(allowed_workspace_ids)
    out["options"]["workspaces"] = [
        r["workspace_id"] for r in _q(
            f"SELECT DISTINCT workspace_id FROM uag_usage_daily_fact {opt_where} ORDER BY workspace_id LIMIT 1000",
            opt_params, "workspace options") if r.get("workspace_id")
    ]
    keys: Dict[str, List[str]] = {}
    for r in _q("""SELECT tag_key, tag_value, COUNT(*) AS n FROM uag_service_tags
                   GROUP BY tag_key, tag_value ORDER BY tag_key, n DESC""", {}, "tag options"):
        vals = keys.setdefault(r["tag_key"], [])
        if len(vals) < 50 and r.get("tag_value") is not None:
            vals.append(r["tag_value"])
    out["options"]["tag_keys"] = keys
    out["spend_source"] = get_spend_source()
    return out


def get_daily_activity(allowed_workspace_ids: Optional[List[str]] = None,
                       start_date: Optional[str] = None, end_date: Optional[str] = None) -> Dict[str, Any]:
    """Daily active / MCP / coding-agent users (distinct counts; account-wide)."""
    if allowed_workspace_ids is not None:
        return {"restricted": True, "days": []}
    from backend.utils.time_window import resolve_window
    w = resolve_window(start_date, end_date, 30, max_days=30)
    rows = _q("""SELECT usage_date, active_users, mcp_requests, mcp_users, coding_sessions, coding_users
                 FROM uag_daily_activity WHERE usage_date BETWEEN %(lo)s AND %(hi)s
                 ORDER BY usage_date""", {"lo": w.start, "hi": w.end}, "daily activity")
    return {"restricted": False, "days": [{**r, "usage_date": str(r["usage_date"])} for r in rows]}


# ── Coding agents ────────────────────────────────────────────────────────────

def get_coding_sessions(allowed_workspace_ids: Optional[List[str]] = None,
                        start_date: Optional[str] = None, end_date: Optional[str] = None) -> Dict[str, Any]:
    """Coding-agent sessions (session_metadata): daily trend, harness × surface mix,
    harness × model per day (`mix`), and the top sessions by estimated spend, within [start_date, end_date] (the
    cache holds the last 30 days)."""
    if allowed_workspace_ids is not None:
        return {"restricted": True, "totals": {}, "trend": [], "by_harness": [], "top_sessions": [], "mix": [], "reasoning_effort": []}
    from backend.utils.time_window import resolve_window
    w = resolve_window(start_date, end_date, 30, max_days=30)
    # first_seen / last_seen are ISO text: compare their date prefix (empty never fails)
    win = {"lo": w.start, "hi": w.end, "lo_s": str(w.start), "hi_s": str(w.end)}
    daily = _q("""SELECT usage_date, coding_agent, surface, sessions, users, subagents, requests,
                         input_tokens, output_tokens, reasoning_tokens, est_cost_usd
                  FROM uag_coding_sessions_daily
                  WHERE usage_date BETWEEN %(lo)s AND %(hi)s""", win, "coding sessions daily")
    trend: Dict[str, Dict[str, Any]] = {}
    harness: Dict[tuple, Dict[str, Any]] = {}
    for r in daily:
        d = str(r["usage_date"])
        t = trend.setdefault(d, {"usage_date": d, "sessions": 0, "requests": 0, "est_cost_usd": 0.0})
        t["sessions"] += _int(r.get("sessions"))
        t["requests"] += _int(r.get("requests"))
        t["est_cost_usd"] += _num(r.get("est_cost_usd"))
        key = (r.get("coding_agent") or "unknown", r.get("surface") or "unknown")
        h = harness.setdefault(key, {"coding_agent": key[0], "surface": key[1], "session_days": 0, "requests": 0,
                                     "input_tokens": 0, "output_tokens": 0, "reasoning_tokens": 0,
                                     "est_cost_usd": 0.0, "peak_daily_users": 0})
        h["session_days"] += _int(r.get("sessions"))
        h["requests"] += _int(r.get("requests"))
        h["input_tokens"] += _int(r.get("input_tokens"))
        h["output_tokens"] += _int(r.get("output_tokens"))
        h["reasoning_tokens"] += _int(r.get("reasoning_tokens"))
        h["est_cost_usd"] += _num(r.get("est_cost_usd"))
        h["peak_daily_users"] = max(h["peak_daily_users"], _int(r.get("users")))
    top = _q("""SELECT session_id, requester, coding_agent, surface, agent_version, reasoning_effort, models,
                       first_seen, last_seen, requests, subagents, input_tokens, output_tokens,
                       reasoning_tokens, est_cost_usd
                FROM uag_coding_sessions_top
                WHERE LEFT(COALESCE(last_seen, ''), 10) >= %(lo_s)s
                  AND LEFT(COALESCE(first_seen, ''), 10) <= %(hi_s)s
                ORDER BY est_cost_usd DESC, requests DESC LIMIT 200""",
             win, "top coding sessions")
    # Harness × model per day, for the stacked mix charts (by model, creator or harness).
    mix = [{"usage_date": str(r["usage_date"]), "coding_agent": r.get("coding_agent") or "unknown",
            "model": r.get("model") or "unknown", "model_creator": r.get("model_creator") or "Other",
            "sessions": _int(r.get("sessions")), "requests": _int(r.get("requests")),
            "tokens": _int(r.get("tokens")), "est_cost_usd": round(_num(r.get("usd")), 4)}
           for r in _q("""SELECT usage_date, coding_agent, model, MAX(model_creator) AS model_creator,
                                 SUM(sessions) AS sessions, SUM(requests) AS requests,
                                 SUM(input_tokens) + SUM(output_tokens) AS tokens, SUM(est_cost_usd) AS usd
                          FROM uag_coding_model_daily
                          WHERE usage_date BETWEEN %(lo)s AND %(hi)s
                          GROUP BY 1, 2, 3 ORDER BY 1""", win, "coding agents by model")]
    effort = _q("""SELECT key, SUM(request_count) AS n FROM uag_usage_dims_daily
                   WHERE usage_date BETWEEN %(lo)s AND %(hi)s AND dimension = 'reasoning_effort'
                   GROUP BY key ORDER BY n DESC""", win, "coding reasoning effort")
    effort_total = sum(_int(r.get("n")) for r in effort)
    reasoning_effort = [{"key": r["key"], "request_count": _int(r.get("n")),
                         "share": _pct(_int(r.get("n")), effort_total)} for r in effort]
    by_harness = sorted(harness.values(), key=lambda h: -h["requests"])
    for h in by_harness:
        h["est_cost_usd"] = round(h["est_cost_usd"], 2)
    trend_rows = sorted(trend.values(), key=lambda t: t["usage_date"])
    for t in trend_rows:
        t["est_cost_usd"] = round(t["est_cost_usd"], 2)
    return {
        "restricted": False,
        "totals": {
            "session_days": sum(h["session_days"] for h in by_harness),
            "requests": sum(h["requests"] for h in by_harness),
            "est_cost_usd": round(sum(h["est_cost_usd"] for h in by_harness), 2),
            "reasoning_tokens": sum(h["reasoning_tokens"] for h in by_harness),
            "harnesses": len({h["coding_agent"] for h in by_harness}),
        },
        "trend": trend_rows,
        "window": {"start": str(w.start), "end": str(w.end), "days": w.days},
        "by_harness": by_harness,
        "top_sessions": [{**r, "est_cost_usd": round(_num(r.get("est_cost_usd")), 4)} for r in top],
        "mix": mix,
        "reasoning_effort": reasoning_effort,
        "spend_source": get_spend_source(),
    }


# ── Spend: unit economics + service-tag attribution ──────────────────────────

def _billed_where(win, scope: Optional[List[str]], params: Dict[str, Any], alias: str = "u") -> str:
    """Date range + workspace scope on billing_gateway_cost_daily."""
    params["lo"], params["hi"] = win.start, win.end
    w = f"{alias}.usage_date BETWEEN %(lo)s AND %(hi)s"
    if scope is not None:
        params["ws"] = scope
        w += f" AND {alias}.workspace_id = ANY(%(ws)s)"
    return w


def get_unit_economics(
    start_date: Optional[str] = None,
    end_date: Optional[str] = None,
    workspace_ids: Optional[List[str]] = None,
    allowed_workspace_ids: Optional[List[str]] = None,
    days: int = 30,
) -> Dict[str, Any]:
    """$ per 1M tokens and per 1k requests per service over any date range: billed cost
    (billing_gateway_cost_daily → service via uag_endpoint_service_map) ÷ the service's
    tokens and requests (uag_usage_daily_fact), both for the same days and workspaces.

    The usage fact may hold fewer days than billing; the ratio then uses only the days
    both cover, and ``coverage`` says which."""
    from backend.utils.time_window import resolve_window
    win = resolve_window(start_date, end_date, days)
    scope = _scope(workspace_ids or [], allowed_workspace_ids)
    out: Dict[str, Any] = {"restricted": False, "window": win.as_dict(), "coverage": None, "services": []}
    if scope is not None and not scope:
        return out
    cov = _q("SELECT MIN(usage_date) AS lo, MAX(usage_date) AS hi FROM uag_usage_daily_fact", {}, "fact coverage")
    fact_lo = _parse_date(cov[0].get("lo")) if cov else None
    if fact_lo is None:
        return out
    from backend.utils.time_window import TimeWindow
    eff = TimeWindow(max(win.start, fact_lo), win.end, win.grain)
    if eff.start > eff.end:
        return out
    out["coverage"] = {"start_date": eff.start.isoformat(), "end_date": eff.end.isoformat(),
                       "partial": eff.start > win.start}
    cp: Dict[str, Any] = {}
    cw = _billed_where(eff, scope, cp)
    cost = {r["service_name"]: r for r in _q(f"""
        SELECT m.service_name, MAX(m.service_type) AS service_type, SUM(u.total_cost_usd) AS cost_usd
        FROM billing_gateway_cost_daily u JOIN uag_endpoint_service_map m ON m.endpoint_id = u.endpoint_id
        WHERE {cw} GROUP BY m.service_name""", cp, "unit economics cost")}
    up: Dict[str, Any] = {}
    uw = _billed_where(eff, scope, up, alias="f")
    usage = {r["service_name"]: r for r in _q(f"""
        SELECT f.service_name, SUM(f.request_count) AS requests, SUM(f.input_tokens) AS input_tokens,
               SUM(f.output_tokens) AS output_tokens
        FROM uag_usage_daily_fact f WHERE {uw} AND f.service_name <> ''
        GROUP BY f.service_name""", up, "unit economics usage")}
    rows = []
    for name, c in cost.items():
        c_usd = _num(c.get("cost_usd"))
        if c_usd <= 0:
            continue
        u = usage.get(name, {})
        req, inp, outp = _int(u.get("requests")), _int(u.get("input_tokens")), _int(u.get("output_tokens"))
        rows.append({"service_name": name, "service_type": c.get("service_type"), "cost_usd": round(c_usd, 4),
                     "requests": req, "input_tokens": inp, "output_tokens": outp,
                     "usd_per_1m_tokens": round(c_usd * 1e6 / (inp + outp), 4) if inp + outp else None,
                     "usd_per_1k_requests": round(c_usd * 1e3 / req, 4) if req else None})
    out["services"] = sorted(rows, key=lambda r: -r["cost_usd"])[:200]
    return out


def get_tag_spend(
    start_date: Optional[str] = None,
    end_date: Optional[str] = None,
    grain: str = "day",
    workspace_ids: Optional[List[str]] = None,
    tag_key: Optional[str] = None,
    tag_value: Optional[str] = None,
    allowed_workspace_ids: Optional[List[str]] = None,
    days: int = 30,
) -> Dict[str, Any]:
    """Billed model spend by service tag over any date range and workspace scope.

    - ``options``: every tag key / value on a service that has billed spend in scope,
      for the searchable picker.
    - key only → spend per value of that key (a service with several values of the key
      counts under each).
    - key + value → that tag's total, trend (by grain), and spend by service, workspace
      and user."""
    from backend.utils.time_window import bucket_sql, resolve_window
    win = resolve_window(start_date, end_date, days, grain)
    scope = _scope(workspace_ids or [], allowed_workspace_ids)
    out: Dict[str, Any] = {"restricted": False, "window": win.as_dict(), "tag_key": tag_key or None,
                           "tag_value": tag_value or None, "options": [], "values": [], "detail": None}
    if scope is not None and not scope:
        return out
    p: Dict[str, Any] = {}
    w = _billed_where(win, scope, p)
    svc_cost = f"""svc AS (
        SELECT m.service_name, SUM(u.total_cost_usd) AS cost
        FROM billing_gateway_cost_daily u JOIN uag_endpoint_service_map m ON m.endpoint_id = u.endpoint_id
        WHERE {w} GROUP BY m.service_name)"""
    out["options"] = [
        {"tag_key": r["tag_key"], "tag_value": r.get("tag_value"), "services": _int(r.get("services")),
         "cost_usd": round(_num(r.get("cost_usd")), 2)}
        for r in _q(f"""WITH {svc_cost}
                        SELECT t.tag_key, t.tag_value, COUNT(DISTINCT t.service_name) AS services,
                               SUM(svc.cost) AS cost_usd
                        FROM uag_service_tags t JOIN svc ON svc.service_name = t.service_name
                        GROUP BY t.tag_key, t.tag_value ORDER BY cost_usd DESC LIMIT 2000""", p, "tag options")
    ]
    if not tag_key:
        return out
    p["tk"] = tag_key
    if not tag_value:
        out["values"] = [
            {"tag_value": r.get("tag_value"), "services": _int(r.get("services")),
             "cost_usd": round(_num(r.get("cost_usd")), 2)}
            for r in _q(f"""WITH {svc_cost}
                            SELECT t.tag_value, COUNT(DISTINCT t.service_name) AS services, SUM(svc.cost) AS cost_usd
                            FROM uag_service_tags t JOIN svc ON svc.service_name = t.service_name
                            WHERE t.tag_key = %(tk)s
                            GROUP BY t.tag_value ORDER BY cost_usd DESC""", p, "tag values")
        ]
        return out
    p["tv"] = tag_value
    tagged = "m.service_name IN (SELECT service_name FROM uag_service_tags WHERE tag_key = %(tk)s AND tag_value = %(tv)s)"
    base = f"""FROM billing_gateway_cost_daily u JOIN uag_endpoint_service_map m ON m.endpoint_id = u.endpoint_id
               WHERE {w} AND {tagged}"""
    bucket = bucket_sql("u.usage_date", win.grain)
    tot = _q(f"SELECT SUM(u.total_cost_usd) AS cost, COUNT(DISTINCT m.service_name) AS services, "
             f"COUNT(DISTINCT u.run_by) AS users {base}", p, "tag total")
    t = tot[0] if tot else {}

    def _rows(sql: str, label: str, key: str) -> List[Dict[str, Any]]:
        return [{key: r.get("k"), "cost_usd": round(_num(r.get("cost")), 2)} for r in _q(sql, p, label)]
    out["detail"] = {
        "total_cost_usd": round(_num(t.get("cost")), 2),
        "services": _int(t.get("services")),
        "users": _int(t.get("users")),
        "trend": [{"period": str(r["k"]), "cost_usd": round(_num(r.get("cost")), 2)}
                  for r in _q(f"SELECT ({bucket})::TEXT AS k, SUM(u.total_cost_usd) AS cost {base} GROUP BY 1 ORDER BY 1",
                              p, "tag trend") if r.get("k")],
        "by_service": _rows(f"SELECT m.service_name AS k, SUM(u.total_cost_usd) AS cost {base} "
                            "GROUP BY 1 ORDER BY cost DESC LIMIT 25", "tag by service", "service_name"),
        "by_workspace": _rows(f"SELECT u.workspace_id AS k, SUM(u.total_cost_usd) AS cost {base} "
                              "GROUP BY 1 ORDER BY cost DESC LIMIT 25", "tag by workspace", "workspace_id"),
        "by_user": _rows(f"SELECT u.run_by AS k, SUM(u.total_cost_usd) AS cost {base} "
                         "GROUP BY 1 ORDER BY cost DESC LIMIT 25", "tag by user", "user"),
    }
    return out


# ── Performance per model ────────────────────────────────────────────────────

GATEWAY_DETAIL_DAYS = 30  # history workflow 11 keeps in the uag_*_daily tables below
PERCENTILE_METHOD = "request-weighted daily"


def _wavg(col: str, weight: str) -> str:
    """SQL: the daily `col` averaged over days, weighted by `weight` (days without a value
    don't count). How a range's p50 / p95 is formed from per-day percentiles."""
    return (f"ROUND((SUM({col}::numeric * {weight}) / NULLIF(SUM(CASE WHEN {col} IS NOT NULL "
            f"THEN {weight} END), 0))::numeric, 1)")


def get_model_performance(allowed_workspace_ids: Optional[List[str]] = None,
                          start_date: Optional[str] = None, end_date: Optional[str] = None) -> Dict[str, Any]:
    """Per destination model over the date range (default the last 7 days; 30 days of
    history) from ``uag_model_performance_daily``: latency, streaming TTFB, output
    tokens/sec, cache-read share, error / 429 rates. Percentiles are per day, averaged
    over the range weighted by requests (``percentile_method``); latency by all requests,
    TTFB by streaming requests, tokens/sec by the streaming requests it is measured on.
    Before the daily table is synced, the 7-day ``uag_model_performance`` snapshot."""
    from backend.utils.time_window import resolve_window, window_meta
    w = resolve_window(start_date, end_date, days=7, max_days=GATEWAY_DETAIL_DAYS)
    window = window_meta(w, start_date, GATEWAY_DETAIL_DAYS)
    if allowed_workspace_ids is not None:
        return {"restricted": True, "models": [], "window": window, "percentile_method": PERCENTILE_METHOD}
    rows = _try(f"""SELECT destination_model, SUM(requests) AS requests, SUM(error_count) AS error_count,
                           SUM(throttled_count) AS throttled_count, SUM(streaming_requests) AS streaming_requests,
                           {_wavg('p50_latency_ms', 'requests')} AS p50_latency_ms,
                           {_wavg('p95_latency_ms', 'requests')} AS p95_latency_ms,
                           {_wavg('p50_ttfb_ms', 'streaming_requests')} AS p50_ttfb_ms,
                           {_wavg('p95_ttfb_ms', 'streaming_requests')} AS p95_ttfb_ms,
                           {_wavg('p50_output_tps', 'tps_requests')} AS p50_output_tps,
                           SUM(input_tokens) AS input_tokens, SUM(cache_read_tokens) AS cache_read_tokens,
                           SUM(reasoning_tokens) AS reasoning_tokens
                    FROM uag_model_performance_daily WHERE usage_date BETWEEN %(lo)s AND %(hi)s
                    GROUP BY destination_model ORDER BY requests DESC LIMIT 200""",
                {"lo": w.start, "hi": w.end}, "model performance daily"
                ) if daily_synced("uag_model_performance_daily") else None
    if rows is None:
        window = _snapshot_window(start_date)
        rows = _q("""SELECT destination_model, requests, error_count, throttled_count, streaming_requests,
                            p50_latency_ms, p95_latency_ms, p50_ttfb_ms, p95_ttfb_ms, p50_output_tps,
                            input_tokens, cache_read_tokens, reasoning_tokens
                     FROM uag_model_performance ORDER BY requests DESC LIMIT 200""", {}, "model performance")
    models = []
    for r in rows:
        req = _int(r.get("requests"))
        inp, cr = _int(r.get("input_tokens")), _int(r.get("cache_read_tokens"))
        models.append({
            **r,
            "error_rate": round(_int(r.get("error_count")) * 100.0 / req, 2) if req else None,
            "throttle_rate": round(_int(r.get("throttled_count")) * 100.0 / req, 2) if req else None,
            # cache_read_input_tokens are reported alongside input_tokens → share of total prompt
            "cache_read_share": round(cr * 100.0 / (inp + cr), 1) if (inp + cr) else None,
            "p50_output_tps": float(r["p50_output_tps"]) if r.get("p50_output_tps") is not None else None,
            **{k: int(round(float(r[k]))) if r.get(k) is not None else None
               for k in ("p50_latency_ms", "p95_latency_ms", "p50_ttfb_ms", "p95_ttfb_ms")},
        })
    return {"restricted": False, "models": models, "window": window, "percentile_method": PERCENTILE_METHOD}


def _snapshot_window(start_date: Optional[str], days: int = 7) -> Dict[str, Any]:
    """`window` for a fixed snapshot read before its daily table is synced: whatever
    range was asked for, the figures cover the last `days` days (``fallback``)."""
    from backend.utils.time_window import resolve_window, window_meta
    return {**window_meta(resolve_window(None, None, days=days, max_days=days), start_date, days), "fallback": True}


def _range(start_date: Optional[str], end_date: Optional[str], default_days: int, max_days: int):
    """(TimeWindow, window dict) for a range-aware endpoint."""
    from backend.utils.time_window import resolve_window, window_meta
    w = resolve_window(start_date, end_date, days=default_days, max_days=max_days)
    return w, window_meta(w, start_date, max_days)


# ── Skills ───────────────────────────────────────────────────────────────────

def get_skills(allowed_workspace_ids: Optional[List[str]] = None) -> Dict[str, Any]:
    """Skill loads / bundle fetches / adopting users (30d, audit aiGatewaySkills), merged
    with the registered skills (``uc_skills_inventory``, workflow 15) so unused skills
    show up with zero loads.

    ``registered``: True = listed in UC; False = loaded but not in the inventory (the
    discovery identity can't see its schema, or it was deleted); None = the inventory
    isn't synced, so it's unknown."""
    if allowed_workspace_ids is not None:
        return {"restricted": True, "inventory_available": False, "skills": [], "users": []}
    usage = _q("""SELECT skill_name, loads, bundle_fetches, users, last_used
                  FROM uag_skill_usage ORDER BY loads DESC, users DESC LIMIT 500""", {}, "skills")
    users = _q("""SELECT user_name, COUNT(DISTINCT skill_name) AS skills, SUM(loads) AS loads, MAX(last_used) AS last_used
                  FROM uag_skill_users GROUP BY user_name ORDER BY loads DESC LIMIT 200""", {}, "skill users")
    inv = _try("""SELECT full_name, bundle_name, description, owner, create_time, finalized, delta_shared
                  FROM uc_skills_inventory ORDER BY full_name LIMIT 5000""", {}, "skills inventory")
    have_inv = inv is not None
    by_name = {r.get("full_name"): r for r in (inv or [])}
    skills = []
    for u in usage:
        i = by_name.pop(u.get("skill_name"), None)
        skills.append({**u, **_skill_meta(i), "registered": (i is not None) if have_inv else None})
    for name, i in by_name.items():   # registered, no loads in 30 days
        skills.append({"skill_name": name, "loads": 0, "bundle_fetches": 0, "users": 0, "last_used": None,
                       **_skill_meta(i), "registered": True})
    return {"restricted": False, "inventory_available": have_inv,
            "registered": len(inv or []) if have_inv else None,
            "unused": sum(1 for s in skills if s["registered"] and not s["loads"]) if have_inv else None,
            "skills": skills, "users": users}


def _skill_meta(i: Optional[Dict[str, Any]]) -> Dict[str, Any]:
    i = i or {}
    return {"bundle_name": i.get("bundle_name") or "", "description": i.get("description") or "",
            "owner": i.get("owner") or "", "create_time": i.get("create_time"),
            "finalized": i.get("finalized"), "delta_shared": bool(i.get("delta_shared"))}


# ── Legacy migration readiness (serving traffic NOT routed via Unity Gateway) ─

LEGACY_TRAFFIC_DAYS = 30  # the window workflow discover-legacy traffic keeps
LEGACY_DOCS_URL = "https://docs.databricks.com/aws/en/ai-gateway/"
_LEGACY_TOP_REQUESTERS = 3
_LEGACY_ENDPOINT_ROWS = 200


def _try(sql: str, params: Optional[dict] = None, label: str = "") -> Optional[List[Dict[str, Any]]]:
    """Like ``_q`` but ``None`` when the query fails (table not synced yet), so callers
    can tell "no rows" (a real empty result) from "unavailable" (show an explanation)."""
    try:
        return execute_query(sql, params or {})
    except Exception as exc:
        logger.warning("%s unavailable: %s", label or "gateway insights query", exc)
        return None


def daily_synced(table: str, run=None) -> bool:
    """True once a daily table exists AND has rows. The Lakebase sync creates the parity
    tables (empty) before the discovery workflow first fills them; until then callers
    fall back to the old window snapshot instead of showing zero traffic. Not the same
    as an empty selected range, which is a real "no traffic" answer."""
    try:
        return bool((run or execute_query)(f"SELECT 1 FROM {table} LIMIT 1", {}))
    except Exception as exc:
        logger.warning("%s not available: %s", table, exc)
        return False


LEGACY_HISTORY_DAYS = 90  # legacy_endpoint_traffic_daily (workflow 06, LEGACY_DAILY_DAYS)


def _legacy_source(allowed_workspace_ids: Optional[List[str]], start_date: Optional[str],
                   end_date: Optional[str], daily: bool = True) -> Dict[str, Any]:
    """Where per-caller legacy traffic comes from for a date range: a per endpoint ×
    caller aggregate of ``legacy_endpoint_traffic_daily`` over the window (exact, any
    range in 90 days), or (``daily=False``, before that table is synced) the 30-day
    ``legacy_endpoint_traffic`` snapshot. ``src`` has the snapshot's columns either way;
    ``where`` scopes it (empty for the daily source, which is scoped inside)."""
    w, window = _range(start_date, end_date, LEGACY_TRAFFIC_DAYS, LEGACY_HISTORY_DAYS)
    scoped = allowed_workspace_ids is not None
    params: Dict[str, Any] = {"lo": w.start, "hi": w.end}
    if scoped:
        params["ws"] = list(allowed_workspace_ids)
    ws_and = "AND workspace_id = ANY(%(ws)s)" if scoped else ""
    if daily:
        src = f"""(SELECT workspace_id, endpoint_name, requester, SUM(request_count) AS request_count,
                          SUM(input_tokens) AS input_tokens, SUM(output_tokens) AS output_tokens,
                          MAX(last_seen) AS last_seen, BOOL_OR(is_pay_per_token) AS is_pay_per_token
                   FROM legacy_endpoint_traffic_daily
                   WHERE usage_date BETWEEN %(lo)s AND %(hi)s {ws_and}
                   GROUP BY workspace_id, endpoint_name, requester) lt"""
        return {"src": src, "where": "", "params": params, "window": window, "daily": True, "w": w}
    return {"src": "legacy_endpoint_traffic", "where": "WHERE workspace_id = ANY(%(ws)s)" if scoped else "",
            "params": params, "window": _snapshot_window(start_date, LEGACY_TRAFFIC_DAYS), "daily": False, "w": w}


def get_legacy_traffic(allowed_workspace_ids: Optional[List[str]] = None,
                       start_date: Optional[str] = None, end_date: Optional[str] = None) -> Dict[str, Any]:
    """Serving endpoints still receiving traffic that bypasses Unity Gateway, over the
    date range (default the last 30 days; 90 days of history, ``window``).

    Feeds the migration-readiness panel: "Enforce Unity Gateway" disables legacy
    pay-per-token endpoints, so the callers listed here need to move first.
    Workspace-scoped like the usage fact: a scoped caller sees only their workspaces'
    endpoints, and an empty scope issues no query.
    """
    scoped = allowed_workspace_ids is not None
    empty: Dict[str, Any] = {
        "available": False, "scoped": scoped, "window_days": LEGACY_TRAFFIC_DAYS,
        "window": _range(start_date, end_date, LEGACY_TRAFFIC_DAYS, LEGACY_HISTORY_DAYS)[1],
        "totals": {"endpoints": 0, "requesters": 0, "requests": 0, "input_tokens": 0,
                   "output_tokens": 0, "pay_per_token_endpoints": 0, "custom_endpoints": 0},
        "endpoints": [], "note": None, "docs_url": LEGACY_DOCS_URL,
    }
    if scoped and not allowed_workspace_ids:
        return {**empty, "available": True, "note": "No workspaces are in your access scope."}

    per_endpoint = None
    for daily in (True, False):   # the daily table, else (not synced yet) the 30-day snapshot
        if daily and not daily_synced("legacy_endpoint_traffic_daily"):
            continue
        ls =_legacy_source(allowed_workspace_ids, start_date, end_date, daily=daily)
        src, where, params = ls["src"], ls["where"], ls["params"]
        per_endpoint = _try(f"""SELECT workspace_id, endpoint_name,
                                       COUNT(DISTINCT requester) AS requesters,
                                       SUM(request_count) AS request_count,
                                       SUM(input_tokens) AS input_tokens,
                                       SUM(output_tokens) AS output_tokens,
                                       MAX(last_seen) AS last_seen,
                                       BOOL_OR(is_pay_per_token) AS is_pay_per_token
                                FROM {src} {where}
                                GROUP BY workspace_id, endpoint_name
                                ORDER BY request_count DESC""", params, "legacy traffic endpoints")
        if per_endpoint is not None:
            break
    empty["window"] = ls["window"]
    empty["window_days"] = ls["window"]["days"]
    if per_endpoint is None:
        return {**empty, "note": "Legacy traffic table isn't synced yet. It fills in after the next "
                                 "discovery run, and then this panel shows which callers still bypass Unity Gateway."}

    requester_rows = _try(f"SELECT COUNT(DISTINCT requester) AS requesters FROM {src} {where}",
                          params, "legacy traffic requesters") or []
    top_rows = _try(f"""SELECT workspace_id, endpoint_name, requester, request_count, last_seen FROM (
                            SELECT workspace_id, endpoint_name, requester, request_count, last_seen,
                                   ROW_NUMBER() OVER (PARTITION BY workspace_id, endpoint_name
                                                      ORDER BY request_count DESC) AS rn
                            FROM {src} {where}) t
                        WHERE rn <= {_LEGACY_TOP_REQUESTERS}""", params, "legacy top requesters") or []

    tops: Dict[tuple, List[Dict[str, Any]]] = {}
    for r in top_rows:
        tops.setdefault((r.get("workspace_id"), r.get("endpoint_name")), []).append({
            "requester": r.get("requester"),
            "request_count": _int(r.get("request_count")),
            "last_seen": str(r["last_seen"]) if r.get("last_seen") is not None else None,
        })

    endpoints = []
    for r in per_endpoint:
        key = (r.get("workspace_id"), r.get("endpoint_name"))
        endpoints.append({
            "workspace_id": r.get("workspace_id"),
            "endpoint_name": r.get("endpoint_name"),
            "is_pay_per_token": bool(r.get("is_pay_per_token")),
            "requesters": _int(r.get("requesters")),
            "request_count": _int(r.get("request_count")),
            "input_tokens": _int(r.get("input_tokens")),
            "output_tokens": _int(r.get("output_tokens")),
            "last_seen": str(r["last_seen"]) if r.get("last_seen") is not None else None,
            "top_requesters": tops.get(key, []),
        })

    pay = sum(1 for e in endpoints if e["is_pay_per_token"])
    totals = {
        "endpoints": len(endpoints),
        "requesters": _int(requester_rows[0].get("requesters")) if requester_rows else 0,
        "requests": sum(e["request_count"] for e in endpoints),
        "input_tokens": sum(e["input_tokens"] for e in endpoints),
        "output_tokens": sum(e["output_tokens"] for e in endpoints),
        "pay_per_token_endpoints": pay,
        "custom_endpoints": len(endpoints) - pay,
    }
    # The daily source is complete, so the sums above are exact. The 30-day snapshot is a
    # capped ranking whose sums undercount; there, prefer the exact totals workflow 06
    # writes (account row '*', or the caller's workspaces summed — requesters is then a
    # per-workspace sum and can count one caller more than once).
    exact = None if ls["daily"] else _try(
        "SELECT SUM(endpoints) AS endpoints, SUM(pay_per_token_endpoints) AS pay_per_token_endpoints, "
        "SUM(requesters) AS requesters, SUM(requests) AS requests, SUM(input_tokens) AS input_tokens, "
        "SUM(output_tokens) AS output_tokens FROM legacy_endpoint_traffic_totals "
        + ("WHERE workspace_id = ANY(%(ws)s)" if scoped else "WHERE workspace_id = '*'"),
        params, "legacy traffic totals")
    if exact and exact[0].get("requests") is not None:
        t = exact[0]
        totals = {k: _int(t.get(k)) for k in
                  ("endpoints", "requesters", "requests", "input_tokens", "output_tokens", "pay_per_token_endpoints")}
        totals["custom_endpoints"] = totals["endpoints"] - totals["pay_per_token_endpoints"]
    return {
        "available": True,
        "scoped": scoped,
        "window_days": ls["window"]["days"],
        "window": ls["window"],
        "legacy_source": "daily" if ls["daily"] else "snapshot",
        "totals": totals,
        "endpoints": endpoints[:_LEGACY_ENDPOINT_ROWS],
        "note": None,
        "docs_url": LEGACY_DOCS_URL,
    }


# ── Token efficiency (Performance tab) ───────────────────────────────────────

def get_token_efficiency(coding_agent: Optional[str] = None,
                         allowed_workspace_ids: Optional[List[str]] = None,
                         start_date: Optional[str] = None, end_date: Optional[str] = None) -> Dict[str, Any]:
    """Per-model token mix over the date range (default the last 30 days; 30 days of
    history) from ``uag_token_efficiency_daily`` (non-MCP traffic): reasoning share of
    output, cache-read share of input, cache-write tokens and tokens per request.
    ``coding_agent`` narrows to one harness. Account-wide (no workspace column), so
    suppressed for scoped callers. Before the daily table is synced, the 30-day
    ``uag_token_efficiency`` snapshot."""
    w, window = _range(start_date, end_date, 30, GATEWAY_DETAIL_DAYS)
    if allowed_workspace_ids is not None:
        return {"restricted": True, "available": False, "coding_agent": coding_agent or None,
                "coding_agents": [], "totals": {}, "models": [], "window": window}

    def _read(table: str, ranged: bool):
        conds, params = [], {}
        if ranged:
            conds.append("usage_date BETWEEN %(lo)s AND %(hi)s")
            params.update(lo=w.start, hi=w.end)
        a_where = ("WHERE " + " AND ".join(conds)) if conds else ""
        if coding_agent:
            conds.append("coding_agent = %(ca)s")
            params["ca"] = coding_agent
        where = ("WHERE " + " AND ".join(conds)) if conds else ""
        # Workflow 11 names the column `model` (its destination_model, '' when unknown).
        rows = _try(f"""SELECT model AS destination_model, SUM(requests) AS requests,
                               SUM(input_tokens) AS input_tokens, SUM(output_tokens) AS output_tokens,
                               SUM(reasoning_tokens) AS reasoning_tokens,
                               SUM(cache_read_tokens) AS cache_read_tokens,
                               SUM(cache_creation_tokens) AS cache_creation_tokens
                        FROM {table} {where}
                        GROUP BY model ORDER BY requests DESC LIMIT 200""",
                    params, "token efficiency")
        agents = _try(f"""SELECT DISTINCT coding_agent FROM {table} {a_where}
                          {'AND' if a_where else 'WHERE'} coding_agent IS NOT NULL AND coding_agent <> ''
                          ORDER BY coding_agent""", params, "token efficiency agents") or []
        return rows, agents

    rows, agents = (_read("uag_token_efficiency_daily", True)
                    if daily_synced("uag_token_efficiency_daily") else (None, None))
    if rows is None:
        window = _snapshot_window(start_date, 30)
        rows, agents = _read("uag_token_efficiency", False)
    if rows is None:
        return {"restricted": False, "available": False, "coding_agent": coding_agent or None,
                "coding_agents": [], "totals": {}, "models": [], "window": window}

    def _derive(r: Dict[str, Any], name_key: str, name: Any) -> Dict[str, Any]:
        req = _int(r.get("requests"))
        inp, out = _int(r.get("input_tokens")), _int(r.get("output_tokens"))
        reas, cr, cw = _int(r.get("reasoning_tokens")), _int(r.get("cache_read_tokens")), _int(r.get("cache_creation_tokens"))
        return {
            name_key: name,
            "requests": req,
            "input_tokens": inp,
            "output_tokens": out,
            "reasoning_tokens": reas,
            "cache_read_tokens": cr,
            "cache_write_tokens": cw,
            # reasoning tokens are billed inside output; cache reads are reported alongside input
            "reasoning_share": round(reas * 100.0 / out, 1) if out else None,
            "cache_read_share": round(cr * 100.0 / (inp + cr), 1) if (inp + cr) else None,
            "tokens_per_request": round((inp + out) / req, 1) if req else None,
        }

    models = [_derive(r, "destination_model", r.get("destination_model") or "unknown") for r in rows]
    totals_src = {k: sum(_int(r.get(k)) for r in rows) for k in
                  ("requests", "input_tokens", "output_tokens", "reasoning_tokens",
                   "cache_read_tokens", "cache_creation_tokens")}
    totals = _derive({
        "requests": totals_src["requests"], "input_tokens": totals_src["input_tokens"],
        "output_tokens": totals_src["output_tokens"], "reasoning_tokens": totals_src["reasoning_tokens"],
        "cache_read_tokens": totals_src["cache_read_tokens"],
        "cache_creation_tokens": totals_src["cache_creation_tokens"],
    }, "name", None)
    totals.pop("name")
    return {
        "restricted": False,
        "available": True,
        "coding_agent": coding_agent or None,
        "coding_agents": [str(r["coding_agent"]) for r in agents if r.get("coding_agent")],
        "totals": totals,
        "models": models,
        "window": window,
    }


# ── Request-tag coverage (Usage tab) ─────────────────────────────────────────

def get_request_tag_coverage(allowed_workspace_ids: Optional[List[str]] = None,
                             start_date: Optional[str] = None, end_date: Optional[str] = None) -> Dict[str, Any]:
    """Share of requests over the date range (default the last 30 days; 30 days of
    history) that carry request tags, per service (lowest first), and the most common
    tag keys with the exact number of services sending each. Service policies can
    require request tags (Beta), so low coverage flags services that would reject
    untagged calls. Account-wide: suppressed for scoped callers. Before the daily
    tables are synced, the 30-day snapshots."""
    w, window = _range(start_date, end_date, 30, GATEWAY_DETAIL_DAYS)
    if allowed_workspace_ids is not None:
        return {"restricted": True, "available": False,
                "totals": {}, "services": [], "tag_keys": [], "window": window}

    rp = {"lo": w.start, "hi": w.end}
    cov = _try("""SELECT service_name, MAX(service_type) AS service_type, SUM(requests) AS requests,
                         SUM(tagged_requests) AS tagged_requests
                  FROM uag_request_tag_coverage_daily WHERE usage_date BETWEEN %(lo)s AND %(hi)s
                  GROUP BY service_name""", rp, "request tag coverage daily"
               ) if daily_synced("uag_request_tag_coverage_daily") else None
    keys = _try("""SELECT tag_key, SUM(requests) AS requests, COUNT(DISTINCT service_name) AS services
                   FROM uag_request_tag_keys_daily WHERE usage_date BETWEEN %(lo)s AND %(hi)s
                   GROUP BY tag_key ORDER BY requests DESC LIMIT 50""", rp, "request tag keys daily")
    if cov is None:
        window = _snapshot_window(start_date, 30)
        cov = _try("""SELECT service_name, service_type, requests, tagged_requests
                      FROM uag_request_tag_coverage""", {}, "request tag coverage")
        keys = _try("""SELECT tag_key, requests, services FROM uag_request_tag_keys
                       ORDER BY requests DESC LIMIT 50""", {}, "request tag keys")
    keys = keys or []

    services: List[Dict[str, Any]] = []
    for r in cov or []:
        req = _int(r.get("requests"))
        if req <= 0:
            continue
        tagged = min(_int(r.get("tagged_requests")), req)
        services.append({
            "service_name": r.get("service_name"),
            "service_type": r.get("service_type"),
            "requests": req,
            "tagged_requests": tagged,
            "coverage_pct": round(tagged * 100.0 / req, 1),
        })
    services.sort(key=lambda s: (s["coverage_pct"], -s["requests"], s["service_name"] or ""))

    total_req = sum(s["requests"] for s in services)
    total_tagged = sum(s["tagged_requests"] for s in services)
    return {
        "restricted": False,
        "available": cov is not None,
        "totals": {
            "requests": total_req,
            "tagged_requests": total_tagged,
            "coverage_pct": round(total_tagged * 100.0 / total_req, 1) if total_req else None,
            "services": len(services),
            "untagged_services": sum(1 for s in services if s["tagged_requests"] == 0),
        },
        "services": services,
        "tag_keys": [{"tag_key": r.get("tag_key"), "requests": _int(r.get("requests")),
                      "services": _int(r.get("services"))} for r in keys if r.get("tag_key")],
        "window": window,
    }


# ── Smart routing (coding agents) ────────────────────────────────────────────

SR_WINDOWS = (7, 30, 90)  # windows workflow 11 keeps exact distinct totals for


def _scope(selected: List[str], allowed: Optional[List[str]]) -> Optional[List[str]]:
    """Page selection ∩ caller scope (narrows, never widens). None = unrestricted."""
    selected = [w for w in selected if w]
    if allowed is None:
        return selected or None
    allowed_set = set(allowed)
    return [w for w in selected if w in allowed_set] if selected else list(allowed)


def _pct(part: float, whole: float, digits: int = 1) -> Optional[float]:
    return round(part * 100.0 / whole, digits) if whole else None


SR_DAYS = 90  # history workflow 11 keeps for smart routing


def get_smart_routing(
    days: int = 30,
    workspace_ids: Optional[List[str]] = None,
    coding_agent: Optional[str] = None,
    allowed_workspace_ids: Optional[List[str]] = None,
    start_date: Optional[str] = None,
    end_date: Optional[str] = None,
) -> Dict[str, Any]:
    """Smart routing for coding agents: estimated savings against each agent's baseline
    model, routed share of requests / sessions / users, weekly savings, daily sessions
    and users, and the model mix routed vs not.

    A request is routed when the gateway logged a smart-router name; sessions and users
    count as routed when any of their requests were. Routed spend is the actual request
    cost (system.ai_gateway.cost) from ``spend_source.cost_start``, estimated before;
    the baseline is the same tokens at the baseline model's per-model $/token. Routed
    tokens without a price are reported as unpriced instead of counting as savings.
    Opt-out isn't logged by the platform.

    With ``start_date`` / ``end_date`` every figure covers that range (90 days of
    history, ``window``). Users and routed users are then exact distinct counts from
    ``uag_smart_routing_user_daily``; sessions are exact when the range is the last 7 /
    30 / 90 days, otherwise daily distinct sessions summed (a session spanning midnight
    counts once per day) — ``kpis.sessions_method`` says which. Without dates, ``days``
    snaps up to 7 / 30 / 90 as before.
    """
    from backend.utils.time_window import resolve_window, window_meta
    today = date.today()
    ranged = bool(start_date or end_date)
    if ranged:
        w_obj = resolve_window(start_date, end_date, days=days or 30, max_days=SR_DAYS)
        lo, hi = w_obj.start, w_obj.end
        window = w_obj.days
        window_info = window_meta(w_obj, start_date, SR_DAYS)
    else:
        window = next((w for w in SR_WINDOWS if w >= int(days or 30)), SR_WINDOWS[-1])
        lo, hi = today - timedelta(days=window), today
        window_info = {"start": lo.isoformat(), "end": hi.isoformat(), "days": (hi - lo).days + 1,
                       "max_days": SR_DAYS, "clamped": False}
    scope = _scope(workspace_ids or [], allowed_workspace_ids)
    agent = (coding_agent or "").strip() or None
    empty: Dict[str, Any] = {
        "window_days": window, "window": window_info, "coding_agent": agent,
        "scoped": allowed_workspace_ids is not None,
        "available": False, "kpis": {}, "agents": [], "weekly": [], "cost_daily": [], "daily": [],
        "model_mix": {"routed": [], "not_routed": []}, "top_routed_models": [], "routers": [],
        "options": {"workspaces": [], "agents": []}, "opt_out_reported": False,
    }
    if scope is not None and not scope:
        return empty

    base_where = ["usage_date BETWEEN %(lo)s AND %(hi)s"]
    params: Dict[str, Any] = {"lo": lo, "hi": hi}
    if scope is not None:
        base_where.append("workspace_id = ANY(%(ws)s)")
        params["ws"] = scope
    w_all = " AND ".join(base_where)              # every agent (agent table + options)
    w = w_all + (" AND coding_agent = %(agent)s" if agent else "")
    if agent:
        params["agent"] = agent

    # Savings only where both rates are known (baseline_spend_usd is NULL otherwise).
    priced = "routed AND baseline_spend_usd IS NOT NULL"
    by_agent = _q(f"""SELECT coding_agent, MAX(baseline_model) AS baseline_model, SUM(requests) AS requests,
                             SUM(CASE WHEN routed THEN requests ELSE 0 END) AS routed_requests,
                             SUM(CASE WHEN {priced} THEN est_spend_usd ELSE 0 END) AS routed_spend,
                             SUM(CASE WHEN {priced} THEN baseline_spend_usd ELSE 0 END) AS baseline_spend,
                             SUM(CASE WHEN routed AND baseline_spend_usd IS NULL THEN tokens ELSE 0 END) AS unpriced_tokens
                      FROM uag_smart_routing_daily WHERE {w_all}
                      GROUP BY coding_agent ORDER BY requests DESC""", params, "smart routing by agent")
    if not by_agent:
        return empty

    agents = []
    for r in by_agent:
        routed_spend, baseline = _num(r.get("routed_spend")), _num(r.get("baseline_spend"))
        req, routed_req = _int(r.get("requests")), _int(r.get("routed_requests"))
        agents.append({
            "coding_agent": r.get("coding_agent") or "unknown",
            "baseline_model": r.get("baseline_model") or None,
            "requests": req, "routed_requests": routed_req, "routed_share": _pct(routed_req, req, 2),
            "routed_spend_usd": round(routed_spend, 2), "baseline_spend_usd": round(baseline, 2),
            "est_savings_usd": round(baseline - routed_spend, 2) if r.get("baseline_model") else None,
            "pct_saved": _pct(baseline - routed_spend, baseline) if r.get("baseline_model") else None,
            "unpriced_routed_tokens": _int(r.get("unpriced_tokens")),
        })
    picked = [a for a in agents if not agent or a["coding_agent"] == agent]

    # Exact distinct sessions / users: '*' rolls up across workspaces and / or agents.
    # With several scoped workspaces we sum per-workspace rows (a user active in two
    # workspaces counts twice) and say so — same for the daily activity below.
    t_params: Dict[str, Any] = {"d": window, "agent": agent or "*", "lo": lo, "hi": hi}
    if scope is None:
        t_where = "workspace_id = '*'"
    else:
        t_where = "workspace_id = ANY(%(ws)s)"
        t_params["ws"] = scope
    # Exact window totals exist for the last 7 / 30 / 90 days only.
    exact_window = (not ranged) or (hi == today and window in SR_WINDOWS)
    if exact_window:
        tot = _q(f"""SELECT SUM(sessions) AS sessions, SUM(routed_sessions) AS routed_sessions,
                            SUM(users) AS users, SUM(routed_users) AS routed_users
                     FROM uag_smart_routing_totals
                     WHERE window_days = %(d)s AND coding_agent = %(agent)s AND {t_where}""",
                 t_params, "smart routing totals")
    else:
        tot = _q(f"""SELECT SUM(sessions) AS sessions, SUM(routed_sessions) AS routed_sessions,
                            SUM(users) AS users, SUM(routed_users) AS routed_users
                     FROM uag_smart_routing_activity
                     WHERE usage_date BETWEEN %(lo)s AND %(hi)s AND coding_agent = %(agent)s AND {t_where}""",
                 t_params, "smart routing daily totals")
    t = dict(tot[0]) if tot else {}
    sessions_method = "exact" if exact_window else "daily_sum"
    users_exact = exact_window and scope is None
    if ranged and daily_synced("uag_smart_routing_user_daily"):
        # Exact distinct users over any range (and across several scoped workspaces).
        u_where = ["usage_date BETWEEN %(lo)s AND %(hi)s"]
        if scope is not None:
            u_where.append("workspace_id = ANY(%(ws)s)")
        if agent:
            u_where.append("coding_agent = %(agent)s")
        urow = _try(f"""SELECT COUNT(DISTINCT requester) AS users,
                               COUNT(DISTINCT CASE WHEN routed THEN requester END) AS routed_users
                        FROM uag_smart_routing_user_daily WHERE {' AND '.join(u_where)}""",
                    t_params, "smart routing users")
        if urow:
            t["users"], t["routed_users"] = urow[0].get("users"), urow[0].get("routed_users")
            users_exact = True

    req = sum(a["requests"] for a in picked)
    routed_req = sum(a["routed_requests"] for a in picked)
    with_baseline = [a for a in picked if a["baseline_model"]]
    routed_spend = sum(a["routed_spend_usd"] for a in with_baseline)
    baseline = sum(a["baseline_spend_usd"] for a in with_baseline)
    sessions, routed_sessions = _int(t.get("sessions")), _int(t.get("routed_sessions"))
    users, routed_users = _int(t.get("users")), _int(t.get("routed_users"))
    kpis = {
        "est_savings_usd": round(baseline - routed_spend, 2) if with_baseline else None,
        "pct_saved": _pct(baseline - routed_spend, baseline) if with_baseline else None,
        "routed_spend_usd": round(routed_spend, 2), "baseline_spend_usd": round(baseline, 2),
        "requests": req, "routed_requests": routed_req, "routed_request_share": _pct(routed_req, req, 2),
        "sessions": sessions, "routed_sessions": routed_sessions,
        "routed_session_share": _pct(routed_sessions, sessions, 2),
        "users": users, "routed_users": routed_users, "routed_user_share": _pct(routed_users, users),
        "unpriced_routed_tokens": sum(a["unpriced_routed_tokens"] for a in picked),
        # True when a session / user count is a sum: per scoped workspace, or per day.
        "approx_distinct": (scope is not None and len(scope) > 1) or not exact_window,
        "sessions_method": sessions_method,
        "users_method": "exact" if users_exact else ("workspace_sum" if exact_window else "daily_sum"),
    }

    # Weekly savings (Monday weeks), agents with a baseline only.
    weekly: Dict[str, Dict[str, float]] = {}
    cost_daily: List[Dict[str, Any]] = []   # same rows per day, so the page can roll up by any grain
    for r in _q(f"""SELECT usage_date, SUM(est_spend_usd) AS routed_spend, SUM(baseline_spend_usd) AS baseline_spend
                    FROM uag_smart_routing_daily
                    WHERE {w} AND {priced} AND COALESCE(baseline_model, '') <> ''
                    GROUP BY usage_date ORDER BY usage_date""", params, "smart routing weekly"):
        d = _parse_date(r.get("usage_date"))
        if not d:
            continue
        cost_daily.append({"usage_date": d.isoformat(),
                           "routed_spend_usd": round(_num(r.get("routed_spend")), 2),
                           "baseline_spend_usd": round(_num(r.get("baseline_spend")), 2)})
        wk = (d - timedelta(days=d.weekday())).isoformat()
        b = weekly.setdefault(wk, {"week": wk, "routed_spend_usd": 0.0, "baseline_spend_usd": 0.0})
        b["routed_spend_usd"] += _num(r.get("routed_spend"))
        b["baseline_spend_usd"] += _num(r.get("baseline_spend"))
    weekly_rows = []
    for wk in sorted(weekly):
        b = weekly[wk]
        weekly_rows.append({"week": wk, "routed_spend_usd": round(b["routed_spend_usd"], 2),
                            "baseline_spend_usd": round(b["baseline_spend_usd"], 2),
                            "est_savings_usd": round(b["baseline_spend_usd"] - b["routed_spend_usd"], 2)})

    # Activity has '*' roll-ups like the totals: read exact rows, never sum agents.
    a_params: Dict[str, Any] = {"lo": lo, "hi": hi, "agent": agent or "*"}
    if scope is None:
        a_where = "workspace_id = '*'"
    else:
        a_where = "workspace_id = ANY(%(ws)s)"
        a_params["ws"] = scope
    daily = [{"usage_date": str(r["usage_date"]), "sessions": _int(r.get("sessions")),
              "routed_sessions": _int(r.get("routed_sessions")), "users": _int(r.get("users")),
              "routed_users": _int(r.get("routed_users"))}
             for r in _q(f"""SELECT usage_date, SUM(sessions) AS sessions, SUM(routed_sessions) AS routed_sessions,
                                    SUM(users) AS users, SUM(routed_users) AS routed_users
                             FROM uag_smart_routing_activity
                             WHERE usage_date BETWEEN %(lo)s AND %(hi)s AND coding_agent = %(agent)s AND {a_where}
                             GROUP BY usage_date ORDER BY usage_date""", a_params, "smart routing activity")
             if r.get("usage_date")]

    mix: Dict[str, Dict[str, Dict[str, Any]]] = {"routed": {}, "not_routed": {}}
    models: List[Dict[str, Any]] = []
    for r in _q(f"""SELECT routed, model_creator, destination_model, SUM(requests) AS requests,
                           SUM(tokens) AS tokens, SUM(est_spend_usd) AS est_spend_usd
                    FROM uag_smart_routing_daily WHERE {w} AND destination_model <> ''
                    GROUP BY routed, model_creator, destination_model""", params, "smart routing model mix"):
        side = "routed" if r.get("routed") else "not_routed"
        creator = r.get("model_creator") or "Other"
        c = mix[side].setdefault(creator, {"creator": creator, "requests": 0, "tokens": 0})
        c["requests"] += _int(r.get("requests"))
        c["tokens"] += _int(r.get("tokens"))
        if side == "routed":
            models.append({"destination_model": r.get("destination_model"), "creator": creator,
                           "requests": _int(r.get("requests")), "tokens": _int(r.get("tokens")),
                           "est_spend_usd": round(_num(r.get("est_spend_usd")), 2)})

    routers = []
    for r in _q(f"""SELECT router_name, SUM(requests) AS requests, SUM(tokens) AS tokens,
                           SUM(CASE WHEN baseline_spend_usd IS NOT NULL THEN est_spend_usd ELSE 0 END) AS routed_spend,
                           SUM(COALESCE(baseline_spend_usd, 0)) AS baseline_spend,
                           MIN(usage_date) AS first_seen, MAX(usage_date) AS last_seen
                    FROM uag_smart_routing_daily WHERE {w} AND routed
                    GROUP BY router_name ORDER BY requests DESC""", params, "smart routing routers"):
        routers.append({"router_name": r.get("router_name"), "requests": _int(r.get("requests")),
                        "tokens": _int(r.get("tokens")),
                        "est_savings_usd": round(_num(r.get("baseline_spend")) - _num(r.get("routed_spend")), 2),
                        "first_seen": str(r["first_seen"]) if r.get("first_seen") else None,
                        "last_seen": str(r["last_seen"]) if r.get("last_seen") else None})

    opt_where, opt_params = "", {}
    if allowed_workspace_ids is not None:
        opt_where, opt_params = "WHERE workspace_id = ANY(%(ws)s)", {"ws": list(allowed_workspace_ids)}
    workspaces = [r["workspace_id"] for r in _q(
        f"SELECT DISTINCT workspace_id FROM uag_smart_routing_activity {opt_where or 'WHERE TRUE'} "
        "AND workspace_id <> '*' ORDER BY workspace_id LIMIT 1000",
        opt_params, "smart routing workspace options") if r.get("workspace_id")]

    return {
        **empty,
        "available": True,
        "kpis": kpis,
        # agents that were ever routed first, then by traffic
        "agents": sorted(agents, key=lambda a: (a["routed_requests"] == 0, -a["requests"])),
        "weekly": weekly_rows,
        "cost_daily": cost_daily,
        "daily": daily,
        "model_mix": {k: sorted(v.values(), key=lambda c: -c["requests"]) for k, v in mix.items()},
        "top_routed_models": sorted(models, key=lambda m: -m["requests"])[:15],
        "routers": routers,
        "options": {"workspaces": workspaces,
                    "agents": [a["coding_agent"] for a in agents if a["routed_requests"] > 0]},
        "spend_source": get_spend_source(),
    }


# ── Spend per user (Governance › By Gateway Service) ─────────────────────────

USER_SPEND_LIMIT = 500
USER_DAYS = 30  # window workflow 11 keeps in uag_user_spend / uag_user_mix


def _user_scope_where(scope: Optional[List[str]], params: Dict[str, Any], col: str = "workspace_id") -> str:
    """'*' roll-up rows when unscoped; the caller's workspaces otherwise."""
    if scope is None:
        return f"{col} = '*'"
    params["ws"] = scope
    return f"{col} = ANY(%(ws)s)"


def get_user_spend(
    workspace_ids: Optional[List[str]] = None,
    allowed_workspace_ids: Optional[List[str]] = None,
) -> Dict[str, Any]:
    """Per-user model spend over the last 30 days: per request (actual request cost from
    ``spend_source.cost_start``, tokens × per-model $/token before) and billed
    (system.billing run_by), share, active days, average daily spend, cache hit rate,
    long-context spend, top model and top service."""
    scope = _scope(workspace_ids or [], allowed_workspace_ids)
    empty: Dict[str, Any] = {"window_days": USER_DAYS, "scoped": allowed_workspace_ids is not None,
                             "available": False, "totals": {}, "users": [], "approx_active_days": False}
    if scope is not None and not scope:
        return empty
    params: Dict[str, Any] = {}
    w = _user_scope_where(scope, params)
    rows = _q(f"""SELECT requester, SUM(requests) AS requests, SUM(mcp_requests) AS mcp_requests,
                         SUM(input_tokens) AS input_tokens, SUM(output_tokens) AS output_tokens,
                         SUM(cache_read_tokens) AS cache_read_tokens, SUM(est_spend_usd) AS est_spend_usd,
                         SUM(unpriced_tokens) AS unpriced_tokens, MAX(active_days) AS active_days,
                         SUM(long_ctx_requests) AS long_ctx_requests, SUM(long_ctx_spend_usd) AS long_ctx_spend_usd,
                         MAX(last_seen) AS last_seen
                  FROM uag_user_spend WHERE {w}
                  GROUP BY requester""", params, "user spend")
    if not rows:
        return empty
    total_spend = sum(_num(r.get("est_spend_usd")) for r in rows)
    total_long = sum(_num(r.get("long_ctx_spend_usd")) for r in rows)
    tot_in = sum(_int(r.get("input_tokens")) for r in rows)
    tot_cache = sum(_int(r.get("cache_read_tokens")) for r in rows)
    rows.sort(key=lambda r: (-_num(r.get("est_spend_usd")), -_int(r.get("requests"))))
    top = rows[:USER_SPEND_LIMIT]
    names = [r["requester"] for r in top]

    # Billed $ per person: gateway-attributed MODEL_SERVING billing, by run_by.
    b_params: Dict[str, Any] = {"lo": date.today() - timedelta(days=USER_DAYS)}
    b_where = "usage_date >= %(lo)s"
    if scope is not None:
        b_where += " AND workspace_id = ANY(%(ws)s)"
        b_params["ws"] = scope
    billed_rows = _q(f"""SELECT run_by, SUM(total_cost_usd) AS cost FROM billing_gateway_cost_daily
                         WHERE {b_where} GROUP BY run_by""", b_params, "user billed spend")
    billed = {r["run_by"]: _num(r.get("cost")) for r in billed_rows if r.get("run_by")}

    # Top model and top service per user (by estimated spend, then requests).
    def _top(col: str) -> Dict[str, str]:
        p: Dict[str, Any] = {"users": names}
        sw = "" if scope is None else " AND workspace_id = ANY(%(ws)s)"
        if scope is not None:
            p["ws"] = scope
        out: Dict[str, str] = {}
        for r in _q(f"""SELECT DISTINCT ON (requester) requester, {col} AS k
                        FROM (SELECT requester, {col}, SUM(est_spend_usd) AS s, SUM(requests) AS n
                              FROM uag_user_mix WHERE requester = ANY(%(users)s) AND {col} <> ''{sw}
                              GROUP BY requester, {col}) x
                        ORDER BY requester, s DESC, n DESC""", p, f"user top {col}"):
            out[r["requester"]] = r.get("k")
        return out
    top_model, top_service = _top("destination_model"), _top("service_name")  # fixed column names

    users = []
    for r in top:
        spend, days = _num(r.get("est_spend_usd")), _int(r.get("active_days"))
        inp, cache = _int(r.get("input_tokens")), _int(r.get("cache_read_tokens"))
        name = r["requester"]
        users.append({
            "requester": name,
            "est_spend_usd": round(spend, 2),
            "billed_usd": round(billed[name], 2) if name in billed else None,
            "share": _pct(spend, total_spend, 2),
            "active_days": days,
            "avg_daily_usd": round(spend / days, 2) if days else None,
            "requests": _int(r.get("requests")),
            "mcp_requests": _int(r.get("mcp_requests")),
            "tokens": inp + _int(r.get("output_tokens")),
            "cache_hit_rate": _pct(cache, inp),
            "long_ctx_requests": _int(r.get("long_ctx_requests")),
            "long_ctx_spend_usd": round(_num(r.get("long_ctx_spend_usd")), 2),
            "unpriced_tokens": _int(r.get("unpriced_tokens")),
            "top_model": top_model.get(name),
            "top_service": top_service.get(name),
            "last_seen": r.get("last_seen"),
        })
    return {
        **empty,
        "available": True,
        "approx_active_days": scope is not None and len(scope) > 1,
        "totals": {
            "users": len(rows),
            "est_spend_usd": round(total_spend, 2),
            "billed_usd": round(sum(billed.values()), 2),
            "long_ctx_spend_usd": round(total_long, 2),
            "long_ctx_share": _pct(total_long, total_spend),
            "cache_hit_rate": _pct(tot_cache, tot_in),
            "top10_share": _pct(sum(_num(r.get("est_spend_usd")) for r in rows[:10]), total_spend),
        },
        "users": users,
        "truncated": len(rows) > USER_SPEND_LIMIT,
        "spend_source": get_spend_source(),
    }


def get_user_spend_detail(
    requester: str,
    workspace_ids: Optional[List[str]] = None,
    allowed_workspace_ids: Optional[List[str]] = None,
) -> Dict[str, Any]:
    """One user's model and service mix over the last 30 days (within the caller's scope)."""
    scope = _scope(workspace_ids or [], allowed_workspace_ids)
    out: Dict[str, Any] = {"requester": requester, "models": [], "services": [], "workspaces": []}
    if not requester or (scope is not None and not scope):
        return out
    params: Dict[str, Any] = {"u": requester}
    w = "requester = %(u)s"
    if scope is not None:
        w += " AND workspace_id = ANY(%(ws)s)"
        params["ws"] = scope
    for key, col, extra in (("models", "destination_model", ", MAX(model_creator) AS creator"),
                            ("services", "service_name", ", MAX(service_type) AS service_type"),
                            ("workspaces", "workspace_id", "")):
        out[key] = [
            {"name": r.get("k"), "requests": _int(r.get("requests")), "tokens": _int(r.get("tokens")),
             "est_spend_usd": round(_num(r.get("est_spend_usd")), 2),
             **({"creator": r.get("creator")} if "creator" in r else {}),
             **({"service_type": r.get("service_type")} if "service_type" in r else {})}
            for r in _q(f"""SELECT {col} AS k, SUM(requests) AS requests, SUM(tokens) AS tokens,
                                   SUM(est_spend_usd) AS est_spend_usd{extra}
                            FROM uag_user_mix WHERE {w} AND {col} <> ''
                            GROUP BY {col} ORDER BY est_spend_usd DESC, requests DESC LIMIT 25""",
                        params, f"user detail {key}")
        ]
    return out



# ── Migration Helper (legacy serving endpoints → Unity Gateway) ──────────────

_MIGRATION_TOP_CALLERS = 1000

# What it takes to move an endpoint's callers onto Unity Gateway.
MIGRATION_STATUS = {
    "switch": "Switch now",                  # pay-per-token with a system.ai.* service
    "no_service": "No Unity Gateway model yet",  # pay-per-token, model not offered as a service
    "provider_service": "Create a provider service",  # external model (OpenAI, Bedrock, …)
    "not_supported": "Not supported yet",    # custom CPU/GPU model, feature spec, agent
}


def _migration_status(is_ppt: bool, entity_type: Optional[str], replacement: Optional[str]) -> str:
    if is_ppt:
        return "switch" if replacement else "no_service"
    if (entity_type or "").upper() == "EXTERNAL_MODEL":
        return "provider_service"
    return "not_supported"


def get_migration_plan(grain: str = "week", allowed_workspace_ids: Optional[List[str]] = None,
                       start_date: Optional[str] = None, end_date: Optional[str] = None) -> Dict[str, Any]:
    """Everything the Migration Helper needs to move callers off legacy serving endpoints:
    the readiness totals, each endpoint's kind, its Unity Gateway replacement and what it
    takes to switch, the callers to contact, and legacy vs Unity Gateway requests over
    time. Workspace-scoped like the legacy traffic panel.

    Totals, endpoints and callers cover the date range (default the last 30 days; 90
    days of legacy history, ``window``). With dates the trend covers the range too
    (Unity Gateway requests only for the 30 days the usage fact keeps); without, the
    trend shows all the history, as before."""
    from backend.utils.time_window import bucket_sql
    base = get_legacy_traffic(allowed_workspace_ids, start_date, end_date)
    out: Dict[str, Any] = {**base, "plan": [], "status_summary": [], "callers": [], "trend": [],
                           "legacy_share": None, "status_labels": MIGRATION_STATUS}
    if not base.get("available") or (allowed_workspace_ids is not None and not allowed_workspace_ids):
        return out
    scoped = allowed_workspace_ids is not None
    ls = _legacy_source(allowed_workspace_ids, start_date, end_date,
                        daily=base.get("legacy_source") == "daily")
    src, where = ls["src"], ls["where"]
    params: Dict[str, Any] = dict(ls["params"])
    ws_and = "AND workspace_id = ANY(%(ws)s)" if scoped else ""
    date_and = "AND usage_date BETWEEN %(lo)s AND %(hi)s" if (start_date or end_date) else ""

    endpoints = base.get("endpoints", [])
    # Served entity kind per endpoint (FOUNDATION_MODEL / EXTERNAL_MODEL / CUSTOM_MODEL / FEATURE_SPEC).
    kinds: Dict[tuple, Dict[str, Any]] = {}
    for r in _q(f"""SELECT workspace_id, endpoint_name, MAX(entity_type) AS entity_type,
                           MAX(entity_name) AS entity_name, MAX(provider) AS provider, MAX(task) AS task
                    FROM serving_endpoints_inventory WHERE TRUE {ws_and}
                    GROUP BY workspace_id, endpoint_name""", params, "serving inventory kinds"):
        kinds[(str(r.get("workspace_id") or ""), r.get("endpoint_name"))] = r
    services = {r["full_name"] for r in _q(
        "SELECT full_name FROM gateway_services_inventory WHERE full_name LIKE 'system.ai.%%'",
        {}, "system.ai services") if r.get("full_name")}

    plan, by_status = [], {}
    for e in endpoints:
        k = kinds.get((str(e.get("workspace_id") or ""), e.get("endpoint_name")), {})
        name = e.get("endpoint_name") or ""
        candidate = "system.ai." + name[len("databricks-"):] if name.startswith("databricks-") else None
        replacement = candidate if candidate in services else None
        status = _migration_status(e.get("is_pay_per_token", False), k.get("entity_type"), replacement)
        plan.append({**e, "entity_type": k.get("entity_type"), "served_model": k.get("entity_name"),
                     "provider": k.get("provider"), "task": k.get("task"),
                     "replacement": replacement, "status": status})
        b = by_status.setdefault(status, {"status": status, "label": MIGRATION_STATUS[status],
                                          "endpoints": 0, "requests": 0})
        b["endpoints"] += 1
        b["requests"] += e.get("request_count", 0)
    out["plan"] = plan
    out["status_summary"] = sorted(by_status.values(), key=lambda b: -b["requests"])

    # Callers still on legacy endpoints (who to contact), biggest first.
    out["callers"] = [
        {"requester": r.get("requester"), "requests": _int(r.get("requests")), "endpoints": _int(r.get("endpoints")),
         "pay_per_token_requests": _int(r.get("ppt")), "last_seen": str(r["last_seen"]) if r.get("last_seen") else None}
        for r in _q(f"""SELECT requester, SUM(request_count) AS requests,
                               COUNT(DISTINCT workspace_id || '/' || endpoint_name) AS endpoints,
                               SUM(CASE WHEN is_pay_per_token THEN request_count ELSE 0 END) AS ppt,
                               MAX(last_seen) AS last_seen
                        FROM {src} {where}
                        GROUP BY requester ORDER BY requests DESC LIMIT {_MIGRATION_TOP_CALLERS}""",
                    params, "migration callers")
    ]

    # Legacy vs Unity Gateway model requests over time.
    g = grain if grain in ("day", "week", "month") else "week"
    legacy = {str(r["k"]): r for r in _q(f"""
        SELECT ({bucket_sql("usage_date", g)})::TEXT AS k, SUM(requests) AS requests,
               SUM(CASE WHEN is_pay_per_token THEN requests ELSE 0 END) AS ppt
        FROM legacy_traffic_daily WHERE TRUE {ws_and} {date_and} GROUP BY 1""", params, "legacy daily") if r.get("k")}
    ug = {str(r["k"]): _int(r.get("requests")) for r in _q(f"""
        SELECT ({bucket_sql("usage_date", g)})::TEXT AS k, SUM(request_count) AS requests
        FROM uag_usage_daily_fact WHERE service_type <> 'MCP_SERVICE' {ws_and} {date_and} GROUP BY 1""",
        params, "gateway daily") if r.get("k")}
    trend = []
    for k in sorted(set(legacy) | set(ug)):
        lr = _int(legacy.get(k, {}).get("requests"))
        ur = ug.get(k)
        trend.append({"period": k, "legacy_requests": lr, "legacy_pay_per_token": _int(legacy.get(k, {}).get("ppt")),
                      "gateway_requests": ur,
                      "legacy_share": _pct(lr, lr + ur) if ur is not None and (lr + ur) else None})
    out["trend"] = trend
    out["grain"] = g
    # Share of model traffic still on legacy endpoints, over the days both sources cover.
    # Without legacy history (table not synced yet) there is no share to report.
    # Counted per day, not per bucket: a week / month bucket can straddle the start of the
    # Unity Gateway fact (30 days), which would set a full bucket of legacy requests against
    # a partial one of gateway requests and inflate the share.
    lr_sum = ur_sum = 0
    if legacy and ug:
        fact_lo = (_q(f"SELECT MIN(usage_date) AS lo FROM uag_usage_daily_fact WHERE TRUE {ws_and}",
                      params, "gateway fact start") or [{}])[0].get("lo")
        if fact_lo is not None:
            lr_sum = _int((_q(f"""SELECT SUM(requests) AS requests FROM legacy_traffic_daily
                                  WHERE usage_date >= %(fact_lo)s {ws_and} {date_and}""",
                              {**params, "fact_lo": fact_lo}, "legacy share") or [{}])[0].get("requests"))
            ur_sum = sum(ug.values())
    out["legacy_share"] = _pct(lr_sum, lr_sum + ur_sum) if (lr_sum + ur_sum) else None
    return out


# ── Actual request cost (system.ai_gateway.cost via workflow 11) ─────────────

def get_spend_source() -> Dict[str, Any]:
    """Where the gateway spend figures come from: the actual request cost from
    ``cost_start`` (system.ai_gateway.cost), a tokens × $/token estimate before it.
    ``cost_start`` None → estimates only (cost table not readable yet)."""
    rows = _q("SELECT cost_start, priced FROM uag_spend_source LIMIT 1", {}, "spend source")
    r = rows[0] if rows else {}
    start = r.get("cost_start") if r.get("priced") else None
    return {"cost_start": str(start) if start else None, "actual": bool(start)}


# Token types the cost table prices, grouped for charts (raw types stay in `by_token_type`).
_TOKEN_GROUPS = {
    "INPUT": "Input", "OUTPUT": "Output", "CACHE_READ": "Cache read",
    "CACHE_CREATION": "Cache write (5 min)", "CACHE_CREATION_30M": "Cache write (30 min)",
    "CACHE_CREATION_1H": "Cache write (1 h)",
}


def _token_group(token_type: Optional[str], usage_unit: Optional[str]) -> str:
    if usage_unit == "QUERY":
        return "Web search"
    if usage_unit == "DBU":
        return "Batch (DBU)"
    t = (token_type or "").upper()
    if t in _TOKEN_GROUPS:
        return _TOKEN_GROUPS[t]
    if t.startswith("AUDIO") or t.startswith("IMAGE"):
        return "Audio / image"
    return "Other"


def _model_name(v: Optional[str]) -> Optional[str]:
    """The cost table's pricing model (``CLAUDE_OPUS_5_5``) in the usage table's form
    (``claude-opus-5-5``), so the same model reads the same everywhere."""
    return v.lower().replace("_", "-") if v else v


def get_gateway_cost(
    start_date: Optional[str] = None,
    end_date: Optional[str] = None,
    grain: str = "day",
    workspace_ids: Optional[List[str]] = None,
    allowed_workspace_ids: Optional[List[str]] = None,
    days: int = 30,
) -> Dict[str, Any]:
    """Actual gateway spend from the request-level cost table over any range: totals,
    spend by token type over time, long-context premium, spend by model / creator, and
    how much of billed foundation-model spend the requests account for (the rest
    bypassed the gateway: legacy endpoints, task AI Functions)."""
    from backend.utils.time_window import bucket_sql, resolve_window
    win = resolve_window(start_date, end_date, days, grain)
    scope = _scope(workspace_ids or [], allowed_workspace_ids)
    src = get_spend_source()
    out: Dict[str, Any] = {"window": win.as_dict(), "spend_source": src, "scoped": allowed_workspace_ids is not None,
                           "available": False, "totals": {}, "trend": [], "by_token_type": [], "by_model": [],
                           "by_creator": [], "coverage": {}}
    if scope is not None and not scope:
        return out
    p: Dict[str, Any] = {"lo": win.start, "hi": win.end}
    w = "usage_date BETWEEN %(lo)s AND %(hi)s"
    if scope is not None:
        w += " AND workspace_id = ANY(%(ws)s)"
        p["ws"] = scope
    spend = "COALESCE(list_usd, 0) + COALESCE(external_usd, 0)"
    bucket = bucket_sql("usage_date", win.grain)
    rows = _q(f"""SELECT ({bucket})::TEXT AS period, token_type, usage_unit, token_flavor,
                         SUM({spend}) AS usd, SUM(quantity) AS qty, SUM(COALESCE(external_usd, 0)) AS ext
                  FROM uag_cost_daily WHERE {w}
                  GROUP BY 1, 2, 3, 4""", p, "gateway cost by token type")
    if not rows:
        return out
    trend: Dict[str, Dict[str, Any]] = {}
    groups: Dict[str, Dict[str, Any]] = {}
    total = long_ctx = external = 0.0
    for r in rows:
        usd, g = _num(r.get("usd")), _token_group(r.get("token_type"), r.get("usage_unit"))
        total += usd
        external += _num(r.get("ext"))
        if r.get("token_flavor") == "LONG_CONTEXT":
            long_ctx += usd
        t = trend.setdefault(r["period"], {"period": r["period"], "spend_usd": 0.0, "by_type": {}})
        t["spend_usd"] += usd
        t["by_type"][g] = t["by_type"].get(g, 0.0) + usd
        grp = groups.setdefault(g, {"token_type": g, "spend_usd": 0.0, "tokens": 0})
        grp["spend_usd"] += usd
        if r.get("usage_unit") == "TOKEN":
            grp["tokens"] += _int(r.get("qty"))
    out["available"] = True
    out["totals"] = {"spend_usd": round(total, 2), "external_usd": round(external, 2),
                     "long_ctx_spend_usd": round(long_ctx, 2), "long_ctx_share": _pct(long_ctx, total)}
    out["trend"] = [{"period": k, "spend_usd": round(v["spend_usd"], 2),
                     "by_type": {g: round(x, 2) for g, x in v["by_type"].items()}}
                    for k, v in sorted(trend.items())]
    out["by_token_type"] = sorted(
        [{**g, "spend_usd": round(g["spend_usd"], 2), "share": _pct(g["spend_usd"], total),
          "usd_per_1m_tokens": round(g["spend_usd"] * 1e6 / g["tokens"], 4) if g["tokens"] else None}
         for g in groups.values()], key=lambda g: -g["spend_usd"])
    out["by_model"] = [
        {"model": _model_name(r.get("model")), "creator": r.get("creator") or "Other", "spend_usd": round(_num(r.get("usd")), 2),
         "long_ctx_spend_usd": round(_num(r.get("lc")), 2), "share": _pct(_num(r.get("usd")), total)}
        for r in _q(f"""SELECT model, MAX(model_creator) AS creator, SUM({spend}) AS usd,
                               SUM(CASE WHEN token_flavor = 'LONG_CONTEXT' THEN {spend} ELSE 0 END) AS lc
                        FROM uag_cost_daily WHERE {w} AND model <> ''
                        GROUP BY model ORDER BY usd DESC LIMIT 25""", p, "gateway cost by model")
    ]
    out["by_creator"] = [
        {"creator": r.get("creator") or "Other", "spend_usd": round(_num(r.get("usd")), 2),
         "share": _pct(_num(r.get("usd")), total)}
        for r in _q(f"""SELECT COALESCE(NULLIF(model_creator, ''), 'Other') AS creator, SUM({spend}) AS usd
                        FROM uag_cost_daily WHERE {w} GROUP BY 1 ORDER BY usd DESC""", p, "gateway cost by creator")
    ]
    cov = _q(f"""SELECT SUM(attributed_usd) AS attributed, SUM(billed_usd) AS billed,
                        SUM(billed_gateway_usd) AS billed_gateway
                 FROM uag_cost_coverage_daily WHERE {w}""", p, "gateway cost coverage")
    c = cov[0] if cov else {}
    attributed, billed = _num(c.get("attributed")), _num(c.get("billed"))
    out["coverage"] = {
        "attributed_usd": round(attributed, 2), "billed_usd": round(billed, 2),
        "billed_gateway_usd": round(_num(c.get("billed_gateway")), 2),
        "bypassed_usd": round(max(billed - _num(c.get("billed_gateway")), 0.0), 2),
        "attributed_share": _pct(attributed, billed),
    }
    return out


REQUEST_TAG_DAYS = 30  # window workflow 11 keeps in uag_request_tag_spend_daily


def get_request_tag_spend(
    start_date: Optional[str] = None,
    end_date: Optional[str] = None,
    workspace_ids: Optional[List[str]] = None,
    tag_key: Optional[str] = None,
    allowed_workspace_ids: Optional[List[str]] = None,
    days: int = 30,
) -> Dict[str, Any]:
    """Spend by request tag (tags the caller sends per request, e.g. app / case / step).
    ``keys`` lists every key in range with its spend; with ``tag_key`` the values of
    that key, by spend. A request with several tags counts once under each key."""
    from backend.utils.time_window import resolve_window
    win = resolve_window(start_date, end_date, days, "day", max_days=REQUEST_TAG_DAYS)
    scope = _scope(workspace_ids or [], allowed_workspace_ids)
    out: Dict[str, Any] = {"window": win.as_dict(), "window_days": REQUEST_TAG_DAYS, "spend_source": get_spend_source(),
                           "tag_key": tag_key or None, "keys": [], "values": [], "truncated": False}
    if scope is not None and not scope:
        return out
    p: Dict[str, Any] = {"lo": win.start, "hi": win.end}
    w = "usage_date BETWEEN %(lo)s AND %(hi)s"
    if scope is not None:
        w += " AND workspace_id = ANY(%(ws)s)"
        p["ws"] = scope
    out["keys"] = [
        {"tag_key": r["tag_key"], "values": _int(r.get("vals")), "requests": _int(r.get("requests")),
         "tokens": _int(r.get("tokens")), "spend_usd": round(_num(r.get("usd")), 2)}
        for r in _q(f"""SELECT tag_key, COUNT(DISTINCT tag_value) AS vals, SUM(requests) AS requests,
                               SUM(tokens) AS tokens, SUM(spend_usd) AS usd
                        FROM uag_request_tag_spend_daily WHERE {w}
                        GROUP BY tag_key ORDER BY usd DESC, requests DESC LIMIT 200""", p, "request tag keys")
        if r.get("tag_key")
    ]
    if tag_key:
        p["tk"] = tag_key
        vals = _q(f"""SELECT tag_value, SUM(requests) AS requests, SUM(tokens) AS tokens, SUM(spend_usd) AS usd
                      FROM uag_request_tag_spend_daily WHERE {w} AND tag_key = %(tk)s
                      GROUP BY tag_value ORDER BY usd DESC, requests DESC LIMIT 101""", p, "request tag values")
        out["truncated"] = len(vals) > 100
        key_total = sum(_num(r.get("usd")) for r in vals)
        out["values"] = [{"tag_value": r.get("tag_value") or "", "requests": _int(r.get("requests")),
                          "tokens": _int(r.get("tokens")), "spend_usd": round(_num(r.get("usd")), 2),
                          "share": _pct(_num(r.get("usd")), key_total)} for r in vals[:100]]
    return out


def get_budget_spend(
    start_date: Optional[str] = None,
    end_date: Optional[str] = None,
    allowed_workspace_ids: Optional[List[str]] = None,
    days: int = 30,
) -> Dict[str, Any]:
    """Actual spend attributed to each Unity Gateway budget over the range (a charge can
    count toward several budgets), with the budget's name and limit where the budget
    inventory has them, and the daily series per budget. Scoped callers see only the
    spend from their workspaces."""
    from backend.utils.time_window import resolve_window
    win = resolve_window(start_date, end_date, days, "day")
    out: Dict[str, Any] = {"window": win.as_dict(), "scoped": allowed_workspace_ids is not None,
                           "budgets": [], "daily": []}
    if allowed_workspace_ids is not None and not allowed_workspace_ids:
        return out
    p: Dict[str, Any] = {"lo": win.start, "hi": win.end}
    w = "s.usage_date BETWEEN %(lo)s AND %(hi)s"
    if allowed_workspace_ids is not None:
        w += " AND s.workspace_id = ANY(%(ws)s)"
        p["ws"] = list(allowed_workspace_ids)
    rows = _q(f"""SELECT s.budget_id, SUM(s.spend_usd) AS usd, SUM(s.requests) AS requests,
                         MIN(s.usage_date) AS first_day, MAX(s.usage_date) AS last_day
                  FROM uag_cost_budget_daily s WHERE {w}
                  GROUP BY s.budget_id ORDER BY usd DESC LIMIT 200""", p, "budget spend")
    if not rows:
        return out
    ids = [r["budget_id"] for r in rows]
    meta = {r["budget_id"]: r for r in _q(
        """SELECT budget_id, display_name, max_threshold_usd, time_period, enforce
           FROM uag_budget_status WHERE budget_id = ANY(%(ids)s)""", {"ids": ids}, "budget names")}
    out["budgets"] = [
        {"budget_id": r["budget_id"], "display_name": (meta.get(r["budget_id"]) or {}).get("display_name"),
         "limit_usd": _num((meta.get(r["budget_id"]) or {}).get("max_threshold_usd")) or None,
         "time_period": (meta.get(r["budget_id"]) or {}).get("time_period"),
         "enforce": bool((meta.get(r["budget_id"]) or {}).get("enforce")),
         "spend_usd": round(_num(r.get("usd")), 2), "requests": _int(r.get("requests")),
         "first_day": str(r["first_day"]) if r.get("first_day") else None,
         "last_day": str(r["last_day"]) if r.get("last_day") else None}
        for r in rows
    ]
    p["ids"] = ids[:20]
    out["daily"] = [{"usage_date": str(r["usage_date"]), "budget_id": r["budget_id"],
                     "spend_usd": round(_num(r.get("usd")), 2)}
                    for r in _q(f"""SELECT s.usage_date, s.budget_id, SUM(s.spend_usd) AS usd
                                    FROM uag_cost_budget_daily s WHERE {w} AND s.budget_id = ANY(%(ids)s)
                                    GROUP BY 1, 2 ORDER BY 1""", p, "budget spend daily")]
    return out


# ── December 2026 usage fields (workflow 11, 30-day daily tables) ──────────────────
USAGE_FIELDS_DAYS = 30  # window workflow 11 keeps for the tables below
_TOP = 25


def _daily_where(start_date: Optional[str], end_date: Optional[str],
                 allowed_workspace_ids: Optional[List[str]], days: int):
    """(window, WHERE clause on usage_date / workspace_id, params) or (window, None, None)
    when a scoped caller has no workspaces."""
    from backend.utils.time_window import resolve_window
    win = resolve_window(start_date, end_date, days, "day", max_days=USAGE_FIELDS_DAYS)
    if allowed_workspace_ids is not None and not allowed_workspace_ids:
        return win, None, None
    p: Dict[str, Any] = {"lo": win.start, "hi": win.end}
    w = "usage_date BETWEEN %(lo)s AND %(hi)s"
    if allowed_workspace_ids is not None:
        w += " AND workspace_id = ANY(%(ws)s)"
        p["ws"] = list(allowed_workspace_ids)
    return win, w, p


def _principal_names(ids) -> Dict[str, str]:
    """Service principal application id → display name (workflow 11 lists the workspace's
    SPs); ids that aren't SPs, or a missing table, map to nothing."""
    ids = sorted({i for i in ids if i and "@" not in i})
    if not ids:
        return {}
    return {r["application_id"]: r["display_name"] for r in _q(
        """SELECT application_id, display_name FROM uag_service_principal_names
           WHERE application_id = ANY(%(ids)s) AND COALESCE(display_name, '') != ''""",
        {"ids": ids}, "service principal names")}


def get_budget_denials(start_date: Optional[str] = None, end_date: Optional[str] = None,
                       allowed_workspace_ids: Optional[List[str]] = None,
                       days: int = USAGE_FIELDS_DAYS) -> Dict[str, Any]:
    """Model calls a budget policy blocked (budget_decision = DENIED, HTTP 403) over the
    range: totals against all calls a budget matched, the daily series, and the top
    requesters, services and sources. The usage row does not name the budget."""
    win, w, p = _daily_where(start_date, end_date, allowed_workspace_ids, days)
    out: Dict[str, Any] = {"window": win.as_dict(), "scoped": allowed_workspace_ids is not None,
                           "retention_days": USAGE_FIELDS_DAYS,
                           "totals": {"denied": 0, "allowed": 0, "no_match": 0, "denied_share_of_matched": None,
                                      "requesters": 0},
                           "daily": [], "by_requester": [], "by_service": [], "by_source": []}
    if w is None:
        return out
    dec = {r["key"]: _int(r.get("n")) for r in _q(
        f"""SELECT key, SUM(request_count) AS n FROM uag_usage_dims_daily
            WHERE {w} AND dimension = 'budget_decision' GROUP BY key""", p, "budget decisions")}
    denied_rows = _q(f"""SELECT SUM(requests) AS n, COUNT(DISTINCT requester) AS u
                         FROM uag_budget_denied_daily WHERE {w}""", p, "budget denials total")
    denied = _int((denied_rows[0] if denied_rows else {}).get("n")) or dec.get("DENIED", 0)
    allowed = dec.get("ALLOWED", 0)
    out["totals"] = {"denied": denied, "allowed": allowed, "no_match": dec.get("NO_MATCH", 0),
                     "denied_share_of_matched": _pct(denied, denied + allowed),
                     "requesters": _int((denied_rows[0] if denied_rows else {}).get("u"))}
    daily: Dict[str, Dict[str, Any]] = {}
    for r in _q(f"""SELECT usage_date, key, SUM(request_count) AS n FROM uag_usage_dims_daily
                    WHERE {w} AND dimension = 'budget_decision' AND key IN ('ALLOWED', 'DENIED')
                    GROUP BY 1, 2 ORDER BY 1""", p, "budget decisions daily"):
        d = daily.setdefault(str(r["usage_date"]), {"usage_date": str(r["usage_date"]), "allowed": 0, "denied": 0})
        d["allowed" if r["key"] == "ALLOWED" else "denied"] = _int(r.get("n"))
    out["daily"] = [daily[k] for k in sorted(daily)]

    def _top(col: str, extra: str = "") -> List[Dict[str, Any]]:
        return [{col: r[col], "requests": _int(r.get("n")), "last_denied": r.get("last_denied"),
                 **({"services": _int(r.get("services"))} if extra else {})}
                for r in _q(f"""SELECT {col}, SUM(requests) AS n, MAX(last_denied) AS last_denied {extra}
                                FROM uag_budget_denied_daily WHERE {w}
                                GROUP BY {col} ORDER BY n DESC LIMIT {_TOP}""", p, f"budget denials by {col}")]
    out["by_requester"] = _top("requester", ", COUNT(DISTINCT service_name) AS services")
    names = _principal_names(r["requester"] for r in out["by_requester"])
    for r in out["by_requester"]:
        r["requester_name"] = names.get(r["requester"])
    out["by_service"] = _top("service_name")
    out["by_source"] = _top("source")
    return out


def get_identity_delegation(start_date: Optional[str] = None, end_date: Optional[str] = None,
                            allowed_workspace_ids: Optional[List[str]] = None,
                            days: int = USAGE_FIELDS_DAYS) -> Dict[str, Any]:
    """Requests where run_by (who started the call — usually an app or job service
    principal) differs from run_as (whose permissions it used): top delegating
    principals and the run_by → run_as pairs."""
    win, w, p = _daily_where(start_date, end_date, allowed_workspace_ids, days)
    out: Dict[str, Any] = {"window": win.as_dict(), "scoped": allowed_workspace_ids is not None,
                           "retention_days": USAGE_FIELDS_DAYS,
                           "totals": {"requests": 0, "run_by": 0, "run_as": 0}, "by_run_by": [], "pairs": []}
    if w is None:
        return out
    t = _q(f"""SELECT SUM(requests) AS n, COUNT(DISTINCT run_by) AS rb, COUNT(DISTINCT run_as) AS ra
               FROM uag_identity_delegation_daily WHERE {w}""", p, "delegation totals")
    t0 = t[0] if t else {}
    out["totals"] = {"requests": _int(t0.get("n")), "run_by": _int(t0.get("rb")), "run_as": _int(t0.get("ra"))}
    out["by_run_by"] = [
        {"run_by": r["run_by"], "run_by_name": r.get("run_by_name") or None, "requests": _int(r.get("n")),
         "users": _int(r.get("users")), "sources": [s for s in (r.get("sources") or []) if s],
         "last_seen": r.get("last_seen")}
        for r in _q(f"""SELECT run_by, MAX(run_by_name) AS run_by_name, SUM(requests) AS n,
                               COUNT(DISTINCT run_as) AS users, ARRAY_AGG(DISTINCT source) AS sources,
                               MAX(last_seen) AS last_seen
                        FROM uag_identity_delegation_daily WHERE {w}
                        GROUP BY run_by ORDER BY n DESC LIMIT {_TOP}""", p, "delegation by run_by")]
    out["pairs"] = [
        {"run_by": r["run_by"], "run_by_name": r.get("run_by_name") or None, "run_as": r["run_as"],
         "source": r.get("source") or None, "service_type": r.get("service_type") or None,
         "requests": _int(r.get("n")), "last_seen": r.get("last_seen")}
        for r in _q(f"""SELECT run_by, MAX(run_by_name) AS run_by_name, run_as, source, service_type,
                               SUM(requests) AS n, MAX(last_seen) AS last_seen
                        FROM uag_identity_delegation_daily WHERE {w}
                        GROUP BY run_by, run_as, source, service_type ORDER BY n DESC LIMIT 100""",
                    p, "delegation pairs")]
    names = _principal_names([r["run_by"] for r in out["by_run_by"]]
                             + [x for r in out["pairs"] for x in (r["run_by"], r["run_as"])])
    for r in out["by_run_by"] + out["pairs"]:
        r["run_by_name"] = r.get("run_by_name") or names.get(r["run_by"])
        if "run_as" in r:
            r["run_as_name"] = names.get(r["run_as"])
    return out


def get_ai_functions(start_date: Optional[str] = None, end_date: Optional[str] = None,
                     allowed_workspace_ids: Optional[List[str]] = None,
                     days: int = USAGE_FIELDS_DAYS) -> Dict[str, Any]:
    """AI Functions (ai_classify, ai_extract, ai_parse_document, ai_query, ...) over the
    range: calls, failures, latency and pages parsed per function and per calling
    context, billed spend (system.billing.usage, AI_FUNCTIONS), the daily series and
    the top callers. Latency p95 per function is the median of its daily p95s (per
    calling context), so one slow backlog day doesn't dominate it."""
    win, w, p = _daily_where(start_date, end_date, allowed_workspace_ids, days)
    out: Dict[str, Any] = {"window": win.as_dict(), "scoped": allowed_workspace_ids is not None,
                           "retention_days": USAGE_FIELDS_DAYS,
                           "totals": {"requests": 0, "errors": 0, "error_rate_pct": None, "pages_ok": 0,
                                      "pages_failed": 0, "billed_usd": 0.0, "users": 0, "functions": 0},
                           "by_function": [], "by_context": [], "daily": [], "callers": []}
    if w is None:
        return out
    fn = _q(f"""SELECT function_name, SUM(requests) AS n, SUM(errors) AS e, SUM(latency_ms_sum) AS lat,
                       SUM(latency_count) AS lc,
                       PERCENTILE_CONT(0.5) WITHIN GROUP (ORDER BY p95_latency_ms) AS p95, SUM(pages_ok) AS pok,
                       SUM(pages_failed) AS pf, SUM(input_tokens) + SUM(output_tokens) AS tokens
                FROM uag_ai_function_daily WHERE {w} GROUP BY function_name ORDER BY n DESC""", p,
            "ai functions")
    billed = {r["function_name"]: _num(r.get("usd")) for r in _q(
        f"""SELECT function_name, SUM(list_usd) AS usd FROM uag_ai_function_billing_daily WHERE {w}
            GROUP BY function_name""", p, "ai functions billing")}
    users = {r["function_name"]: _int(r.get("u")) for r in _q(
        f"""SELECT function_name, COUNT(DISTINCT requester) AS u FROM uag_ai_function_callers_daily
            WHERE {w} GROUP BY function_name""", p, "ai function users")}
    ut = _q(f"SELECT COUNT(DISTINCT requester) AS u FROM uag_ai_function_callers_daily WHERE {w}", p,
            "ai function users total")
    rows = []
    for r in fn:
        n, e, lc = _int(r.get("n")), _int(r.get("e")), _int(r.get("lc"))
        rows.append({"function_name": r["function_name"], "requests": n, "errors": e,
                     "error_rate_pct": _pct(e, n, 2), "users": users.get(r["function_name"], 0),
                     "avg_latency_ms": round(_num(r.get("lat")) / lc) if lc else None,
                     "p95_latency_ms": _int(r.get("p95")) if r.get("p95") is not None else None,
                     "pages_ok": _int(r.get("pok")), "pages_failed": _int(r.get("pf")),
                     "tokens": _int(r.get("tokens")),
                     "billed_usd": round(billed.get(r["function_name"], 0.0), 2)})
    # Billed functions with no usage rows (e.g. ai_search) still show their spend.
    seen = {r["function_name"] for r in rows}
    rows += [{"function_name": k, "requests": 0, "errors": 0, "error_rate_pct": None, "users": 0,
              "avg_latency_ms": None, "p95_latency_ms": None, "pages_ok": 0, "pages_failed": 0, "tokens": 0,
              "billed_usd": round(v, 2)} for k, v in sorted(billed.items(), key=lambda kv: -kv[1])
             if k and k not in seen and v > 0]
    out["by_function"] = rows
    n_all, e_all = sum(r["requests"] for r in rows), sum(r["errors"] for r in rows)
    out["totals"] = {"requests": n_all, "errors": e_all, "error_rate_pct": _pct(e_all, n_all, 2),
                     "pages_ok": sum(r["pages_ok"] for r in rows),
                     "pages_failed": sum(r["pages_failed"] for r in rows),
                     "billed_usd": round(sum(billed.values()), 2),
                     "users": _int((ut[0] if ut else {}).get("u")),
                     "functions": sum(1 for r in rows if r["requests"])}
    out["by_context"] = [{"context_type": r["context_type"], "requests": _int(r.get("n")),
                          "errors": _int(r.get("e"))}
                         for r in _q(f"""SELECT context_type, SUM(requests) AS n, SUM(errors) AS e
                                         FROM uag_ai_function_daily WHERE {w}
                                         GROUP BY context_type ORDER BY n DESC""", p, "ai functions by context")]
    top = [r["function_name"] for r in rows if r["requests"]][:8]
    if top:
        p2 = {**p, "fns": top}
        out["daily"] = [{"usage_date": str(r["usage_date"]), "function_name": r["function_name"],
                         "requests": _int(r.get("n")), "errors": _int(r.get("e"))}
                        for r in _q(f"""SELECT usage_date, function_name, SUM(requests) AS n, SUM(errors) AS e
                                        FROM uag_ai_function_daily WHERE {w} AND function_name = ANY(%(fns)s)
                                        GROUP BY 1, 2 ORDER BY 1""", p2, "ai functions daily")]
    out["callers"] = [
        {"requester": r["requester"], "function_name": r["function_name"], "context_type": r["context_type"],
         "context_id": r.get("context_id") or None, "requests": _int(r.get("n")), "errors": _int(r.get("e")),
         "pages_ok": _int(r.get("pok")), "last_seen": r.get("last_seen")}
        for r in _q(f"""SELECT requester, function_name, context_type, context_id, SUM(requests) AS n,
                               SUM(errors) AS e, SUM(pages_ok) AS pok, MAX(last_seen) AS last_seen
                        FROM uag_ai_function_callers_daily WHERE {w}
                        GROUP BY 1, 2, 3, 4 ORDER BY n DESC LIMIT 100""", p, "ai function callers")]
    names = _principal_names(c["requester"] for c in out["callers"])
    for c in out["callers"]:
        c["requester_name"] = names.get(c["requester"])
    return out


def get_users_by_source(start_date: Optional[str] = None, end_date: Optional[str] = None,
                        allowed_workspace_ids: Optional[List[str]] = None,
                        days: int = USAGE_FIELDS_DAYS) -> Dict[str, Any]:
    """Distinct active requesters and requests per calling source (EXTERNAL_CLIENT,
    DATABRICKS_APPS, GENIE_CODE, AI_CLASSIFY, ...) over the range, plus daily active
    requesters for the top sources."""
    win, w, p = _daily_where(start_date, end_date, allowed_workspace_ids, days)
    out: Dict[str, Any] = {"window": win.as_dict(), "scoped": allowed_workspace_ids is not None,
                           "retention_days": USAGE_FIELDS_DAYS, "total_users": 0, "sources": [], "daily": []}
    if w is None:
        return out
    t = _q(f"SELECT COUNT(DISTINCT requester) AS u FROM uag_requester_source_daily WHERE {w}", p,
           "users total")
    out["total_users"] = _int((t[0] if t else {}).get("u"))
    out["sources"] = [{"source": r["source"], "users": _int(r.get("u")), "requests": _int(r.get("n"))}
                      for r in _q(f"""SELECT source, COUNT(DISTINCT requester) AS u, SUM(requests) AS n
                                      FROM uag_requester_source_daily WHERE {w}
                                      GROUP BY source ORDER BY u DESC, n DESC""", p, "users by source")]
    top = [s["source"] for s in out["sources"][:8]]
    if top:
        out["daily"] = [{"usage_date": str(r["usage_date"]), "source": r["source"], "users": _int(r.get("u"))}
                        for r in _q(f"""SELECT usage_date, source, COUNT(DISTINCT requester) AS u
                                        FROM uag_requester_source_daily WHERE {w} AND source = ANY(%(src)s)
                                        GROUP BY 1, 2 ORDER BY 1""", {**p, "src": top}, "users by source daily")]
    return out

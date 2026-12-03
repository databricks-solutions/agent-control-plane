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
    return out


def get_daily_activity(allowed_workspace_ids: Optional[List[str]] = None) -> Dict[str, Any]:
    """Daily active / MCP / coding-agent users (distinct counts; account-wide)."""
    if allowed_workspace_ids is not None:
        return {"restricted": True, "days": []}
    rows = _q("""SELECT usage_date, active_users, mcp_requests, mcp_users, coding_sessions, coding_users
                 FROM uag_daily_activity ORDER BY usage_date""", {}, "daily activity")
    return {"restricted": False, "days": [{**r, "usage_date": str(r["usage_date"])} for r in rows]}


# ── Coding agents ────────────────────────────────────────────────────────────

def get_coding_sessions(allowed_workspace_ids: Optional[List[str]] = None) -> Dict[str, Any]:
    """Coding-agent sessions (session_metadata): daily trend, harness × surface mix,
    and the top sessions by estimated spend."""
    if allowed_workspace_ids is not None:
        return {"restricted": True, "totals": {}, "trend": [], "by_harness": [], "top_sessions": []}
    daily = _q("""SELECT usage_date, coding_agent, surface, sessions, users, subagents, requests,
                         input_tokens, output_tokens, reasoning_tokens, est_cost_usd
                  FROM uag_coding_sessions_daily""", {}, "coding sessions daily")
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
                FROM uag_coding_sessions_top ORDER BY est_cost_usd DESC, requests DESC LIMIT 200""",
             {}, "top coding sessions")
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
        "by_harness": by_harness,
        "top_sessions": [{**r, "est_cost_usd": round(_num(r.get("est_cost_usd")), 4)} for r in top],
    }


# ── Spend: unit economics + service-tag attribution ──────────────────────────

def get_unit_economics(allowed_workspace_ids: Optional[List[str]] = None) -> Dict[str, Any]:
    """$ per 1M tokens and per 1k requests per service (30d, attributed billing)."""
    if allowed_workspace_ids is not None:
        return {"restricted": True, "services": []}
    rows = _q("""SELECT service_name, service_type, cost_usd, requests, input_tokens, output_tokens,
                        usd_per_1m_tokens, usd_per_1k_requests
                 FROM uag_service_unit_cost ORDER BY cost_usd DESC LIMIT 200""", {}, "unit economics")
    return {"restricted": False, "services": rows}


def get_cost_by_service_tag(allowed_workspace_ids: Optional[List[str]] = None) -> Dict[str, Any]:
    """Attributed spend rolled up by service tag key/value (30d)."""
    if allowed_workspace_ids is not None:
        return {"restricted": True, "tags": []}
    rows = _q("""SELECT tag_key, tag_value, cost_usd, services, requests
                 FROM uag_cost_by_service_tag ORDER BY cost_usd DESC LIMIT 500""", {}, "tag spend")
    return {"restricted": False, "tags": rows}


# ── Performance per model ────────────────────────────────────────────────────

def get_model_performance(allowed_workspace_ids: Optional[List[str]] = None) -> Dict[str, Any]:
    """Per destination model (7d): latency, streaming TTFB, output tokens/sec,
    cache-read share, error / 429 rates."""
    if allowed_workspace_ids is not None:
        return {"restricted": True, "models": []}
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
        })
    return {"restricted": False, "models": models}


# ── Skills ───────────────────────────────────────────────────────────────────

def get_skills(allowed_workspace_ids: Optional[List[str]] = None) -> Dict[str, Any]:
    """Skill loads / bundle fetches / adopting users (30d, audit aiGatewaySkills)."""
    if allowed_workspace_ids is not None:
        return {"restricted": True, "skills": [], "users": []}
    skills = _q("""SELECT skill_name, loads, bundle_fetches, users, last_used
                   FROM uag_skill_usage ORDER BY loads DESC, users DESC LIMIT 500""", {}, "skills")
    users = _q("""SELECT user_name, COUNT(DISTINCT skill_name) AS skills, SUM(loads) AS loads, MAX(last_used) AS last_used
                  FROM uag_skill_users GROUP BY user_name ORDER BY loads DESC LIMIT 200""", {}, "skill users")
    return {"restricted": False, "skills": skills, "users": users}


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


def get_legacy_traffic(allowed_workspace_ids: Optional[List[str]] = None) -> Dict[str, Any]:
    """Serving endpoints still receiving traffic that bypasses Unity Gateway (30d).

    Feeds the migration-readiness panel: "Enforce Unity Gateway" disables legacy
    pay-per-token endpoints, so the callers listed here need to move first.
    Workspace-scoped like the usage fact: a scoped caller sees only their workspaces'
    endpoints, and an empty scope issues no query.
    """
    scoped = allowed_workspace_ids is not None
    empty: Dict[str, Any] = {
        "available": False, "scoped": scoped, "window_days": LEGACY_TRAFFIC_DAYS,
        "totals": {"endpoints": 0, "requesters": 0, "requests": 0, "input_tokens": 0,
                   "output_tokens": 0, "pay_per_token_endpoints": 0, "custom_endpoints": 0},
        "endpoints": [], "note": None, "docs_url": LEGACY_DOCS_URL,
    }
    if scoped and not allowed_workspace_ids:
        return {**empty, "available": True, "note": "No workspaces are in your access scope."}

    where, params = "", {}
    if scoped:
        where = "WHERE workspace_id = ANY(%(ws)s)"
        params["ws"] = list(allowed_workspace_ids)

    per_endpoint = _try(f"""SELECT workspace_id, endpoint_name,
                                   COUNT(DISTINCT requester) AS requesters,
                                   SUM(request_count) AS request_count,
                                   SUM(input_tokens) AS input_tokens,
                                   SUM(output_tokens) AS output_tokens,
                                   MAX(last_seen) AS last_seen,
                                   BOOL_OR(is_pay_per_token) AS is_pay_per_token
                            FROM legacy_endpoint_traffic {where}
                            GROUP BY workspace_id, endpoint_name
                            ORDER BY request_count DESC""", params, "legacy traffic endpoints")
    if per_endpoint is None:
        return {**empty, "note": "Legacy traffic table isn't synced yet. It fills in after the next "
                                 "discovery run, and then this panel shows which callers still bypass Unity Gateway."}

    requester_rows = _try(f"SELECT COUNT(DISTINCT requester) AS requesters FROM legacy_endpoint_traffic {where}",
                          params, "legacy traffic requesters") or []
    top_rows = _try(f"""SELECT workspace_id, endpoint_name, requester, request_count, last_seen FROM (
                            SELECT workspace_id, endpoint_name, requester, request_count, last_seen,
                                   ROW_NUMBER() OVER (PARTITION BY workspace_id, endpoint_name
                                                      ORDER BY request_count DESC) AS rn
                            FROM legacy_endpoint_traffic {where}) t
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
    # The per-caller table is a capped ranking, so its sums undercount; prefer the exact
    # totals workflow 06 writes (account row '*', or the caller's workspaces summed —
    # requesters is then a per-workspace sum and can count one caller more than once).
    exact = _try(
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
        "window_days": LEGACY_TRAFFIC_DAYS,
        "totals": totals,
        "endpoints": endpoints[:_LEGACY_ENDPOINT_ROWS],
        "note": None,
        "docs_url": LEGACY_DOCS_URL,
    }


# ── Token efficiency (Performance tab) ───────────────────────────────────────

def get_token_efficiency(coding_agent: Optional[str] = None,
                         allowed_workspace_ids: Optional[List[str]] = None) -> Dict[str, Any]:
    """Per-model token mix over 30 days from ``uag_token_efficiency`` (non-MCP traffic):
    reasoning share of output, cache-read share of input, cache-write tokens and tokens
    per request. ``coding_agent`` narrows to one harness. Account-wide (no workspace
    column), so suppressed for scoped callers."""
    if allowed_workspace_ids is not None:
        return {"restricted": True, "available": False, "coding_agent": coding_agent or None,
                "coding_agents": [], "totals": {}, "models": []}

    where, params = "", {}
    if coding_agent:
        where = "WHERE coding_agent = %(ca)s"
        params["ca"] = coding_agent
    # Workflow 11 names the column `model` (its destination_model, '' when unknown).
    rows = _try(f"""SELECT model AS destination_model, SUM(requests) AS requests,
                           SUM(input_tokens) AS input_tokens, SUM(output_tokens) AS output_tokens,
                           SUM(reasoning_tokens) AS reasoning_tokens,
                           SUM(cache_read_tokens) AS cache_read_tokens,
                           SUM(cache_creation_tokens) AS cache_creation_tokens
                    FROM uag_token_efficiency {where}
                    GROUP BY model ORDER BY requests DESC LIMIT 200""",
                params, "token efficiency")
    agents = _try("""SELECT DISTINCT coding_agent FROM uag_token_efficiency
                     WHERE coding_agent IS NOT NULL AND coding_agent <> '' ORDER BY coding_agent""",
                  {}, "token efficiency agents") or []
    if rows is None:
        return {"restricted": False, "available": False, "coding_agent": coding_agent or None,
                "coding_agents": [], "totals": {}, "models": []}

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
    }


# ── Request-tag coverage (Usage tab) ─────────────────────────────────────────

def get_request_tag_coverage(allowed_workspace_ids: Optional[List[str]] = None) -> Dict[str, Any]:
    """Share of 30-day requests that carry request tags, per service (lowest first), and
    the most common tag keys. Service policies can require request tags (Beta), so low
    coverage flags services that would reject untagged calls. Account-wide: suppressed
    for scoped callers."""
    if allowed_workspace_ids is not None:
        return {"restricted": True, "available": False,
                "totals": {}, "services": [], "tag_keys": []}

    cov = _try("""SELECT service_name, service_type, requests, tagged_requests
                  FROM uag_request_tag_coverage""", {}, "request tag coverage")
    keys = _try("""SELECT tag_key, requests, services FROM uag_request_tag_keys
                   ORDER BY requests DESC LIMIT 50""", {}, "request tag keys") or []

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
    }

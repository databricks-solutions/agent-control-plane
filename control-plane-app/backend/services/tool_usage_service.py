"""Tool & asset usage across the account (Observability › Tool & Asset Usage).

Three sources that are populated today, all daily and workspace-keyed:
  - MCP tool calls through Unity Gateway   — uag_mcp_tool_usage_daily (workflow 11)
  - Vector Search index queries            — vs_index_usage_daily (workflow 03, audit)
  - Genie space conversations              — genie_usage_daily (workflow 07, audit)
plus span-level TOOL / RETRIEVER calls from traces (agent_tool_usage) when present.

Each section is its own query, so a table that isn't synced yet only empties its own
part. Workspace scoping: selection ∩ the caller's workspaces.
"""
from __future__ import annotations

import logging
from typing import Any, Dict, List, Optional

from backend.database import execute_query
from backend.utils.time_window import bucket_sql, resolve_window

logger = logging.getLogger(__name__)

TOOL_USAGE_DAYS = 30  # what the three daily tables keep
_TOP = 200


def _q(sql: str, params: Dict[str, Any], label: str) -> List[Dict[str, Any]]:
    try:
        return execute_query(sql, params)
    except Exception as exc:
        logger.warning("%s unavailable: %s", label, exc)
        return []


def _n(v) -> float:
    try:
        return float(v or 0)
    except (TypeError, ValueError):
        return 0.0


def _i(v) -> int:
    return int(_n(v))


def get_tool_usage_overview(
    start_date: Optional[str] = None,
    end_date: Optional[str] = None,
    grain: str = "day",
    workspace_ids: Optional[List[str]] = None,
    allowed_workspace_ids: Optional[List[str]] = None,
) -> Dict[str, Any]:
    win = resolve_window(start_date, end_date, TOOL_USAGE_DAYS, grain, max_days=TOOL_USAGE_DAYS)
    selected = [w for w in (workspace_ids or []) if w and w != "all"]  # 'all' = no filter
    if allowed_workspace_ids is not None:
        allowed = set(allowed_workspace_ids)
        scope: Optional[List[str]] = [w for w in selected if w in allowed] if selected else list(allowed_workspace_ids)
    else:
        scope = selected or None
    out: Dict[str, Any] = {"window": win.as_dict(), "kpis": {}, "trend": [], "mcp_tools": [], "indexes": [],
                           "genie_spaces": [], "traced_tools": [], "scoped": allowed_workspace_ids is not None}
    if scope is not None and not scope:
        return out
    p: Dict[str, Any] = {"lo": win.start, "hi": win.end}
    w = "usage_date BETWEEN %(lo)s AND %(hi)s"
    if scope is not None:
        p["ws"] = scope
        w += " AND workspace_id = ANY(%(ws)s)"
    b = bucket_sql("usage_date", win.grain)

    # ── MCP tools ──
    mcp = [
        {"service_name": r.get("service_name"), "tool_name": r.get("tool_name") or None,
         "server_type": r.get("server_type") or None, "calls": _i(r.get("calls")), "errors": _i(r.get("errors")),
         "avg_latency_ms": round(_n(r.get("lat")) / _i(r.get("calls"))) if _i(r.get("calls")) else None,
         "peak_daily_users": _i(r.get("users")), "workspaces": _i(r.get("ws"))}
        for r in _q(f"""SELECT service_name, tool_name, MAX(server_type) AS server_type,
                               SUM(request_count) AS calls, SUM(error_count) AS errors,
                               SUM(latency_ms_sum) AS lat, MAX(users) AS users, COUNT(DISTINCT workspace_id) AS ws
                        FROM uag_mcp_tool_usage_daily WHERE {w} AND tool_name <> ''
                        GROUP BY service_name, tool_name ORDER BY calls DESC LIMIT {_TOP}""", p, "mcp tool usage")
    ]
    mcp_tot = _q(f"""SELECT SUM(request_count) AS calls, SUM(error_count) AS errors,
                            COUNT(DISTINCT service_name || '|' || tool_name) AS tools,
                            COUNT(DISTINCT service_name) AS services
                     FROM uag_mcp_tool_usage_daily WHERE {w} AND tool_name <> ''""", p, "mcp totals")
    mt = mcp_tot[0] if mcp_tot else {}

    # ── Vector Search indexes (query actions) ──
    q_actions = "action ILIKE 'query%%' OR action ILIKE 'scan%%'"
    idx = [
        {"index_name": r.get("index_name"), "queries": _i(r.get("q")), "errors": _i(r.get("e")),
         "peak_daily_callers": _i(r.get("c")), "workspaces": _i(r.get("ws"))}
        for r in _q(f"""SELECT index_name, SUM(request_count) AS q, SUM(error_count) AS e,
                               MAX(distinct_callers) AS c, COUNT(DISTINCT workspace_id) AS ws
                        FROM vs_index_usage_daily WHERE {w} AND ({q_actions})
                        GROUP BY index_name ORDER BY q DESC LIMIT {_TOP}""", p, "index usage")
    ]
    idx_tot = _q(f"""SELECT SUM(request_count) AS q, SUM(error_count) AS e, COUNT(DISTINCT index_name) AS n
                     FROM vs_index_usage_daily WHERE {w} AND ({q_actions})""", p, "index totals")
    it = idx_tot[0] if idx_tot else {}

    # ── Genie spaces (names from the agent inventory) ──
    names = {r["endpoint_name"]: r.get("name") for r in _q(
        "SELECT endpoint_name, MAX(name) AS name FROM discovered_agents WHERE type = 'genie_space' GROUP BY endpoint_name",
        {}, "genie names") if r.get("endpoint_name")}
    genie = [
        {"space_id": r.get("space_id"), "name": names.get(r.get("space_id")), "messages": _i(r.get("m")),
         "new_conversations": _i(r.get("nc")), "errors": _i(r.get("e")), "peak_daily_users": _i(r.get("u")),
         "workspace_id": r.get("ws")}
        for r in _q(f"""SELECT space_id, SUM(messages) AS m, SUM(new_conversations) AS nc, SUM(errors) AS e,
                               MAX(users) AS u, MAX(workspace_id) AS ws
                        FROM genie_usage_daily WHERE {w}
                        GROUP BY space_id ORDER BY m DESC LIMIT {_TOP}""", p, "genie usage")
    ]
    g_tot = _q(f"""SELECT SUM(messages) AS m, SUM(errors) AS e, COUNT(DISTINCT space_id) AS n
                   FROM genie_usage_daily WHERE {w}""", p, "genie totals")
    gt = g_tot[0] if g_tot else {}

    # ── Trend per period (by grain) ──
    trend: Dict[str, Dict[str, Any]] = {}

    def _add(rows, key):
        for r in rows:
            if not r.get("k"):
                continue
            t = trend.setdefault(str(r["k"]), {"period": str(r["k"]), "mcp_calls": 0, "index_queries": 0,
                                                "genie_messages": 0})
            t[key] += _i(r.get("v"))
    _add(_q(f"SELECT ({b})::TEXT AS k, SUM(request_count) AS v FROM uag_mcp_tool_usage_daily WHERE {w} "
            "AND tool_name <> '' GROUP BY 1", p, "mcp trend"), "mcp_calls")
    _add(_q(f"SELECT ({b})::TEXT AS k, SUM(request_count) AS v FROM vs_index_usage_daily WHERE {w} "
            f"AND ({q_actions}) GROUP BY 1", p, "index trend"), "index_queries")
    _add(_q(f"SELECT ({b})::TEXT AS k, SUM(messages) AS v FROM genie_usage_daily WHERE {w} GROUP BY 1",
            p, "genie trend"), "genie_messages")

    # ── Span-level tool calls from traces (when the rollup has any) ──
    traced = _q("SELECT * FROM agent_tool_usage ORDER BY call_count DESC LIMIT 200", {}, "traced tools") \
        if allowed_workspace_ids is None else []

    out.update({
        "kpis": {
            "mcp_calls": _i(mt.get("calls")), "mcp_errors": _i(mt.get("errors")),
            "mcp_tools": _i(mt.get("tools")), "mcp_services": _i(mt.get("services")),
            "index_queries": _i(it.get("q")), "index_errors": _i(it.get("e")), "indexes": _i(it.get("n")),
            "genie_messages": _i(gt.get("m")), "genie_errors": _i(gt.get("e")), "genie_spaces": _i(gt.get("n")),
        },
        "trend": [trend[k] for k in sorted(trend)],
        "mcp_tools": mcp, "indexes": idx, "genie_spaces": genie, "traced_tools": traced,
    })
    return out

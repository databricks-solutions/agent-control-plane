"""Multi-Workspace Federation — aggregate model spend via Unity Gateway, usage and agent data
per workspace from the Lakebase cache.

Cost is gateway-attributed only (``billing_gateway_cost_daily``). Requests and
tokens come from ``uag_usage_daily_fact`` (carries workspace_id). Service
breakdown joins ``uag_endpoint_service_map``. Non-gateway serving spend is not
shown here (it lives on the Unity Gateway › Legacy tab).

All reads hit Lakebase (fast) rather than system tables.
"""
from __future__ import annotations

import logging
from typing import Any, Dict, List, Optional

from backend.database import DatabasePool
from backend.services.billing_service import (
    get_current_workspace_id,
    maybe_refresh_async,
    savepoint_query,
)

logger = logging.getLogger(__name__)


# =====================================================================
# Composite: all workspace data in one round-trip
# =====================================================================

def _empty_workspaces_page_data(current_ws: Optional[str]) -> Dict[str, Any]:
    """Shape-compatible empty response for a caller with no workspace access."""
    return {
        "current_workspace_id": current_ws,
        "kpis": {
            "total_workspaces": 0,
            "total_gateway_cost": 0.0,
            "total_all_product_cost": 0.0,
            "total_agents": 0,
            "total_requests": 0,
            "total_gateway_endpoints": 0,
            "cost_change_pct": 0.0,
        },
        "workspace_summaries": [],
        "cost_trend": [],
        "top_services": [],
        "product_totals": [],
    }


def _f(v) -> float:
    try:
        return float(v or 0)
    except (TypeError, ValueError):
        return 0.0


def get_workspaces_page_data(
    days: int = 30,
    allowed_workspace_ids: Optional[List[str]] = None,
    start_date: Optional[str] = None,
    end_date: Optional[str] = None,
    grain: str = "day",
) -> Dict[str, Any]:
    """Return all data the Workspaces page needs in a single DB round-trip.

    Includes:
      • workspace_summaries — one row per workspace: model spend via Unity Gateway (+ prior
        window for the trend), gateway endpoints, requests/tokens, agents, products
      • cost_trend — daily model spend via Unity Gateway per workspace (top 5 workspaces)
      • agent_type_breakdown — agent counts by type per workspace
      • top_services — Unity Gateway services per workspace (cost + requests)

    ``allowed_workspace_ids``: None = no restriction (account admin);
    [] = no access at all → short-circuit to an empty page; [ids...] =
    restrict every query below to those workspaces (see
    ``backend.utils.access_scope``).
    """
    from psycopg2.extras import RealDictCursor

    maybe_refresh_async()

    current_ws = get_current_workspace_id()

    if allowed_workspace_ids is not None and not allowed_workspace_ids:
        return _empty_workspaces_page_data(current_ws)

    from datetime import timedelta
    from backend.utils.time_window import bucket_sql, resolve_window
    win = resolve_window(start_date, end_date, days, grain)
    lo, hi = win.start, win.end
    prev_lo, prev_hi = lo - timedelta(days=win.days), lo - timedelta(days=1)
    bucket = bucket_sql("usage_date", win.grain)

    restricted = allowed_workspace_ids is not None
    ws = "AND workspace_id = ANY(%s)" if restricted else ""
    ws_u = "AND u.workspace_id = ANY(%s)" if restricted else ""
    ws_only = "WHERE workspace_id = ANY(%s)" if restricted else ""
    base: tuple = (lo, hi, allowed_workspace_ids) if restricted else (lo, hi)
    aid: tuple = (allowed_workspace_ids,) if restricted else ()

    with DatabasePool.get_connection() as conn:
        cur = conn.cursor(cursor_factory=RealDictCursor)

        # 1. model spend via Unity Gateway per workspace (current window)
        cost_rows = savepoint_query(cur, "sp_ws_cost", f"""
            SELECT workspace_id,
                   SUM(total_cost_usd)::NUMERIC(18,2)     AS gateway_cost,
                   SUM(total_dbus)::NUMERIC(18,2)         AS gateway_dbus,
                   COUNT(DISTINCT endpoint_id)::INT       AS gateway_endpoint_count
            FROM billing_gateway_cost_daily
            WHERE usage_date BETWEEN %s AND %s {ws}
            GROUP BY workspace_id""", base, "workspace gateway cost")

        # 2. model spend via Unity Gateway per workspace (prior window, for the trend arrow)
        prev_base: tuple = (prev_lo, prev_hi, allowed_workspace_ids) if restricted else (prev_lo, prev_hi)
        prev_rows = savepoint_query(cur, "sp_ws_prev", f"""
            SELECT workspace_id,
                   SUM(total_cost_usd)::NUMERIC(18,2)     AS prev_gateway_cost
            FROM billing_gateway_cost_daily
            WHERE usage_date BETWEEN %s AND %s {ws}
            GROUP BY workspace_id""", prev_base, "workspace gateway cost (prior window)")

        # 3. Gateway requests + tokens per workspace (uag_usage_daily_fact)
        token_rows = savepoint_query(cur, "sp_ws_tok", f"""
            SELECT workspace_id,
                   SUM(request_count)::BIGINT             AS total_requests,
                   SUM(input_tokens)::BIGINT              AS total_input_tokens,
                   SUM(output_tokens)::BIGINT             AS total_output_tokens
            FROM uag_usage_daily_fact
            WHERE usage_date BETWEEN %s AND %s {ws}
            GROUP BY workspace_id""", base, "workspace gateway tokens")

        # 4. Agents per workspace (endpoint-backed agents — not a serving-endpoint count)
        cur.execute(
            f"""SELECT workspace_id,
                       COUNT(*)::INT                  AS agent_count,
                       COUNT(DISTINCT type)::INT      AS agent_type_count
                FROM discovered_agents
                {ws_only}
                GROUP BY workspace_id""",
            aid,
        )
        agent_rows = [dict(r) for r in cur.fetchall()]

        # 5. All-product cost per workspace, and per product across workspaces, in one
        #    scan of billing_product_daily (~330k rows for 28 days on a large account).
        #    Per-workspace product splits are fetched on drill-down (get_workspace_detail);
        #    shipping all of them here was ~48k rows / 4 MB per page load.
        cur.execute(
            f"""SELECT CASE WHEN GROUPING(workspace_id) = 0 THEN workspace_id END AS workspace_id,
                       CASE WHEN GROUPING(billing_origin_product) = 0 THEN billing_origin_product END
                                                            AS billing_origin_product,
                       SUM(total_cost_usd)::NUMERIC(18,2)  AS total_cost
                FROM billing_product_daily
                WHERE usage_date BETWEEN %s AND %s {ws}
                GROUP BY GROUPING SETS ((workspace_id), (billing_origin_product))""",
            base,
        )
        product_rows, product_totals = [], []
        for r in cur.fetchall():
            if r["workspace_id"] is not None:
                product_rows.append({"workspace_id": r["workspace_id"], "total_all_product_cost": r["total_cost"]})
            else:
                product_totals.append({"billing_origin_product": r["billing_origin_product"],
                                       "total_cost": r["total_cost"]})
        product_totals.sort(key=lambda r: _f(r["total_cost"]), reverse=True)

        # Merge the per-workspace aggregates (full-outer semantics: a workspace
        # appears if any source has data for it).
        by_ws: Dict[str, Dict[str, Any]] = {}

        def _row(wid: str) -> Dict[str, Any]:
            return by_ws.setdefault(wid, {"workspace_id": wid})

        for r in cost_rows:
            _row(r["workspace_id"]).update(
                gateway_cost=r["gateway_cost"], gateway_dbus=r["gateway_dbus"],
                gateway_endpoint_count=r["gateway_endpoint_count"],
            )
        for r in prev_rows:
            _row(r["workspace_id"]).update(prev_gateway_cost=r["prev_gateway_cost"])
        for r in token_rows:
            _row(r["workspace_id"]).update(
                total_requests=r["total_requests"], total_input_tokens=r["total_input_tokens"],
                total_output_tokens=r["total_output_tokens"],
            )
        for r in agent_rows:
            _row(r["workspace_id"]).update(agent_count=r["agent_count"], agent_type_count=r["agent_type_count"])
        for r in product_rows:
            _row(r["workspace_id"]).update(total_all_product_cost=r["total_all_product_cost"])

        summaries = sorted(
            (
                {
                    "workspace_id": wid,
                    "gateway_cost": row.get("gateway_cost", 0),
                    "gateway_dbus": row.get("gateway_dbus", 0),
                    "gateway_endpoint_count": row.get("gateway_endpoint_count", 0),
                    "total_requests": row.get("total_requests", 0),
                    "total_input_tokens": row.get("total_input_tokens", 0),
                    "total_output_tokens": row.get("total_output_tokens", 0),
                    "agent_count": row.get("agent_count", 0),
                    "agent_type_count": row.get("agent_type_count", 0),
                    "total_all_product_cost": row.get("total_all_product_cost", 0),
                    "prev_gateway_cost": row.get("prev_gateway_cost", 0),
                }
                for wid, row in by_ws.items()
            ),
            key=lambda s: _f(s["gateway_cost"]),
            reverse=True,
        )

        # 6. Model spend via Unity Gateway per period (by grain) for the top 5 workspaces,
        #    plus every workspace's total per period, so the chart can stack "all other
        #    workspaces" and each bar adds up to the full spend.
        top_ws_ids = [s["workspace_id"] for s in summaries[:5] if s.get("workspace_id")]
        trend: List[Dict[str, Any]] = []
        if top_ws_ids:
            trend = savepoint_query(cur, "sp_ws_trend", f"""
                SELECT ({bucket})::TEXT                  AS day,
                       workspace_id,
                       SUM(total_cost_usd)::NUMERIC(18,2) AS cost
                FROM billing_gateway_cost_daily
                WHERE usage_date BETWEEN %s AND %s
                  AND workspace_id = ANY(%s)
                GROUP BY 1, workspace_id
                ORDER BY 1""", (lo, hi, top_ws_ids), "workspace cost trend")
        trend_totals = savepoint_query(cur, "sp_ws_trend_tot", f"""
            SELECT ({bucket})::TEXT AS day, SUM(total_cost_usd)::NUMERIC(18,2) AS cost
            FROM billing_gateway_cost_daily
            WHERE usage_date BETWEEN %s AND %s {ws}
            GROUP BY 1 ORDER BY 1""", base, "workspace cost trend totals")

        # 8. Unity Gateway services per workspace: $ via endpoint_id → service map,
        # requests via the gateway fact. Each optional read has its own SAVEPOINT.
        svc_cost = savepoint_query(cur, "sp_ws_svc", f"""
            SELECT u.workspace_id, m.service_name,
                   MAX(m.service_type)                    AS service_type,
                   SUM(u.total_cost_usd)::NUMERIC(18,2)   AS total_cost,
                   SUM(u.total_dbus)::NUMERIC(18,2)       AS total_dbus
            FROM billing_gateway_cost_daily u
            JOIN uag_endpoint_service_map m ON m.endpoint_id = u.endpoint_id
            WHERE u.usage_date BETWEEN %s AND %s {ws_u}
            GROUP BY u.workspace_id, m.service_name
            ORDER BY total_cost DESC
            LIMIT 200""", base, "workspace services cost")
        svc_reqs = savepoint_query(cur, "sp_ws_svc_req", f"""
            SELECT workspace_id, service_name, SUM(request_count)::BIGINT AS requests
            FROM uag_usage_daily_fact
            WHERE usage_date BETWEEN %s AND %s {ws} AND service_name <> ''
            GROUP BY workspace_id, service_name""", base, "workspace services requests")

        svc_map: Dict[tuple, Dict[str, Any]] = {}
        for r in svc_cost:
            svc_map[(r["workspace_id"], r["service_name"])] = {
                "workspace_id": r["workspace_id"],
                "service_name": r["service_name"],
                "service_type": r.get("service_type"),
                "total_cost": r["total_cost"],
                "total_dbus": r["total_dbus"],
                "requests": 0,
            }
        for r in svc_reqs:
            key = (r["workspace_id"], r["service_name"])
            entry = svc_map.setdefault(key, {
                "workspace_id": r["workspace_id"], "service_name": r["service_name"],
                "service_type": None, "total_cost": 0, "total_dbus": 0, "requests": 0,
            })
            entry["requests"] = r["requests"]
        top_services = sorted(svc_map.values(), key=lambda s: _f(s["total_cost"]), reverse=True)[:200]

        cur.close()

    # Build global KPIs
    total_workspaces = len(summaries)
    total_cost = sum(_f(s.get("gateway_cost")) for s in summaries)
    total_all_product_cost = sum(_f(s.get("total_all_product_cost")) for s in summaries)
    total_agents = sum(int(s.get("agent_count") or 0) for s in summaries)
    total_requests = sum(int(s.get("total_requests") or 0) for s in summaries)
    total_endpoints = sum(int(s.get("gateway_endpoint_count") or 0) for s in summaries)
    prev_cost = sum(_f(s.get("prev_gateway_cost")) for s in summaries)
    cost_change_pct = ((total_cost - prev_cost) / prev_cost * 100) if prev_cost > 0 else 0.0

    return {
        "current_workspace_id": current_ws,
        "kpis": {
            "total_workspaces": total_workspaces,
            "total_gateway_cost": round(total_cost, 2),
            "total_all_product_cost": round(total_all_product_cost, 2),
            "total_agents": total_agents,
            "total_requests": total_requests,
            "total_gateway_endpoints": total_endpoints,
            "cost_change_pct": round(cost_change_pct, 1),
        },
        "workspace_summaries": summaries,
        "cost_trend": trend,
        "cost_trend_totals": trend_totals,
        "window": win.as_dict(),
        "top_services": top_services,
        "product_totals": product_totals,
    }


def get_workspace_detail(
    workspace_id: str,
    days: int = 30,
    allowed_workspace_ids: Optional[List[str]] = None,
    start_date: Optional[str] = None,
    end_date: Optional[str] = None,
    grain: str = "day",
) -> Dict[str, Any]:
    """One workspace's drill-down: its agents, agent types and product costs for the
    window. Fetched when a workspace is opened instead of shipping every workspace's
    rows with the page (~14k agents and ~48k product rows on a large account)."""
    from psycopg2.extras import RealDictCursor
    from backend.utils.time_window import resolve_window
    empty = {"workspace_id": workspace_id, "agents": [], "agent_types": [], "products": []}
    if allowed_workspace_ids is not None and workspace_id not in allowed_workspace_ids:
        return empty
    win = resolve_window(start_date, end_date, days, grain)
    with DatabasePool.get_connection() as conn:
        cur = conn.cursor(cursor_factory=RealDictCursor)
        cur.execute(
            """SELECT workspace_id, name, type, endpoint_name,
                      endpoint_status, model_name, creator, source
               FROM discovered_agents WHERE workspace_id = %s ORDER BY name""",
            (workspace_id,),
        )
        agents = [dict(r) for r in cur.fetchall()]
        cur.execute(
            """SELECT workspace_id, type AS agent_type, COUNT(*)::INT AS count
               FROM discovered_agents WHERE workspace_id = %s
               GROUP BY workspace_id, type ORDER BY count DESC""",
            (workspace_id,),
        )
        types = [dict(r) for r in cur.fetchall()]
        products = savepoint_query(cur, "sp_wsd_prod", """
            SELECT workspace_id, billing_origin_product,
                   SUM(total_cost_usd)::NUMERIC(18,2) AS total_cost
            FROM billing_product_daily
            WHERE workspace_id = %s AND usage_date BETWEEN %s AND %s
            GROUP BY workspace_id, billing_origin_product
            ORDER BY total_cost DESC""", (workspace_id, win.start, win.end), "workspace product cost")
        cur.close()
    return {"workspace_id": workspace_id, "agents": agents, "agent_types": types, "products": products}


# Most workspaces the daily model-spend chart plots at once (readability).
_MAX_TREND_WORKSPACES = 20


def get_workspace_cost_trend(
    days: int, workspace_ids: List[str], allowed_workspace_ids: Optional[List[str]] = None,
    start_date: Optional[str] = None, end_date: Optional[str] = None, grain: str = "day",
) -> List[Dict[str, Any]]:
    """Daily model spend via Unity Gateway for the workspaces the user picked to plot,
    kept to their access scope. Same row shape as the page's ``cost_trend``."""
    from backend.database import execute_query
    chosen = [w for w in dict.fromkeys(str(x) for x in (workspace_ids or []) if x)
              if allowed_workspace_ids is None or w in allowed_workspace_ids][:_MAX_TREND_WORKSPACES]
    if not chosen:
        return []
    try:
        from backend.utils.time_window import bucket_sql, resolve_window
        win = resolve_window(start_date, end_date, days, grain)
        return execute_query(
            f"""SELECT ({bucket_sql("usage_date", win.grain)})::TEXT AS day,
                      workspace_id,
                      SUM(total_cost_usd)::NUMERIC(18,2) AS cost
               FROM billing_gateway_cost_daily
               WHERE usage_date BETWEEN %s AND %s
                 AND workspace_id = ANY(%s)
               GROUP BY 1, workspace_id
               ORDER BY 1""",
            (win.start, win.end, chosen),
        )
    except Exception as exc:
        logger.warning("workspace cost trend unavailable: %s", exc)
        return []


# Products the product-trend chart gives their own segment; the rest stack as "Other".
_MAX_TREND_PRODUCTS = 10


def get_workspace_product_trend(
    workspace_ids: Optional[List[str]] = None,
    allowed_workspace_ids: Optional[List[str]] = None,
    start_date: Optional[str] = None, end_date: Optional[str] = None,
    grain: str = "day", days: int = 30,
) -> Dict[str, Any]:
    """All-product list cost per period (day / week / month), split by billing product,
    for every workspace in scope or the ones the user picked. The top products get their
    own segment; the rest are summed as "Other" so each period adds up to the total."""
    from backend.database import execute_query
    from backend.utils.time_window import bucket_sql, resolve_window
    win = resolve_window(start_date, end_date, days, grain)
    picked = [w for w in dict.fromkeys(str(x) for x in (workspace_ids or []) if x)]
    if allowed_workspace_ids is not None:
        allowed = set(allowed_workspace_ids)
        scope: Optional[List[str]] = [w for w in picked if w in allowed] if picked else list(allowed_workspace_ids)
    else:
        scope = picked or None
    out: Dict[str, Any] = {"window": win.as_dict(), "products": [], "rows": [], "total_cost": 0.0}
    if scope is not None and not scope:
        return out
    params: list = [win.start, win.end]
    ws = ""
    if scope is not None:
        ws = "AND workspace_id = ANY(%s)"
        params.append(scope)
    try:
        rows = execute_query(
            f"""SELECT ({bucket_sql("usage_date", win.grain)})::TEXT AS day, billing_origin_product AS product,
                       SUM(total_cost_usd)::NUMERIC(18,2) AS cost
                FROM billing_product_daily
                WHERE usage_date BETWEEN %s AND %s {ws}
                GROUP BY 1, 2 ORDER BY 1""",
            tuple(params),
        )
    except Exception as exc:
        logger.warning("workspace product trend unavailable: %s", exc)
        return out
    totals: Dict[str, float] = {}
    for r in rows:
        totals[r["product"]] = totals.get(r["product"], 0.0) + _f(r.get("cost"))
    top = [p for p, _ in sorted(totals.items(), key=lambda kv: -kv[1])][:_MAX_TREND_PRODUCTS]
    keep = set(top)
    merged: Dict[tuple, float] = {}
    for r in rows:
        key = (str(r["day"]), r["product"] if r["product"] in keep else "OTHER")
        merged[key] = merged.get(key, 0.0) + _f(r.get("cost"))
    has_other = any(k[1] == "OTHER" for k in merged)
    out["products"] = top + (["OTHER"] if has_other else [])
    out["rows"] = [{"day": d, "product": p, "cost": round(c, 2)} for (d, p), c in sorted(merged.items())]
    out["total_cost"] = round(sum(totals.values()), 2)
    return out

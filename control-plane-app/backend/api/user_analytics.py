"""API routes for User Analytics & RBAC Dashboard.

Reads from Lakebase cache tables (populated by scheduled workflow from
system.serving.endpoint_usage). No live system table queries.
"""
import logging
from fastapi import APIRouter, Depends, Query
from backend.utils.auth import get_current_user, UserInfo
from backend.utils.access_scope import get_allowed_workspace_ids
from typing import Dict, Any, List, Optional
from backend.database import execute_query
from backend.services.access_service import get_all_principals
from backend.utils.time_window import resolve_window
import contextvars

# Per-request date window set by the route (start_date / end_date); every usage_date
# filter below reads it, falling back to "the last `days` days".
_WINDOW: "contextvars.ContextVar" = contextvars.ContextVar("ua_window", default=None)


def _lohi(days: int):
    start, end = _WINDOW.get() or (None, None)
    w = resolve_window(start, end, days, max_days=365)
    return (w.start, w.end)

logger = logging.getLogger(__name__)

router = APIRouter(prefix="/user-analytics", tags=["user-analytics"], dependencies=[Depends(get_current_user)])


def _get_user_kpis(days: int) -> Dict[str, Any]:
    """Aggregate user-level KPIs from Lakebase cache."""
    try:
        rows = execute_query(
            """SELECT
                COUNT(DISTINCT CASE WHEN usage_date >= CURRENT_DATE - INTERVAL '1 day' THEN requester END) AS active_users_24h,
                COUNT(DISTINCT CASE WHEN usage_date >= CURRENT_DATE - INTERVAL '7 days' THEN requester END) AS active_users_7d,
                COUNT(DISTINCT requester) AS active_users_period,
                COALESCE(SUM(request_count), 0) AS total_requests,
                COALESCE(SUM(total_tokens), 0) AS total_tokens,
                COUNT(DISTINCT endpoint_name) AS unique_agents
               FROM user_analytics_daily
               WHERE usage_date BETWEEN %s AND %s""",
            _lohi(days),
        )
    except Exception as exc:
        logger.warning("User KPIs cache read failed: %s", exc)
        rows = []
    if not rows:
        return {"active_users_24h": 0, "active_users_7d": 0, "active_users_period": 0,
                "total_requests": 0, "unique_agents": 0, "total_tokens": 0, "total_cost": None}
    r = rows[0]
    costs = _get_user_costs(days)
    return {
        "active_users_24h": int(r.get("active_users_24h") or 0),
        "active_users_7d": int(r.get("active_users_7d") or 0),
        "active_users_period": int(r.get("active_users_period") or 0),
        "total_requests": int(r.get("total_requests") or 0),
        "unique_agents": int(r.get("unique_agents") or 0),
        "total_tokens": int(r.get("total_tokens") or 0),
        "total_cost": round(sum(costs.values()), 2) if costs else None,
    }


def _get_user_costs(days: int) -> Dict[str, float]:
    """Actual per-user serving cost, keyed by user, from billing_user_cost_daily
    (system.billing.usage rows attributed via Unity Gateway: identity_metadata.run_by
    + usage_metadata.ai_gateway.endpoint_id). Only gateway-routed traffic is
    attributed, so users of legacy-only endpoints have no entry. {} if unavailable."""
    try:
        rows = execute_query(
            """SELECT run_by, SUM(total_cost_usd) AS cost
               FROM billing_user_cost_daily
               WHERE usage_date BETWEEN %s AND %s AND run_by <> ''
               GROUP BY run_by""",
            _lohi(days),
        )
    except Exception as exc:
        logger.warning("User cost cache read failed: %s", exc)
        return {}
    return {str(r["run_by"]).lower(): float(r.get("cost") or 0) for r in rows if r.get("run_by")}


def _get_top_users(days: int, limit: int = 50) -> List[Dict[str, Any]]:
    """Top users ranked by request volume from cache."""
    try:
        rows = execute_query(
            """SELECT requester AS user_id,
                      SUM(request_count) AS request_count,
                      COUNT(DISTINCT endpoint_name) AS agents_used,
                      SUM(total_tokens) AS total_tokens,
                      MAX(usage_date) AS last_active,
                      ARRAY_AGG(DISTINCT endpoint_name) AS agent_list
               FROM user_analytics_daily
               WHERE usage_date BETWEEN %s AND %s
               GROUP BY requester ORDER BY request_count DESC LIMIT %s""",
            (*_lohi(days), limit),
        )
    except Exception as exc:
        logger.warning("Top users cache read failed: %s", exc)
        rows = []
    costs = _get_user_costs(days)
    # No latency: system.serving.endpoint_usage (the source of user_analytics_daily)
    # has no latency column, so the field was a hardcoded 0. Dropped rather than faked.
    return [
        {
            "user_id": r.get("user_id", ""),
            "request_count": int(r.get("request_count") or 0),
            "agents_used": int(r.get("agents_used") or 0),
            "total_tokens": int(r.get("total_tokens") or 0),
            # None = not attributed (legacy-only traffic), distinct from a real $0.
            "total_cost": costs.get(str(r.get("user_id", "")).lower()),
            "last_active": str(r.get("last_active", "")),
            "agent_list": sorted(a for a in (r.get("agent_list") or []) if a),
        }
        for r in rows
    ]


def _get_activity_heatmap(days: int) -> List[Dict[str, Any]]:
    """Request counts by day-of-week and hour from cache."""
    # Use the closest cached period (30 or 90)
    period = 30 if days <= 30 else 90
    try:
        rows = execute_query(
            """SELECT dow, hour, request_count AS count
               FROM user_analytics_heatmap
               WHERE period_days = %s ORDER BY dow, hour""",
            (period,),
        )
    except Exception as exc:
        logger.warning("Heatmap cache read failed: %s", exc)
        rows = []
    return [{"dow": int(r.get("dow") or 0), "hour": int(r.get("hour") or 0),
             "count": int(r.get("count") or 0)} for r in rows]


def _get_daily_active_users(days: int) -> List[Dict[str, Any]]:
    """Daily active user count from cache."""
    try:
        rows = execute_query(
            """SELECT CAST(usage_date AS TEXT) AS day,
                      COUNT(DISTINCT requester) AS active_users,
                      SUM(request_count) AS requests
               FROM user_analytics_daily
               WHERE usage_date BETWEEN %s AND %s
               GROUP BY usage_date ORDER BY usage_date""",
            _lohi(days),
        )
    except Exception as exc:
        logger.warning("Daily active users cache read failed: %s", exc)
        rows = []
    return [{"day": r.get("day", ""), "active_users": int(r.get("active_users") or 0),
             "requests": int(r.get("requests") or 0)} for r in rows]


def _get_user_agent_matrix(days: int) -> List[Dict[str, Any]]:
    """Which users use which agents from cache."""
    try:
        rows = execute_query(
            """SELECT requester AS user_id, endpoint_name AS agent_id,
                      SUM(request_count) AS request_count
               FROM user_analytics_daily
               WHERE usage_date BETWEEN %s AND %s
               GROUP BY requester, endpoint_name
               ORDER BY request_count DESC LIMIT 500""",
            _lohi(days),
        )
    except Exception as exc:
        logger.warning("User agent matrix cache read failed: %s", exc)
        rows = []
    return [{"user_id": r.get("user_id", ""), "agent_id": r.get("agent_id", ""),
             "request_count": int(r.get("request_count") or 0)} for r in rows]


def _get_requests_per_user_distribution(days: int) -> List[Dict[str, Any]]:
    """Distribution buckets from cache."""
    try:
        rows = execute_query(
            """WITH per_user AS (
                SELECT requester, SUM(request_count) AS cnt
                FROM user_analytics_daily
                WHERE usage_date BETWEEN %s AND %s
                GROUP BY requester
            )
            SELECT
                CASE WHEN cnt = 1 THEN '1' WHEN cnt <= 5 THEN '2-5'
                     WHEN cnt <= 20 THEN '6-20' WHEN cnt <= 100 THEN '21-100'
                     WHEN cnt <= 500 THEN '101-500' WHEN cnt <= 1000 THEN '501-1K'
                     WHEN cnt <= 5000 THEN '1K-5K' WHEN cnt <= 10000 THEN '5K-10K'
                     WHEN cnt <= 50000 THEN '10K-50K' WHEN cnt <= 100000 THEN '50K-100K'
                     ELSE '100K+' END AS bucket,
                COUNT(*) AS user_count
            FROM per_user GROUP BY bucket ORDER BY MIN(cnt)""",
            _lohi(days),
        )
    except Exception as exc:
        logger.warning("Distribution cache read failed: %s", exc)
        rows = []
    return [{"bucket": r.get("bucket", ""), "user_count": int(r.get("user_count") or 0)} for r in rows]


_EMPTY_PAGE_DATA: Dict[str, Any] = {
    "kpis": {"active_users_24h": 0, "active_users_7d": 0, "active_users_period": 0,
             "total_requests": 0, "unique_agents": 0, "total_tokens": 0, "total_cost": None},
    "top_users": [],
    "heatmap": [],
    "daily_active_users": [],
    "user_agent_matrix": [],
    "distribution": [],
    "principals": [],
}


@router.get("/page-data")
def user_analytics_page_data(
    days: int = Query(default=30, ge=1, le=365),
    start_date: Optional[str] = Query(None, description="YYYY-MM-DD; overrides days"),
    end_date: Optional[str] = Query(None),
    user: UserInfo = Depends(get_current_user),
) -> Dict[str, Any]:
    """Composite endpoint returning all data for the User Analytics page (from cache).

    ``user_analytics_daily`` / ``user_analytics_heatmap`` have no workspace_id
    column — they're account-wide rollups of `system.serving.endpoint_usage`
    by design — and ``get_all_principals`` is explicitly account-wide too (see
    its docstring). None of this can be safely filtered down to "the
    workspaces one workspace admin administers", so — same rule as the
    account-wide billing/mlflow/vector-search reads — it's suppressed
    entirely for anyone who isn't a real account admin, rather than leaking
    cross-workspace user activity to a scoped caller.
    """
    allowed = get_allowed_workspace_ids(user)
    if allowed is not None:
        return _EMPTY_PAGE_DATA
    _WINDOW.set((start_date, end_date) if (start_date or end_date) else None)

    principals = []
    try:
        principals = get_all_principals(days=days)
    except Exception:
        pass

    return {
        "kpis": _get_user_kpis(days),
        "top_users": _get_top_users(days),
        "heatmap": _get_activity_heatmap(days),
        "daily_active_users": _get_daily_active_users(days),
        "user_agent_matrix": _get_user_agent_matrix(days),
        "distribution": _get_requests_per_user_distribution(days),
        "principals": principals,
    }

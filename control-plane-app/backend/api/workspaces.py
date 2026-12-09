"""API routes for the Multi-Workspace Federation page.

IMPORTANT: All routes are plain ``def`` (not ``async def``) so that FastAPI
automatically runs them in a thread-pool.  This prevents synchronous
psycopg2 calls from blocking the event loop.
"""
from typing import Optional

from fastapi import APIRouter, Depends, Query
from backend.utils.auth import get_current_user, UserInfo
from backend.utils.access_scope import resolve_scope
from backend.services.workspace_service import (
    get_workspace_cost_trend, get_workspace_detail, get_workspace_product_trend, get_workspaces_page_data,
)

router = APIRouter(prefix="/workspaces", tags=["workspaces"], dependencies=[Depends(get_current_user)])


@router.get("/page-data")
def page_data(
    days: int = Query(default=30, ge=1, le=365),
    start_date: Optional[str] = Query(default=None),
    end_date: Optional[str] = Query(default=None),
    grain: str = Query(default="day", pattern="^(day|week|month)$"),
    user: UserInfo = Depends(get_current_user),
):
    """Return ALL workspace-federation data the Workspaces page needs,
    scoped to the caller's workspace access (account admin = all, workspace
    admin = their workspaces, everyone else = empty)."""
    allowed = resolve_scope(user, None)
    return get_workspaces_page_data(days, allowed_workspace_ids=allowed,
                                    start_date=start_date, end_date=end_date, grain=grain)


@router.get("/cost-trend")
def cost_trend(
    days: int = Query(default=30, ge=1, le=365),
    start_date: Optional[str] = Query(default=None),
    end_date: Optional[str] = Query(default=None),
    grain: str = Query(default="day", pattern="^(day|week|month)$"),
    workspace_ids: Optional[str] = Query(None, description="Comma-separated workspaces to plot"),
    user: UserInfo = Depends(get_current_user),
):
    """Daily model spend via Unity Gateway for the chosen workspaces (the page-data
    trend covers the default top 5)."""
    ids = [x.strip() for x in (workspace_ids or "").split(",") if x.strip()]
    return get_workspace_cost_trend(days, ids, allowed_workspace_ids=resolve_scope(user, None),
                                    start_date=start_date, end_date=end_date, grain=grain)


@router.get("/product-trend")
def product_trend(
    start_date: Optional[str] = Query(default=None),
    end_date: Optional[str] = Query(default=None),
    grain: str = Query(default="day", pattern="^(day|week|month)$"),
    workspace_ids: Optional[str] = Query(None, description="Comma-separated; empty = every workspace in scope"),
    user: UserInfo = Depends(get_current_user),
):
    """All-product cost per period, stacked by product, for all or the chosen workspaces."""
    ids = [x.strip() for x in (workspace_ids or "").split(",") if x.strip()]
    return get_workspace_product_trend(ids, allowed_workspace_ids=resolve_scope(user, None),
                                       start_date=start_date, end_date=end_date, grain=grain)


@router.get("/{workspace_id}/detail")
def workspace_detail(
    workspace_id: str,
    days: int = Query(default=30, ge=1, le=365),
    start_date: Optional[str] = Query(default=None),
    end_date: Optional[str] = Query(default=None),
    grain: str = Query(default="day", pattern="^(day|week|month)$"),
    user: UserInfo = Depends(get_current_user),
):
    """One workspace's agents, agent types and product costs (the page's drill-down)."""
    return get_workspace_detail(workspace_id, days, allowed_workspace_ids=resolve_scope(user, None),
                                start_date=start_date, end_date=end_date, grain=grain)

"""API routes for agents."""
from fastapi import APIRouter, Depends, HTTPException, Query, Request
from fastapi.responses import JSONResponse
from backend.utils.auth import get_current_user, require_admin, UserInfo
from backend.utils.access_scope import resolve_scope, get_allowed_workspace_ids, sees_deploy_workspace
from typing import List, Optional, Dict, Any
from backend.models.agent import AgentOut, AgentListOut, AgentUpdate
from backend.services import agent_service
from backend.services.discovery_service import (
    get_discovered_agents,
    get_all_agents_merged,
    refresh_discovery,
    get_discovery_status,
    get_app_discovery_diagnostics,
)

import logging

logger = logging.getLogger(__name__)

router = APIRouter(prefix="/agents", tags=["agents"], dependencies=[Depends(get_current_user)])


@router.get("", response_model=List[AgentListOut])
def list_agents(
    active_only: bool = Query(default=False),
    user: UserInfo = Depends(get_current_user),
):
    """List all agents from the registry."""
    return agent_service.get_all_agents(
        active_only=active_only,
        allowed_workspace_ids=get_allowed_workspace_ids(user),
    )


@router.get("/full")
def list_agents_full(
    active_only: bool = Query(default=False),
    user: UserInfo = Depends(get_current_user),
):
    """List all agents with full detail (tags, config, description)."""
    return agent_service.get_all_agents_full(
        active_only=active_only,
        allowed_workspace_ids=get_allowed_workspace_ids(user),
    )


@router.get("/discovered")
def list_discovered_agents(
    workspace_id: Optional[str] = Query(default=None),
    user: UserInfo = Depends(get_current_user),
):
    """List agents discovered from live API + system tables, scoped to the
    caller's workspace access (account admin = all, workspace admin = their
    workspaces, everyone else = empty)."""
    allowed = resolve_scope(user, workspace_id)
    return get_discovered_agents(workspace_id, allowed_workspace_ids=allowed)


@router.get("/all")
def list_all_agents(
    workspace_id: Optional[str] = Query(default=None),
    user: UserInfo = Depends(get_current_user),
):
    """Merged view: registered + discovered agents, filterable by workspace."""
    allowed = resolve_scope(user, workspace_id)
    return get_all_agents_merged(workspace_id, allowed_workspace_ids=allowed)


@router.get("/discovery/status")
def discovery_status(request: Request, user: UserInfo = Depends(get_current_user)):
    """Current discovery cache status, scoped to the caller's workspaces."""
    # Check if the current request has an OBO token — this means user auth
    # is enabled on the app, regardless of whether the last sync used OBO.
    has_obo = bool(request.headers.get("x-forwarded-access-token"))
    status = get_discovery_status(allowed_workspace_ids=get_allowed_workspace_ids(user))
    status["obo_enabled"] = has_obo or status.get("obo_enabled", False)
    return status


@router.post("/sync")
def sync_agents(request: Request, user: UserInfo = Depends(require_admin)):
    """Trigger a full discovery refresh.

    Extracts the ``x-forwarded-access-token`` header injected by Databricks Apps
    so that OBO (on-behalf-of) discovery can run using the logged-in user's
    credentials.  This surfaces endpoints the app SP cannot see (e.g.
    privately-created Agent Bricks tiles owned by the user).

    Note: OBO discovery requires "User authorization" to be enabled for the
    app in the Databricks Apps UI (add the ``all-apis`` OAuth scope).
    """
    user_token: Optional[str] = request.headers.get("x-forwarded-access-token")
    if user_token:
        logger.info("   OBO token present — will run user-context discovery")
    else:
        logger.info("   No OBO token — running SP-only discovery (enable User Authorization in the app settings to discover user-owned endpoints)")
    refresh_discovery(user_token=user_token)

    # Refresh workspace registry + permissions cache in background thread
    # to avoid HTTP timeout (these can take 60+ seconds with 700+ workspaces)
    import threading
    from backend.services.workspace_registry import refresh_workspace_registry, get_all_workspace_hosts

    ws_count = len(get_all_workspace_hosts())

    def _bg_refresh():
        try:
            cnt = refresh_workspace_registry(user_token=user_token)
            logger.info("   Background workspace registry: %s workspaces", cnt)
        except Exception as exc:
            logger.warning("   Background workspace registry refresh failed: %s", exc)
        try:
            from backend.services.agent_permissions_cache import refresh_agent_permissions
            refresh_agent_permissions(user_token=user_token)
        except Exception as exc:
            logger.warning("   Background agent permissions cache refresh failed: %s", exc)
        try:
            # Must run AFTER the workspace registry refresh above — it reads
            # get_all_workspace_hosts() to know which workspace_ids to query.
            from backend.services.workspace_admins_service import refresh_workspace_admins
            wa_cnt = refresh_workspace_admins(user_token=user_token)
            logger.info("   Background workspace admins cache: %s (workspace_id, user) rows", wa_cnt)
        except Exception as exc:
            logger.warning("   Background workspace admins cache refresh failed: %s", exc)

    t = threading.Thread(target=_bg_refresh, daemon=True)
    t.start()

    return {
        "status": "ok",
        "message": "Discovery refresh complete. Workspace registry & permissions cache refreshing in background.",
        "obo_enabled": bool(user_token),
        "workspaces_registered": ws_count,
    }


@router.post("/workspace-registry")
def populate_workspace_registry(
    request: Request,
    body: Dict[str, Any] = {},
    user: UserInfo = Depends(require_admin),
):
    """Populate the workspace registry from an external source.

    Accepts either:
      - ``{"hosts": "ws_id1=https://host1,ws_id2=https://host2,..."}``  (CSV string)
      - ``{"workspaces": [{"workspace_id": "...", "host": "..."},...]}``  (JSON array)

    Typically called from a setup script that has account-level API access.
    """
    if not user.is_account_admin:
        raise HTTPException(status_code=403, detail="Account admin access required")
    from backend.services.workspace_registry import _upsert_workspace, get_all_workspace_hosts
    count = 0

    # CSV string format
    hosts_str = body.get("hosts", "")
    if hosts_str:
        for pair in hosts_str.split(","):
            pair = pair.strip()
            if "=" not in pair:
                continue
            ws_id, host = pair.split("=", 1)
            ws_id, host = ws_id.strip(), host.strip()
            if ws_id and host:
                _upsert_workspace(ws_id, host)
                count += 1

    # JSON array format
    for ws in body.get("workspaces", []):
        ws_id = str(ws.get("workspace_id", ""))
        host = ws.get("host", "")
        name = ws.get("name", "")
        deployment = ws.get("deployment_name", "")
        if ws_id and host:
            _upsert_workspace(ws_id, host, name, deployment)
            count += 1

    total = len(get_all_workspace_hosts())
    return {"status": "ok", "upserted": count, "total": total}


@router.get("/discovery/diagnostics")
def discovery_diagnostics(user: UserInfo = Depends(get_current_user)):
    """Run app-discovery paths in isolation and return raw diagnostics."""
    # Live discovery dumps names across workspaces — account admin only.
    if get_allowed_workspace_ids(user) is not None:
        return {}
    return get_app_discovery_diagnostics()


@router.get("/with-permissions")
def agents_with_permissions(
    request: Request,
    page: Optional[int] = Query(default=None, ge=0, description="With page: one page, filtered and sorted server-side"),
    page_size: int = Query(default=10, ge=1, le=200),
    search: str = Query(default=""),
    type: str = Query(default="all"),
    ws: str = Query(default="all", pattern="^(all|online|offline|local)$"),
    sort: str = Query(default="name", pattern="^(name|type|endpoint_name|acl_count)$"),
    dir: str = Query(default="asc", pattern="^(asc|desc)$"),
    user: UserInfo = Depends(get_current_user),
):
    """Agents with their cached permissions (from Lakebase).

    With ``page``: one page plus ``matched`` / ``total`` counts and the agent types,
    searched, filtered and sorted in Postgres (Admin › Agent Permissions). Without it:
    the full list, as before. Data is refreshed during Sync (POST /api/agents/sync);
    filled on demand if the cache is empty (first load).
    """
    from backend.services.agent_permissions_cache import (
        get_agent_permissions_page,
        get_cached_agent_permissions,
        refresh_agent_permissions,
        get_cache_status,
    )

    # If cache is empty, populate it on-demand (first load after deploy)
    status = get_cache_status()
    if status["total"] == 0:
        user_token: Optional[str] = request.headers.get("x-forwarded-access-token")
        try:
            refresh_agent_permissions(user_token=user_token)
        except Exception as exc:
            logger.warning("On-demand agent permissions cache fill failed: %s", exc)

    allowed = get_allowed_workspace_ids(user)
    if page is not None:
        return JSONResponse(get_agent_permissions_page(
            allowed, search=search, agent_type=type, ws_filter=ws, sort=sort, desc=(dir == "desc"),
            page=page, page_size=page_size))
    # Rows are already JSON-ready (acl parsed, timestamps as strings): skip FastAPI's
    # per-value encoder, which is slow on the ~14k rows a large account has.
    return JSONResponse(get_cached_agent_permissions(allowed_workspace_ids=allowed))


@router.get("/{agent_id}", response_model=AgentOut)
def get_agent(agent_id: str, user: UserInfo = Depends(get_current_user)):
    """Get agent details."""
    agent = agent_service.get_agent_by_id(
        agent_id, allowed_workspace_ids=get_allowed_workspace_ids(user),
    )
    if not agent:
        raise HTTPException(status_code=404, detail="Agent not found")
    return agent


@router.put("/{agent_id}", response_model=AgentOut)
def update_agent(
    agent_id: str,
    update: AgentUpdate,
    user: UserInfo = Depends(require_admin),
):
    """Update an agent in the local (deploy-workspace) registry."""
    allowed = get_allowed_workspace_ids(user)
    if allowed is not None and not sees_deploy_workspace(allowed):
        raise HTTPException(status_code=404, detail="Agent not found")
    success = agent_service.update_agent(agent_id, update)
    if not success:
        raise HTTPException(status_code=400, detail="Failed to update agent")
    agent = agent_service.get_agent_by_id(
        agent_id, allowed_workspace_ids=allowed,
    )
    if not agent:
        raise HTTPException(status_code=404, detail="Agent not found")
    return agent


@router.get("/{agent_id}/metrics")
def get_agent_metrics(
    agent_id: str,
    hours: int = Query(default=24, ge=1, le=168),
    user: UserInfo = Depends(get_current_user),
):
    """Get performance metrics for an agent."""
    metrics = agent_service.get_agent_metrics(
        agent_id, hours, allowed_workspace_ids=get_allowed_workspace_ids(user),
    )
    if not metrics:
        raise HTTPException(status_code=404, detail="Agent not found or no metrics available")
    return {"data": metrics, "meta": {"agent_id": agent_id, "hours": hours}}

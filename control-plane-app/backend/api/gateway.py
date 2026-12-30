"""FastAPI routes for Unity Gateway — powered by real Databricks APIs."""
from fastapi import APIRouter, HTTPException, Query, Depends, Request
from pydantic import BaseModel
from typing import Optional, List
from backend.services import gateway_service, gateway_insights_service, gateway_performance_service, gateway_coding_service
from backend.utils.auth import get_current_user, require_admin, require_account_admin, UserInfo, _is_sp_fallback
from backend.utils.access_scope import get_allowed_workspace_ids

router = APIRouter(prefix="/gateway", tags=["ai-gateway"], dependencies=[Depends(get_current_user)])


class PermissionUpdate(BaseModel):
    endpoint_name: str
    principal: str
    principal_type: str  # "user" | "group" | "service_principal"
    permission_level: str  # "CAN_QUERY" | "CAN_MANAGE" | "CAN_VIEW"
    resource_type: Optional[str] = None  # "serving_endpoint" | "app" | "genie_space"
    workspace_id: Optional[str] = None  # for cross-workspace operations


# Local Genie spaces and apps go through grants_service as the signed-in user, so
# the platform checks their privileges and the change is attributed to them.
# Serving endpoints (being deprecated) keep the app-SP path.
_AS_USER_KINDS = {"genie_space": "genie_space", "app": "app"}


def _caller_token(user: UserInfo) -> str:
    return "" if _is_sp_fallback(user) else (user.token or "")


class PermissionRemove(BaseModel):
    endpoint_name: str
    principal: str
    principal_type: str
    resource_type: Optional[str] = None  # "serving_endpoint" | "app" | "genie_space"
    workspace_id: Optional[str] = None  # for cross-workspace operations


@router.post("/cache/refresh")
def refresh_cache(user: UserInfo = Depends(require_admin)):
    """Clear the Unity Gateway in-memory cache so the next request fetches fresh data."""
    gateway_service.clear_cache()
    return {"status": "ok", "message": "Gateway cache cleared — fresh data will be fetched on next request"}


@router.get("/page-data")
def gateway_page_data(user: UserInfo = Depends(get_current_user)):
    """Composite: overview + endpoints in a single request (avoids waterfall)."""
    return gateway_service.get_page_data(allowed_workspace_ids=get_allowed_workspace_ids(user))


@router.get("/overview")
def gateway_overview(user: UserInfo = Depends(get_current_user)):
    """Unity Gateway KPI overview."""
    return gateway_service.get_overview(allowed_workspace_ids=get_allowed_workspace_ids(user))


@router.get("/endpoints")
def list_endpoints(user: UserInfo = Depends(get_current_user)):
    """List all serving endpoints with Unity Gateway config."""
    return gateway_service.get_all_endpoints(allowed_workspace_ids=get_allowed_workspace_ids(user))


@router.get("/endpoints/{name}")
def get_endpoint(name: str, user: UserInfo = Depends(get_current_user)):
    """Get a single endpoint by name."""
    ep = gateway_service.get_endpoint(name, allowed_workspace_ids=get_allowed_workspace_ids(user))
    if not ep:
        from fastapi import HTTPException
        raise HTTPException(status_code=404, detail="Endpoint not found")
    return ep


@router.get("/permissions")
def list_permissions(
    endpoint_name: Optional[str] = Query(None),
    user: UserInfo = Depends(get_current_user),
):
    """List permissions (optionally by endpoint)."""
    return gateway_service.get_permissions(
        endpoint_name, allowed_workspace_ids=get_allowed_workspace_ids(user),
    )


@router.get("/endpoints-permissions")
def endpoints_with_permissions(user: UserInfo = Depends(get_current_user)):
    """List ALL endpoints with their full ACL (for the permissions editor)."""
    return gateway_service.get_endpoints_with_permissions(
        allowed_workspace_ids=get_allowed_workspace_ids(user),
    )


@router.post("/permissions/update")
def update_permission(body: PermissionUpdate, request: Request, user: UserInfo = Depends(require_admin)):
    """Grant or update a permission on a serving endpoint, app, or genie space.

    For local workspace: requires workspace admin. Genie spaces and apps are
    changed as the caller (grants_service); serving endpoints as the app SP.
    For cross-workspace (workspace_id set): requires account admin + OBO token.
    """
    if body.workspace_id:
        # Cross-workspace — require account admin
        if not user.is_account_admin:
            return {"error": "Account admin access required for cross-workspace permission management"}
        user_token = request.headers.get("x-forwarded-access-token", "")
        if not user_token:
            return {"error": "OBO token required for cross-workspace operations (enable User Authorization)"}
        result = gateway_service.update_remote_permission(
            body.workspace_id, body.endpoint_name, body.principal,
            body.principal_type, body.permission_level,
            resource_type=body.resource_type, user_token=user_token,
        )
    elif body.resource_type in _AS_USER_KINDS and _caller_token(user):
        from backend.services import grants_service
        r = grants_service.update_grants(
            _AS_USER_KINDS[body.resource_type], body.endpoint_name, body.principal,
            add=[body.permission_level], user_token=_caller_token(user),
        )
        result = ({"ok": True, "endpoint": body.endpoint_name, "principal": body.principal,
                   "level": body.permission_level, "resource_type": body.resource_type, "acted_by": "user"}
                  if r["ok"] else {"error": r.get("error")})
    else:
        result = gateway_service.update_endpoint_permission(
            body.endpoint_name, body.principal, body.principal_type, body.permission_level,
            resource_type=body.resource_type,
        )
    # Update Lakebase cache for this endpoint
    if result.get("ok"):
        try:
            from backend.services.agent_permissions_cache import update_cached_acl_for_endpoint
            update_cached_acl_for_endpoint(body.endpoint_name, workspace_id=body.workspace_id or "")
        except Exception:
            pass
    return result


@router.post("/permissions/remove")
def remove_permission(body: PermissionRemove, request: Request, user: UserInfo = Depends(require_admin)):
    """Remove a principal's direct permissions from a serving endpoint, app, or genie space.

    For local workspace: requires workspace admin.
    For cross-workspace (workspace_id set): requires account admin + OBO token.
    """
    if body.workspace_id:
        if not user.is_account_admin:
            return {"error": "Account admin access required for cross-workspace permission management"}
        user_token = request.headers.get("x-forwarded-access-token", "")
        if not user_token:
            return {"error": "OBO token required for cross-workspace operations (enable User Authorization)"}
        result = gateway_service.remove_remote_permission(
            body.workspace_id, body.endpoint_name, body.principal,
            body.principal_type, resource_type=body.resource_type, user_token=user_token,
        )
    elif body.resource_type in _AS_USER_KINDS and _caller_token(user):
        from backend.services import grants_service
        r = grants_service.remove_principal(
            _AS_USER_KINDS[body.resource_type], body.endpoint_name, body.principal,
            user_token=_caller_token(user),
        )
        result = ({"ok": True, "endpoint": body.endpoint_name, "removed": body.principal,
                   "resource_type": body.resource_type, "acted_by": "user"}
                  if r["ok"] else {"error": r.get("error")})
    else:
        result = gateway_service.remove_endpoint_permission(
            body.endpoint_name, body.principal, body.principal_type,
            resource_type=body.resource_type,
        )
    # Update Lakebase cache for this endpoint
    if result.get("ok"):
        try:
            from backend.services.agent_permissions_cache import update_cached_acl_for_endpoint
            update_cached_acl_for_endpoint(body.endpoint_name, workspace_id=body.workspace_id or "")
        except Exception:
            pass
    return result


@router.get("/rate-limits")
def list_rate_limits(
    endpoint_name: Optional[str] = Query(None),
    user: UserInfo = Depends(get_current_user),
):
    """List rate limits from Unity Gateway config."""
    return gateway_service.get_rate_limits(
        endpoint_name, allowed_workspace_ids=get_allowed_workspace_ids(user),
    )


@router.get("/guardrails")
def list_guardrails(
    endpoint_name: Optional[str] = Query(None),
    user: UserInfo = Depends(get_current_user),
):
    """List guardrails config from Unity Gateway."""
    return gateway_service.get_guardrails(
        endpoint_name, allowed_workspace_ids=get_allowed_workspace_ids(user),
    )


@router.get("/usage/summary")
def usage_summary(
    days: int = Query(default=7, le=90),
    user: UserInfo = Depends(get_current_user),
):
    """Per-endpoint usage summary from system tables."""
    return gateway_service.get_usage_summary(days, allowed_workspace_ids=get_allowed_workspace_ids(user))


@router.get("/usage/timeseries")
def usage_timeseries(
    days: int = Query(default=7, le=90),
    endpoint_name: Optional[str] = Query(None),
    user: UserInfo = Depends(get_current_user),
):
    """Hourly usage time series from system tables."""
    return gateway_service.get_usage_timeseries(
        days, endpoint_name, allowed_workspace_ids=get_allowed_workspace_ids(user),
    )


@router.get("/usage/by-user")
def usage_by_user(
    days: int = Query(default=7, le=90),
    user: UserInfo = Depends(get_current_user),
):
    """Per-user usage summary from system tables."""
    return gateway_service.get_usage_by_user(days, allowed_workspace_ids=get_allowed_workspace_ids(user))


@router.get("/unity-usage")
@router.get("/uag-v2-usage", include_in_schema=False)  # legacy path, kept for older frontends
def unity_usage(user: UserInfo = Depends(get_current_user)):
    """Unity Gateway usage summary from system.ai_gateway.usage — gateway-routed
    traffic only, ~20-min fresh (cached tokens + latency/TTFB). Breakdowns include
    requester_type, destination_model, api_type, service_type (model/MCP/provider)
    and route_action (routing outcomes)."""
    return gateway_service.get_unity_usage(allowed_workspace_ids=get_allowed_workspace_ids(user))


_START = Query(None, description="YYYY-MM-DD; clamped to the history the view keeps (see `window`)")
_END = Query(None, description="YYYY-MM-DD; defaults to today")


@router.get("/services")
def gateway_services(start_date: Optional[str] = _START, end_date: Optional[str] = _END,
                     user: UserInfo = Depends(get_current_user)):
    """Unity Gateway services hub: every UC service (model / MCP / provider / agent)
    with owner, rate limits, inference table and routing, plus traffic over the date
    range (default the last 7 days; 30 days kept). Traffic is account-wide, so it's
    hidden for scoped callers (traffic_visible)."""
    return gateway_service.get_gateway_services(allowed_workspace_ids=get_allowed_workspace_ids(user),
                                                start_date=start_date, end_date=end_date)


@router.get("/services/grants")
def gateway_service_grants(
    full_name: str = Query(...),
    service_type: str = Query("MODEL_SERVICE"),
    user: UserInfo = Depends(get_current_user),
):
    """UC grants on one Unity Gateway service securable (any service kind)."""
    return gateway_service.get_service_grants(full_name, service_type, user_token=user.token)


class ModelServiceGrant(BaseModel):
    full_name: str
    principal: str
    add: List[str] = []
    remove: List[str] = []


@router.get("/model-services")
def model_services(user: UserInfo = Depends(get_current_user)):
    """v3 Unity Gateway UC model services (metastore-wide). Read via the caller's
    OBO token so UC scopes what they can see."""
    return gateway_service.list_model_services(user_token=user.token)


@router.get("/model-services/grants")
def model_service_grants(full_name: str = Query(...), user: UserInfo = Depends(get_current_user)):
    """UC grants on one model service securable."""
    return gateway_service.get_model_service_grants(full_name, user_token=user.token)


@router.post("/model-services/grant")
def model_service_grant(body: ModelServiceGrant, request: Request, user: UserInfo = Depends(require_admin)):
    """Add/remove UC privileges on a model service. Admin-gated (workspace admin),
    mirroring the app's v1 local permission writes: the write prefers the user's OBO
    token (UC-enforced) but OBO can't carry the `unity-catalog` scope, so it falls
    back to the app SP, which has MANAGE. The require_admin gate is the authorization
    boundary; writes are SP-attributed in the audit trail."""
    token = request.headers.get("x-forwarded-access-token", "") or user.token
    return gateway_service.set_model_service_grant(
        body.full_name, body.principal, body.add, body.remove, user_token=token,
    )


@router.get("/endpoint-inventory")
def endpoint_inventory(user: UserInfo = Depends(get_current_user)):
    """Account-wide served-entity inventory (read-only) from
    system.serving.served_entities — all serving endpoints across every workspace in
    the metastore, not just the deploy workspace. Live management stays per-workspace."""
    return gateway_service.get_endpoint_inventory(allowed_workspace_ids=get_allowed_workspace_ids(user))


@router.get("/uag-budget-status")
def uag_budget_status(user: UserInfo = Depends(get_current_user)):
    """Read-only budget configuration inventory from the account Budgets API
    (/api/2.1/accounts/{id}/budgets): per-budget cap thresholds, enforce
    (BLOCK_USAGE) vs alert-only, filter, and AI-relevance. Fleet-wide view;
    enforcement stays platform-side. Empty when the workflow had no account
    credentials to read the (account-scoped) API."""
    return gateway_service.get_uag_budget_status(allowed_workspace_ids=get_allowed_workspace_ids(user))


# ── Budget management (write) ──────────────────────────────────────────
# These mutate account-level budgets via the account SP. They are hard-gated to
# verified account admins (require_account_admin) regardless of the app's access
# mode, and every mutation is logged with the acting user. Deletes are
# irreversible; the UI additionally requires an explicit confirmation.

class BudgetWrite(BaseModel):
    display_name: str
    # Passed through to the account Budgets API. Each alert:
    #   {time_period, trigger_type, quantity_type, quantity_threshold,
    #    action_configurations:[{action_type, target}]}
    alert_configurations: List[dict]
    filter: dict = {}


def _budget_result(result: dict):
    """Turn a service {ok/error/status} into a response, raising HTTP errors so the
    frontend sees the real status (e.g. 429 when the account is at its budget cap)."""
    if not result.get("ok"):
        raise HTTPException(status_code=result.get("status", 400),
                            detail=result.get("error", "Budget operation failed"))
    return result


@router.get("/uag-budgets/{budget_id}")
def get_uag_budget(budget_id: str, user: UserInfo = Depends(require_account_admin)):
    """Full (unflattened) budget object for the edit form. Account admin only."""
    raw = gateway_service.get_budget_raw(budget_id)
    if raw is None:
        raise HTTPException(status_code=404, detail="Budget not found or unavailable")
    return raw


@router.post("/uag-budgets")
def create_uag_budget(body: BudgetWrite, user: UserInfo = Depends(require_account_admin)):
    """Create an account budget. Account admin only. Note: accounts cap at 1000
    active budgets — a full account returns 429."""
    return _budget_result(gateway_service.create_budget(body.model_dump(), actor=user.username))


@router.put("/uag-budgets/{budget_id}")
def update_uag_budget(budget_id: str, body: BudgetWrite, user: UserInfo = Depends(require_account_admin)):
    """Update an account budget. Account admin only."""
    return _budget_result(gateway_service.update_budget(budget_id, body.model_dump(), actor=user.username))


@router.delete("/uag-budgets/{budget_id}")
def delete_uag_budget(budget_id: str, user: UserInfo = Depends(require_account_admin)):
    """Delete an account budget. Account admin only; irreversible."""
    return _budget_result(gateway_service.delete_budget(budget_id, actor=user.username))


@router.get("/uag-mcp-tools")
def uag_mcp_tools(user: UserInfo = Depends(get_current_user)):
    """Per-tool MCP activity from system.ai_gateway.usage (service_type =
    MCP_SERVICE): service name, tool, server type, calls, users."""
    return gateway_service.get_uag_mcp_tools(allowed_workspace_ids=get_allowed_workspace_ids(user))


@router.get("/unity-timeseries")
@router.get("/uag-v2-timeseries", include_in_schema=False)  # legacy path, kept for older frontends
def unity_timeseries(user: UserInfo = Depends(get_current_user)):
    """Daily Unity Gateway usage series (requests + tokens) for trend charts."""
    return gateway_service.get_unity_timeseries(allowed_workspace_ids=get_allowed_workspace_ids(user))


@router.get("/uag-coding-agents")
def uag_coding_agents(user: UserInfo = Depends(get_current_user)):
    """Coding-agent activity (Claude Code / Codex / Cursor / Gemini CLI) from
    Unity Gateway usage — requests, users, active days, tokens."""
    return gateway_service.get_uag_coding_agents(allowed_workspace_ids=get_allowed_workspace_ids(user))


@router.get("/guardrail-coverage")
def guardrail_coverage(user: UserInfo = Depends(get_current_user)):
    """Guardrail coverage/activity per endpoint from Unity Gateway
    (which endpoints are guarded, check volume, judge models). Coverage only —
    not block/mask outcomes (those need the gated UAG feature-results surface)."""
    return gateway_service.get_guardrail_coverage(allowed_workspace_ids=get_allowed_workspace_ids(user))


@router.get("/throttling")
def throttling(start_date: Optional[str] = _START, end_date: Optional[str] = _END,
               user: UserInfo = Depends(get_current_user)):
    """Throttling / reliability per endpoint from Unity Gateway usage — HTTP 429
    (rate-limited) and 5xx (server-error) counts + throttle rate over the date range
    (default the last 7 days; 30 days kept)."""
    return gateway_service.get_throttling(allowed_workspace_ids=get_allowed_workspace_ids(user),
                                          start_date=start_date, end_date=end_date)


@router.get("/fallback-routing")
def fallback_routing(start_date: Optional[str] = _START, end_date: Optional[str] = _END,
                     user: UserInfo = Depends(get_current_user)):
    """Smart-routing fallback per endpoint from Unity Gateway usage — how often routing
    fell back to a backup model, recovery rate, and backup destinations over the date
    range (default the last 7 days; 30 days kept)."""
    return gateway_service.get_fallback_routing(allowed_workspace_ids=get_allowed_workspace_ids(user),
                                                start_date=start_date, end_date=end_date)


@router.get("/usage-explorer")
def usage_explorer(
    start_date: Optional[str] = Query(None, description="YYYY-MM-DD (clamped to the 30-day fact window)"),
    end_date: Optional[str] = Query(None),
    workspace_ids: Optional[str] = Query(None, description="comma-separated; intersected with the caller's scope"),
    tag_key: Optional[str] = Query(None),
    tag_value: Optional[str] = Query(None),
    user: UserInfo = Depends(get_current_user),
):
    """Filterable Unity Gateway usage (date range, workspace, service tag) from the
    daily fact. Scoped callers see only their workspaces."""
    selected = [w.strip() for w in (workspace_ids or "").split(",") if w.strip()]
    return gateway_insights_service.get_usage_explorer(
        start_date, end_date, selected, tag_key or None, tag_value or None,
        allowed_workspace_ids=get_allowed_workspace_ids(user))


@router.get("/smart-routing")
def smart_routing(
    days: int = Query(30, ge=1, le=90, description="snapped up to 7 / 30 / 90"),
    workspace_ids: Optional[str] = Query(None, description="comma-separated; intersected with the caller's scope"),
    coding_agent: Optional[str] = Query(None),
    start_date: Optional[str] = _START,
    end_date: Optional[str] = _END,
    user: UserInfo = Depends(get_current_user),
):
    """Smart routing for coding agents: savings vs baseline, routed share, model mix.
    With start_date / end_date the range replaces `days` (90 days kept)."""
    selected = [w.strip() for w in (workspace_ids or "").split(",") if w.strip()]
    return gateway_insights_service.get_smart_routing(
        days, selected, coding_agent or None, allowed_workspace_ids=get_allowed_workspace_ids(user),
        start_date=start_date, end_date=end_date)


@router.get("/user-spend")
def user_spend(
    workspace_ids: Optional[str] = Query(None, description="comma-separated; intersected with the caller's scope"),
    user: UserInfo = Depends(get_current_user),
):
    """Per-user model spend (30d): estimated and billed, cache hit, long context, top model."""
    selected = [w.strip() for w in (workspace_ids or "").split(",") if w.strip()]
    return gateway_insights_service.get_user_spend(selected, allowed_workspace_ids=get_allowed_workspace_ids(user))


@router.get("/user-spend/detail")
def user_spend_detail(
    requester: str = Query(..., min_length=1),
    workspace_ids: Optional[str] = Query(None),
    user: UserInfo = Depends(get_current_user),
):
    """One user's model, service and workspace mix (30d), within the caller's scope."""
    selected = [w.strip() for w in (workspace_ids or "").split(",") if w.strip()]
    return gateway_insights_service.get_user_spend_detail(
        requester, selected, allowed_workspace_ids=get_allowed_workspace_ids(user))


@router.get("/daily-activity")
def daily_activity(
    start_date: Optional[str] = Query(None, description="YYYY-MM-DD (clamped to the 30-day cache)"),
    end_date: Optional[str] = Query(None),
    user: UserInfo = Depends(get_current_user),
):
    """Daily active / MCP / coding-agent users (account-wide)."""
    return gateway_insights_service.get_daily_activity(
        allowed_workspace_ids=get_allowed_workspace_ids(user), start_date=start_date, end_date=end_date)


@router.get("/coding-sessions")
def coding_sessions(
    start_date: Optional[str] = Query(None, description="YYYY-MM-DD (clamped to the 30-day cache)"),
    end_date: Optional[str] = Query(None),
    user: UserInfo = Depends(get_current_user),
):
    """Coding-agent sessions: trend, harness × surface, top sessions by estimated spend."""
    return gateway_insights_service.get_coding_sessions(
        allowed_workspace_ids=get_allowed_workspace_ids(user), start_date=start_date, end_date=end_date)


def _ws_list(workspace_ids: Optional[str]) -> List[str]:
    return [w.strip() for w in (workspace_ids or "").split(",") if w.strip()]


@router.get("/unit-economics")
def unit_economics(
    start_date: Optional[str] = Query(None), end_date: Optional[str] = Query(None),
    workspace_ids: Optional[str] = Query(None, description="comma-separated; intersected with the caller's scope"),
    user: UserInfo = Depends(get_current_user),
):
    """$ per 1M tokens / per 1k requests per Unity Gateway service, any date range."""
    return gateway_insights_service.get_unit_economics(
        start_date, end_date, _ws_list(workspace_ids), allowed_workspace_ids=get_allowed_workspace_ids(user))


@router.get("/tag-spend")
def tag_spend(
    start_date: Optional[str] = Query(None), end_date: Optional[str] = Query(None),
    grain: str = Query("day", pattern="^(day|week|month)$"),
    workspace_ids: Optional[str] = Query(None),
    tag_key: Optional[str] = Query(None), tag_value: Optional[str] = Query(None),
    user: UserInfo = Depends(get_current_user),
):
    """Billed model spend by service tag: picker options, spend per value of a key, or one
    tag's total, trend and breakdown by service, workspace and user."""
    return gateway_insights_service.get_tag_spend(
        start_date, end_date, grain, _ws_list(workspace_ids), tag_key or None, tag_value or None,
        allowed_workspace_ids=get_allowed_workspace_ids(user))


@router.get("/model-performance")
def model_performance(start_date: Optional[str] = _START, end_date: Optional[str] = _END,
                      user: UserInfo = Depends(get_current_user)):
    """Per-model latency, streaming TTFB, output tokens/sec, cache share over the date
    range (default the last 7 days; 30 days kept). Percentiles: per-day values averaged
    weighted by requests (`percentile_method`)."""
    return gateway_insights_service.get_model_performance(allowed_workspace_ids=get_allowed_workspace_ids(user),
                                                          start_date=start_date, end_date=end_date)


_GRAIN = Query("day", pattern="^(day|week|month)$")


@router.get("/performance-trend")
def performance_trend(start_date: Optional[str] = _START, end_date: Optional[str] = _END, grain: str = _GRAIN,
                      model: Optional[str] = Query(None, description="one destination model; none = all"),
                      user: UserInfo = Depends(get_current_user)):
    """Requests, error / 429 rate and latency / TTFB p50 / p95 per bucket (30 days kept).
    Account-wide: restricted for scoped callers."""
    return gateway_performance_service.get_performance_trend(
        get_allowed_workspace_ids(user), start_date, end_date, grain, model or None)


@router.get("/status-codes")
def status_codes(start_date: Optional[str] = _START, end_date: Optional[str] = _END, grain: str = _GRAIN,
                 service_type: Optional[str] = Query(
                     None, description="MODEL_SERVICE | MCP_SERVICE | MODEL_PROVIDER_SERVICE | Other; none = all"),
                 user: UserInfo = Depends(get_current_user)):
    """Requests by HTTP status class over time and by service type / model / service
    (30 days kept). Account-wide: restricted for scoped callers."""
    return gateway_performance_service.get_status_codes(
        get_allowed_workspace_ids(user), start_date, end_date, grain, service_type or None)


@router.get("/mcp-health")
def mcp_health(start_date: Optional[str] = _START, end_date: Optional[str] = _END, grain: str = _GRAIN,
               user: UserInfo = Depends(get_current_user)):
    """MCP services: requests, error / 429 rate, latency p50 / p95, top failing status
    codes and trends (30 days kept). Account-wide: restricted for scoped callers."""
    return gateway_performance_service.get_mcp_health(get_allowed_workspace_ids(user), start_date, end_date, grain)


@router.get("/coding-depth")
def coding_depth(start_date: Optional[str] = _START, end_date: Optional[str] = _END, grain: str = _GRAIN,
                 harness: Optional[str] = Query(None, description="one harness family, e.g. Claude Code; none = all"),
                 user: UserInfo = Depends(get_current_user)):
    """Coding agents in depth: KPIs, per-harness users / sessions / spend, active users over
    time, sessions by model, per-session distributions and top users (30 days kept).
    Account-wide: restricted for scoped callers."""
    return gateway_coding_service.get_coding_depth(
        get_allowed_workspace_ids(user), start_date, end_date, grain, harness or None)


@router.get("/skills")
def skills(user: UserInfo = Depends(get_current_user)):
    """Skill loads / adoption from audit (30d)."""
    return gateway_insights_service.get_skills(allowed_workspace_ids=get_allowed_workspace_ids(user))



@router.get("/migration-plan")
def migration_plan(grain: str = Query("week", pattern="^(day|week|month)$"),
                   start_date: Optional[str] = _START, end_date: Optional[str] = _END,
                   user: UserInfo = Depends(get_current_user)):
    """Migration Helper: legacy endpoints with their Unity Gateway replacement and status,
    callers to contact, and legacy vs Unity Gateway requests over time. Totals, endpoints
    and callers cover the date range (default the last 30 days; 90 days kept)."""
    return gateway_insights_service.get_migration_plan(grain, allowed_workspace_ids=get_allowed_workspace_ids(user),
                                                       start_date=start_date, end_date=end_date)


@router.get("/legacy-traffic")
def legacy_traffic(start_date: Optional[str] = _START, end_date: Optional[str] = _END,
                   user: UserInfo = Depends(get_current_user)):
    """Serving endpoints still receiving traffic outside Unity Gateway over the date
    range (default the last 30 days; 90 days kept, legacy_endpoint_traffic_daily).
    Workspace-scoped: scoped callers see only their workspaces. Feeds the Legacy tab's
    migration-readiness panel."""
    return gateway_insights_service.get_legacy_traffic(allowed_workspace_ids=get_allowed_workspace_ids(user),
                                                       start_date=start_date, end_date=end_date)


@router.get("/token-efficiency")
def token_efficiency(
    coding_agent: Optional[str] = Query(None, description="narrow to one coding harness, e.g. claude-code"),
    start_date: Optional[str] = _START,
    end_date: Optional[str] = _END,
    user: UserInfo = Depends(get_current_user),
):
    """Per-model reasoning / cache / tokens-per-request mix over the date range (default
    the last 30 days; 30 days kept, uag_token_efficiency_daily). Account-wide:
    restricted for scoped callers."""
    return gateway_insights_service.get_token_efficiency(
        coding_agent or None, allowed_workspace_ids=get_allowed_workspace_ids(user),
        start_date=start_date, end_date=end_date)


@router.get("/request-tag-coverage")
def request_tag_coverage(start_date: Optional[str] = _START, end_date: Optional[str] = _END,
                         user: UserInfo = Depends(get_current_user)):
    """Share of requests carrying request tags, per service and by tag key, over the date
    range (default the last 30 days; 30 days kept). Account-wide: restricted for scoped
    callers."""
    return gateway_insights_service.get_request_tag_coverage(
        allowed_workspace_ids=get_allowed_workspace_ids(user), start_date=start_date, end_date=end_date)


@router.get("/cost")
def gateway_cost(
    start_date: Optional[str] = Query(None), end_date: Optional[str] = Query(None),
    grain: str = Query("day", pattern="^(day|week|month)$"),
    workspace_ids: Optional[str] = Query(None, description="comma-separated; intersected with the caller's scope"),
    user: UserInfo = Depends(get_current_user),
):
    """Actual gateway spend (system.ai_gateway.cost): by token type over time, long-context
    premium, by model / creator, and the share of billed foundation-model spend it covers."""
    return gateway_insights_service.get_gateway_cost(
        start_date, end_date, grain, _ws_list(workspace_ids), allowed_workspace_ids=get_allowed_workspace_ids(user))


@router.get("/request-tag-spend")
def request_tag_spend(
    start_date: Optional[str] = Query(None), end_date: Optional[str] = Query(None),
    workspace_ids: Optional[str] = Query(None),
    tag_key: Optional[str] = Query(None),
    user: UserInfo = Depends(get_current_user),
):
    """Spend by request tag (30d): every key with its spend, or the values of one key."""
    return gateway_insights_service.get_request_tag_spend(
        start_date, end_date, _ws_list(workspace_ids), tag_key or None,
        allowed_workspace_ids=get_allowed_workspace_ids(user))


@router.get("/budget-spend")
def budget_spend(
    start_date: Optional[str] = Query(None), end_date: Optional[str] = Query(None),
    user: UserInfo = Depends(get_current_user),
):
    """Actual spend attributed to each Unity Gateway budget, with its limit."""
    return gateway_insights_service.get_budget_spend(
        start_date, end_date, allowed_workspace_ids=get_allowed_workspace_ids(user))


@router.get("/budget-denials")
def budget_denials(
    start_date: Optional[str] = Query(None), end_date: Optional[str] = Query(None),
    user: UserInfo = Depends(get_current_user),
):
    """Model calls a budget policy blocked (HTTP 403), with top requesters and services."""
    return gateway_insights_service.get_budget_denials(
        start_date, end_date, allowed_workspace_ids=get_allowed_workspace_ids(user))


@router.get("/identity-delegation")
def identity_delegation(
    start_date: Optional[str] = Query(None), end_date: Optional[str] = Query(None),
    user: UserInfo = Depends(get_current_user),
):
    """Requests an app or job principal (run_by) made on behalf of another identity (run_as)."""
    return gateway_insights_service.get_identity_delegation(
        start_date, end_date, allowed_workspace_ids=get_allowed_workspace_ids(user))


@router.get("/ai-functions")
def ai_functions(
    start_date: Optional[str] = Query(None), end_date: Optional[str] = Query(None),
    user: UserInfo = Depends(get_current_user),
):
    """AI Functions calls, failures, latency, pages parsed, billed spend and callers."""
    return gateway_insights_service.get_ai_functions(
        start_date, end_date, allowed_workspace_ids=get_allowed_workspace_ids(user))


@router.get("/users-by-source")
def users_by_source(
    start_date: Optional[str] = Query(None), end_date: Optional[str] = Query(None),
    user: UserInfo = Depends(get_current_user),
):
    """Distinct active requesters per calling source."""
    return gateway_insights_service.get_users_by_source(
        start_date, end_date, allowed_workspace_ids=get_allowed_workspace_ids(user))

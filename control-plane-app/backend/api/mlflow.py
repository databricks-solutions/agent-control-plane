"""FastAPI routes that proxy Databricks MLflow REST APIs.

When OBO is enabled (User Authorization on the app), MLflow queries run as
the logged-in user so they can see experiments across workspaces they have
access to.  Without OBO, queries fall back to the app's service principal.

Cross-workspace support: pass ``workspace_id`` query param to target a
specific remote workspace, or ``workspace_id=all`` to fan out across all
registered workspaces.  Omitting it preserves backward-compatible behaviour
(current workspace only).

Cross-workspace queries prefer the Lakebase cache (populated by the scheduled
workflow) for speed and reliability.  Live fan-out is attempted as a fallback
when the cache is empty.
"""
from fastapi import APIRouter, Depends, Query, HTTPException, Request
from typing import Optional
from backend.utils.auth import get_current_user, require_admin, UserInfo
from backend.utils.access_scope import resolve_scope, get_allowed_workspace_ids, sees_deploy_workspace, workspace_is_allowed
from backend.services import mlflow_service
from backend.database import execute_update

router = APIRouter(prefix="/mlflow", tags=["mlflow"], dependencies=[Depends(get_current_user)])


def _obo_token(request: Request) -> Optional[str]:
    """Extract OBO token from the request if present."""
    return request.headers.get("x-forwarded-access-token") or None


# ── Experiments ─────────────────────────────────────────────────

@router.get("/agent-tool-usage")
async def agent_tool_usage(user: UserInfo = Depends(get_current_user)):
    """TOOL/RETRIEVER span usage per experiment — which UC functions and vector
    indexes an agent's traces touch."""
    allowed = get_allowed_workspace_ids(user)
    return mlflow_service.get_agent_tool_usage(allowed_workspace_ids=allowed)


@router.get("/agent-eval-scores")
async def agent_eval_scores(user: UserInfo = Depends(get_current_user)):
    """MLflow-3 eval / assessment scores per experiment — how each agent's traces
    score on LLM-judge and human assessments (safety, relevance, groundedness, …)."""
    allowed = get_allowed_workspace_ids(user)
    return mlflow_service.get_agent_eval_scores(allowed_workspace_ids=allowed)


@router.get("/ai-audit")
async def ai_audit(user: UserInfo = Depends(get_current_user)):
    """Governed AI audit trail from system.access.audit (AI services only) —
    per-(service, action) activity summary + a recent-event feed."""
    allowed = get_allowed_workspace_ids(user)
    return mlflow_service.get_ai_audit(allowed_workspace_ids=allowed)


@router.get("/ai-audit/activity")
async def ai_audit_activity(
    start_date: Optional[str] = Query(None), end_date: Optional[str] = Query(None),
    grain: str = Query("day", pattern="^(day|week|month)$"),
    workspace_ids: Optional[str] = Query(None),
    user: UserInfo = Depends(get_current_user),
):
    """AI audit events per day / week / month stacked by service, plus per service ×
    action totals for the chosen dates."""
    ids = [w for w in (workspace_ids or "").split(",") if w]
    return mlflow_service.get_ai_audit_activity(start_date, end_date, grain, ids,
                                                allowed_workspace_ids=resolve_scope(user, None))


@router.get("/experiments")
async def list_experiments(
    request: Request,
    max_results: int = Query(25000, le=100000),
    workspace_id: Optional[str] = Query(None, description="Workspace ID, 'all' for all workspaces"),
    workspace_ids: Optional[str] = Query(None, description="Comma-separated workspace ids (multi-select); overrides workspace_id"),
    user: UserInfo = Depends(get_current_user),
):
    """List MLflow experiments, optionally cross-workspace."""
    try:
        token = _obo_token(request)
        ids = [w for w in (workspace_ids.split(",") if workspace_ids else []) if w]
        if ids:
            # Multi-select: intersect the requested workspaces with the caller's
            # access scope (resolve_scope(user, None) = the full allow-list).
            allowed = resolve_scope(user, None)
            return mlflow_service.get_cached_experiments(ids, max_results, allowed_workspace_ids=allowed)
        if workspace_id == "all":
            # Account-wide view — read from Lakebase cache only. The live
            # MLflow REST merge against the deploy workspace was adding
            # 1-2s of unnecessary latency (and a single point of failure)
            # while not surfacing anything the cache doesn't already have.
            allowed = resolve_scope(user, None)
            return mlflow_service.get_cached_experiments(None, max_results, allowed_workspace_ids=allowed)
        elif workspace_id:
            allowed = resolve_scope(user, workspace_id)
            return mlflow_service.get_cached_experiments(workspace_id, max_results, allowed_workspace_ids=allowed)
        else:
            # No workspace_id — this workspace's own MLflow. Live data is
            # deploy-workspace-only: a workspace admin of somewhere else
            # must not inherit the app SP's view of this workspace.
            allowed = get_allowed_workspace_ids(user)
            if allowed is not None and not sees_deploy_workspace(allowed):
                return []
            return mlflow_service.search_experiments(max_results, user_token=token)
    except HTTPException:
        raise
    except Exception as e:
        raise HTTPException(status_code=502, detail=f"MLflow API error: {e}")


@router.get("/experiments/{experiment_id}")
async def get_experiment(
    experiment_id: str,
    user: UserInfo = Depends(get_current_user),
):
    """Get a single experiment."""
    try:
        allowed = get_allowed_workspace_ids(user)
        exp = mlflow_service.get_experiment(experiment_id, allowed_workspace_ids=allowed)
        if not exp:
            raise HTTPException(status_code=404, detail="Experiment not found")
        return exp
    except HTTPException:
        raise
    except Exception as e:
        raise HTTPException(status_code=502, detail=f"MLflow API error: {e}")


# ── Runs ────────────────────────────────────────────────────────

@router.get("/runs")
async def list_runs(
    request: Request,
    experiment_ids: Optional[str] = Query(None, description="Comma-separated experiment IDs"),
    filter_string: str = Query("", description="MLflow filter string"),
    max_results: int = Query(10000, le=100000),
    workspace_id: Optional[str] = Query(None, description="Workspace ID, 'all' for all workspaces"),
    workspace_ids: Optional[str] = Query(None, description="Comma-separated workspace ids (multi-select); overrides workspace_id"),
    user: UserInfo = Depends(get_current_user),
):
    """Search MLflow runs, optionally cross-workspace."""
    try:
        token = _obo_token(request)
        exp_ids = [e.strip() for e in (experiment_ids or "").split(",") if e.strip()]
        if len(exp_ids) == 1 and (workspace_id == "all" or workspace_ids or workspace_id):
            # One experiment's runs (the Experiments drill-down): its newest runs from the
            # per-experiment Lakebase cache, live when that has none or is stale (see
            # mlflow_service.get_experiment_runs), not the account-wide "newest runs" cache.
            return mlflow_service.get_experiment_runs(
                exp_ids[0], allowed_workspace_ids=resolve_scope(user, None))
        ids = [w for w in (workspace_ids.split(",") if workspace_ids else []) if w]
        if ids:
            # Multi-select: intersect requested workspaces with the caller's scope.
            allowed = resolve_scope(user, None)
            return mlflow_service.get_cached_runs(ids, max_results, allowed_workspace_ids=allowed)
        if workspace_id == "all":
            # Read from Lakebase cache (populated by scheduled workflow)
            allowed = resolve_scope(user, None)
            return mlflow_service.get_cached_runs(None, max_results, allowed_workspace_ids=allowed)
        elif workspace_id:
            allowed = resolve_scope(user, workspace_id)
            return mlflow_service.get_cached_runs(workspace_id, max_results, allowed_workspace_ids=allowed)
        else:
            # Same-workspace live search — deploy-workspace only. Pass the
            # caller's OBO token when present so we don't fall through to the SP.
            allowed = get_allowed_workspace_ids(user)
            if allowed is not None and not sees_deploy_workspace(allowed):
                return []
            exp_list = experiment_ids.split(",") if experiment_ids else None
            return mlflow_service.search_runs(
                exp_list, filter_string, max_results, user_token=token,
            )
    except HTTPException:
        raise
    except Exception as e:
        raise HTTPException(status_code=502, detail=f"MLflow API error: {e}")


# ── Traces ──────────────────────────────────────────────────────

@router.get("/traces")
async def list_traces(
    request: Request,
    experiment_ids: Optional[str] = Query(None),
    filter_string: str = Query(""),
    max_results: int = Query(10000, le=100000),
    workspace_id: Optional[str] = Query(None, description="Workspace ID, 'all' for all workspaces"),
    workspace_ids: Optional[str] = Query(None, description="Comma-separated workspace ids (multi-select); overrides workspace_id"),
    window_days: Optional[int] = Query(None, ge=1, le=365, description="Time window in days (e.g. 7/14/30/90)"),
    user: UserInfo = Depends(get_current_user),
):
    """Search MLflow traces. All data comes from Lakebase cache (populated by
    scheduled workflow) — this route ALWAYS reads cross-workspace data (there's
    no "current workspace only" fallback like /experiments and /runs have), so
    scope is always resolved, not just when workspace_id is set."""
    try:
        ids = [w for w in (workspace_ids.split(",") if workspace_ids else []) if w]
        ws = None if (workspace_id == "all" or not workspace_id) else workspace_id
        # Multi-select ids take precedence over the single ws; either is then
        # intersected with the caller's access scope inside get_cached_traces.
        selection = ids or ws
        allowed = resolve_scope(user, None)
        return mlflow_service.get_cached_traces(selection, max_results, window_days=window_days, allowed_workspace_ids=allowed)
    except HTTPException:
        raise
    except Exception as e:
        raise HTTPException(status_code=502, detail=f"MLflow API error: {e}")


@router.get("/tool-usage")
async def tool_usage(
    start_date: Optional[str] = Query(None), end_date: Optional[str] = Query(None),
    grain: str = Query("day", pattern="^(day|week|month)$"),
    workspace_ids: Optional[str] = Query(None),
    user: UserInfo = Depends(get_current_user),
):
    """Tool & asset usage: MCP tool calls (Unity Gateway), Vector Search index queries
    and Genie conversations per period, plus span-level tool calls from traces."""
    from backend.services.tool_usage_service import get_tool_usage_overview
    ids = [w for w in (workspace_ids or "").split(",") if w]
    return get_tool_usage_overview(start_date, end_date, grain, ids, allowed_workspace_ids=resolve_scope(user, None))


@router.get("/traces-summary")
async def traces_summary(
    workspace_id: Optional[str] = Query(None),
    workspace_ids: Optional[str] = Query(None),
    window_days: Optional[int] = Query(None, ge=1, le=365),
    user: UserInfo = Depends(get_current_user),
):
    """Exact trace totals (count, OK, errors, average duration) for the same scope and
    window as /traces — that list returns only the newest rows."""
    ids = [w for w in (workspace_ids.split(",") if workspace_ids else []) if w]
    ws = None if (workspace_id == "all" or not workspace_id) else workspace_id
    return mlflow_service.get_traces_summary(ids or ws, window_days, allowed_workspace_ids=resolve_scope(user, None))


@router.get("/traces/{request_id:path}")
async def get_trace_detail(
    request_id: str,
    request: Request,
    workspace_id: Optional[str] = Query(None, description="Workspace ID for cross-workspace trace lookup"),
    user: UserInfo = Depends(get_current_user),
):
    """Get full trace detail with parsed metadata."""
    try:
        token = _obo_token(request)
        allowed = get_allowed_workspace_ids(user)
        if workspace_id and token:
            detail = mlflow_service.get_trace_detail_for_workspace(
                request_id, workspace_id, user_token=token,
                allowed_workspace_ids=allowed,
            )
        else:
            detail = mlflow_service.get_trace_detail(
                request_id, user_token=token,
                allowed_workspace_ids=allowed,
            )
        if not detail:
            raise HTTPException(status_code=404, detail="Trace not found")
        return detail
    except HTTPException:
        raise
    except Exception as e:
        raise HTTPException(status_code=502, detail=f"MLflow API error: {e}")


# ── Models ──────────────────────────────────────────────────────

@router.get("/models")
async def list_models(
    request: Request,
    max_results: int = Query(500, le=10000),
    workspace_id: Optional[str] = Query(None, description="Workspace ID, 'all' for all workspaces"),
    user: UserInfo = Depends(get_current_user),
):
    """UC registered models from the Lakebase cache (populated by the discovery
    workflow). Reads the cache instead of a live REST search on every load; the
    live search now only runs in the discovery workflow. Same row shape as before."""
    try:
        allowed = get_allowed_workspace_ids(user)
        cached = mlflow_service.get_cached_models(max_results, allowed_workspace_ids=allowed)
        # None = cache table absent (never synced) → one-off live fallback so the
        # tab isn't empty before the first discovery run. A real empty list (0
        # models in the workspace, OR a restricted caller with none in scope) is
        # returned as-is, so we don't hit the live API on every load.
        if cached is None:
            if allowed is not None and not sees_deploy_workspace(allowed):
                return []
            return mlflow_service.search_registered_models(max_results)
        return cached
    except HTTPException:
        raise
    except Exception as e:
        raise HTTPException(status_code=502, detail=f"MLflow API error: {e}")


@router.get("/models/{name:path}/versions")
async def list_model_versions(
    name: str,
    max_results: int = Query(20, le=100),
    user: UserInfo = Depends(get_current_user),
):
    """Versions for a registered model, from the Lakebase cache (populated by the
    discovery workflow). Reads the cache instead of a live REST search on every
    model expand; the live search now only runs in the discovery workflow.

    Cache-first with a one-off live fallback only when the cache table is ABSENT
    (never synced) — a real empty list (a model with no cached versions) is
    returned as-is, so we don't hit the live API on every expand."""
    try:
        allowed = get_allowed_workspace_ids(user)
        cached = mlflow_service.get_cached_model_versions(name, max_results, allowed_workspace_ids=allowed)
        if cached is None:
            if allowed is not None and not sees_deploy_workspace(allowed):
                return []
            return mlflow_service.search_model_versions(name, max_results)
        return cached
    except Exception as e:
        raise HTTPException(status_code=502, detail=f"MLflow API error: {e}")


# ── Cross-workspace: metadata & cache ───────────────────────────

@router.get("/workspaces")
async def list_observability_workspaces(user: UserInfo = Depends(get_current_user)):
    """Return workspaces that have cached MLflow observability data, scoped to
    the caller's workspace access (feeds this page's workspace picker)."""
    try:
        allowed = get_allowed_workspace_ids(user)
        return mlflow_service.get_observability_workspaces(allowed_workspace_ids=allowed)
    except Exception as e:
        raise HTTPException(status_code=502, detail=f"MLflow API error: {e}")


@router.get("/workspace-hosts")
async def list_workspace_hosts(user: UserInfo = Depends(get_current_user)):
    """Return the workspace_id → host URL map from the registry, scoped to the
    caller's workspace access.

    Used by the frontend to build "Open in MLflow" links that route to the
    correct workspace, not the deploy workspace.
    """
    try:
        from backend.services.workspace_registry import get_all_workspace_hosts
        hosts = get_all_workspace_hosts()
        allowed = get_allowed_workspace_ids(user)
        if allowed is None:
            return hosts
        return {ws_id: host for ws_id, host in hosts.items() if ws_id in allowed}
    except Exception as e:
        raise HTTPException(status_code=502, detail=f"Workspace registry error: {e}")


@router.get("/workspace-directory")
async def list_workspace_directory():
    """Return workspace_id → {host, name, deployment_name} from the Lakebase
    registry (cached; no live query). Powers human-readable, searchable labels in
    the workspace picker so a workspace can be found by name instead of a numeric id.
    """
    try:
        from backend.services.workspace_registry import get_workspace_directory
        return get_workspace_directory()
    except Exception as e:
        raise HTTPException(status_code=502, detail=f"Workspace directory error: {e}")


@router.post("/refresh-cache")
async def refresh_cache(request: Request, user: UserInfo = Depends(require_admin)):
    """Trigger a cross-workspace observability cache refresh via system tables.

    This is the only path that queries system.mlflow.* from the app.
    Regular page loads read from Lakebase cache (populated by the scheduled workflow).
    """
    try:
        counts = {"experiments": 0, "runs": 0}

        # Query system tables and upsert to Lakebase cache
        experiments = mlflow_service.search_experiments_system_tables(5000)
        if experiments:
            for exp in experiments:
                try:
                    execute_update(
                        """INSERT INTO observability_experiments
                           (experiment_id, workspace_id, name, lifecycle_stage, last_update_time, artifact_location, data_source, last_synced)
                           VALUES (%s, %s, %s, %s, %s, %s, %s, NOW())
                           ON CONFLICT (workspace_id, experiment_id) DO UPDATE SET
                               name = EXCLUDED.name, lifecycle_stage = EXCLUDED.lifecycle_stage,
                               last_update_time = EXCLUDED.last_update_time, artifact_location = EXCLUDED.artifact_location,
                               data_source = EXCLUDED.data_source, last_synced = NOW()""",
                        (exp.get("experiment_id"), exp.get("workspace_id"), exp.get("name"),
                         exp.get("lifecycle_stage"), int(exp.get("last_update_time") or 0),
                         exp.get("artifact_location"), exp.get("data_source", "system_table")),
                    )
                    counts["experiments"] += 1
                except Exception:
                    pass

        runs = mlflow_service.search_runs_system_tables(5000)
        if runs:
            for r in runs:
                try:
                    execute_update(
                        """INSERT INTO observability_runs
                           (run_id, workspace_id, experiment_id, status, start_time, end_time, user_id, run_name, data_source, last_synced)
                           VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, NOW())
                           ON CONFLICT (workspace_id, run_id) DO UPDATE SET
                               experiment_id = EXCLUDED.experiment_id, status = EXCLUDED.status,
                               start_time = EXCLUDED.start_time, end_time = EXCLUDED.end_time,
                               user_id = EXCLUDED.user_id, run_name = EXCLUDED.run_name,
                               data_source = EXCLUDED.data_source, last_synced = NOW()""",
                        (r.get("run_id"), r.get("workspace_id"), r.get("experiment_id"),
                         r.get("status"), int(r.get("start_time") or 0),
                         int(r.get("end_time") or 0) if r.get("end_time") else None,
                         r.get("user_id"), r.get("run_name"), r.get("data_source", "system_table")),
                    )
                    counts["runs"] += 1
                except Exception:
                    pass

        return {"status": "ok", "cached": counts}
    except Exception as e:
        raise HTTPException(status_code=502, detail=f"Cache refresh error: {e}")

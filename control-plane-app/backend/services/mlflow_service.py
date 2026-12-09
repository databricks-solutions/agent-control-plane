"""Service that proxies MLflow / Databricks REST API calls.

Uses the Databricks SDK ApiClient (auto-authenticated) when running inside a
Databricks App, and falls back to raw httpx + static PAT for local dev.

Cross-workspace support: when a workspace_id is provided, the service resolves
the host URL via workspace_registry and makes OBO calls against the remote
workspace.  The fan-out for "all workspaces" uses ThreadPoolExecutor for
parallel requests.
"""
import json
import json as _json
import re
import httpx
from concurrent.futures import ThreadPoolExecutor, as_completed
from typing import List, Dict, Any, Optional
from backend.config import (
    _get_workspace_client,
    get_databricks_host,
    get_databricks_headers,
    find_serverless_warehouse_id,
)
from backend.database import execute_query, execute_update, execute_many
from backend.utils.access_scope import NoAccess, resolve_ws_ids, sees_deploy_workspace, workspace_is_allowed

import logging

logger = logging.getLogger(__name__)

_TIMEOUT = 15.0
_FANOUT_WORKERS = 5
_FANOUT_TIMEOUT = 20.0
_SQL_POLL_INTERVAL = 3
_SQL_POLL_MAX = 20


# ── Lakebase DDL for observability cache ──────────────────────────

def ensure_observability_tables():
    """Create observability cache tables in Lakebase."""
    ddl_statements = [
        """
        CREATE TABLE IF NOT EXISTS observability_traces (
            request_id         TEXT NOT NULL,
            workspace_id       TEXT NOT NULL,
            experiment_id      TEXT,
            trace_name         TEXT,
            state              TEXT,
            request_time       TEXT,
            execution_duration BIGINT,
            user_message       TEXT,
            response_preview   TEXT,
            token_usage        JSONB,
            model_id           TEXT,
            session_id         TEXT,
            trace_user         TEXT,
            source             TEXT,
            tags               JSONB,
            data_source        TEXT DEFAULT 'rest_api',
            last_synced        TIMESTAMP WITH TIME ZONE DEFAULT NOW(),
            PRIMARY KEY (workspace_id, request_id)
        )
        """,
        "CREATE INDEX IF NOT EXISTS idx_ot_ws   ON observability_traces (workspace_id)",
        "CREATE INDEX IF NOT EXISTS idx_ot_time ON observability_traces (request_time DESC)",
        """
        CREATE TABLE IF NOT EXISTS observability_experiments (
            experiment_id      TEXT NOT NULL,
            workspace_id       TEXT NOT NULL,
            name               TEXT,
            lifecycle_stage    TEXT,
            last_update_time   BIGINT,
            artifact_location  TEXT,
            data_source        TEXT DEFAULT 'system_table',
            last_synced        TIMESTAMP WITH TIME ZONE DEFAULT NOW(),
            PRIMARY KEY (workspace_id, experiment_id)
        )
        """,
        "CREATE INDEX IF NOT EXISTS idx_oe_ws ON observability_experiments (workspace_id)",
        """
        CREATE TABLE IF NOT EXISTS observability_runs (
            run_id             TEXT NOT NULL,
            workspace_id       TEXT NOT NULL,
            experiment_id      TEXT,
            status             TEXT,
            start_time         BIGINT,
            end_time           BIGINT,
            user_id            TEXT,
            run_name           TEXT,
            tags               JSONB,
            params             JSONB,
            metrics            JSONB,
            data_source        TEXT DEFAULT 'system_table',
            last_synced        TIMESTAMP WITH TIME ZONE DEFAULT NOW(),
            PRIMARY KEY (workspace_id, run_id)
        )
        """,
        "CREATE INDEX IF NOT EXISTS idx_or_ws ON observability_runs (workspace_id)",
        """
        CREATE TABLE IF NOT EXISTS observability_trace_details (
            workspace_id   TEXT NOT NULL,
            request_id     TEXT NOT NULL,
            experiment_id  TEXT,
            trace_info     JSONB,
            trace_data     JSONB,
            request_raw    TEXT,
            response_raw   TEXT,
            size_bytes     INTEGER,
            source_type    TEXT,
            cached_at      TIMESTAMP WITH TIME ZONE DEFAULT NOW(),
            PRIMARY KEY (workspace_id, request_id)
        )
        """,
        "CREATE INDEX IF NOT EXISTS idx_otd_ws     ON observability_trace_details (workspace_id)",
        "CREATE INDEX IF NOT EXISTS idx_otd_cached ON observability_trace_details (cached_at DESC)",
        # Add columns to existing tables (idempotent)
        "ALTER TABLE observability_experiments ADD COLUMN IF NOT EXISTS data_source TEXT DEFAULT 'system_table'",
        "ALTER TABLE observability_experiments ADD COLUMN IF NOT EXISTS tags JSONB",
        "ALTER TABLE observability_runs ADD COLUMN IF NOT EXISTS tags JSONB",
        "ALTER TABLE observability_runs ADD COLUMN IF NOT EXISTS params JSONB",
        "ALTER TABLE observability_runs ADD COLUMN IF NOT EXISTS metrics JSONB",
        "ALTER TABLE observability_runs ADD COLUMN IF NOT EXISTS data_source TEXT DEFAULT 'system_table'",
        "ALTER TABLE observability_traces ADD COLUMN IF NOT EXISTS data_source TEXT DEFAULT 'rest_api'",
    ]
    for stmt in ddl_statements:
        try:
            execute_update(stmt)
        except Exception as exc:
            logger.warning("Observability DDL warning: %s", exc)
    logger.info("Observability cache tables ensured")


# ── System table SQL execution ─────────────────────────────────

def _execute_system_sql(sql: str) -> List[Dict[str, Any]]:
    """Execute SQL against Databricks system tables via the SQL Statements API.

    Same pattern as billing_service._execute_system_sql: SDK-first with httpx
    fallback, async polling for long-running statements.
    """
    import time

    wh_id = find_serverless_warehouse_id()
    if not wh_id:
        logger.warning("No SQL warehouse found for system table query")
        return []

    path = "/api/2.0/sql/statements"
    body = {
        "warehouse_id": wh_id,
        "statement": sql,
        "wait_timeout": "50s",
        "disposition": "INLINE",
        "format": "JSON_ARRAY",
    }

    w = _get_workspace_client()
    resp_json: Optional[dict] = None
    if w:
        try:
            resp_json = w.api_client.do("POST", path, body=body)
        except Exception as exc:
            logger.warning("SDK SQL exec failed: %s", exc)

    if resp_json is None:
        base = get_databricks_host()
        if not base:
            return []
        try:
            resp = httpx.post(
                f"{base}{path}",
                headers=get_databricks_headers(),
                json=body,
                timeout=_TIMEOUT,
            )
            resp.raise_for_status()
            resp_json = resp.json()
        except Exception as exc:
            logger.warning("httpx SQL exec failed: %s", exc)
            return []

    if not resp_json:
        return []

    status = resp_json.get("status", {}).get("state", "")
    statement_id = resp_json.get("statement_id", "")

    # Poll if the statement is still running
    if status in ("PENDING", "RUNNING") and statement_id:
        poll_path = f"/api/2.0/sql/statements/{statement_id}"
        for attempt in range(_SQL_POLL_MAX):
            time.sleep(_SQL_POLL_INTERVAL)
            try:
                if w:
                    resp_json = w.api_client.do("GET", poll_path)
                else:
                    base = get_databricks_host()
                    r = httpx.get(
                        f"{base}{poll_path}",
                        headers=get_databricks_headers(),
                        timeout=_TIMEOUT,
                    )
                    r.raise_for_status()
                    resp_json = r.json()
            except Exception as exc:
                logger.warning("Poll attempt %s failed: %s", attempt + 1, exc)
                continue
            status = resp_json.get("status", {}).get("state", "")
            if status not in ("PENDING", "RUNNING"):
                break
        else:
            logger.warning("Statement %s timed out", statement_id)
            return []

    if status != "SUCCEEDED":
        err = resp_json.get("status", {}).get("error", {})
        logger.warning("SQL status: %s — %s", status, err.get('message', ''))
        return []

    manifest = resp_json.get("manifest", {})
    columns = [c["name"] for c in manifest.get("schema", {}).get("columns", [])]
    data_array = resp_json.get("result", {}).get("data_array", [])
    return [dict(zip(columns, row)) for row in data_array]


# ── System table queries (cross-workspace) ─────────────────────

def _experiment_names(exp_ids) -> Dict[str, str]:
    """Resolve experiment_id → name from observability_experiments. Best-effort;
    returns {} on any error or empty input. Shared by the per-experiment rollup
    endpoints (tool usage, eval scores)."""
    names: Dict[str, str] = {}
    ids = {e for e in exp_ids if e}
    if not ids:
        return names
    try:
        placeholders = ",".join("%s" for _ in ids)
        for e in execute_query(
            f"SELECT experiment_id, name FROM observability_experiments "
            f"WHERE name IS NOT NULL AND experiment_id IN ({placeholders})",
            tuple(ids),
        ):
            names.setdefault(e.get("experiment_id"), e.get("name"))
    except Exception:
        pass
    return names


def get_agent_tool_usage(allowed_workspace_ids: Optional[List[str]] = None) -> Dict[str, Any]:
    """TOOL/RETRIEVER span usage rolled up per experiment (from `agent_tool_usage`,
    produced by 07_discover_uc_otel_traces). Answers what UC functions and vector
    indexes an agent's traces touch.

    Grain is EXPERIMENT — agent traces live under MLflow experiments and the app
    has no experiment→discovered-agent mapping yet. Degrades to empty when the
    table is unsynced or no traced agents exist.

    ``agent_tool_usage`` has no workspace_id column (account-wide rollup), so a
    scoped (non-account-admin) caller cannot be safely filtered — suppress
    rather than leak cross-workspace tool usage to someone restricted to
    specific workspaces.
    """
    empty: Dict[str, Any] = {"totals": {}, "rows": []}
    if allowed_workspace_ids is not None:
        return empty
    try:
        rows = execute_query(
            """SELECT experiment_id, tool_name, span_type, call_count, trace_count, last_seen
               FROM agent_tool_usage ORDER BY call_count DESC LIMIT 1000"""
        )
    except Exception as exc:
        logger.warning("agent_tool_usage not available: %s", exc)
        return empty
    if not rows:
        return empty

    names = _experiment_names(r.get("experiment_id") for r in rows)

    def _i(r, k):
        return int(r.get(k) or 0)

    def _asset(name: str, span_type: str) -> str:
        # TOOL span names arrive as catalog__schema__function (MLflow sanitizes the UC
        # FQN's dots to '__'). Only reverse when it's exactly that 3-part shape — a
        # blanket replace would mangle tools like `search__web` or a UC name with '__'.
        if span_type == "TOOL" and name:
            parts = name.split("__")
            if len(parts) == 3 and all(parts):
                return ".".join(parts)
        return name or ""

    out = [
        {
            "experiment_id": r.get("experiment_id") or "",
            "experiment_name": names.get(r.get("experiment_id")) or "",
            "asset": _asset(r.get("tool_name"), r.get("span_type") or ""),
            "span_type": r.get("span_type") or "",
            "call_count": _i(r, "call_count"),
            "trace_count": _i(r, "trace_count"),
            "last_seen": r.get("last_seen") or "",
        }
        for r in rows
    ]
    return {
        "totals": {
            "experiments": len({r["experiment_id"] for r in out if r["experiment_id"]}),
            # distinct assets, not rollup rows (one tool used in N experiments == 1 tool)
            "tools": len({r["asset"] for r in out if r["span_type"] == "TOOL"}),
            "retrievers": len({r["asset"] for r in out if r["span_type"] == "RETRIEVER"}),
            "calls": sum(r["call_count"] for r in out),
        },
        "rows": out,
    }


def get_agent_eval_scores(allowed_workspace_ids: Optional[List[str]] = None) -> Dict[str, Any]:
    """MLflow-3 online-eval / labeled assessments rolled up per experiment (from
    `agent_eval_scores`, produced by 07_discover_uc_otel_traces). Answers how each
    agent's traces score on judges/human labels (safety, relevance, groundedness, …).

    Grain is EXPERIMENT — same caveat as get_agent_tool_usage (no experiment→agent
    mapping yet). Degrades to empty when the table is unsynced or no eval'd traces
    exist.

    No workspace_id column here either — suppressed for scoped callers, same
    reasoning as get_agent_tool_usage.
    """
    empty: Dict[str, Any] = {"totals": {}, "rows": []}
    if allowed_workspace_ids is not None:
        return empty
    try:
        rows = execute_query(
            """SELECT experiment_id, scorer_name, source_type, assessment_count,
                      pass_count, fail_count, pass_rate, last_seen
               FROM agent_eval_scores ORDER BY assessment_count DESC LIMIT 1000"""
        )
    except Exception as exc:
        logger.warning("agent_eval_scores not available: %s", exc)
        return empty
    if not rows:
        return empty

    names = _experiment_names(r.get("experiment_id") for r in rows)

    def _i(r, k):
        return int(r.get(k) or 0)

    out = []
    for r in rows:
        pr = r.get("pass_rate")
        out.append({
            "experiment_id": r.get("experiment_id") or "",
            "experiment_name": names.get(r.get("experiment_id")) or "",
            "scorer_name": r.get("scorer_name") or "",
            "source_type": r.get("source_type") or "",
            "assessment_count": _i(r, "assessment_count"),
            "pass_count": _i(r, "pass_count"),
            "fail_count": _i(r, "fail_count"),
            # pass_rate is null for scorers with no yes/no verdicts (e.g. numeric feedback)
            "pass_rate": float(pr) if pr is not None else None,
            "last_seen": r.get("last_seen") or "",
        })

    # Totals come from an UNBOUNDED aggregate, not the LIMIT 1000 row window above,
    # so KPI cards stay accurate (and the blended pass-rate stays a true global rate)
    # even when there are more than 1000 (experiment, scorer, source_type) combos.
    totals: Dict[str, Any] = {"experiments": 0, "scorers": 0, "assessments": 0, "pass_rate": None}
    try:
        agg = execute_query(
            """SELECT COUNT(DISTINCT experiment_id)            AS experiments,
                      COUNT(DISTINCT scorer_name)              AS scorers,
                      COALESCE(SUM(assessment_count), 0)       AS assessments,
                      COALESCE(SUM(pass_count), 0)             AS pass_sum,
                      COALESCE(SUM(pass_count + fail_count), 0) AS verdict_sum
               FROM agent_eval_scores"""
        )
        a = agg[0] if agg else {}
        verdicts = int(a.get("verdict_sum") or 0)
        totals = {
            "experiments": int(a.get("experiments") or 0),
            "scorers": int(a.get("scorers") or 0),
            "assessments": int(a.get("assessments") or 0),
            "pass_rate": (int(a.get("pass_sum") or 0) / verdicts) if verdicts > 0 else None,
        }
    except Exception:
        pass

    return {"totals": totals, "rows": out}


def get_ai_audit(allowed_workspace_ids: Optional[List[str]] = None) -> Dict[str, Any]:
    """Governed AI audit trail from `ai_audit_summary` + `ai_audit_recent`
    (produced by 07_discover_uc_otel_traces from system.access.audit, restricted
    to AI service_names). Returns a per-(service, action) summary + a recent-event
    feed. Account-wide (audit is account-level). Degrades to empty when the tables
    are unsynced or audit wasn't readable at the discovery principal's scope.

    ``ai_audit_summary`` (the KPI/summary rollup) has no workspace_id column —
    it's aggregated account-wide by design — so it can't be safely filtered
    for a scoped caller. Suppressed entirely rather than partially filtered.
    """
    empty: Dict[str, Any] = {"totals": {}, "summary": [], "recent": []}
    if allowed_workspace_ids is not None:
        return empty
    try:
        summary = execute_query(
            """SELECT service_name, action_name, event_count, actor_count,
                      error_count, workspace_count, last_seen
               FROM ai_audit_summary ORDER BY event_count DESC LIMIT 500"""
        )
    except Exception as exc:
        logger.warning("ai_audit_summary not available: %s", exc)
        return empty
    if not summary:
        return empty

    try:
        # LIMIT matches the frontend render cap (200) — no over-fetch. source_ip
        # is intentionally not selected (account-wide PII with no UI consumer).
        recent = execute_query(
            """SELECT event_time, service_name, action_name, actor, status_code,
                      workspace_id
               FROM ai_audit_recent ORDER BY event_time DESC LIMIT 200"""
        )
    except Exception:
        recent = []

    def _i(r, k):
        return int(r.get(k) or 0)

    summary_out = [
        {
            "service_name": r.get("service_name", ""),
            "action_name": r.get("action_name", ""),
            "event_count": _i(r, "event_count"),
            "actor_count": _i(r, "actor_count"),
            "error_count": _i(r, "error_count"),
            "workspace_count": _i(r, "workspace_count"),
            "last_seen": r.get("last_seen") or "",
        }
        for r in summary
    ]

    # Totals from an UNBOUNDED aggregate (not summed over the LIMIT-500 window
    # above), so KPI cards stay accurate past 500 (service, action) combos —
    # matching the get_agent_eval_scores pattern.
    totals: Dict[str, Any] = {"services": 0, "actions": 0, "events": 0, "errors": 0}
    try:
        agg = execute_query(
            """SELECT COUNT(DISTINCT service_name)   AS services,
                      COUNT(*)                        AS actions,
                      COALESCE(SUM(event_count), 0)   AS events,
                      COALESCE(SUM(error_count), 0)   AS errors
               FROM ai_audit_summary"""
        )
        a = agg[0] if agg else {}
        totals = {
            "services": int(a.get("services") or 0),
            "actions": int(a.get("actions") or 0),
            "events": int(a.get("events") or 0),
            "errors": int(a.get("errors") or 0),
        }
    except Exception:
        pass

    return {
        "totals": totals,
        "summary": summary_out,
        "recent": [dict(r) for r in recent],
    }


def search_experiments_system_tables(max_results: int = 5000) -> List[Dict[str, Any]]:
    """Query system.mlflow.experiments_latest for cross-workspace experiments.

    Schema: account_id, update_time, delete_time, workspace_id, experiment_id, name, create_time
    """
    sql = f"""
    SELECT
        CAST(experiment_id AS STRING) AS experiment_id,
        CAST(workspace_id AS STRING) AS workspace_id,
        name,
        CASE WHEN delete_time IS NULL THEN 'active' ELSE 'deleted' END AS lifecycle_stage,
        CAST(UNIX_TIMESTAMP(COALESCE(update_time, create_time)) * 1000 AS BIGINT) AS last_update_time,
        'system_table' AS data_source
    FROM system.mlflow.experiments_latest
    WHERE delete_time IS NULL
    ORDER BY COALESCE(update_time, create_time) DESC
    LIMIT {int(max_results)}
    """
    rows = _execute_system_sql(sql)
    logger.info("system.mlflow.experiments_latest: %s experiments", len(rows))
    return rows


def search_runs_system_tables(max_results: int = 5000) -> List[Dict[str, Any]]:
    """Query system.mlflow.runs_latest for cross-workspace runs.

    Schema: account_id, update_time, delete_time, workspace_id, run_id, experiment_id,
            created_by, start_time, end_time, run_name, status, params, tags, aggregated_metrics
    """
    sql = f"""
    SELECT
        run_id,
        CAST(experiment_id AS STRING) AS experiment_id,
        CAST(workspace_id AS STRING) AS workspace_id,
        status,
        CAST(UNIX_TIMESTAMP(start_time) * 1000 AS BIGINT) AS start_time,
        CAST(UNIX_TIMESTAMP(end_time) * 1000 AS BIGINT) AS end_time,
        created_by AS user_id,
        run_name,
        TO_JSON(tags) AS tags,
        TO_JSON(params) AS params,
        TO_JSON(aggregated_metrics) AS metrics,
        'system_table' AS data_source
    FROM system.mlflow.runs_latest
    WHERE delete_time IS NULL
    ORDER BY start_time DESC
    LIMIT {int(max_results)}
    """
    rows = _execute_system_sql(sql)
    # Parse JSON string fields back to dicts/lists
    for r in rows:
        for field in ("tags", "params", "metrics"):
            if isinstance(r.get(field), str):
                try:
                    r[field] = _json.loads(r[field])
                except Exception:
                    pass
    logger.info("system.mlflow.runs_latest: %s runs", len(rows))
    return rows


# ── HTTP helpers (SDK first, httpx fallback) ─────────────────────

def _sdk_get(path: str, query: Optional[dict] = None) -> Optional[dict]:
    """GET via the Databricks SDK ApiClient (handles auth automatically)."""
    w = _get_workspace_client()
    if w is None:
        return None
    try:
        return w.api_client.do("GET", path, query=query)
    except Exception as exc:
        logger.warning("SDK GET %s failed: %s", path, exc)
        return None


def _sdk_post(path: str, body: Optional[dict] = None) -> Optional[dict]:
    """POST via the Databricks SDK ApiClient."""
    w = _get_workspace_client()
    if w is None:
        return None
    try:
        return w.api_client.do("POST", path, body=body)
    except Exception as exc:
        logger.warning("SDK POST %s failed: %s", path, exc)
        return None


def _httpx_get(path: str, params: Optional[dict] = None) -> Optional[dict]:
    """GET via raw httpx + PAT (local dev fallback)."""
    base = get_databricks_host()
    if not base:
        return None
    try:
        resp = httpx.get(
            f"{base}{path}", headers=get_databricks_headers(),
            params=params, timeout=_TIMEOUT,
        )
        resp.raise_for_status()
        return resp.json()
    except Exception as exc:
        logger.warning("httpx GET %s failed: %s", path, exc)
        return None


def _httpx_post(path: str, body: Optional[dict] = None) -> Optional[dict]:
    """POST via raw httpx + PAT (local dev fallback)."""
    base = get_databricks_host()
    if not base:
        return None
    try:
        resp = httpx.post(
            f"{base}{path}", headers=get_databricks_headers(),
            json=body, timeout=_TIMEOUT,
        )
        resp.raise_for_status()
        return resp.json()
    except Exception as exc:
        logger.warning("httpx POST %s failed: %s", path, exc)
        return None


def _get(path: str, query: Optional[dict] = None, *, user_token: Optional[str] = None) -> dict:
    """GET with OBO-first, SDK-fallback, httpx-fallback.  Returns {} on total failure.

    If *user_token* is provided (OBO), tries the user's token first.
    On failure (e.g. 403 scope mismatch), falls back to the app SP.
    """
    if user_token:
        result = _obo_get(path, query, user_token)
        if result is not None:
            return result
        # OBO failed (scope missing?) — fall back to SP
    result = _sdk_get(path, query)
    if result is not None:
        return result
    return _httpx_get(path, query) or {}


def _post(path: str, body: Optional[dict] = None, *, user_token: Optional[str] = None) -> dict:
    """POST with OBO-first, SDK-fallback, httpx-fallback.  Returns {} on total failure."""
    if user_token:
        result = _obo_post(path, body, user_token)
        if result is not None:
            return result
        # OBO failed — fall back to SP
    result = _sdk_post(path, body)
    if result is not None:
        return result
    return _httpx_post(path, body) or {}


def _obo_get(path: str, params: Optional[dict], token: str, base_url: Optional[str] = None) -> Optional[dict]:
    """GET using the user's OBO token.  *base_url* overrides the default host (for cross-workspace)."""
    base = base_url or get_databricks_host()
    if not base:
        return None
    try:
        resp = httpx.get(
            f"{base}{path}",
            headers={"Authorization": f"Bearer {token}", "Content-Type": "application/json"},
            params=params, timeout=_TIMEOUT,
        )
        resp.raise_for_status()
        return resp.json()
    except Exception as exc:
        logger.warning("OBO GET %s%s failed: %s", base, path, exc)
        return None


def _obo_post(path: str, body: Optional[dict], token: str, base_url: Optional[str] = None) -> Optional[dict]:
    """POST using the user's OBO token.  *base_url* overrides the default host (for cross-workspace)."""
    base = base_url or get_databricks_host()
    if not base:
        return None
    try:
        resp = httpx.post(
            f"{base}{path}",
            headers={"Authorization": f"Bearer {token}", "Content-Type": "application/json"},
            json=body, timeout=_TIMEOUT,
        )
        resp.raise_for_status()
        return resp.json()
    except Exception as exc:
        logger.warning("OBO POST %s%s failed: %s", base, path, exc)
        return None


# ── helpers ─────────────────────────────────────────────────────

def _all_experiment_ids(user_token: Optional[str] = None) -> List[str]:
    """Return all experiment ids in the workspace."""
    exps = search_experiments(200, user_token=user_token)
    return [e["experiment_id"] for e in exps if e.get("experiment_id")]


# ── Experiments ─────────────────────────────────────────────────

def search_experiments(max_results: int = 50, *, user_token: Optional[str] = None) -> List[Dict[str, Any]]:
    """Search MLflow experiments, ordered by most recently updated first."""
    data = _post("/api/2.0/mlflow/experiments/search", {
        "max_results": max_results,
        "order_by": ["last_update_time DESC"],
    }, user_token=user_token)
    return data.get("experiments", [])


def get_experiment(
    experiment_id: str,
    allowed_workspace_ids: Optional[List[str]] = None,
) -> Optional[Dict[str, Any]]:
    """Get a single experiment by ID."""
    try:
        rows = execute_query(
            "SELECT workspace_id FROM observability_experiments WHERE experiment_id = %s LIMIT 1",
            (experiment_id,),
        )
    except Exception:
        rows = []
    if rows:
        if not workspace_is_allowed(rows[0].get("workspace_id"), allowed_workspace_ids):
            return None
    elif allowed_workspace_ids is not None and not sees_deploy_workspace(allowed_workspace_ids):
        return None
    data = _get("/api/2.0/mlflow/experiments/get", {"experiment_id": experiment_id})
    return data.get("experiment")


# ── Runs (evaluation runs live here) ───────────────────────────

def search_runs(
    experiment_ids: Optional[List[str]] = None,
    filter_string: str = "",
    max_results: int = 50,
    order_by: Optional[List[str]] = None,
    user_token: Optional[str] = None,
) -> List[Dict[str, Any]]:
    """Search MLflow runs across experiments."""
    body: Dict[str, Any] = {"max_results": max_results}
    body["experiment_ids"] = experiment_ids or _all_experiment_ids(user_token=user_token)
    if filter_string:
        body["filter"] = filter_string
    body["order_by"] = order_by or ["start_time DESC"]
    data = _post("/api/2.0/mlflow/runs/search", body, user_token=user_token)
    return data.get("runs", [])


# ── Traces ──────────────────────────────────────────────────────

def search_traces(
    experiment_ids: Optional[List[str]] = None,
    max_results: int = 50,
    filter_string: str = "",
    order_by: Optional[List[str]] = None,
    *,
    user_token: Optional[str] = None,
) -> List[Dict[str, Any]]:
    """Search MLflow traces.  Auto-discovers experiment_ids if omitted."""
    ids = experiment_ids or _all_experiment_ids(user_token=user_token)
    if not ids:
        return []

    all_traces: List[Dict[str, Any]] = []
    for eid in ids:
        params: Dict[str, Any] = {
            "experiment_ids": eid,
            "max_results": max_results,
        }
        if filter_string:
            params["filter"] = filter_string
        if order_by:
            params["order_by"] = order_by

        data = _get("/api/2.0/mlflow/traces", params, user_token=user_token)
        for trace in data.get("traces", []):
            # Ensure experiment_id is always available at the top level
            if "experiment_id" not in trace:
                trace["experiment_id"] = eid
            all_traces.append(trace)

    # Sort by timestamp descending
    all_traces.sort(
        key=lambda t: t.get("timestamp_ms") or t.get("info", {}).get("timestamp_ms", 0),
        reverse=True,
    )
    return all_traces[:max_results]


# ── Registered Models (Unity Catalog) ──────────────────────────

def search_registered_models(max_results: int = 100) -> List[Dict[str, Any]]:
    """Search UC registered models."""
    data = _get(
        "/api/2.0/mlflow/unity-catalog/registered-models/search",
        {"max_results": max_results},
    )
    return data.get("registered_models", [])


def search_model_versions(
    name: str, max_results: int = 20
) -> List[Dict[str, Any]]:
    """Search versions for a registered model."""
    # Escape single quotes so a model name with an apostrophe can't break the filter.
    name_esc = name.replace("'", "''")
    data = _get(
        "/api/2.0/mlflow/unity-catalog/model-versions/search",
        {"filter": f"name='{name_esc}'", "max_results": max_results},
    )
    return data.get("model_versions", [])


# ── Trace detail ────────────────────────────────────────────────

def get_trace_spans(request_id: str) -> List[Dict[str, Any]]:
    """Return the spans list for a single trace.

    The search endpoint sometimes omits span data; this fetches the full
    trace record which always includes spans in trace_data.
    """
    data = _get(f"/api/2.0/mlflow/traces/{request_id}")
    # Individual trace endpoint: {"trace": {"trace_info": {…}, "trace_data": {"spans": […]}}}
    spans = data.get("trace", {}).get("trace_data", {}).get("spans", [])
    if spans:
        return spans
    # Fallback: search-style format {"info": {…}, "data": {"spans": […]}}
    return data.get("data", {}).get("spans", [])


def get_trace_detail(
    request_id: str,
    *,
    user_token: Optional[str] = None,
    allowed_workspace_ids: Optional[List[str]] = None,
) -> Optional[Dict[str, Any]]:
    """Get full trace info with parsed metadata for a single trace.

    Cache-first: UC-stored traces (request_id starts with `trace:/`) and any
    other traces that landed in `observability_trace_details` are served from
    Lakebase. Falls back to a live MLflow REST call for default-backend traces
    that haven't been cached yet.
    """
    # UC traces are uniquely identified by their `trace:/cat.sch.tbl/<id>` URI
    # — workspace_id is empty for them. Look up by request_id alone first.
    cached = _get_trace_detail_from_cache_any(request_id)
    if cached is not None:
        ws = cached.get("workspace_id") or ""
        if allowed_workspace_ids is not None:
            # Empty workspace_id is an account-wide UC URI — cannot prove it
            # belongs to this caller, so suppress for scoped users.
            if not ws or not workspace_is_allowed(ws, allowed_workspace_ids):
                return None
        return cached

    if allowed_workspace_ids is not None and not sees_deploy_workspace(allowed_workspace_ids):
        return None

    data = _get(f"/api/2.0/mlflow/traces/{request_id}", user_token=user_token)
    trace = data.get("trace", {})
    trace_info = trace.get("trace_info", {})
    if not trace_info:
        return None
    detail = _parse_trace_info_to_detail(trace_info, request_id)
    trace_data = trace.get("trace_data") or {}
    spans = trace_data.get("spans")
    if isinstance(spans, list):
        detail["spans"] = spans
    # Write-through so the next load reads from Lakebase — but ONLY when this fetch
    # used the app SP (no user_token). observability_trace_details is a SHARED cache
    # read by every app user with no per-user authz recheck, so it must never hold
    # anything broader than SP-visible data (the invariant the discovery workflow
    # already maintains). A user-scoped OBO fetch could see traces the SP can't, so
    # persisting it would leak that trace to other users — skip write-through then.
    if not user_token:
        _cache_trace_detail_row(
            "", request_id, detail.get("experiment_id"), trace_info, trace_data,
        )
    return detail


# ── Cross-workspace helpers ────────────────────────────────────

def _get_for_workspace(
    path: str,
    query: Optional[dict],
    workspace_id: str,
    user_token: str,
) -> dict:
    """GET against a remote workspace using OBO token.  Returns {} on failure."""
    from backend.services.workspace_registry import get_workspace_host
    host = get_workspace_host(workspace_id)
    if not host:
        return {}
    return _obo_get(path, query, user_token, base_url=host) or {}


def _post_for_workspace(
    path: str,
    body: Optional[dict],
    workspace_id: str,
    user_token: str,
) -> dict:
    """POST against a remote workspace using OBO token.  Returns {} on failure."""
    from backend.services.workspace_registry import get_workspace_host
    host = get_workspace_host(workspace_id)
    if not host:
        return {}
    return _obo_post(path, body, user_token, base_url=host) or {}


# ── Cross-workspace: Experiments ────────────────────────────────

def search_experiments_for_workspace(
    workspace_id: str,
    max_results: int = 50,
    *,
    user_token: str,
) -> List[Dict[str, Any]]:
    """Search experiments in a specific workspace."""
    data = _post_for_workspace(
        "/api/2.0/mlflow/experiments/search",
        {"max_results": max_results, "order_by": ["last_update_time DESC"]},
        workspace_id,
        user_token,
    )
    exps = data.get("experiments", [])
    for exp in exps:
        exp["workspace_id"] = workspace_id
    return exps


def search_experiments_all_workspaces(
    max_results: int = 50,
    *,
    user_token: str,
) -> List[Dict[str, Any]]:
    """Fan out experiment search across all registered workspaces."""
    from backend.services.workspace_registry import get_all_workspace_hosts
    hosts = get_all_workspace_hosts()
    if not hosts:
        return []

    all_exps: List[Dict[str, Any]] = []
    with ThreadPoolExecutor(max_workers=min(len(hosts), _FANOUT_WORKERS)) as pool:
        futures = {
            pool.submit(search_experiments_for_workspace, ws_id, max_results, user_token=user_token): ws_id
            for ws_id in hosts
        }
        for fut in as_completed(futures, timeout=_FANOUT_TIMEOUT):
            try:
                all_exps.extend(fut.result())
            except Exception as exc:
                ws_id = futures[fut]
                logger.warning("Experiment fan-out failed for workspace %s: %s", ws_id, exc)

    all_exps.sort(key=lambda e: int(e.get("last_update_time", 0)), reverse=True)
    return all_exps[:max_results]


# ── Cross-workspace: Traces ────────────────────────────────────

def search_traces_for_workspace(
    workspace_id: str,
    max_results: int = 50,
    filter_string: str = "",
    *,
    user_token: str,
) -> List[Dict[str, Any]]:
    """Search traces in a specific remote workspace."""
    # First discover experiment IDs in that workspace
    exps = search_experiments_for_workspace(workspace_id, 200, user_token=user_token)
    exp_ids = [e["experiment_id"] for e in exps if e.get("experiment_id")]
    if not exp_ids:
        return []

    all_traces: List[Dict[str, Any]] = []
    for eid in exp_ids:
        params: Dict[str, Any] = {"experiment_ids": eid, "max_results": max_results}
        if filter_string:
            params["filter"] = filter_string
        data = _get_for_workspace("/api/2.0/mlflow/traces", params, workspace_id, user_token)
        for trace in data.get("traces", []):
            if "experiment_id" not in trace:
                trace["experiment_id"] = eid
            trace["workspace_id"] = workspace_id
            all_traces.append(trace)

    all_traces.sort(
        key=lambda t: t.get("timestamp_ms") or t.get("info", {}).get("timestamp_ms", 0),
        reverse=True,
    )
    return all_traces[:max_results]


def search_traces_all_workspaces(
    max_results: int = 50,
    filter_string: str = "",
    *,
    user_token: str,
) -> List[Dict[str, Any]]:
    """Fan out trace search across all registered workspaces."""
    from backend.services.workspace_registry import get_all_workspace_hosts
    hosts = get_all_workspace_hosts()
    if not hosts:
        return []

    all_traces: List[Dict[str, Any]] = []
    with ThreadPoolExecutor(max_workers=min(len(hosts), _FANOUT_WORKERS)) as pool:
        futures = {
            pool.submit(
                search_traces_for_workspace, ws_id, max_results, filter_string, user_token=user_token,
            ): ws_id
            for ws_id in hosts
        }
        for fut in as_completed(futures, timeout=_FANOUT_TIMEOUT):
            try:
                all_traces.extend(fut.result())
            except Exception as exc:
                ws_id = futures[fut]
                logger.warning("Trace fan-out failed for workspace %s: %s", ws_id, exc)

    all_traces.sort(
        key=lambda t: t.get("timestamp_ms") or t.get("info", {}).get("timestamp_ms", 0),
        reverse=True,
    )
    return all_traces[:max_results]


# ── Cross-workspace: Trace detail ──────────────────────────────

def _parse_trace_info_to_detail(
    trace_info: Dict[str, Any],
    request_id: str,
    workspace_id: Optional[str] = None,
) -> Dict[str, Any]:
    """Shared parsing for live + cached trace detail responses."""
    # MLflow returns metadata + tags in two shapes depending on source:
    #   - dict: {"key": "value", ...}                     (UC, MLflow 3.x cache)
    #   - list: [{"key": "k", "value": "v"}, ...]         (MLflow REST raw)
    # And there are two key names for the metadata bag: `trace_metadata`
    # (older / cache) and `request_metadata` (MLflow REST). Normalize all
    # variants to a flat dict before any `.get(...)` calls.
    def _to_dict(v):
        if isinstance(v, dict): return v
        if isinstance(v, list):
            return {p.get("key", ""): p.get("value", "") for p in v if isinstance(p, dict)}
        return {}

    meta = _to_dict(trace_info.get("trace_metadata") or trace_info.get("request_metadata"))
    tags = _to_dict(trace_info.get("tags"))

    token_usage: Dict[str, Any] = {}
    try:
        token_usage = _json.loads(meta.get("mlflow.trace.tokenUsage", "{}"))
    except Exception:
        pass

    size_stats: Dict[str, Any] = {}
    try:
        size_stats = _json.loads(meta.get("mlflow.trace.sizeStats", "{}"))
    except Exception:
        pass

    request_raw = trace_info.get("request", "") or ""
    user_message = None
    try:
        request_parsed = _json.loads(request_raw)
        inputs = request_parsed.get("input", [])
        for inp in inputs:
            if isinstance(inp, dict) and inp.get("role") == "user":
                content = inp.get("content", [])
                if isinstance(content, list):
                    for c in content:
                        if isinstance(c, dict) and c.get("text"):
                            user_message = c["text"]
                            break
                elif isinstance(content, str):
                    user_message = content
    except Exception:
        pass

    # UC-discovered traces store summary fields directly on trace_info under
    # different keys (see workflows/07_discover_uc_otel_traces.py). Fall back
    # to those when the standard MLflow keys are missing.
    request_time_uc = trace_info.get("request_time_ms")
    if request_time_uc is None and trace_info.get("start_time_unix_nano"):
        request_time_uc = int(trace_info["start_time_unix_nano"]) // 1_000_000
    duration_uc = trace_info.get("duration_ms")
    if duration_uc is None and trace_info.get("start_time_unix_nano") and trace_info.get("end_time_unix_nano"):
        duration_uc = (int(trace_info["end_time_unix_nano"]) - int(trace_info["start_time_unix_nano"])) // 1_000_000

    # Normalize timestamp + duration to ms — MLflow returns these in three
    # different shapes across versions: numeric ms (search hit), ISO string
    # (3.x detail), or "0.374s" duration string (3.x detail). Pick the
    # numeric shape when present, parse the strings otherwise.
    def _ts_to_ms(v):
        if v is None or v == "": return None
        if isinstance(v, (int, float)): return int(v)
        if isinstance(v, str):
            try: return int(v)
            except ValueError: pass
            try:
                from datetime import datetime as _dt
                return int(_dt.fromisoformat(v.replace("Z", "+00:00")).timestamp() * 1000)
            except Exception: return None
        return None

    def _dur_to_ms(v):
        if v is None or v == "": return None
        if isinstance(v, (int, float)): return int(v)
        if isinstance(v, str):
            try: return int(v)
            except ValueError: pass
            # "0.374s" / "1.2s"
            if v.endswith("s"):
                try: return int(float(v[:-1]) * 1000)
                except Exception: return None
        return None

    # Prefer the numeric search-hit fields over the string detail fields.
    ts_ms = (
        _ts_to_ms(trace_info.get("timestamp_ms"))
        or _ts_to_ms(trace_info.get("request_time"))
        or request_time_uc
    )
    dur_ms = (
        _dur_to_ms(trace_info.get("execution_time_ms"))
        or _dur_to_ms(trace_info.get("execution_duration"))
        or duration_uc
    )

    result: Dict[str, Any] = {
        "request_id": request_id,
        "trace_name": tags.get("mlflow.traceName") or trace_info.get("name") or "—",
        "experiment_id": trace_info.get("trace_location", {}).get(
            "mlflow_experiment", {}
        ).get("experiment_id"),
        "state": trace_info.get("state", "—"),
        "request_time": str(ts_ms) if ts_ms is not None else None,
        "execution_duration": dur_ms,
        "user_message": user_message or trace_info.get("request_preview") or None,
        "response": trace_info.get("response", ""),
        "response_preview": trace_info.get("response_preview", ""),
        "request_raw": request_raw,
        "token_usage": token_usage,
        "size_stats": size_stats,
        "model_id": meta.get("mlflow.modelId"),
        "session_id": meta.get("mlflow.trace.session"),
        "user": meta.get("mlflow.user"),
        "source": meta.get("mlflow.source.name"),
        "trace_schema_version": meta.get("mlflow.trace_schema.version"),
        "artifact_location": tags.get("mlflow.artifactLocation"),
        "tags": tags,
        "metadata": meta,
    }
    if workspace_id:
        result["workspace_id"] = workspace_id
    return result


def _row_to_trace_detail(
    row: Dict[str, Any], request_id: str, workspace_id: str
) -> Optional[Dict[str, Any]]:
    """Shared mapping from `observability_trace_details` row → detail dict."""
    trace_info = row.get("trace_info")
    if isinstance(trace_info, str):
        try:
            trace_info = _json.loads(trace_info)
        except Exception:
            trace_info = {}
    if not trace_info:
        return None
    detail = _parse_trace_info_to_detail(trace_info, request_id, workspace_id)
    if not detail.get("request_raw") and row.get("request_raw"):
        detail["request_raw"] = row["request_raw"]
    if not detail.get("response") and row.get("response_raw"):
        detail["response"] = row["response_raw"]
    if not detail.get("experiment_id") and row.get("experiment_id"):
        detail["experiment_id"] = row["experiment_id"]
    # Surface the parsed spans array for the waterfall view. trace_data is a
    # JSONB blob with shape {spans_json: <stringified array>, ...} for UC
    # row-per-trace traces, or {spans: [...], trace_id: ...} for OTel-spans.
    td_raw = row.get("trace_data")
    if isinstance(td_raw, str):
        try:
            td = _json.loads(td_raw)
        except Exception:
            td = {}
    else:
        td = td_raw or {}
    spans = None
    sj = td.get("spans_json") if isinstance(td, dict) else None
    if isinstance(sj, str) and sj:
        try:
            spans = _json.loads(sj)
        except Exception:
            spans = None
    if spans is None and isinstance(td, dict):
        spans = td.get("spans")
    if isinstance(spans, list):
        detail["spans"] = spans
    # Surface assessments (LLM-judge / human evaluators) — collected by the
    # Tier 2b discovery into trace_data.assessments_json.
    if isinstance(td, dict):
        aj = td.get("assessments_json") or td.get("assessments")
        if isinstance(aj, str) and aj:
            try:
                aj = _json.loads(aj)
            except Exception:
                aj = None
        if isinstance(aj, list):
            detail["assessments"] = aj
    detail["data_source"] = "cache"
    return detail


def _get_trace_detail_from_cache_any(request_id: str) -> Optional[Dict[str, Any]]:
    """Look up a cached trace detail by request_id alone.

    UC-stored traces (request_id `trace:/cat.sch.tbl/<id>`) are globally
    unique by URI and have empty workspace_id. Pick the most recent cached
    row if multiple exist.
    """
    try:
        rows = execute_query(
            "SELECT workspace_id, trace_info, trace_data, experiment_id, request_raw, response_raw "
            "FROM observability_trace_details "
            "WHERE request_id = %s "
            "ORDER BY cached_at DESC LIMIT 1",
            (request_id,),
        )
    except Exception as exc:
        logger.warning("Trace detail cache read (any) failed (rid=%s): %s",
                       request_id, exc)
        return None
    if not rows:
        return None
    row = rows[0]
    return _row_to_trace_detail(row, request_id, row.get("workspace_id") or "")


def _get_trace_detail_from_cache(
    workspace_id: str, request_id: str
) -> Optional[Dict[str, Any]]:
    """Read a cached trace detail from observability_trace_details. Returns None on miss."""
    try:
        rows = execute_query(
            "SELECT trace_info, trace_data, experiment_id, request_raw, response_raw "
            "FROM observability_trace_details "
            "WHERE workspace_id = %s AND request_id = %s",
            (workspace_id, request_id),
        )
    except Exception as exc:
        logger.warning("Trace detail cache read failed (ws=%s rid=%s): %s",
                       workspace_id, request_id, exc)
        return None
    if not rows:
        return None
    return _row_to_trace_detail(rows[0], request_id, workspace_id)


def _cache_trace_detail_row(
    workspace_id: str,
    request_id: str,
    experiment_id: Optional[str],
    trace_info: Dict[str, Any],
    trace_data: Optional[Dict[str, Any]],
    *,
    source_type: str = "live_writethrough",
) -> None:
    """Write-through: persist a live-fetched trace detail into
    `observability_trace_details` so the next load reads from Lakebase instead of
    hitting the live MLflow REST API again. Best-effort — never raises into the
    request path (a cache-write failure must not fail the trace-detail response).

    SECURITY: this table is a SHARED cache read by every app user with no per-user
    authz recheck, so callers MUST only invoke this for SP-authority fetches (no
    user OBO token) — persisting a user-scoped fetch could leak a trace to users who
    can't see it. This keeps the cache ⊆ SP-visible data, the same invariant the
    discovery workflow maintains.

    workspace_id is "" for UC / cross-backend traces that are keyed by request_id
    alone (matches how the discovery workflow and `_get_trace_detail_from_cache_any`
    treat them)."""
    try:
        info_json = _json.dumps(trace_info or {})
        data_json = _json.dumps(trace_data or {})
        size_bytes = len(info_json) + len(data_json)
        execute_update(
            """INSERT INTO observability_trace_details
                   (workspace_id, request_id, experiment_id, trace_info, trace_data,
                    request_raw, response_raw, size_bytes, source_type, cached_at)
               VALUES (%s, %s, %s, %s::jsonb, %s::jsonb, %s, %s, %s, %s, NOW())
               ON CONFLICT (workspace_id, request_id) DO UPDATE SET
                   experiment_id = EXCLUDED.experiment_id,
                   trace_info    = EXCLUDED.trace_info,
                   trace_data    = EXCLUDED.trace_data,
                   request_raw   = EXCLUDED.request_raw,
                   response_raw  = EXCLUDED.response_raw,
                   size_bytes    = EXCLUDED.size_bytes,
                   source_type   = EXCLUDED.source_type,
                   cached_at     = NOW()""",
            (
                workspace_id or "", request_id, experiment_id or "",
                info_json, data_json,
                trace_info.get("request", "") or "",
                trace_info.get("response", "") or "",
                size_bytes, source_type,
            ),
        )
    except Exception as exc:
        logger.warning("Trace detail write-through failed (ws=%s rid=%s): %s",
                       workspace_id, request_id, exc)


def get_trace_detail_for_workspace(
    request_id: str,
    workspace_id: str,
    *,
    user_token: str,
    allowed_workspace_ids: Optional[List[str]] = None,
) -> Optional[Dict[str, Any]]:
    """Get full trace detail for a specific workspace.

    Cache-first: read from `observability_trace_details` (populated by the
    `04_discover_observability` workflow). Falls back to a live OBO REST call
    if the cache doesn't have it yet.
    """
    if not workspace_is_allowed(workspace_id, allowed_workspace_ids):
        return None
    cached = _get_trace_detail_from_cache(workspace_id, request_id)
    if cached is not None:
        return cached

    data = _get_for_workspace(
        f"/api/2.0/mlflow/traces/{request_id}", None, workspace_id, user_token,
    )
    trace = data.get("trace", {})
    trace_info = trace.get("trace_info", {})
    if not trace_info:
        return None
    detail = _parse_trace_info_to_detail(trace_info, request_id, workspace_id)
    trace_data = trace.get("trace_data") or {}
    spans = trace_data.get("spans")
    if isinstance(spans, list):
        detail["spans"] = spans
    detail["data_source"] = "live"
    # No write-through here: this cross-workspace path is ALWAYS a user-scoped OBO
    # fetch (user_token is required), and observability_trace_details is a shared
    # cache served to every app user with no per-user authz recheck. Persisting an
    # OBO-visible trace could leak it to users who can't see it, so cross-workspace
    # detail stays live-per-request. The discovery workflow (SP authority) remains
    # the only writer of shared cross-workspace trace details.
    return detail


# ── Cross-workspace: Models ────────────────────────────────────

def search_models_for_workspace(
    workspace_id: str,
    max_results: int = 100,
    *,
    user_token: str,
) -> List[Dict[str, Any]]:
    """Search UC registered models in a specific workspace."""
    data = _get_for_workspace(
        "/api/2.0/mlflow/unity-catalog/registered-models/search",
        {"max_results": max_results},
        workspace_id,
        user_token,
    )
    models = data.get("registered_models", [])
    for m in models:
        m["workspace_id"] = workspace_id
    return models


def search_models_all_workspaces(
    max_results: int = 100,
    *,
    user_token: str,
) -> List[Dict[str, Any]]:
    """Fan out model search across all registered workspaces."""
    from backend.services.workspace_registry import get_all_workspace_hosts
    hosts = get_all_workspace_hosts()
    if not hosts:
        return []

    all_models: List[Dict[str, Any]] = []
    with ThreadPoolExecutor(max_workers=min(len(hosts), _FANOUT_WORKERS)) as pool:
        futures = {
            pool.submit(search_models_for_workspace, ws_id, max_results, user_token=user_token): ws_id
            for ws_id in hosts
        }
        for fut in as_completed(futures, timeout=_FANOUT_TIMEOUT):
            try:
                all_models.extend(fut.result())
            except Exception as exc:
                ws_id = futures[fut]
                logger.warning("Model fan-out failed for workspace %s: %s", ws_id, exc)

    return all_models[:max_results]


# ── Cross-workspace: Runs ──────────────────────────────────────

def search_runs_for_workspace(
    workspace_id: str,
    max_results: int = 50,
    filter_string: str = "",
    *,
    user_token: str,
) -> List[Dict[str, Any]]:
    """Search MLflow runs in a specific workspace."""
    exps = search_experiments_for_workspace(workspace_id, 200, user_token=user_token)
    exp_ids = [e["experiment_id"] for e in exps if e.get("experiment_id")]
    if not exp_ids:
        return []

    body: Dict[str, Any] = {
        "max_results": max_results,
        "experiment_ids": exp_ids,
        "order_by": ["start_time DESC"],
    }
    if filter_string:
        body["filter"] = filter_string
    data = _post_for_workspace("/api/2.0/mlflow/runs/search", body, workspace_id, user_token)
    runs = data.get("runs", [])
    for r in runs:
        r["workspace_id"] = workspace_id
    return runs


def search_runs_all_workspaces(
    max_results: int = 50,
    filter_string: str = "",
    *,
    user_token: str,
) -> List[Dict[str, Any]]:
    """Fan out run search across all registered workspaces."""
    from backend.services.workspace_registry import get_all_workspace_hosts
    hosts = get_all_workspace_hosts()
    if not hosts:
        return []

    all_runs: List[Dict[str, Any]] = []
    with ThreadPoolExecutor(max_workers=min(len(hosts), _FANOUT_WORKERS)) as pool:
        futures = {
            pool.submit(
                search_runs_for_workspace, ws_id, max_results, filter_string, user_token=user_token,
            ): ws_id
            for ws_id in hosts
        }
        for fut in as_completed(futures, timeout=_FANOUT_TIMEOUT):
            try:
                all_runs.extend(fut.result())
            except Exception as exc:
                ws_id = futures[fut]
                logger.warning("Run fan-out failed for workspace %s: %s", ws_id, exc)

    all_runs.sort(
        key=lambda r: int(r.get("info", {}).get("start_time", 0)),
        reverse=True,
    )
    return all_runs[:max_results]


# ── Lakebase cache: write ──────────────────────────────────────

def refresh_observability_cache(*, user_token: str) -> Dict[str, int]:
    """Refresh the Lakebase observability cache from all workspaces.

    Returns counts of cached rows per entity type.
    """
    counts: Dict[str, int] = {"traces": 0, "experiments": 0}

    # Cache experiments
    try:
        exps = search_experiments_all_workspaces(200, user_token=user_token)
        if exps:
            for exp in exps:
                try:
                    execute_update(
                        """INSERT INTO observability_experiments
                           (experiment_id, workspace_id, name, lifecycle_stage, last_update_time, artifact_location, last_synced)
                           VALUES (%s, %s, %s, %s, %s, %s, NOW())
                           ON CONFLICT (workspace_id, experiment_id) DO UPDATE SET
                               name = EXCLUDED.name,
                               lifecycle_stage = EXCLUDED.lifecycle_stage,
                               last_update_time = EXCLUDED.last_update_time,
                               artifact_location = EXCLUDED.artifact_location,
                               last_synced = NOW()""",
                        (
                            exp.get("experiment_id"),
                            exp.get("workspace_id"),
                            exp.get("name"),
                            exp.get("lifecycle_stage"),
                            int(exp.get("last_update_time", 0)),
                            exp.get("artifact_location"),
                        ),
                    )
                    counts["experiments"] += 1
                except Exception as exc:
                    logger.warning("Cache upsert experiment failed: %s", exc)
    except Exception as exc:
        logger.warning("Experiment cache refresh failed: %s", exc)

    # Cache traces
    try:
        traces = search_traces_all_workspaces(200, user_token=user_token)
        if traces:
            for t in traces:
                request_id = (
                    t.get("request_id")
                    or t.get("info", {}).get("request_id", "")
                )
                if not request_id:
                    continue
                try:
                    execute_update(
                        """INSERT INTO observability_traces
                           (request_id, workspace_id, experiment_id, trace_name, state,
                            request_time, execution_duration, token_usage, model_id,
                            trace_user, source, tags, last_synced)
                           VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,NOW())
                           ON CONFLICT (workspace_id, request_id) DO UPDATE SET
                               trace_name = EXCLUDED.trace_name,
                               state = EXCLUDED.state,
                               request_time = EXCLUDED.request_time,
                               execution_duration = EXCLUDED.execution_duration,
                               token_usage = EXCLUDED.token_usage,
                               model_id = EXCLUDED.model_id,
                               trace_user = EXCLUDED.trace_user,
                               source = EXCLUDED.source,
                               tags = EXCLUDED.tags,
                               last_synced = NOW()""",
                        (
                            request_id,
                            t.get("workspace_id", ""),
                            t.get("experiment_id", ""),
                            t.get("info", {}).get("tags", {}).get("mlflow.traceName", ""),
                            t.get("info", {}).get("state", t.get("state", "")),
                            str(t.get("timestamp_ms") or t.get("info", {}).get("timestamp_ms", "")),
                            t.get("info", {}).get("execution_duration"),
                            _json.dumps({}),  # token_usage not in search results
                            t.get("info", {}).get("trace_metadata", {}).get("mlflow.modelId", ""),
                            t.get("info", {}).get("trace_metadata", {}).get("mlflow.user", ""),
                            t.get("info", {}).get("trace_metadata", {}).get("mlflow.source.name", ""),
                            _json.dumps(t.get("info", {}).get("tags", {})),
                        ),
                    )
                    counts["traces"] += 1
                except Exception as exc:
                    logger.warning("Cache upsert trace failed: %s", exc)
    except Exception as exc:
        logger.warning("Trace cache refresh failed: %s", exc)

    logger.info("Observability cache refreshed: %s", counts)
    return counts


# ── Lakebase cache: read ───────────────────────────────────────

def get_cached_traces(
    workspace_id: "Optional[str | List[str]]" = None,
    limit: int = 10000,
    window_days: Optional[int] = None,
    allowed_workspace_ids: Optional[List[str]] = None,
) -> List[Dict[str, Any]]:
    """Read traces from the Lakebase cache, optionally filtered by one or more
    workspaces and a time window. ``workspace_id`` may be a single id or a list
    (the multi-select picker); combined with the caller's scope below.

    `window_days` filters by `request_time` (TEXT epoch-ms). Rows with non-numeric
    or missing timestamps are excluded when a window is specified.

    ``allowed_workspace_ids`` is the caller's access scope (see
    ``backend.utils.access_scope``): this is the ONLY route (``/mlflow/traces``)
    that reads cross-workspace data with no explicit workspace_id required, so
    it's the easiest one to leak from — always resolved here, never skipped.
    """
    try:
        ws_ids = resolve_ws_ids(workspace_id, allowed_workspace_ids)
    except NoAccess:
        return []

    import time as _time
    where_clauses = []
    params: List[Any] = []
    if ws_ids is not None:
        where_clauses.append("workspace_id = ANY(%s)")
        params.append(ws_ids)
    if window_days:
        cutoff_ms = int((_time.time() - window_days * 86400) * 1000)
        where_clauses.append("request_time ~ '^[0-9]+$' AND CAST(request_time AS BIGINT) >= %s")
        params.append(cutoff_ms)
    where_sql = (" WHERE " + " AND ".join(where_clauses)) if where_clauses else ""
    params.append(limit)
    return execute_query(
        f"SELECT * FROM observability_traces{where_sql} ORDER BY request_time DESC LIMIT %s",
        tuple(params),
    )


def get_traces_summary(
    workspace_id: "Optional[str | List[str]]" = None,
    window_days: Optional[int] = None,
    allowed_workspace_ids: Optional[List[str]] = None,
) -> Dict[str, Any]:
    """Exact totals for the traces list's scope and window — the list itself returns only
    the newest rows, so KPIs computed from it undercount. Same filters as
    get_cached_traces."""
    empty = {"total": 0, "ok": 0, "errors": 0, "avg_duration_ms": None, "by_source": {}}
    try:
        ws_ids = resolve_ws_ids(workspace_id, allowed_workspace_ids)
    except NoAccess:
        return empty
    import time as _time
    where, params = [], []
    if ws_ids is not None:
        where.append("workspace_id = ANY(%s)")
        params.append(ws_ids)
    if window_days:
        where.append("request_time ~ '^[0-9]+$' AND CAST(request_time AS BIGINT) >= %s")
        params.append(int((_time.time() - window_days * 86400) * 1000))
    # UC traces are cached newest-N per source table; their exact counts come from the
    # job's daily roll-up (observability_trace_daily_uc). Other sources count from the rows.
    uc_daily = _uc_trace_daily_available()
    if uc_daily:
        where.append("COALESCE(data_source, '') NOT IN ('uc_otel', 'uc_trace_logs')")
    where_sql = (" WHERE " + " AND ".join(where)) if where else ""
    try:
        rows = execute_query(
            f"""SELECT COUNT(*) AS total,
                       SUM(CASE WHEN UPPER(state) = 'OK' THEN 1 ELSE 0 END) AS ok,
                       SUM(CASE WHEN UPPER(state) IN ('ERROR', 'FAILED') THEN 1 ELSE 0 END) AS errors,
                       SUM(NULLIF(execution_duration, 0)) AS dur_sum,
                       COUNT(NULLIF(execution_duration, 0)) AS dur_n
                FROM observability_traces{where_sql}""", tuple(params))
        src = execute_query(
            f"SELECT COALESCE(data_source, '') AS data_source, COUNT(*) AS n FROM observability_traces{where_sql} "
            "GROUP BY 1", tuple(params))
        uc = []
        if uc_daily:
            uw, up = [], []
            if ws_ids is not None:
                uw.append("workspace_id = ANY(%s)")
                up.append(ws_ids)
            if window_days:
                uw.append("usage_date >= CURRENT_DATE - %s")
                up.append(int(window_days))
            uc = execute_query(
                f"""SELECT data_source, SUM(traces) AS n, SUM(errors) AS errors,
                           SUM(duration_ms_sum) AS dur_sum, SUM(timed_traces) AS dur_n
                    FROM observability_trace_daily_uc{(" WHERE " + " AND ".join(uw)) if uw else ""}
                    GROUP BY data_source""", tuple(up))
    except Exception as exc:
        logger.warning("trace summary unavailable: %s", exc)
        return empty
    r = rows[0] if rows else {}
    total = int(r.get("total") or 0)
    ok = int(r.get("ok") or 0)
    errors = int(r.get("errors") or 0)
    dur_sum = float(r.get("dur_sum") or 0)
    dur_n = int(r.get("dur_n") or 0)
    by_source = {x["data_source"]: int(x["n"] or 0) for x in src}
    for u in uc:
        n, e = int(u.get("n") or 0), int(u.get("errors") or 0)
        total += n
        errors += e
        ok += n - e   # UC trace state is OK or ERROR (from the root span / trace state)
        dur_sum += float(u.get("dur_sum") or 0)
        dur_n += int(u.get("dur_n") or 0)
        by_source[u["data_source"]] = by_source.get(u["data_source"], 0) + n
    avg = (dur_sum / dur_n) if dur_n else None
    return {"total": total, "ok": ok, "errors": errors,
            "avg_duration_ms": round(avg, 1) if avg is not None else None,
            "by_source": by_source}


_uc_daily_checked: Dict[str, Any] = {"at": 0.0, "ok": False}


def _uc_trace_daily_available() -> bool:
    """True once the job has synced observability_trace_daily_uc with rows (checked at
    most once a minute); until then UC traces are counted from the cached rows."""
    import time as _time
    if _time.time() - _uc_daily_checked["at"] < 60:
        return _uc_daily_checked["ok"]
    try:
        ok = bool(execute_query("SELECT 1 FROM observability_trace_daily_uc LIMIT 1"))
    except Exception:
        ok = False
    _uc_daily_checked.update(at=_time.time(), ok=ok)
    return ok


def get_cached_models(
    limit: int = 1000,
    allowed_workspace_ids: Optional[List[str]] = None,
) -> Optional[List[Dict[str, Any]]]:
    """Read UC registered models from the Lakebase cache (populated by
    04_discover_observability). Returns the same row shape the live
    search_registered_models produced (name, workspace_id, user_id,
    last_updated_timestamp, description, aliases, …) so the frontend is unchanged.
    aliases/latest_versions are stored as JSONB → returned as parsed lists.

    Returns None when the cache table is ABSENT (never synced) so the caller can
    fall back to a live search; returns [] when the table exists but is empty
    (a workspace with no registered models) — the caller should NOT keep hitting
    the live API in that case.

    ``allowed_workspace_ids``: None = no restriction; [] = caller has no
    workspace access → returns []; [ids...] = restrict to those workspaces.
    """
    if allowed_workspace_ids is not None and not allowed_workspace_ids:
        return []
    ws_filter = "WHERE workspace_id = ANY(%s)" if allowed_workspace_ids is not None else ""
    params: tuple = (allowed_workspace_ids, limit) if allowed_workspace_ids is not None else (limit,)
    try:
        rows = execute_query(
            f"""SELECT name, workspace_id, user_id, last_updated_timestamp,
                      creation_timestamp, description, aliases, latest_versions
               FROM mlflow_registered_models {ws_filter}
               ORDER BY last_updated_timestamp DESC NULLS LAST LIMIT %s""",
            params,
        )
    except Exception as exc:
        # Table missing / not yet created by the discovery sync → signal "unknown".
        logger.warning("mlflow_registered_models cache not available: %s", exc)
        return None
    # psycopg2 returns JSONB as already-parsed Python objects; pass through.
    return rows


def get_cached_model_versions(
    name: str,
    limit: int = 100,
    allowed_workspace_ids: Optional[List[str]] = None,
) -> Optional[List[Dict[str, Any]]]:
    """Read a registered model's versions from the Lakebase cache (populated by
    04_discover_observability). Returns the same field shape the live
    search_model_versions produced (version, status, user_id, creation_timestamp,
    last_updated_timestamp, description, source, run_id) so the frontend is unchanged.

    Returns None when the cache table is ABSENT (never synced) so the caller can
    fall back to a live search; returns [] when the table exists but the model has
    no cached versions — the caller should NOT keep hitting the live API in that case.

    ``allowed_workspace_ids``: same contract as get_cached_models().
    """
    if allowed_workspace_ids is not None and not allowed_workspace_ids:
        return []
    ws_filter = "AND workspace_id = ANY(%s)" if allowed_workspace_ids is not None else ""
    params: tuple = (
        (name, allowed_workspace_ids, limit) if allowed_workspace_ids is not None else (name, limit)
    )
    try:
        rows = execute_query(
            f"""SELECT name, version, workspace_id, user_id, creation_timestamp,
                      last_updated_timestamp, status, description, source, run_id, aliases
               FROM mlflow_model_versions WHERE name = %s {ws_filter}
               ORDER BY CASE WHEN version ~ '^[0-9]+$' THEN CAST(version AS BIGINT) END DESC NULLS LAST,
                        version DESC LIMIT %s""",
            params,
        )
    except Exception as exc:
        # Table missing / not yet created by the discovery sync → signal "unknown".
        logger.warning("mlflow_model_versions cache not available: %s", exc)
        return None
    return rows


def get_cached_experiments(
    workspace_id: "Optional[str | List[str]]" = None,
    limit: int = 10000,
    allowed_workspace_ids: Optional[List[str]] = None,
) -> List[Dict[str, Any]]:
    """Read experiments from the Lakebase cache, optionally filtered by one or
    more workspaces.

    ``workspace_id`` may be a single id or a list (the multi-select picker);
    ``allowed_workspace_ids`` is the caller's access scope (see
    ``backend.utils.access_scope``) — the two are combined (selection ∩
    allow-list) the same way as the billing/workspace read paths.
    """
    try:
        ws_ids = resolve_ws_ids(workspace_id, allowed_workspace_ids)
    except NoAccess:
        return []
    if ws_ids is not None:
        rows = execute_query(
            "SELECT * FROM observability_experiments WHERE workspace_id = ANY(%s) ORDER BY last_update_time DESC LIMIT %s",
            (ws_ids, limit),
        )
    else:
        rows = execute_query(
            "SELECT * FROM observability_experiments ORDER BY last_update_time DESC LIMIT %s",
            (limit,),
        )
    return rows


def get_cached_runs(
    workspace_id: "Optional[str | List[str]]" = None,
    limit: int = 10000,
    allowed_workspace_ids: Optional[List[str]] = None,
) -> List[Dict[str, Any]]:
    """Read runs from the Lakebase cache, optionally filtered by one or more
    workspaces. ``workspace_id`` may be a single id or a list (multi-select);
    combined with ``allowed_workspace_ids`` (selection ∩ allow-list)."""
    try:
        ws_ids = resolve_ws_ids(workspace_id, allowed_workspace_ids)
    except NoAccess:
        return []
    if ws_ids is not None:
        rows = execute_query(
            "SELECT * FROM observability_runs WHERE workspace_id = ANY(%s) ORDER BY start_time DESC LIMIT %s",
            (ws_ids, limit),
        )
    else:
        rows = execute_query(
            "SELECT * FROM observability_runs ORDER BY start_time DESC LIMIT %s",
            (limit,),
        )
    return rows


def get_observability_workspaces(allowed_workspace_ids: Optional[List[str]] = None) -> List[Dict[str, Any]]:
    """Return workspace IDs that have cached observability data, with counts.

    Feeds the workspace picker for this page — must be scoped the same way
    as the data it filters, or it would leak workspace ids the caller can't
    otherwise see data for.
    """
    if allowed_workspace_ids is not None and not allowed_workspace_ids:
        return []
    ws_filter = "WHERE workspace_id = ANY(%s)" if allowed_workspace_ids is not None else ""
    params: tuple = (allowed_workspace_ids,) if allowed_workspace_ids is not None else ()
    try:
        rows = execute_query(
            f"""SELECT workspace_id,
                      COUNT(*) AS trace_count,
                      MAX(last_synced) AS last_synced
               FROM observability_traces
               {ws_filter}
               GROUP BY workspace_id
               ORDER BY trace_count DESC""",
            params,
        )
        return rows
    except Exception:
        return []



_NUMERIC_ID = re.compile(r"^[0-9]{1,30}$")
EXPERIMENT_RUNS_LIMIT = 1000


def _parse_json_field(v, default):
    if v is None:
        return default
    if isinstance(v, (dict, list)):
        return v
    try:
        return json.loads(v)
    except Exception:
        return default


def get_experiment_runs(
    experiment_id: str,
    allowed_workspace_ids: Optional[List[str]] = None,
    limit: int = EXPERIMENT_RUNS_LIMIT,
) -> List[Dict[str, Any]]:
    """One experiment's runs (newest first, up to ``limit``). Read from
    ``observability_experiment_runs`` (the sync keeps each experiment's newest 1,000
    runs); live from system.mlflow.runs_latest when that has nothing for this experiment
    (new since the last sync), its last sync is over EXP_RUNS_MAX_AGE_S old, or more
    than EXP_RUNS_CACHED_PER_EXPERIMENT runs are asked for. Same row shape either way.
    Scoped callers only see runs in their workspaces. If the live read fails too, falls
    back to the account-wide newest-runs cache filtered to this experiment."""
    exp = str(experiment_id or "").strip()
    if not _NUMERIC_ID.match(exp):
        return []
    cached = _cached_experiment_runs(exp, allowed_workspace_ids, limit)
    if cached:
        return cached
    ws_clause = ""
    if allowed_workspace_ids is not None:
        ids = [w for w in allowed_workspace_ids if _NUMERIC_ID.match(str(w))]
        if not ids:
            return []
        ws_clause = f" AND CAST(workspace_id AS STRING) IN ({', '.join(repr(str(w)) for w in ids)})"
    sql = f"""
        SELECT run_id, CAST(experiment_id AS STRING) AS experiment_id,
               CAST(workspace_id AS STRING) AS workspace_id, status,
               CAST(UNIX_TIMESTAMP(start_time) * 1000 AS BIGINT) AS start_time,
               CAST(UNIX_TIMESTAMP(end_time) * 1000 AS BIGINT) AS end_time,
               created_by AS user_id, run_name,
               TO_JSON(tags) AS tags, TO_JSON(params) AS params, TO_JSON(aggregated_metrics) AS metrics
        FROM system.mlflow.runs_latest
        WHERE delete_time IS NULL AND CAST(experiment_id AS STRING) = '{exp}'{ws_clause}
        ORDER BY start_time DESC
        LIMIT {int(limit)}"""
    try:
        rows = _execute_system_sql(sql)
    except Exception as exc:
        logger.warning("live experiment runs failed: %s", exc)
        rows = None
    if rows:
        out = []
        for r in rows:
            out.append({**r,
                        "start_time": int(r.get("start_time") or 0),
                        "end_time": int(r["end_time"]) if r.get("end_time") else None,
                        "tags": _parse_json_field(r.get("tags"), {}),
                        "params": _parse_json_field(r.get("params"), {}),
                        "metrics": _parse_json_field(r.get("metrics"), []),
                        "data_source": "system_table"})
        return out
    # Fallback: whatever the cache holds for this experiment.
    try:
        params: tuple = (exp, limit)
        where = "experiment_id = %s"
        if allowed_workspace_ids is not None:
            where += " AND workspace_id = ANY(%s)"
            params = (exp, list(allowed_workspace_ids), limit)
        return execute_query(
            f"SELECT * FROM observability_runs WHERE {where} ORDER BY start_time DESC LIMIT %s", params)
    except Exception as exc:
        logger.warning("cached experiment runs failed: %s", exc)
        return []



# What the sync keeps per experiment, and how old its last successful sync may be before
# the drill-down reads live instead (a stuck sync must not serve stale runs as current).
EXP_RUNS_CACHED_PER_EXPERIMENT = 1000
EXP_RUNS_MAX_AGE_S = 2 * 3600
_exp_runs_fresh: Dict[str, Any] = {"at": 0.0, "ok": False}


def _experiment_runs_cache_fresh() -> bool:
    """True when the sync stamped observability_experiment_runs within EXP_RUNS_MAX_AGE_S
    (checked at most once a minute)."""
    import time as _time
    if _time.time() - _exp_runs_fresh["at"] < 60:
        return _exp_runs_fresh["ok"]
    ok = False
    try:
        row = execute_query(
            "SELECT EXTRACT(EPOCH FROM (NOW() - last_refreshed)) AS age_s FROM billing_cache_meta "
            "WHERE cache_key = 'sync:observability_experiment_runs'")
        ok = bool(row) and row[0].get("age_s") is not None and float(row[0]["age_s"]) < EXP_RUNS_MAX_AGE_S
    except Exception:
        ok = False
    _exp_runs_fresh.update(at=_time.time(), ok=ok)
    return ok


def _cached_experiment_runs(exp: str, allowed_workspace_ids: Optional[List[str]], limit: int) -> List[Dict[str, Any]]:
    """The experiment's runs from observability_experiment_runs; [] when the table is
    missing, its last sync is too old, the caller wants more runs than it keeps, or it
    has none for this experiment (the caller then reads live)."""
    if allowed_workspace_ids is not None and not allowed_workspace_ids:
        return []
    if int(limit) > EXP_RUNS_CACHED_PER_EXPERIMENT or not _experiment_runs_cache_fresh():
        return []
    where, params = "experiment_id = %s", [exp]
    if allowed_workspace_ids is not None:
        where += " AND workspace_id = ANY(%s)"
        params.append(list(allowed_workspace_ids))
    params.append(int(limit))
    try:
        rows = execute_query(
            f"""SELECT run_id, experiment_id, workspace_id, status, start_time, end_time, user_id, run_name,
                       tags, params, metrics
                FROM observability_experiment_runs WHERE {where}
                ORDER BY start_time DESC NULLS LAST LIMIT %s""", tuple(params))
    except Exception as exc:
        logger.info("observability_experiment_runs unavailable, reading runs live: %s", exc)
        return []
    return [{**r,
             "start_time": int(r.get("start_time") or 0),
             "end_time": int(r["end_time"]) if r.get("end_time") else None,
             "tags": _parse_json_field(r.get("tags"), {}),
             "params": _parse_json_field(r.get("params"), {}),
             "metrics": _parse_json_field(r.get("metrics"), []),
             "data_source": "system_table"} for r in rows]


AI_AUDIT_DAYS = 90       # what the daily audit tables keep (trace_retention_days)
_AUDIT_TOP_SERVICES = 8  # stacked chart segments; the rest are "Other services"


def get_ai_audit_activity(
    start_date: Optional[str] = None,
    end_date: Optional[str] = None,
    grain: str = "day",
    workspace_ids: Optional[List[str]] = None,
    allowed_workspace_ids: Optional[List[str]] = None,
) -> Dict[str, Any]:
    """AI audit events per period stacked by service (ai_audit_daily_service,
    workspace-scoped), KPIs, and per service × action totals for the same dates
    (ai_audit_daily_action — account-wide, so only when no workspace filter or scope
    applies; otherwise totals per service)."""
    from backend.utils.time_window import bucket_sql, resolve_window
    win = resolve_window(start_date, end_date, 30, grain, max_days=AI_AUDIT_DAYS)
    selected = [w for w in (workspace_ids or []) if w and w != "all"]
    if allowed_workspace_ids is not None:
        allowed = set(allowed_workspace_ids)
        scope: Optional[List[str]] = [w for w in selected if w in allowed] if selected else list(allowed_workspace_ids)
    else:
        scope = selected or None
    out: Dict[str, Any] = {"window": win.as_dict(), "services": [], "trend": [], "actions": [], "kpis": {},
                           "actions_by_workspace": scope is not None}
    if scope is not None and not scope:
        return out
    params: List[Any] = [win.start, win.end]
    ws = ""
    if scope is not None:
        ws = " AND workspace_id = ANY(%s)"
        params.append(scope)
    b = bucket_sql("usage_date", win.grain)
    try:
        rows = execute_query(
            f"""SELECT ({b})::TEXT AS period, service_name, SUM(events) AS events, SUM(errors) AS errors
                FROM ai_audit_daily_service WHERE usage_date BETWEEN %s AND %s{ws}
                GROUP BY 1, 2 ORDER BY 1""", tuple(params))
    except Exception as exc:
        logger.warning("ai_audit_daily_service unavailable: %s", exc)
        return out
    totals: Dict[str, int] = {}
    for r in rows:
        totals[r["service_name"]] = totals.get(r["service_name"], 0) + int(r.get("events") or 0)
    top = [k for k, _ in sorted(totals.items(), key=lambda kv: -kv[1])][:_AUDIT_TOP_SERVICES]
    keep = set(top)
    trend: Dict[str, Dict[str, Any]] = {}
    errors = 0
    for r in rows:
        t = trend.setdefault(str(r["period"]), {"period": str(r["period"])})
        key = r["service_name"] if r["service_name"] in keep else "__other"
        t[key] = int(t.get(key, 0)) + int(r.get("events") or 0)
        errors += int(r.get("errors") or 0)
    has_other = any("__other" in t for t in trend.values())
    out["services"] = top + (["__other"] if has_other else [])
    out["trend"] = [trend[k] for k in sorted(trend)]
    events = sum(totals.values())
    out["kpis"] = {"events": events, "errors": errors, "services": len(totals),
                   "error_rate": round(errors * 100.0 / events, 2) if events else None}

    if scope is None:
        try:
            acts = execute_query(
                """SELECT service_name, action_name, SUM(events) AS events, SUM(errors) AS errors,
                          MAX(actors) AS peak_actors, MAX(workspaces) AS peak_workspaces
                   FROM ai_audit_daily_action WHERE usage_date BETWEEN %s AND %s
                   GROUP BY 1, 2 ORDER BY events DESC LIMIT 1000""", (win.start, win.end))
        except Exception as exc:
            logger.warning("ai_audit_daily_action unavailable: %s", exc)
            acts = []
        out["kpis"]["actions"] = len(acts)
    else:
        acts = execute_query(
            f"""SELECT service_name, '' AS action_name, SUM(events) AS events, SUM(errors) AS errors,
                       MAX(actors) AS peak_actors, COUNT(DISTINCT workspace_id) AS peak_workspaces
                FROM ai_audit_daily_service WHERE usage_date BETWEEN %s AND %s{ws}
                GROUP BY 1 ORDER BY events DESC""", tuple(params))
    out["actions"] = [{"service_name": a["service_name"], "action_name": a.get("action_name") or None,
                       "events": int(a.get("events") or 0), "errors": int(a.get("errors") or 0),
                       "peak_daily_actors": int(a.get("peak_actors") or 0),
                       "peak_daily_workspaces": int(a.get("peak_workspaces") or 0)} for a in acts]
    return out

"""Billing / cost data — read-only service layer over Lakebase cache.

Architecture:
  • Daily-grain billing tables are populated by ``workflows/09_discover_billing``
    → Delta → ``02_sync_to_lakebase`` mirror:
      billing_gateway_cost_daily   – model spend via Unity Gateway (MODEL_SERVING rows
                                     with usage_metadata.ai_gateway.endpoint_id),
                                     by workspace/endpoint/SKU/run_by. This is the
                                     "AI cost" source for every page outside Legacy.
      billing_product_daily        – all-product costs by workspace (neutral).
      billing_external_model_spend – external-model $ routed through the gateway.
  • v1 (non-gateway model serving, Legacy AI Gateway tab only):
      billing_serving_daily        – model-serving cost by endpoint/SKU/workspace
      billing_token_daily          – token usage by endpoint/workspace
      billing_user_endpoint_daily  – per-user token usage by endpoint
  • Token / request figures for the gateway come from ``uag_usage_daily_fact``
    (workflow 11; carries workspace_id; 30-day window). Service attribution from
    ``uag_endpoint_service_map``.
  • A metadata table (``billing_cache_meta``) tracks last-refresh timestamps,
    stamped by the workflow's sync task.
  • All read queries hit Lakebase (< 100 ms). No in-app refresh — the workflow
    owns it (runs every 30 min on the same schedule as other discovery tasks).
"""
from __future__ import annotations

import httpx
from typing import List, Dict, Any, Optional

from backend.config import (
    _get_workspace_client,
    get_databricks_host,
    get_databricks_headers,
    find_serverless_warehouse_id,
)
from backend.database import (
    execute_query,
    execute_one,
    execute_update,
    DatabasePool,
)

import logging
import time

logger = logging.getLogger(__name__)

# AI products shown on Governance › Cost Overview (billing_origin_product values).
# Apps and SQL are general-purpose, so they're left out.
AI_PRODUCTS = ("MODEL_SERVING", "AI_FUNCTIONS", "VECTOR_SEARCH", "LAKEBASE", "DATABASE", "GENIE",
               "AGENT_BRICKS", "SUPERVISOR_AGENT", "AGENT_EVALUATION", "AI_GATEWAY", "AI_RUNTIME")
AI_TOP_USERS = 100

# Legacy global — refresh now runs in the discovery workflow, not in the app.
# Kept as a constant False so ``get_cache_status()`` / ``get_all_page_data()``
# keep returning the expected shape.
_refresh_in_progress = False


# Shared with mlflow_service.py / vector_search_service.py — see
# backend/utils/access_scope.py. Local aliases keep every call site below
# unchanged.
from backend.utils.access_scope import NoAccess as _NoAccess, resolve_ws_ids as _resolve_ws_ids

# SQL warehouse helper constants — used by ``_execute_system_sql`` which is
# now a general-purpose utility (called by ``discovery_service`` and others
# beyond just billing).
_TIMEOUT = 120.0  # system-table queries can be slow
_SQL_POLL_INTERVAL = 3
_SQL_POLL_MAX = 40  # ~2 min total


# =====================================================================
# SHARED HELPERS: SQL warehouse execution (used by multiple services)
# =====================================================================

def _find_warehouse_id() -> Optional[str]:
    """Find the best SQL warehouse (prefers serverless)."""
    return find_serverless_warehouse_id()


def _execute_system_sql(sql: str, warehouse_id: Optional[str] = None) -> List[Dict[str, Any]]:
    """Execute SQL against Databricks system tables via the SQL Statement
    Execution API.

    Handles async execution: if the initial request returns PENDING or
    RUNNING, polls the statement status until it completes or times out.

    Note: lives in billing_service for historical reasons; also used by
    discovery_service and others as a general-purpose system-table helper.
    """
    import time

    wh_id = warehouse_id or _find_warehouse_id()
    if not wh_id:
        logger.warning("No SQL warehouse found")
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
            logger.warning(
                "Statement %s timed out after %ss of polling",
                statement_id, _SQL_POLL_MAX * _SQL_POLL_INTERVAL,
            )
            return []

    if status != "SUCCEEDED":
        logger.warning("SQL status: %s", status)
        err = resp_json.get("status", {}).get("error", {})
        if err:
            logger.info("    Error: %s", err.get('message', ''))
        return []

    manifest = resp_json.get("manifest", {})
    columns = [c["name"] for c in manifest.get("schema", {}).get("columns", [])]
    data_array = resp_json.get("result", {}).get("data_array", [])
    return [dict(zip(columns, row)) for row in data_array]


# =====================================================================
# DDL: ensure Lakebase cache tables exist
# =====================================================================

def ensure_billing_tables():
    """Create the billing cache tables in Lakebase if they don't already exist.

    Called once at app startup so the read-path queries always have a valid
    target, even before the first refresh completes.
    """
    ddl_statements = [
        # Daily model-serving cost data (from system.billing.usage)
        """
        CREATE TABLE IF NOT EXISTS billing_serving_daily (
            usage_date    DATE          NOT NULL,
            workspace_id  TEXT          NOT NULL,
            endpoint_name TEXT          NOT NULL,
            sku_name      TEXT          NOT NULL DEFAULT '',
            total_dbus    NUMERIC(18,4) NOT NULL DEFAULT 0,
            total_cost_usd NUMERIC(18,4) NOT NULL DEFAULT 0,
            PRIMARY KEY (usage_date, workspace_id, endpoint_name, sku_name)
        )
        """,
        # Daily token usage data (from system.serving.endpoint_usage)
        """
        CREATE TABLE IF NOT EXISTS billing_token_daily (
            usage_date       DATE    NOT NULL,
            workspace_id     TEXT    NOT NULL,
            endpoint_name    TEXT    NOT NULL,
            request_count    BIGINT  NOT NULL DEFAULT 0,
            input_tokens     BIGINT  NOT NULL DEFAULT 0,
            output_tokens    BIGINT  NOT NULL DEFAULT 0,
            avg_input_tokens NUMERIC(12,2) NOT NULL DEFAULT 0,
            avg_output_tokens NUMERIC(12,2) NOT NULL DEFAULT 0,
            PRIMARY KEY (usage_date, workspace_id, endpoint_name)
        )
        """,
        # Daily all-product cost data (from system.billing.usage)
        """
        CREATE TABLE IF NOT EXISTS billing_product_daily (
            usage_date              DATE          NOT NULL,
            workspace_id            TEXT          NOT NULL,
            billing_origin_product  TEXT          NOT NULL,
            total_dbus              NUMERIC(18,4) NOT NULL DEFAULT 0,
            total_cost_usd          NUMERIC(18,4) NOT NULL DEFAULT 0,
            PRIMARY KEY (usage_date, workspace_id, billing_origin_product)
        )
        """,
        # Refresh metadata – one row per cache key
        """
        CREATE TABLE IF NOT EXISTS billing_cache_meta (
            cache_key      TEXT PRIMARY KEY,
            last_refreshed TIMESTAMP WITH TIME ZONE,
            rows_loaded    INTEGER NOT NULL DEFAULT 0
        )
        """,
        # Per-user, per-endpoint token usage (from system.serving.endpoint_usage)
        # This is the authoritative source for user identity (requester field).
        # Cost-by-user is computed at read time by joining with billing_serving_daily.
        """
        CREATE TABLE IF NOT EXISTS billing_user_endpoint_daily (
            usage_date     DATE    NOT NULL,
            workspace_id   TEXT    NOT NULL,
            endpoint_name  TEXT    NOT NULL,
            user_identity  TEXT    NOT NULL DEFAULT '',
            request_count  BIGINT  NOT NULL DEFAULT 0,
            input_tokens   BIGINT  NOT NULL DEFAULT 0,
            output_tokens  BIGINT  NOT NULL DEFAULT 0,
            PRIMARY KEY (usage_date, workspace_id, endpoint_name, user_identity)
        )
        """,
        # Actual per-user $ via Unity Gateway v2 attribution (identity_metadata.run_by).
        # Populated by 09_discover_billing → 02_sync. Empty on workspaces without v2 attribution.
        """
        CREATE TABLE IF NOT EXISTS billing_user_cost_daily (
            usage_date     DATE          NOT NULL,
            workspace_id   TEXT          NOT NULL,
            endpoint_id    TEXT          NOT NULL DEFAULT '',
            endpoint_name  TEXT          NOT NULL DEFAULT '',
            run_by         TEXT          NOT NULL DEFAULT '',
            total_dbus     NUMERIC(18,4) NOT NULL DEFAULT 0,
            total_cost_usd NUMERIC(18,4) NOT NULL DEFAULT 0,
            last_synced    TIMESTAMP WITH TIME ZONE DEFAULT NOW(),
            PRIMARY KEY (usage_date, workspace_id, endpoint_id, run_by)
        )
        """,
        # Cost attributed by custom_tag (window aggregate, no date grain).
        # Populated by workflow 09; workspace-agnostic (tags span workspaces).
        """
        CREATE TABLE IF NOT EXISTS billing_cost_by_tag (
            tag_key        TEXT          NOT NULL,
            tag_value      TEXT          NOT NULL,
            total_cost_usd NUMERIC(18,4) NOT NULL DEFAULT 0,
            last_synced    TIMESTAMP WITH TIME ZONE DEFAULT NOW(),
            PRIMARY KEY (tag_key, tag_value)
        )
        """,
        # NOTE: billing_external_model_spend is intentionally NOT created here.
        # It is created and owned by the discovery workflow (02_sync_to_lakebase),
        # like agent_tool_usage / agent_eval_scores — so the workflow can
        # TRUNCATE/INSERT it freely with no owner-side ALTER and no
        # "restart the app before discovery" ordering dependency. The app still
        # READs it in get_all_page_data (a read doesn't create ownership).
        # Indexes for fast workspace-filtered reads
        "CREATE INDEX IF NOT EXISTS idx_bsd_ws  ON billing_serving_daily  (workspace_id)",
        "CREATE INDEX IF NOT EXISTS idx_btd_ws  ON billing_token_daily    (workspace_id)",
        "CREATE INDEX IF NOT EXISTS idx_bpd_ws  ON billing_product_daily  (workspace_id)",
        "CREATE INDEX IF NOT EXISTS idx_bued_ws ON billing_user_endpoint_daily (workspace_id)",
        "CREATE INDEX IF NOT EXISTS idx_bucd_ws ON billing_user_cost_daily (workspace_id)",
        "CREATE INDEX IF NOT EXISTS idx_btag_key ON billing_cost_by_tag (tag_key)",
        # Add value_text column (idempotent) for storing non-numeric metadata
        "ALTER TABLE billing_cache_meta ADD COLUMN IF NOT EXISTS value_text TEXT",
        # Reconcile last_synced on billing_cost_by_tag. This table is created and
        # owned by the app SP, so the sync workflow (a different Postgres role)
        # cannot ALTER it — only the owner can. The workflow writes last_synced
        # on INSERT, so the column must exist before the first sync or the INSERT
        # fails on a missing column and the Cost by Tag tab stays empty.
        "ALTER TABLE billing_cost_by_tag ADD COLUMN IF NOT EXISTS last_synced TIMESTAMP WITH TIME ZONE DEFAULT NOW()",
        # billing_user_cost_daily is likewise app-SP-owned; the sync workflow (a
        # different Postgres role) writes last_synced on INSERT but cannot ALTER
        # a table it does not own. Reconcile the column here, as the owner, so the
        # INSERT stops failing and the "Actual" per-user cost stops going stale.
        "ALTER TABLE billing_user_cost_daily ADD COLUMN IF NOT EXISTS last_synced TIMESTAMP WITH TIME ZONE DEFAULT NOW()",
        # (No billing_external_model_spend reconcile — workflow-owned, see note above.)
    ]

    for stmt in ddl_statements:
        try:
            execute_update(stmt)
        except Exception as exc:
            # Table may already exist or DDL may fail in edge cases – log and continue
            logger.warning("DDL warning: %s", exc)

    logger.info("Billing cache tables ensured")


# =====================================================================
# REFRESH: now owned by workflows/09_discover_billing.py
# =====================================================================
# The in-app refresh path was removed. The discovery workflow pulls
# from system.billing.usage + system.serving.endpoint_usage every
# 30 min, writes to Delta, and 02_sync_to_lakebase mirrors the four
# billing tables into Lakebase. The workflow also stamps
# ``billing_cache_meta.last_refreshed`` after each successful sync,
# so ``get_cache_status()`` continues to surface freshness info.

def maybe_refresh_async() -> None:
    """No-op stub. Refresh is now owned by the discovery workflow.

    Kept as a callable so existing read functions that invoke it
    defensively don't break. Safe to remove once all call sites are
    cleaned up in a follow-up.
    """
    return


# =====================================================================
# READ: fast queries from Lakebase
# =====================================================================

def _ws_clause(alias: str, workspace_id: Optional[str]) -> str:
    """Return a SQL WHERE fragment for workspace filtering."""
    if workspace_id:
        return f"AND {alias}.workspace_id = %s"
    return ""


def _ws_params(workspace_id: Optional[str]) -> tuple:
    return (workspace_id,) if workspace_id else ()


# ── workspace helpers ────────────────────────────────────────────

_cached_ws_id: Optional[str] = None


def _persist_workspace_id(ws_id: str):
    """Save the workspace ID in billing_cache_meta so it survives restarts."""
    try:
        execute_update(
            """INSERT INTO billing_cache_meta (cache_key, last_refreshed, rows_loaded, value_text)
               VALUES ('current_workspace_id', NOW(), 0, %s)
               ON CONFLICT (cache_key) DO UPDATE
               SET value_text = EXCLUDED.value_text, last_refreshed = NOW()""",
            (ws_id,),
        )
    except Exception as exc:
        logger.warning("Could not persist workspace_id: %s", exc)


def get_current_workspace_id() -> Optional[str]:
    """Return the workspace ID of the workspace this app is running on.

    Priority:
      1. In-memory cache (instant)
      2. Databricks SDK – w.get_workspace_id() (authoritative)
      3. Persisted value in billing_cache_meta (fast, survives restarts)
    """
    global _cached_ws_id
    if _cached_ws_id:
        return _cached_ws_id

    # --- Step 2: ask the SDK (authoritative source) ---
    w = _get_workspace_client()
    if w:
        try:
            ws_id = w.get_workspace_id()
            if ws_id:
                _cached_ws_id = str(ws_id)
                _persist_workspace_id(_cached_ws_id)
                logger.info("Resolved workspace ID from SDK: %s", _cached_ws_id)
                return _cached_ws_id
        except Exception as exc:
            logger.warning("SDK get_workspace_id() failed: %s", exc)

    # --- Step 3: persisted value_text in cache_meta (fast) ---
    try:
        row = execute_one(
            "SELECT value_text FROM billing_cache_meta WHERE cache_key = 'current_workspace_id'"
        )
        if row and row.get("value_text"):
            _cached_ws_id = str(row["value_text"])
            return _cached_ws_id
    except Exception:
        pass

    return None


def get_available_workspaces(
    days: int = 90,
    allowed_workspace_ids: Optional[List[str]] = None,
) -> List[Dict[str, Any]]:
    """Workspaces with model spend via Unity Gateway in the window (the workspace picker list).

    ``allowed_workspace_ids``: None = no restriction (account admin);
    [] = no access, returns []; [ids...] = restrict to those workspaces.
    """
    if allowed_workspace_ids is not None and not allowed_workspace_ids:
        return []

    maybe_refresh_async()
    ws_filter = "AND workspace_id = ANY(%s)" if allowed_workspace_ids is not None else ""
    params: tuple = (days, allowed_workspace_ids) if allowed_workspace_ids is not None else (days,)
    try:
        return execute_query(
            f"""SELECT workspace_id,
                      SUM(total_dbus)::NUMERIC(18,2)           AS total_dbus,
                      COUNT(DISTINCT endpoint_id)::INT         AS endpoint_count
               FROM billing_gateway_cost_daily
               WHERE usage_date >= CURRENT_DATE - %s {ws_filter}
               GROUP BY workspace_id
               ORDER BY SUM(total_dbus) DESC""",
            params,
        )
    except Exception as exc:
        logger.info("gateway workspaces unavailable: %s", exc)
        return []



# ── v1 serving cost (non-gateway endpoints) ─────────────────────
# billing_serving_daily / billing_token_daily: every MODEL_SERVING endpoint, gateway or
# not. Read only by the Legacy AI Gateway surface (ServingEndpointCostSection) — never
# by the Unity Gateway Governance / Workspaces pages.

def get_serving_cost_summary(
    days: int = 30,
    workspace_id: Optional[str] = None,
    allowed_workspace_ids: Optional[List[str]] = None,
) -> Dict[str, Any]:
    maybe_refresh_async()

    try:
        ws_ids = _resolve_ws_ids(workspace_id, allowed_workspace_ids)
    except _NoAccess:
        return {"total_cost_usd": 0.0, "total_dbus": 0.0, "endpoint_count": 0,
                "cost_by_endpoint": {}, "dbus_by_endpoint": {}}

    ws = "AND s.workspace_id = ANY(%s)" if ws_ids is not None else ""
    params: tuple = (days, ws_ids) if ws_ids is not None else (days,)

    rows = execute_query(
        f"""SELECT endpoint_name,
                   SUM(total_dbus)::NUMERIC(18,2)      AS total_dbus,
                   SUM(total_cost_usd)::NUMERIC(18,2)  AS total_cost_usd
            FROM billing_serving_daily s
            WHERE s.usage_date >= CURRENT_DATE - %s
              {ws}
            GROUP BY endpoint_name
            ORDER BY total_cost_usd DESC""",
        params,
    )

    total_cost = sum(float(r.get("total_cost_usd") or 0) for r in rows)
    total_dbus = sum(float(r.get("total_dbus") or 0) for r in rows)
    cost_by_ep = {r["endpoint_name"]: float(r["total_cost_usd"] or 0) for r in rows}
    dbus_by_ep = {r["endpoint_name"]: float(r["total_dbus"] or 0) for r in rows}

    return {
        "total_cost_usd": round(total_cost, 2),
        "total_dbus": round(total_dbus, 2),
        "endpoint_count": len(rows),
        "cost_by_endpoint": cost_by_ep,
        "dbus_by_endpoint": dbus_by_ep,
    }


def get_serving_cost_trend(
    days: int = 30,
    workspace_id: Optional[str] = None,
    allowed_workspace_ids: Optional[List[str]] = None,
) -> List[Dict[str, Any]]:
    maybe_refresh_async()

    try:
        ws_ids = _resolve_ws_ids(workspace_id, allowed_workspace_ids)
    except _NoAccess:
        return []

    ws = "AND s.workspace_id = ANY(%s)" if ws_ids is not None else ""
    params: tuple = (days, ws_ids) if ws_ids is not None else (days,)

    return execute_query(
        f"""SELECT usage_date::TEXT                         AS day,
                   SUM(total_dbus)::NUMERIC(18,2)           AS total_dbus,
                   SUM(total_cost_usd)::NUMERIC(18,2)       AS total_cost_usd
            FROM billing_serving_daily s
            WHERE s.usage_date >= CURRENT_DATE - %s
              {ws}
            GROUP BY usage_date
            ORDER BY usage_date""",
        params,
    )


def get_serving_cost_by_sku(
    days: int = 30,
    workspace_id: Optional[str] = None,
    allowed_workspace_ids: Optional[List[str]] = None,
) -> List[Dict[str, Any]]:
    maybe_refresh_async()

    try:
        ws_ids = _resolve_ws_ids(workspace_id, allowed_workspace_ids)
    except _NoAccess:
        return []

    ws = "AND s.workspace_id = ANY(%s)" if ws_ids is not None else ""
    params: tuple = (days, ws_ids) if ws_ids is not None else (days,)

    return execute_query(
        f"""SELECT sku_name,
                   SUM(total_dbus)::NUMERIC(18,2)           AS total_dbus,
                   SUM(total_cost_usd)::NUMERIC(18,2)       AS total_cost_usd
            FROM billing_serving_daily s
            WHERE s.usage_date >= CURRENT_DATE - %s
              {ws}
            GROUP BY sku_name
            ORDER BY total_cost_usd DESC""",
        params,
    )


# ── token usage ──────────────────────────────────────────────────

def get_serving_token_usage(
    days: int = 30,
    workspace_id: Optional[str] = None,
    allowed_workspace_ids: Optional[List[str]] = None,
) -> List[Dict[str, Any]]:
    maybe_refresh_async()

    try:
        ws_ids = _resolve_ws_ids(workspace_id, allowed_workspace_ids)
    except _NoAccess:
        return []

    ws = "AND t.workspace_id = ANY(%s)" if ws_ids is not None else ""
    params: tuple = (days, ws_ids) if ws_ids is not None else (days,)

    return execute_query(
        f"""SELECT endpoint_name,
                   SUM(request_count)::BIGINT               AS request_count,
                   SUM(input_tokens)::BIGINT                AS total_input_tokens,
                   SUM(output_tokens)::BIGINT               AS total_output_tokens,
                   SUM(input_tokens + output_tokens)::BIGINT AS total_tokens,
                   ROUND(AVG(avg_input_tokens), 0)::BIGINT  AS avg_input_tokens,
                   ROUND(AVG(avg_output_tokens), 0)::BIGINT AS avg_output_tokens
            FROM billing_token_daily t
            WHERE t.usage_date >= CURRENT_DATE - %s
              {ws}
            GROUP BY endpoint_name
            ORDER BY total_tokens DESC
            LIMIT 50""",
        params,
    )


def get_serving_daily_tokens(
    days: int = 30,
    workspace_id: Optional[str] = None,
    allowed_workspace_ids: Optional[List[str]] = None,
) -> List[Dict[str, Any]]:
    maybe_refresh_async()

    try:
        ws_ids = _resolve_ws_ids(workspace_id, allowed_workspace_ids)
    except _NoAccess:
        return []

    ws = "AND t.workspace_id = ANY(%s)" if ws_ids is not None else ""
    params: tuple = (days, ws_ids) if ws_ids is not None else (days,)

    return execute_query(
        f"""SELECT usage_date::TEXT                         AS day,
                   SUM(request_count)::BIGINT               AS request_count,
                   SUM(input_tokens)::BIGINT                AS total_input_tokens,
                   SUM(output_tokens)::BIGINT               AS total_output_tokens
            FROM billing_token_daily t
            WHERE t.usage_date >= CURRENT_DATE - %s
              {ws}
            GROUP BY usage_date
            ORDER BY usage_date""",
        params,
    )


# ── model spend via Unity Gateway (v3) ──────────────────────────────────────
#
# ``billing_gateway_cost_daily`` (workflow 09 → 02_sync) holds MODEL_SERVING billing
# rows that carry ``usage_metadata.ai_gateway.endpoint_id``: model spend for gateway-routed traffic (not a gateway fee).
# Every Governance / Workspaces read below is built over that table. Non-gateway
# serving spend stays on the v1 functions above (Legacy tab) and billing_product_daily.
#
# Missing tables: the gateway tables may not be synced on a fresh deployment. Standalone
# reads return an empty result on failure; inside the shared page transaction each
# optional read runs in its own SAVEPOINT so one missing table cannot abort the rest.

def savepoint_query(cur, name: str, sql: str, params: tuple, label: str) -> List[Dict[str, Any]]:
    """Run one optional read inside its own SAVEPOINT on the shared page transaction.

    A missing / unsynced table rolls back only this read and yields [].
    """
    cur.execute(f"SAVEPOINT {name}")
    try:
        t0 = time.monotonic()
        cur.execute(sql, params)
        rows = [dict(r) for r in cur.fetchall()]
        cur.execute(f"RELEASE SAVEPOINT {name}")
        elapsed = time.monotonic() - t0
        if elapsed > 1.0:
            logger.warning("Slow page read %s (%.2fs, %d rows)", label, elapsed, len(rows))
        return rows
    except Exception as exc:
        cur.execute(f"ROLLBACK TO SAVEPOINT {name}")
        logger.info("%s unavailable (table not synced yet?): %s", label, exc)
        return []


def get_cost_by_user(
    days: int = 30,
    workspace_id: Optional[str] = None,
    allowed_workspace_ids: Optional[List[str]] = None,
) -> List[Dict[str, Any]]:
    """Top users by model spend via Unity Gateway (billing_gateway_cost_daily grouped by run_by)."""
    try:
        ws_ids = _resolve_ws_ids(workspace_id, allowed_workspace_ids)
    except _NoAccess:
        return []

    ws = "AND workspace_id = ANY(%s)" if ws_ids is not None else ""
    params: tuple = (days, ws_ids) if ws_ids is not None else (days,)
    try:
        return execute_query(
            f"""SELECT run_by                                AS user_identity,
                       SUM(total_dbus)::NUMERIC(18,2)        AS total_dbus,
                       SUM(total_cost_usd)::NUMERIC(18,2)    AS total_cost_usd
                FROM billing_gateway_cost_daily
                WHERE usage_date >= CURRENT_DATE - %s {ws}
                GROUP BY run_by
                ORDER BY total_cost_usd DESC
                LIMIT 25""",
            params,
        )
    except Exception as exc:
        logger.info("gateway cost by user unavailable: %s", exc)
        return []


# ── product costs ────────────────────────────────────────────────

def get_all_product_costs(
    days: int = 30,
    workspace_id: Optional[str] = None,
    allowed_workspace_ids: Optional[List[str]] = None,
) -> List[Dict[str, Any]]:
    maybe_refresh_async()

    try:
        ws_ids = _resolve_ws_ids(workspace_id, allowed_workspace_ids)
    except _NoAccess:
        return []

    ws = "AND p.workspace_id = ANY(%s)" if ws_ids is not None else ""
    params: tuple = (days, ws_ids) if ws_ids is not None else (days,)

    return execute_query(
        f"""SELECT billing_origin_product,
                   SUM(total_dbus)::NUMERIC(18,2)            AS total_dbus,
                   SUM(total_cost_usd)::NUMERIC(18,2)        AS total_cost_usd
            FROM billing_product_daily p
            WHERE p.usage_date >= CURRENT_DATE - %s
              {ws}
            GROUP BY billing_origin_product
            ORDER BY total_cost_usd DESC""",
        params,
    )


# Cost-by-tag is served by the v3 "Spend by service tag" card (uag_cost_by_service_tag);
# the v1 billing_cost_by_tag table is no longer read by the app.


# ── cache status ─────────────────────────────────────────────────

def get_cache_status() -> Dict[str, Any]:
    """Return info about cache freshness."""
    rows = execute_query("SELECT * FROM billing_cache_meta ORDER BY cache_key")
    is_refreshing = _refresh_in_progress
    entries = {}
    for r in rows:
        if r["cache_key"] == "current_workspace_id":
            continue
        entries[r["cache_key"]] = {
            "last_refreshed": r["last_refreshed"].isoformat() if r["last_refreshed"] else None,
            "rows_loaded": r["rows_loaded"],
        }
    return {
        "is_refreshing": is_refreshing,
        "caches": entries,
    }


# =====================================================================
# COMPOSITE: single-request endpoint for the Governance page
# =====================================================================

def _empty_page_data() -> Dict[str, Any]:
    """Shape-compatible empty response for a caller with no workspace access.

    Returned instead of querying Lakebase at all when the access-scope
    resolves to "nothing" — see ``backend.utils.access_scope``.
    """
    return {
        "current_workspace_id": get_current_workspace_id(),
        "cache_status": {"is_refreshing": _refresh_in_progress, "caches": {}},
        "workspaces": [],
        "summary": {"total_cost_usd": 0.0, "total_dbus": 0.0, "endpoint_count": 0},
        "by_sku": [],
        "ai_products": [],
        "ai_daily": [],
        "window": None,
        "ai_users": {"window_days": 30, "attributed_usd": 0.0, "unattributed_usd": 0.0, "user_count": 0, "users": []},
        "external_model_spend": [],
        "cost_by_service": [],
        "cost_by_user_service": [],
    }


def get_all_page_data(
    days: int = 30,
    workspace_id: "str | list[str] | None" = None,
    allowed_workspace_ids: Optional[List[str]] = None,
    start_date: Optional[str] = None,
    end_date: Optional[str] = None,
    grain: str = "day",
) -> Dict[str, Any]:
    """Return ALL Unity Gateway billing data the Governance page needs in one connection.

    Cost is gateway-attributed only (``billing_gateway_cost_daily``); token and request
    figures come from ``uag_usage_daily_fact`` (30-day window, carries workspace_id).
    All-products cost (``billing_product_daily``) is neutral and includes non-gateway spend.

    ``allowed_workspace_ids`` is the caller's access scope (see
    ``backend.utils.access_scope.resolve_scope``):
      • None      — no restriction (real account admin).
      • [ids...]  — restrict every query below to these workspaces.
      • []        — caller has no workspace access; short-circuit WITHOUT touching Lakebase.
    """
    from psycopg2.extras import RealDictCursor

    maybe_refresh_async()

    try:
        # Combines the (single- or multi-select) workspace_id request with the
        # caller's access scope; `= ANY(%s)` handles both a single id and a list.
        ws_ids = _resolve_ws_ids(workspace_id, allowed_workspace_ids)
    except _NoAccess:
        return _empty_page_data()

    from backend.utils.time_window import bucket_sql, resolve_window
    win = resolve_window(start_date, end_date, days, grain)
    lo, hi = win.start, win.end
    bucket = bucket_sql("usage_date", win.grain)

    scoped = ws_ids is not None
    base: tuple = (lo, hi, ws_ids) if scoped else (lo, hi)
    ws_g = "AND workspace_id = ANY(%s)" if scoped else ""     # model spend (via Unity Gateway) / products / fact
    ws_gu = "AND u.workspace_id = ANY(%s)" if scoped else ""  # aliased twin for JOIN queries

    with DatabasePool.get_connection() as conn:
        cur = conn.cursor(cursor_factory=RealDictCursor)

        # 1. workspaces picker — model spend via Unity Gateway per workspace (scoped).
        workspaces = savepoint_query(cur, "sp_gw_ws", f"""
            SELECT workspace_id,
                   SUM(total_dbus)::NUMERIC(18,2)        AS total_dbus,
                   COUNT(DISTINCT endpoint_id)::INT      AS endpoint_count
            FROM billing_gateway_cost_daily
            WHERE usage_date BETWEEN %s AND %s {ws_g}
            GROUP BY workspace_id ORDER BY SUM(total_dbus) DESC""", base, "gateway workspaces")

        # 2. gateway summary totals
        summary_rows = savepoint_query(cur, "sp_gw_sum", f"""
            SELECT COUNT(DISTINCT endpoint_id)::INT          AS endpoint_count,
                   SUM(total_dbus)::NUMERIC(18,2)            AS total_dbus,
                   SUM(total_cost_usd)::NUMERIC(18,2)        AS total_cost_usd
            FROM billing_gateway_cost_daily
            WHERE usage_date BETWEEN %s AND %s {ws_g}""", base, "gateway summary")

        # 4. model spend (via Unity Gateway) by SKU
        by_sku = savepoint_query(cur, "sp_gw_sku", f"""
            SELECT sku_name,
                   SUM(total_dbus)::NUMERIC(18,2)            AS total_dbus,
                   SUM(total_cost_usd)::NUMERIC(18,2)        AS total_cost_usd
            FROM billing_gateway_cost_daily
            WHERE usage_date BETWEEN %s AND %s {ws_g}
            GROUP BY sku_name ORDER BY total_cost_usd DESC""", base, "gateway by sku")

        # 10. model spend (via Unity Gateway) per UC service (endpoint_id → uag_endpoint_service_map)
        cost_by_service = savepoint_query(cur, "sp_gw_svc", f"""
            SELECT m.service_name, MAX(m.service_type) AS service_type,
                   SUM(u.total_dbus)::NUMERIC(18,2)     AS total_dbus,
                   SUM(u.total_cost_usd)::NUMERIC(18,2) AS total_cost_usd,
                   COUNT(DISTINCT u.run_by)             AS users
            FROM billing_gateway_cost_daily u
            JOIN uag_endpoint_service_map m ON m.endpoint_id = u.endpoint_id
            WHERE u.usage_date BETWEEN %s AND %s {ws_gu}
            GROUP BY m.service_name ORDER BY total_cost_usd DESC LIMIT 50""", base, "gateway cost by service")

        # 11. model spend (via Unity Gateway) per user × service
        cost_by_user_service = savepoint_query(cur, "sp_gw_usvc", f"""
            SELECT u.run_by AS user_identity, m.service_name,
                   SUM(u.total_cost_usd)::NUMERIC(18,2) AS total_cost_usd
            FROM billing_gateway_cost_daily u
            JOIN uag_endpoint_service_map m ON m.endpoint_id = u.endpoint_id
            WHERE u.usage_date BETWEEN %s AND %s {ws_gu}
            GROUP BY u.run_by, m.service_name ORDER BY total_cost_usd DESC LIMIT 100""", base, "gateway cost by user x service")

        # 13. all AI products (Cost Overview): totals and daily series from billing_product_daily.
        ai_base: tuple = (lo, hi, list(AI_PRODUCTS), ws_ids) if scoped else (lo, hi, list(AI_PRODUCTS))
        # The per-period series as a plain GROUP BY (Postgres can hash-aggregate it in
        # parallel), with each product's totals summed from it here; the distinct
        # workspaces per product from (product, workspace) pairs. One GROUPING SETS query
        # with COUNT(DISTINCT) forced a sort of every row (~1.5M AI-product rows for 12
        # months on a large account; 2.4 s).
        ai_series = savepoint_query(cur, "sp_ai_prod", f"""
            SELECT ({bucket})::TEXT                   AS day,
                   billing_origin_product            AS product,
                   SUM(total_dbus)                    AS total_dbus,
                   SUM(total_cost_usd)                AS total_cost_usd
            FROM billing_product_daily
            WHERE usage_date BETWEEN %s AND %s AND billing_origin_product = ANY(%s) {ws_g}
            GROUP BY 1, 2""", ai_base, "AI products")
        ai_ws = savepoint_query(cur, "sp_ai_prod_ws", f"""
            SELECT product, COUNT(*)::INT AS workspaces
            FROM (SELECT DISTINCT billing_origin_product AS product, workspace_id
                  FROM billing_product_daily
                  WHERE usage_date BETWEEN %s AND %s AND billing_origin_product = ANY(%s) {ws_g}) p
            GROUP BY product""", ai_base, "AI products (workspaces)")
        from decimal import Decimal, ROUND_HALF_UP
        _q2 = Decimal("0.01")

        def _r2(v) -> Decimal:
            return Decimal(str(v or 0)).quantize(_q2, rounding=ROUND_HALF_UP)

        _tot: Dict[str, Dict[str, Decimal]] = {}
        for r in ai_series:
            t = _tot.setdefault(r["product"], {"dbus": Decimal(0), "cost": Decimal(0)})
            t["dbus"] += Decimal(str(r["total_dbus"] or 0))
            t["cost"] += Decimal(str(r["total_cost_usd"] or 0))
        _ws = {r["product"]: int(r["workspaces"] or 0) for r in ai_ws}
        ai_products = sorted(
            ({"product": p, "total_dbus": _r2(t["dbus"]), "total_cost_usd": _r2(t["cost"]),
              "workspaces": _ws.get(p, 0)} for p, t in _tot.items()),
            key=lambda r: -float(r["total_cost_usd"]))
        ai_daily = sorted(
            ({"day": r["day"], "product": r["product"], "total_cost_usd": _r2(r["total_cost_usd"])}
             for r in ai_series),
            key=lambda r: (r["day"], r["product"]))

        # 14. AI spend per user per day (billing_ai_user_daily) over the chosen range.
        u_base: tuple = (lo, hi, ws_ids) if scoped else (lo, hi)
        # One scan of billing_ai_user_daily (~1.3M rows / 12 months): aggregate per user ×
        # product once, then take the top users' split and the attribution totals from it.
        ai_user_rows = savepoint_query(cur, "sp_ai_users", f"""
            WITH agg AS MATERIALIZED (
                SELECT principal, product, MIN(basis) AS basis, COUNT(DISTINCT basis) AS bases,
                       SUM(total_cost_usd) AS cost
                FROM billing_ai_user_daily
                WHERE usage_date BETWEEN %s AND %s {ws_g}
                GROUP BY principal, product
            ),
            t AS (
                SELECT principal FROM agg WHERE principal <> ''
                GROUP BY principal ORDER BY SUM(cost) DESC LIMIT {AI_TOP_USERS}
            )
            SELECT a.principal, a.product, a.basis, a.bases, a.cost::NUMERIC(18,2) AS total_cost_usd,
                   NULL::NUMERIC AS attributed, NULL::NUMERIC AS unattributed, NULL::INT AS users
            FROM agg a JOIN t USING (principal)
            UNION ALL
            SELECT NULL, NULL, NULL, NULL, NULL,
                   SUM(CASE WHEN principal <> '' THEN cost ELSE 0 END)::NUMERIC(18,2),
                   SUM(CASE WHEN principal = ''  THEN cost ELSE 0 END)::NUMERIC(18,2),
                   COUNT(DISTINCT NULLIF(principal, ''))::INT
            FROM agg""", u_base, "AI spend by user")
        ai_user_split = [r for r in ai_user_rows if r["principal"] is not None]
        ai_attr = [r for r in ai_user_rows if r["principal"] is None]

        # 12. external-model spend for the chosen range and scope, from the per-day table
        #     (workflow 09). Until that is synced, the window aggregate (no date, no
        #     workspace: account admins only, as before).
        cur.execute("SELECT to_regclass('billing_external_model_spend_daily') IS NOT NULL AS ok")
        if (cur.fetchone() or {}).get("ok"):
            external_model_spend = savepoint_query(cur, "sp_ext", f"""
                SELECT provider, model, endpoint_name, SUM(call_count)::BIGINT AS call_count,
                       SUM(total_cost_usd)::NUMERIC(18,6) AS total_cost_usd, MAX(last_seen) AS last_seen
                FROM billing_external_model_spend_daily
                WHERE usage_date BETWEEN %s AND %s {ws_g}
                GROUP BY provider, model, endpoint_name
                HAVING SUM(total_cost_usd) > 0
                ORDER BY total_cost_usd DESC""", base, "external model spend")
        elif scoped:
            external_model_spend = []
        else:
            external_model_spend = savepoint_query(cur, "sp_ext", """
                SELECT provider, model, endpoint_name, call_count,
                       total_cost_usd::NUMERIC(18,6) AS total_cost_usd, last_seen
                FROM billing_external_model_spend
                ORDER BY total_cost_usd DESC""", (), "external model spend")

        # Read cache_meta LAST so timestamps reflect the same state as the data
        cur.execute("SELECT * FROM billing_cache_meta ORDER BY cache_key")
        cache_rows = [dict(r) for r in cur.fetchall()]

        cur.close()

    # Assemble cache_status (exclude non-cache metadata entries)
    cache_entries = {}
    for r in cache_rows:
        if r["cache_key"] == "current_workspace_id":
            continue
        cache_entries[r["cache_key"]] = {
            "last_refreshed": r["last_refreshed"].isoformat() if r["last_refreshed"] else None,
            # rows_loaded is an account-wide count; omit it for scoped callers.
            **({"rows_loaded": r["rows_loaded"]} if allowed_workspace_ids is None else {}),
        }

    users: Dict[str, Dict[str, Any]] = {}
    for r in ai_user_split:
        u = users.setdefault(r["principal"], {"principal": r["principal"], "total_cost_usd": 0.0,
                                              "basis": r.get("basis"), "products": {}})
        if r.get("basis") != u["basis"] or int(r.get("bases") or 1) > 1:
            u["basis"] = "mixed"  # e.g. called a model AND owns a Vector Search endpoint
        cost = float(r.get("total_cost_usd") or 0)
        u["products"][r["product"]] = round(cost, 2)
        u["total_cost_usd"] = round(u["total_cost_usd"] + cost, 2)
    attr = ai_attr[0] if ai_attr else {}
    ai_users = {
        "window_days": win.days,
        "attributed_usd": round(float(attr.get("attributed") or 0), 2),
        "unattributed_usd": round(float(attr.get("unattributed") or 0), 2),
        "user_count": int(attr.get("users") or 0),
        "users": sorted(users.values(), key=lambda u: -u["total_cost_usd"]),
    }

    summary = summary_rows[0] if summary_rows else {}
    total_cost = float(summary.get("total_cost_usd") or 0)
    total_dbus = float(summary.get("total_dbus") or 0)

    return {
        "current_workspace_id": get_current_workspace_id(),
        "window": win.as_dict(),
        "cache_status": {"is_refreshing": _refresh_in_progress, "caches": cache_entries},
        "workspaces": workspaces,
        "summary": {
            "total_cost_usd": round(total_cost, 2),
            "total_dbus": round(total_dbus, 2),
            "endpoint_count": int(summary.get("endpoint_count") or 0),
        },
        "by_sku": by_sku,
        "ai_products": ai_products,
        "ai_daily": ai_daily,
        "ai_users": ai_users,
        "cost_by_service": cost_by_service,
        "cost_by_user_service": cost_by_user_service,
        "external_model_spend": external_model_spend,
    }

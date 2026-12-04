"""Service for Knowledge Bases monitoring — Vector Search + Lakebase discovery, caching, and billing."""
import logging
import json as _json
from typing import List, Dict, Any, Optional
from urllib.parse import quote

from backend.config import _get_workspace_client, get_databricks_host, get_databricks_headers, find_serverless_warehouse_id
from backend.database import execute_query, execute_update

logger = logging.getLogger(__name__)

_TIMEOUT = 15.0
_SQL_POLL_INTERVAL = 3
_SQL_POLL_MAX = 20


# ── Lakebase DDL ──────────────────────────────────────────────


# ── Date window for the Retrieval & Memory page ──────────────────────────────
# Routes accept start_date / end_date; they set this per-request window and every
# usage_date filter below reads it (falling back to "the last `days` days").
import contextvars as _contextvars

_WINDOW: "_contextvars.ContextVar[Optional[tuple]]" = _contextvars.ContextVar("vs_window", default=None)


def set_window(start_date: Optional[str], end_date: Optional[str]) -> None:
    """Called by the API layer for each request (None, None = no explicit range)."""
    _WINDOW.set((start_date, end_date) if (start_date or end_date) else None)


def _win(days: int) -> Dict[str, Any]:
    from backend.utils.time_window import resolve_window
    start, end = _WINDOW.get() or (None, None)
    w = resolve_window(start, end, days)
    return {"days": w.days, "lo": w.start, "hi": w.end}

def ensure_vector_search_tables():
    """Create vector search cache tables in Lakebase."""
    ddl_statements = [
        """
        CREATE TABLE IF NOT EXISTS vector_search_endpoints (
            endpoint_name  TEXT PRIMARY KEY,
            endpoint_id    TEXT,
            status         TEXT,
            endpoint_type  TEXT,
            num_indexes    INT DEFAULT 0,
            creator        TEXT,
            workspace_id   TEXT,
            created_at     TIMESTAMP,
            last_synced    TIMESTAMP WITH TIME ZONE DEFAULT NOW()
        )
        """,
        "CREATE INDEX IF NOT EXISTS idx_vse_status ON vector_search_endpoints (status)",
        """
        CREATE TABLE IF NOT EXISTS vector_search_indexes (
            index_name     TEXT NOT NULL,
            endpoint_name  TEXT NOT NULL,
            index_type     TEXT,
            primary_key    TEXT,
            creator        TEXT,
            workspace_id   TEXT,
            detailed_state TEXT,
            indexed_row_count INT DEFAULT 0,
            ready          BOOLEAN DEFAULT FALSE,
            status_message TEXT,
            source_table   TEXT,
            embedding_model TEXT,
            pipeline_type  TEXT,
            last_synced    TIMESTAMP WITH TIME ZONE DEFAULT NOW(),
            PRIMARY KEY (endpoint_name, index_name)
        )
        """,
        "CREATE INDEX IF NOT EXISTS idx_vsi_endpoint ON vector_search_indexes (endpoint_name)",
        "CREATE INDEX IF NOT EXISTS idx_vsi_type ON vector_search_indexes (index_type)",
        # Add columns to existing tables (idempotent)
        "ALTER TABLE vector_search_indexes ADD COLUMN IF NOT EXISTS detailed_state TEXT",
        "ALTER TABLE vector_search_indexes ADD COLUMN IF NOT EXISTS indexed_row_count INT DEFAULT 0",
        "ALTER TABLE vector_search_indexes ADD COLUMN IF NOT EXISTS ready BOOLEAN DEFAULT FALSE",
        "ALTER TABLE vector_search_indexes ADD COLUMN IF NOT EXISTS status_message TEXT",
        "ALTER TABLE vector_search_indexes ADD COLUMN IF NOT EXISTS source_table TEXT",
        "ALTER TABLE vector_search_indexes ADD COLUMN IF NOT EXISTS embedding_model TEXT",
        "ALTER TABLE vector_search_indexes ADD COLUMN IF NOT EXISTS pipeline_type TEXT",
        # Endpoint health history (one row per discovery run per endpoint)
        """
        CREATE TABLE IF NOT EXISTS vector_search_health_history (
            endpoint_name  TEXT NOT NULL,
            status         TEXT NOT NULL,
            num_indexes    INT DEFAULT 0,
            recorded_at    TIMESTAMP WITH TIME ZONE DEFAULT NOW()
        )
        """,
        "CREATE INDEX IF NOT EXISTS idx_vshh_ep ON vector_search_health_history (endpoint_name)",
        "CREATE INDEX IF NOT EXISTS idx_vshh_ts ON vector_search_health_history (recorded_at DESC)",
        """
        CREATE TABLE IF NOT EXISTS kb_billing_daily (
            usage_date          DATE NOT NULL,
            product             TEXT NOT NULL,
            workspace_id        TEXT NOT NULL,
            endpoint_name       TEXT DEFAULT '',
            workload_type       TEXT DEFAULT 'other',
            total_dbus          NUMERIC(18,4) DEFAULT 0,
            total_cost_usd      NUMERIC(18,4) DEFAULT 0,
            last_synced         TIMESTAMP WITH TIME ZONE DEFAULT NOW(),
            PRIMARY KEY (usage_date, product, workspace_id, endpoint_name, workload_type)
        )
        """,
        "CREATE INDEX IF NOT EXISTS idx_kbd_product ON kb_billing_daily (product)",
        "CREATE INDEX IF NOT EXISTS idx_kbd_date ON kb_billing_daily (usage_date DESC)",
        """
        CREATE TABLE IF NOT EXISTS gateway_usage_daily (
            usage_date      DATE NOT NULL,
            endpoint_name   TEXT NOT NULL,
            requester       TEXT DEFAULT '',
            request_count   BIGINT DEFAULT 0,
            input_tokens    BIGINT DEFAULT 0,
            output_tokens   BIGINT DEFAULT 0,
            error_count     BIGINT DEFAULT 0,
            last_synced     TIMESTAMP WITH TIME ZONE DEFAULT NOW(),
            PRIMARY KEY (usage_date, endpoint_name, requester)
        )
        """,
        "CREATE INDEX IF NOT EXISTS idx_gud_date ON gateway_usage_daily (usage_date DESC)",
        "CREATE INDEX IF NOT EXISTS idx_gud_ep ON gateway_usage_daily (endpoint_name)",
        """
        CREATE TABLE IF NOT EXISTS gateway_usage_hourly (
            hour            TEXT NOT NULL,
            endpoint_name   TEXT DEFAULT '',
            request_count   BIGINT DEFAULT 0,
            input_tokens    BIGINT DEFAULT 0,
            output_tokens   BIGINT DEFAULT 0,
            error_count     BIGINT DEFAULT 0,
            last_synced     TIMESTAMP WITH TIME ZONE DEFAULT NOW(),
            PRIMARY KEY (hour, endpoint_name)
        )
        """,
        """
        CREATE TABLE IF NOT EXISTS lakebase_instances (
            instance_name  TEXT PRIMARY KEY,
            instance_id    TEXT,
            state          TEXT,
            capacity       TEXT,
            pg_version     TEXT,
            read_write_dns TEXT,
            read_only_dns  TEXT,
            creator        TEXT,
            created_at     TEXT,
            last_synced    TIMESTAMP WITH TIME ZONE DEFAULT NOW()
        )
        """,
    ]
    for stmt in ddl_statements:
        try:
            execute_update(stmt)
        except Exception as exc:
            logger.warning("Vector search DDL warning: %s", exc)
    logger.info("Vector search cache tables ensured")


# ── Discovery (REST API → Lakebase) ──────────────────────────

def discover_vector_search() -> Dict[str, int]:
    """Discover vector search endpoints and indexes via REST API, cache in Lakebase."""
    import httpx

    w = _get_workspace_client()
    counts = {"endpoints": 0, "indexes": 0}

    # Fetch endpoints
    endpoints = []
    try:
        if w:
            resp = w.api_client.do("GET", "/api/2.0/vector-search/endpoints")
        else:
            base = get_databricks_host()
            r = httpx.get(f"{base}/api/2.0/vector-search/endpoints",
                          headers=get_databricks_headers(), timeout=_TIMEOUT)
            r.raise_for_status()
            resp = r.json()
        endpoints = resp.get("endpoints", [])
    except Exception as exc:
        logger.warning("Vector search endpoint discovery failed: %s", exc)

    # Upsert endpoints to Lakebase
    for ep in endpoints:
        try:
            execute_update(
                """INSERT INTO vector_search_endpoints
                   (endpoint_name, endpoint_id, status, endpoint_type, num_indexes, creator, created_at, last_synced)
                   VALUES (%s, %s, %s, %s, %s, %s, TO_TIMESTAMP(%s / 1000.0), NOW())
                   ON CONFLICT (endpoint_name) DO UPDATE SET
                       status = EXCLUDED.status, endpoint_type = EXCLUDED.endpoint_type,
                       num_indexes = EXCLUDED.num_indexes, last_synced = NOW()""",
                (
                    ep.get("name", ""),
                    ep.get("id", ""),
                    ep.get("endpoint_status", {}).get("state", "UNKNOWN"),
                    ep.get("endpoint_type", ""),
                    ep.get("num_indexes", 0),
                    ep.get("creator", ""),
                    ep.get("creation_timestamp", 0),
                ),
            )
            counts["endpoints"] += 1
        except Exception as exc:
            logger.warning("Vector search endpoint upsert failed for %s: %s", ep.get("name"), exc)

    # Fetch indexes per endpoint
    for ep in endpoints:
        ep_name = ep.get("name", "")
        if not ep_name:
            continue
        try:
            if w:
                idx_resp = w.api_client.do("GET", "/api/2.0/vector-search/indexes",
                                           query={"endpoint_name": ep_name})
            else:
                base = get_databricks_host()
                r = httpx.get(f"{base}/api/2.0/vector-search/indexes",
                              headers=get_databricks_headers(),
                              params={"endpoint_name": ep_name}, timeout=_TIMEOUT)
                r.raise_for_status()
                idx_resp = r.json()

            for idx in idx_resp.get("vector_indexes", []):
                idx_name = idx.get("name", "")
                # Fetch detailed index status
                detailed_state = ""
                indexed_row_count = 0
                ready = False
                status_message = ""
                source_table = ""
                embedding_model = ""
                pipeline_type = ""
                try:
                    if w and idx_name:
                        detail = w.api_client.do("GET", f"/api/2.0/vector-search/indexes/{idx_name}")
                        st = detail.get("status", {})
                        detailed_state = st.get("detailed_state", "")
                        indexed_row_count = st.get("indexed_row_count", 0) or 0
                        ready = bool(st.get("ready", False))
                        status_message = st.get("message", "")[:500]
                        ds = detail.get("delta_sync_index_spec", {})
                        source_table = ds.get("source_table", "")
                        emb_cols = ds.get("embedding_source_columns", [])
                        if emb_cols and isinstance(emb_cols, list) and len(emb_cols) > 0:
                            embedding_model = emb_cols[0].get("embedding_model_endpoint_name", "")
                        pipeline_type = ds.get("pipeline_type", "")
                except Exception as exc:
                    logger.warning("Index detail fetch failed for %s: %s", idx_name, exc)

                try:
                    execute_update(
                        """INSERT INTO vector_search_indexes
                           (index_name, endpoint_name, index_type, primary_key, creator,
                            detailed_state, indexed_row_count, ready, status_message,
                            source_table, embedding_model, pipeline_type, last_synced)
                           VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, NOW())
                           ON CONFLICT (endpoint_name, index_name) DO UPDATE SET
                               index_type = EXCLUDED.index_type, primary_key = EXCLUDED.primary_key,
                               creator = EXCLUDED.creator, detailed_state = EXCLUDED.detailed_state,
                               indexed_row_count = EXCLUDED.indexed_row_count, ready = EXCLUDED.ready,
                               status_message = EXCLUDED.status_message, source_table = EXCLUDED.source_table,
                               embedding_model = EXCLUDED.embedding_model, pipeline_type = EXCLUDED.pipeline_type,
                               last_synced = NOW()""",
                        (
                            idx_name, ep_name, idx.get("index_type", ""),
                            idx.get("primary_key", ""), idx.get("creator", ""),
                            detailed_state, indexed_row_count, ready, status_message,
                            source_table, embedding_model, pipeline_type,
                        ),
                    )
                    counts["indexes"] += 1
                except Exception as exc:
                    logger.warning("Vector search index upsert failed: %s", exc)
        except Exception as exc:
            logger.warning("Vector search index discovery failed for %s: %s", ep_name, exc)

    # Record health history snapshot
    for ep in endpoints:
        try:
            execute_update(
                "INSERT INTO vector_search_health_history (endpoint_name, status, num_indexes) VALUES (%s, %s, %s)",
                (ep.get("name", ""), ep.get("endpoint_status", {}).get("state", "UNKNOWN"), ep.get("num_indexes", 0)),
            )
        except Exception as exc:
            logger.warning("Health history insert failed: %s", exc)

    logger.info("Vector search discovery: %s endpoints, %s indexes", counts["endpoints"], counts["indexes"])
    return counts


# ── Cache reads ───────────────────────────────────────────────

def get_endpoints(allowed_workspace_ids: Optional[List[str]] = None) -> List[Dict[str, Any]]:
    """Return all vector search endpoints from cache, scoped to the caller's
    workspace access (see backend.utils.access_scope)."""
    if allowed_workspace_ids is not None and not allowed_workspace_ids:
        return []
    ws_filter = "WHERE workspace_id = ANY(%(ws)s)" if allowed_workspace_ids is not None else ""
    return execute_query(
        f"SELECT * FROM vector_search_endpoints {ws_filter} ORDER BY endpoint_name",
        {"ws": allowed_workspace_ids},
    )


def get_indexes(
    endpoint_name: Optional[str] = None,
    allowed_workspace_ids: Optional[List[str]] = None,
) -> List[Dict[str, Any]]:
    """Return vector search indexes, optionally filtered by endpoint and scoped
    to the caller's workspace access."""
    if allowed_workspace_ids is not None and not allowed_workspace_ids:
        return []
    clauses = []
    params: Dict[str, Any] = {}
    if endpoint_name:
        clauses.append("endpoint_name = %(ep)s")
        params["ep"] = endpoint_name
    if allowed_workspace_ids is not None:
        clauses.append("workspace_id = ANY(%(ws)s)")
        params["ws"] = allowed_workspace_ids
    where = ("WHERE " + " AND ".join(clauses)) if clauses else ""
    return execute_query(
        f"SELECT * FROM vector_search_indexes {where} ORDER BY endpoint_name, index_name",
        params,
    )


def get_index_details(allowed_workspace_ids: Optional[List[str]] = None) -> List[Dict[str, Any]]:
    """Return all indexes with detailed sync status, scoped to the caller's
    workspace access."""
    if allowed_workspace_ids is not None and not allowed_workspace_ids:
        return []
    ws_filter = "WHERE i.workspace_id = ANY(%(ws)s)" if allowed_workspace_ids is not None else ""
    return execute_query(f"""
        SELECT i.*, e.status AS endpoint_status
        FROM vector_search_indexes i
        LEFT JOIN vector_search_endpoints e ON i.endpoint_name = e.endpoint_name
        {ws_filter}
        ORDER BY i.endpoint_name, i.index_name
    """, {"ws": allowed_workspace_ids})


def get_health_history(days: int = 7, allowed_workspace_ids: Optional[List[str]] = None) -> List[Dict[str, Any]]:
    """Return endpoint health snapshots for the last N days, scoped to the
    caller's workspace access.

    ``vector_search_health_history`` has no workspace_id column of its own —
    joins to ``vector_search_endpoints`` (which does) to filter.
    """
    if allowed_workspace_ids is not None and not allowed_workspace_ids:
        return []
    ws_join = (
        "JOIN vector_search_endpoints e ON e.endpoint_name = h.endpoint_name AND e.workspace_id = ANY(%(ws)s)"
        if allowed_workspace_ids is not None else ""
    )
    return execute_query(
        f"""SELECT h.endpoint_name, h.status, h.num_indexes, h.recorded_at
           FROM vector_search_health_history h
           {ws_join}
           WHERE h.recorded_at >= NOW() - INTERVAL '1 day' * %(days)s
           ORDER BY h.recorded_at DESC""",
        {**_win(days), "ws": allowed_workspace_ids},
    )


def get_overview(allowed_workspace_ids: Optional[List[str]] = None) -> Dict[str, Any]:
    """Return KPI overview for vector search, scoped to the caller's
    workspace access."""
    empty = {"total_endpoints": 0, "online_endpoints": 0, "offline_endpoints": 0,
              "total_indexes": 0, "by_status": {}, "by_index_type": {}}
    if allowed_workspace_ids is not None and not allowed_workspace_ids:
        return empty
    ws_filter_e = "WHERE workspace_id = ANY(%(ws)s)" if allowed_workspace_ids is not None else ""
    ws_filter_i = "WHERE workspace_id = ANY(%(ws)s)" if allowed_workspace_ids is not None else ""
    params = {"ws": allowed_workspace_ids}
    try:
        endpoints = execute_query(f"SELECT status, COUNT(*) as cnt FROM vector_search_endpoints {ws_filter_e} GROUP BY status", params)
        indexes = execute_query(f"SELECT index_type, COUNT(*) as cnt FROM vector_search_indexes {ws_filter_i} GROUP BY index_type", params)

        total_endpoints = sum(r["cnt"] for r in endpoints)
        online = sum(r["cnt"] for r in endpoints if r["status"] == "ONLINE")
        total_indexes = sum(r["cnt"] for r in indexes)

        return {
            "total_endpoints": total_endpoints,
            "online_endpoints": online,
            "offline_endpoints": total_endpoints - online,
            "total_indexes": total_indexes,
            "by_status": {r["status"]: r["cnt"] for r in endpoints},
            "by_index_type": {r["index_type"]: r["cnt"] for r in indexes},
        }
    except Exception as exc:
        logger.warning("Vector search overview failed: %s", exc)
        return empty


# ── Billing queries (system.billing.usage) ────────────────────

def _execute_billing_sql(sql: str) -> List[Dict[str, Any]]:
    """Execute SQL against system tables via SQL Statements API."""
    import time
    import httpx

    wh_id = find_serverless_warehouse_id()
    if not wh_id:
        logger.warning("No SQL warehouse found for vector search billing query")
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
    resp_json = None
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
            resp = httpx.post(f"{base}{path}", headers=get_databricks_headers(),
                              json=body, timeout=_TIMEOUT)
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
        for _ in range(_SQL_POLL_MAX):
            time.sleep(_SQL_POLL_INTERVAL)
            try:
                if w:
                    resp_json = w.api_client.do("GET", poll_path)
                else:
                    r = httpx.get(f"{base}{poll_path}", headers=get_databricks_headers(), timeout=_TIMEOUT)
                    r.raise_for_status()
                    resp_json = r.json()
            except Exception:
                continue
            status = resp_json.get("status", {}).get("state", "")
            if status not in ("PENDING", "RUNNING"):
                break

    if status != "SUCCEEDED":
        err = resp_json.get("status", {}).get("error", {})
        logger.warning("Vector search billing SQL %s: %s", status, err.get("message", "")[:200])
        return []

    columns = [c["name"] for c in resp_json.get("manifest", {}).get("schema", {}).get("columns", [])]
    return [dict(zip(columns, row)) for row in resp_json.get("result", {}).get("data_array", [])]


def _kb_ws_clause(allowed_workspace_ids: Optional[List[str]], alias: str = "") -> str:
    """Shared ``AND workspace_id = ANY(%(ws)s)`` fragment for kb_billing_daily
    queries below — named param so it composes safely across CTEs that also
    bind %(days)s / %(limit)s."""
    if allowed_workspace_ids is None:
        return ""
    col = f"{alias}.workspace_id" if alias else "workspace_id"
    return f"AND {col} = ANY(%(ws)s)"


def get_cost_summary(days: int = 30, allowed_workspace_ids: Optional[List[str]] = None) -> Dict[str, Any]:
    """Total vector search cost for the last N days (from Lakebase cache)."""
    empty = {"total_dbus": 0, "total_cost_usd": 0, "endpoint_count": 0, "workspace_count": 0, "days": days}
    if allowed_workspace_ids is not None and not allowed_workspace_ids:
        return empty
    ws = _kb_ws_clause(allowed_workspace_ids)
    rows = execute_query(
        f"""SELECT COALESCE(SUM(total_dbus), 0) AS total_dbus,
                  COALESCE(SUM(total_cost_usd), 0) AS total_cost_usd,
                  COUNT(DISTINCT NULLIF(endpoint_name, '')) AS endpoint_count,
                  COUNT(DISTINCT workspace_id) AS workspace_count
           FROM kb_billing_daily
           WHERE product = 'VECTOR_SEARCH'
             AND usage_date BETWEEN %(lo)s AND %(hi)s {ws}""",
        {**_win(days), "ws": allowed_workspace_ids},
    )
    if rows:
        r = rows[0]
        return {
            "total_dbus": float(r.get("total_dbus") or 0),
            "total_cost_usd": float(r.get("total_cost_usd") or 0),
            "endpoint_count": int(r.get("endpoint_count") or 0),
            "workspace_count": int(r.get("workspace_count") or 0),
            "days": days,
        }
    return empty


def get_cost_trend(days: int = 30, allowed_workspace_ids: Optional[List[str]] = None) -> List[Dict[str, Any]]:
    """Daily cost trend for vector search (from Lakebase cache)."""
    if allowed_workspace_ids is not None and not allowed_workspace_ids:
        return []
    ws = _kb_ws_clause(allowed_workspace_ids)
    return execute_query(
        f"""SELECT CAST(usage_date AS TEXT) AS usage_date,
                  SUM(total_dbus) AS total_dbus, SUM(total_cost_usd) AS total_cost_usd
           FROM kb_billing_daily WHERE product = 'VECTOR_SEARCH'
             AND usage_date BETWEEN %(lo)s AND %(hi)s {ws}
           GROUP BY usage_date ORDER BY usage_date""",
        {**_win(days), "ws": allowed_workspace_ids},
    )


def get_cost_by_endpoint(days: int = 30, allowed_workspace_ids: Optional[List[str]] = None) -> List[Dict[str, Any]]:
    """Cost breakdown per vector search endpoint (from cache)."""
    if allowed_workspace_ids is not None and not allowed_workspace_ids:
        return []
    ws = _kb_ws_clause(allowed_workspace_ids)
    return execute_query(
        f"""SELECT endpoint_name, workspace_id,
                  SUM(total_dbus) AS total_dbus, SUM(total_cost_usd) AS total_cost_usd
           FROM kb_billing_daily WHERE product = 'VECTOR_SEARCH'
             AND usage_date BETWEEN %(lo)s AND %(hi)s {ws}
             AND endpoint_name != ''
           GROUP BY endpoint_name, workspace_id ORDER BY total_cost_usd DESC""",
        {**_win(days), "ws": allowed_workspace_ids},
    )


def get_cost_by_workspace(days: int = 30, allowed_workspace_ids: Optional[List[str]] = None) -> List[Dict[str, Any]]:
    """Cost breakdown per workspace (from cache)."""
    if allowed_workspace_ids is not None and not allowed_workspace_ids:
        return []
    ws = _kb_ws_clause(allowed_workspace_ids)
    return execute_query(
        f"""SELECT workspace_id, SUM(total_dbus) AS total_dbus,
                  SUM(total_cost_usd) AS total_cost_usd,
                  COUNT(DISTINCT NULLIF(endpoint_name, '')) AS endpoint_count
           FROM kb_billing_daily WHERE product = 'VECTOR_SEARCH'
             AND usage_date BETWEEN %(lo)s AND %(hi)s {ws}
           GROUP BY workspace_id ORDER BY total_cost_usd DESC""",
        {**_win(days), "ws": allowed_workspace_ids},
    )


def get_cost_trend_by_workload(days: int = 30, allowed_workspace_ids: Optional[List[str]] = None) -> List[Dict[str, Any]]:
    """Daily cost trend broken down by workload type (from cache)."""
    if allowed_workspace_ids is not None and not allowed_workspace_ids:
        return []
    ws = _kb_ws_clause(allowed_workspace_ids)
    return execute_query(
        f"""SELECT CAST(usage_date AS TEXT) AS usage_date, workload_type,
                  SUM(total_dbus) AS total_units, SUM(total_cost_usd) AS total_cost_usd
           FROM kb_billing_daily WHERE product = 'VECTOR_SEARCH'
             AND usage_date BETWEEN %(lo)s AND %(hi)s {ws}
           GROUP BY usage_date, workload_type ORDER BY usage_date, workload_type""",
        {**_win(days), "ws": allowed_workspace_ids},
    )


# Most workspaces a daily-cost chart plots at once (readability).
_MAX_PLOTTED_WORKSPACES = 20


def _workspaces_daily(
    product_sql: str, days: int, limit: int,
    allowed_workspace_ids: Optional[List[str]], workspace_ids: Optional[List[str]],
) -> List[Dict[str, Any]]:
    """Daily cost per workspace for a chart: the caller's chosen ``workspace_ids``
    (kept to their access scope), or the top ``limit`` by cost when none are given."""
    if allowed_workspace_ids is not None and not allowed_workspace_ids:
        return []
    params: Dict[str, Any] = {**_win(days)}
    if workspace_ids:
        chosen = [w for w in dict.fromkeys(str(x) for x in workspace_ids if x)
                  if allowed_workspace_ids is None or w in allowed_workspace_ids][:_MAX_PLOTTED_WORKSPACES]
        if not chosen:
            return []
        params["ws"] = chosen
        return execute_query(
            f"""SELECT CAST(usage_date AS TEXT) AS usage_date, workspace_id,
                       SUM(total_cost_usd) AS total_cost_usd
                FROM kb_billing_daily
                WHERE {product_sql} usage_date BETWEEN %(lo)s AND %(hi)s
                  AND workspace_id = ANY(%(ws)s)
                GROUP BY usage_date, workspace_id ORDER BY usage_date""",
            params,
        )
    params.update({"limit": limit, "ws": allowed_workspace_ids})
    ws = _kb_ws_clause(allowed_workspace_ids)
    ws_b = _kb_ws_clause(allowed_workspace_ids, alias="b")
    b_product = product_sql.replace("product", "b.product")
    return execute_query(
        f"""WITH top_ws AS (
              SELECT workspace_id FROM kb_billing_daily
              WHERE {product_sql} usage_date BETWEEN %(lo)s AND %(hi)s {ws}
              GROUP BY workspace_id ORDER BY SUM(total_cost_usd) DESC LIMIT %(limit)s
           )
           SELECT CAST(b.usage_date AS TEXT) AS usage_date, b.workspace_id,
                  SUM(b.total_cost_usd) AS total_cost_usd
           FROM kb_billing_daily b JOIN top_ws ON b.workspace_id = top_ws.workspace_id
           WHERE {b_product} b.usage_date BETWEEN %(lo)s AND %(hi)s {ws_b}
           GROUP BY b.usage_date, b.workspace_id ORDER BY b.usage_date""",
        params,
    )


def get_vs_top_workspaces_daily(
    days: int = 30, limit: int = 5, allowed_workspace_ids: Optional[List[str]] = None,
    workspace_ids: Optional[List[str]] = None,
) -> List[Dict[str, Any]]:
    """Daily Vector Search cost for the chosen workspaces (default: top N)."""
    return _workspaces_daily("product = 'VECTOR_SEARCH' AND", days, limit, allowed_workspace_ids, workspace_ids)


def get_lb_top_workspaces_daily(
    days: int = 30, limit: int = 5, allowed_workspace_ids: Optional[List[str]] = None,
    workspace_ids: Optional[List[str]] = None,
) -> List[Dict[str, Any]]:
    """Daily Lakebase cost for the chosen workspaces (default: top N)."""
    return _workspaces_daily("product IN ('LAKEBASE', 'DATABASE') AND", days, limit, allowed_workspace_ids, workspace_ids)


def get_top_workspaces_daily_trend(
    days: int = 30, limit: int = 5, allowed_workspace_ids: Optional[List[str]] = None,
    workspace_ids: Optional[List[str]] = None,
) -> List[Dict[str, Any]]:
    """Daily combined (Vector Search + Lakebase) cost for the chosen workspaces (default: top N)."""
    return _workspaces_daily("", days, limit, allowed_workspace_ids, workspace_ids)


def get_cost_by_workload_type(days: int = 30, allowed_workspace_ids: Optional[List[str]] = None) -> List[Dict[str, Any]]:
    """Cost split by workload type (from cache)."""
    if allowed_workspace_ids is not None and not allowed_workspace_ids:
        return []
    ws = _kb_ws_clause(allowed_workspace_ids)
    return execute_query(
        f"""SELECT workload_type, SUM(total_dbus) AS total_units,
                  SUM(total_cost_usd) AS total_cost_usd
           FROM kb_billing_daily WHERE product = 'VECTOR_SEARCH'
             AND usage_date BETWEEN %(lo)s AND %(hi)s {ws}
           GROUP BY workload_type ORDER BY total_cost_usd DESC""",
        {**_win(days), "ws": allowed_workspace_ids},
    )


# ══════════════════════════════════════════════════════════════
# Lakebase Monitoring
# ══════════════════════════════════════════════════════════════

def get_lakebase_instances(allowed_workspace_ids: Optional[List[str]] = None) -> List[Dict[str, Any]]:
    """Lakebase inventory: this workspace's Provisioned instances and Autoscaling
    projects (``lakebase_instances`` — the Lakebase list APIs are workspace-scoped),
    merged with every Lakebase database registered in Unity Catalog metastore-wide
    (``lakebase_uc_catalogs``), matched on project / instance uid. Unregistered
    databases in other workspaces don't appear.

    Each row adds ``workspace_id``, ``in_workspace_inventory`` (listed by this
    workspace's API, so its project permissions can be managed here) and
    ``uc_catalogs`` [{catalog_name, database_name, owner}]. A scoped caller sees
    only rows for workspaces in their scope.
    """
    from backend.services.billing_service import get_current_workspace_id
    try:
        local = execute_query("SELECT * FROM lakebase_instances ORDER BY instance_name")
    except Exception as exc:
        logger.warning("Lakebase instances cache read failed: %s", exc)
        local = []
    try:
        registered = execute_query(
            "SELECT catalog_name, owner, database_name, project_id, workspace_id "
            "FROM lakebase_uc_catalogs ORDER BY catalog_name")
    except Exception as exc:
        logger.warning("Lakebase UC catalogs cache read failed: %s", exc)
        registered = []

    local_ws = str(get_current_workspace_id() or "") or None
    by_project: Dict[str, List[Dict[str, Any]]] = {}
    for c in registered:
        by_project.setdefault(c.get("project_id") or "", []).append(c)

    def _cats(cs: List[Dict[str, Any]]) -> List[Dict[str, Any]]:
        return [{"catalog_name": c.get("catalog_name"), "database_name": c.get("database_name"),
                 "owner": c.get("owner")} for c in cs]

    rows: List[Dict[str, Any]] = []
    for inst in local:
        cats = by_project.pop(inst.get("instance_id") or "", []) if inst.get("instance_id") else []
        rows.append({**inst, "workspace_id": local_ws, "in_workspace_inventory": True, "uc_catalogs": _cats(cats)})
    # Registered elsewhere — only the UC catalog is known (no project name/state).
    for pid, cats in by_project.items():
        rows.append({
            "instance_name": cats[0].get("catalog_name"), "instance_id": pid or None,
            "workspace_id": cats[0].get("workspace_id") or None, "in_workspace_inventory": False,
            "state": None, "capacity": None, "pg_version": None,
            "creator": cats[0].get("owner"), "uc_catalogs": _cats(cats),
        })
    if allowed_workspace_ids is not None:
        allowed = {str(w) for w in allowed_workspace_ids}
        rows = [r for r in rows if str(r.get("workspace_id") or "") in allowed]
    return rows


def _normalize_lb_project(p: Dict[str, Any]) -> Dict[str, Any]:
    """Map an Autoscaling `/postgres/projects` record into the Provisioned
    instance dict shape (so both API sources yield the same keys)."""
    st = p.get("status", {}) or {}
    lim = st.get("default_endpoint_settings", {}) or {}
    min_cu = lim.get("autoscaling_limit_min_cu")
    cap = ""
    if min_cu is not None:
        # max may be absent OR present-but-null — fall back to min in both cases
        # (a bare dict default only covers the missing-key case, so int(None) would raise).
        max_cu = lim.get("autoscaling_limit_max_cu") or min_cu
        cap = f"CU_{int(min_cu)}-{int(max_cu)}"
    return {
        # Use the UNIQUE project_id (not the free-form display_name) — this becomes
        # lakebase_instances.instance_name, a PRIMARY KEY, so a non-unique name would
        # let two backends overwrite each other's row.
        "name": p.get("project_id") or p.get("name", "").split("/")[-1] or st.get("display_name", ""),
        "uid": p.get("uid", ""),
        "state": "AVAILABLE",  # projects API has no simple state; presence ⇒ live
        "capacity": cap,
        "pg_version": f"PG_VERSION_{st.get('pg_version')}" if st.get("pg_version") else "",
        "read_write_dns": "",  # not in the projects list response (needs a branch/endpoint call)
        "read_only_dns": "",
        "creator": st.get("owner", ""),
        "creation_time": p.get("create_time", ""),
    }


def discover_lakebase_instances() -> List[Dict[str, Any]]:
    """Discover Lakebase backends via REST, across BOTH the Provisioned
    (``/database/instances``) and Autoscaling (``/postgres/projects``) APIs,
    merged + deduped by uid. Autoscaling-only workspaces expose nothing under
    the Provisioned API (gh #73); Provisioned entries are richer so they win on
    a uid collision. Used by the refresh button."""
    import httpx
    w = _get_workspace_client()

    def _get(path: str) -> Dict[str, Any]:
        if w:
            return w.api_client.do("GET", path)
        base = get_databricks_host()
        r = httpx.get(f"{base}{path}", headers=get_databricks_headers(), timeout=_TIMEOUT)
        r.raise_for_status()
        return r.json()

    out: List[Dict[str, Any]] = []
    seen: set = set()

    # Provisioned instances (preferred — richer fields).
    try:
        for inst in _get("/api/2.0/database/instances").get("database_instances", []):
            out.append(inst)
            if inst.get("uid"):
                seen.add(inst["uid"])
    except Exception as exc:
        logger.warning("Provisioned Lakebase discovery failed: %s", exc)

    # Autoscaling projects (normalized into the Provisioned dict shape).
    page = None
    try:
        for _ in range(50):  # hard page cap — defends against a non-advancing cursor
            path = "/api/2.0/postgres/projects" + (f"?page_token={quote(page, safe='')}" if page else "")
            resp = _get(path)
            projects = resp.get("projects", [])
            if not projects:
                break
            for p in projects:
                if p.get("uid") in seen:
                    continue  # same backend already listed as Provisioned
                try:
                    out.append(_normalize_lb_project(p))
                except Exception as exc:  # one malformed record must not drop the rest
                    logger.warning("Skipped a Lakebase project record: %s", exc)
                    continue
                if p.get("uid"):
                    seen.add(p["uid"])
            nxt = resp.get("next_page_token")
            if not nxt or nxt == page:  # cursor didn't advance → stop
                break
            page = nxt
    except Exception as exc:
        logger.warning("Autoscaling Lakebase discovery failed: %s", exc)

    return out


def get_lakebase_cost_summary(days: int = 30, allowed_workspace_ids: Optional[List[str]] = None) -> Dict[str, Any]:
    """Total Lakebase cost (from cache)."""
    empty = {"total_dbus": 0, "total_cost_usd": 0, "workspace_count": 0, "days": days}
    if allowed_workspace_ids is not None and not allowed_workspace_ids:
        return empty
    ws = _kb_ws_clause(allowed_workspace_ids)
    rows = execute_query(
        f"""SELECT COALESCE(SUM(total_dbus), 0) AS total_dbus,
                  COALESCE(SUM(total_cost_usd), 0) AS total_cost_usd,
                  COUNT(DISTINCT workspace_id) AS workspace_count
           FROM kb_billing_daily
           WHERE product IN ('LAKEBASE', 'DATABASE')
             AND usage_date BETWEEN %(lo)s AND %(hi)s {ws}""",
        {**_win(days), "ws": allowed_workspace_ids},
    )
    if rows:
        r = rows[0]
        return {
            "total_dbus": float(r.get("total_dbus") or 0),
            "total_cost_usd": float(r.get("total_cost_usd") or 0),
            "workspace_count": int(r.get("workspace_count") or 0),
            "days": days,
        }
    return empty


def get_lakebase_cost_trend(days: int = 30, allowed_workspace_ids: Optional[List[str]] = None) -> List[Dict[str, Any]]:
    """Daily Lakebase cost trend (from cache), with the split by what it pays for:
    database compute, storage, and synced-table pipelines (the JOBS_SERVERLESS SKU,
    billed per dlt_pipeline_id when Delta tables are synced into Lakebase)."""
    if allowed_workspace_ids is not None and not allowed_workspace_ids:
        return []
    ws = _kb_ws_clause(allowed_workspace_ids)
    return execute_query(
        f"""SELECT CAST(usage_date AS TEXT) AS usage_date,
                  SUM(total_dbus) AS total_dbus, SUM(total_cost_usd) AS total_cost_usd,
                  SUM(CASE WHEN workload_type = 'storage' THEN total_cost_usd ELSE 0 END) AS storage_cost,
                  SUM(CASE WHEN workload_type = 'jobs' THEN total_cost_usd ELSE 0 END) AS synced_cost,
                  SUM(CASE WHEN workload_type NOT IN ('storage', 'jobs') THEN total_cost_usd ELSE 0 END) AS compute_cost
           FROM kb_billing_daily WHERE product IN ('LAKEBASE', 'DATABASE')
             AND usage_date BETWEEN %(lo)s AND %(hi)s {ws}
           GROUP BY usage_date ORDER BY usage_date""",
        {**_win(days), "ws": allowed_workspace_ids},
    )


def get_lakebase_cost_by_workspace(days: int = 30, allowed_workspace_ids: Optional[List[str]] = None) -> List[Dict[str, Any]]:
    """Lakebase cost per workspace (from cache)."""
    if allowed_workspace_ids is not None and not allowed_workspace_ids:
        return []
    ws = _kb_ws_clause(allowed_workspace_ids)
    return execute_query(
        f"""SELECT workspace_id, SUM(total_dbus) AS total_dbus,
                  SUM(total_cost_usd) AS total_cost_usd
           FROM kb_billing_daily WHERE product IN ('LAKEBASE', 'DATABASE')
             AND usage_date BETWEEN %(lo)s AND %(hi)s {ws}
           GROUP BY workspace_id ORDER BY total_cost_usd DESC""",
        {**_win(days), "ws": allowed_workspace_ids},
    )


def get_lakebase_cost_by_type(days: int = 30, allowed_workspace_ids: Optional[List[str]] = None) -> List[Dict[str, Any]]:
    """Lakebase cost split by workload_type: compute, storage, jobs (synced-table pipelines)."""
    if allowed_workspace_ids is not None and not allowed_workspace_ids:
        return []
    ws = _kb_ws_clause(allowed_workspace_ids)
    return execute_query(
        f"""SELECT workload_type AS cost_type, SUM(total_dbus) AS total_units,
                  SUM(total_cost_usd) AS total_cost_usd
           FROM kb_billing_daily WHERE product IN ('LAKEBASE', 'DATABASE')
             AND usage_date BETWEEN %(lo)s AND %(hi)s {ws}
           GROUP BY workload_type ORDER BY total_cost_usd DESC""",
        {**_win(days), "ws": allowed_workspace_ids},
    )


def get_combined_overview(days: int = 30, allowed_workspace_ids: Optional[List[str]] = None) -> Dict[str, Any]:
    """Combined overview for the Knowledge Bases page."""
    return {
        "vector_search": get_cost_summary(days, allowed_workspace_ids),
        "lakebase": get_lakebase_cost_summary(days, allowed_workspace_ids),
        "top_workspaces": get_combined_top_workspaces(days, allowed_workspace_ids=allowed_workspace_ids),
    }


def get_combined_top_workspaces(
    days: int = 30, limit: int = 20000, allowed_workspace_ids: Optional[List[str]] = None,
) -> List[Dict[str, Any]]:
    """Top workspaces by combined VS + Lakebase spend."""
    if allowed_workspace_ids is not None and not allowed_workspace_ids:
        return []
    ws = _kb_ws_clause(allowed_workspace_ids)
    return execute_query(
        f"""SELECT workspace_id,
                  SUM(CASE WHEN product = 'VECTOR_SEARCH' THEN total_cost_usd ELSE 0 END) AS vs_cost,
                  SUM(CASE WHEN product IN ('LAKEBASE', 'DATABASE') THEN total_cost_usd ELSE 0 END) AS lb_cost,
                  SUM(total_cost_usd) AS total_cost
           FROM kb_billing_daily
           WHERE usage_date BETWEEN %(lo)s AND %(hi)s {ws}
           GROUP BY workspace_id ORDER BY total_cost DESC LIMIT %(limit)s""",
        {**_win(days), "limit": limit, "ws": allowed_workspace_ids},
    )


def get_combined_cost_trend(days: int = 30, allowed_workspace_ids: Optional[List[str]] = None) -> List[Dict[str, Any]]:
    """Daily cost trend for both products (from cache)."""
    if allowed_workspace_ids is not None and not allowed_workspace_ids:
        return []
    ws = _kb_ws_clause(allowed_workspace_ids)
    return execute_query(
        f"""SELECT CAST(usage_date AS TEXT) AS usage_date, product,
                  SUM(total_cost_usd) AS total_cost_usd
           FROM kb_billing_daily
           WHERE usage_date BETWEEN %(lo)s AND %(hi)s {ws}
           GROUP BY usage_date, product ORDER BY usage_date""",
        {**_win(days), "ws": allowed_workspace_ids},
    )


# ══════════════════════════════════════════════════════════════
# Retrieval & Memory — Vector Search index usage + Lakebase health
# (Delta → Lakebase mirrors written by 03/02; see workflows/03 "Retrieval & Memory")
#
# Every read here fails OPEN: a table that isn't synced yet (or a read error)
# returns empty, never a 500. Scoping follows the rest of this module —
# all five tables carry workspace_id, so a scoped caller gets rows for their
# workspaces only; an empty allow-list short-circuits without querying.
# ══════════════════════════════════════════════════════════════

_KA_INDEX_PREFIX = "__databricks_internal_catalog_tiles_"


def classify_managed_by(endpoint_name: Optional[str], index_name: Optional[str]) -> Optional[str]:
    """Label indexes owned by Agent Bricks.

    Knowledge Assistant indexes live under the internal tiles catalog
    (``__databricks_internal_catalog_tiles_<...>.ka_<...>_index``) and sit on
    ``ka-*`` endpoints. Multi-agent supervisors sit on ``mas-*`` endpoints.
    Anything else is user-managed (None).
    """
    ep = (endpoint_name or "").lower()
    name = index_name or ""
    if ep.startswith("ka-") or (name.startswith(_KA_INDEX_PREFIX) and ".ka_" in name):
        return "knowledge_assistant"
    if ep.startswith("mas-"):
        return "supervisor"
    return None


def _ws_pred(allowed_workspace_ids: Optional[List[str]], alias: str = "") -> Optional[str]:
    """``workspace_id = ANY(%(ws)s)`` predicate, or None when unrestricted."""
    if allowed_workspace_ids is None:
        return None
    col = f"{alias}.workspace_id" if alias else "workspace_id"
    return f"{col} = ANY(%(ws)s)"


def _where(clauses: List[Optional[str]]) -> str:
    live = [c for c in clauses if c]
    return ("WHERE " + " AND ".join(live)) if live else ""


def _as_int(v: Any) -> int:
    try:
        return int(v or 0)
    except (TypeError, ValueError):
        return 0


def _as_float(v: Any) -> float:
    try:
        return float(v or 0)
    except (TypeError, ValueError):
        return 0.0


def _safe_query(sql: str, params: Dict[str, Any], label: str) -> List[Dict[str, Any]]:
    """execute_query that fails open: a missing/unsynced table yields []."""
    try:
        return execute_query(sql, params)
    except Exception as exc:
        logger.warning("%s cache read failed (table may not be synced yet): %s", label, exc)
        return []


def get_vs_usage_trend(days: int = 30, allowed_workspace_ids: Optional[List[str]] = None) -> List[Dict[str, Any]]:
    """Daily Vector Search data-plane requests + errors, split by action."""
    if allowed_workspace_ids is not None and not allowed_workspace_ids:
        return []
    where = _where([
        "usage_date BETWEEN %(lo)s AND %(hi)s",
        _ws_pred(allowed_workspace_ids),
    ])
    rows = _safe_query(
        f"""SELECT CAST(usage_date AS TEXT) AS usage_date, action,
                   SUM(request_count) AS request_count, SUM(error_count) AS error_count
            FROM vs_index_usage_daily {where}
            GROUP BY usage_date, action ORDER BY usage_date, action""",
        {**_win(days), "ws": allowed_workspace_ids},
        "vs_index_usage_daily",
    )
    return [
        {"usage_date": r["usage_date"], "action": r["action"],
         "request_count": _as_int(r.get("request_count")), "error_count": _as_int(r.get("error_count"))}
        for r in rows
    ]


def get_vs_index_usage(days: int = 30, allowed_workspace_ids: Optional[List[str]] = None) -> List[Dict[str, Any]]:
    """Per-index usage summary over the window, with the owning endpoint (from the
    Vector Search cache) and an Agent Bricks ``managed_by`` label.

    ``query_count`` / ``peak_daily_callers`` are read-path metrics
    (queryVectorIndex). ``peak_daily_callers`` is the highest distinct-caller count
    seen on any single day — a daily peak, not a window-wide distinct count.
    """
    if allowed_workspace_ids is not None and not allowed_workspace_ids:
        return []
    where = _where(["usage_date BETWEEN %(lo)s AND %(hi)s",
                    _ws_pred(allowed_workspace_ids)])
    rows = _safe_query(
        f"""WITH u AS (
               SELECT workspace_id, index_name,
                      SUM(CASE WHEN action = 'queryVectorIndex' THEN request_count ELSE 0 END) AS query_count,
                      SUM(CASE WHEN action = 'scanVectorIndex' THEN request_count ELSE 0 END) AS scan_count,
                      SUM(CASE WHEN action IN ('upsertDataVectorIndex', 'deleteDataVectorIndex')
                               THEN request_count ELSE 0 END) AS write_count,
                      SUM(error_count) AS error_count,
                      MAX(CASE WHEN action = 'queryVectorIndex' THEN distinct_callers ELSE 0 END) AS peak_daily_callers,
                      CAST(MAX(usage_date) AS TEXT) AS last_active_date
               FROM vs_index_usage_daily {where}
               GROUP BY workspace_id, index_name
            ),
            ep AS (
               SELECT index_name, MAX(endpoint_name) AS endpoint_name
               FROM vector_search_indexes GROUP BY index_name
            )
            SELECT u.*, ep.endpoint_name
            FROM u LEFT JOIN ep ON ep.index_name = u.index_name
            ORDER BY u.query_count DESC, u.index_name""",
        {**_win(days), "ws": allowed_workspace_ids},
        "vs_index_usage_daily",
    )
    out = []
    for r in rows:
        name = r.get("index_name") or ""
        ep_name = r.get("endpoint_name") or ""
        out.append({
            "workspace_id": r.get("workspace_id") or "",
            "index_name": name,
            "endpoint_name": ep_name,
            "managed_by": classify_managed_by(ep_name, name),
            "query_count": _as_int(r.get("query_count")),
            "scan_count": _as_int(r.get("scan_count")),
            "write_count": _as_int(r.get("write_count")),
            "error_count": _as_int(r.get("error_count")),
            "peak_daily_callers": _as_int(r.get("peak_daily_callers")),
            "last_active_date": r.get("last_active_date"),
        })
    return out


def get_vs_index_callers(
    index_name: str,
    workspace_id: Optional[str] = None,
    allowed_workspace_ids: Optional[List[str]] = None,
) -> List[Dict[str, Any]]:
    """Top callers of one index over the usage window (drilldown).

    The callers table has no date column — its window is the workflow's usage
    window (30d), so this endpoint takes no ``days`` argument.
    """
    if not index_name:
        return []
    if allowed_workspace_ids is not None and not allowed_workspace_ids:
        return []
    params: Dict[str, Any] = {"idx": index_name, "ws": allowed_workspace_ids}
    clauses: List[Optional[str]] = ["index_name = %(idx)s", _ws_pred(allowed_workspace_ids)]
    if workspace_id:
        clauses.append("workspace_id = %(wsid)s")
        params["wsid"] = workspace_id
    rows = _safe_query(
        f"""SELECT caller, SUM(request_count) AS request_count, SUM(error_count) AS error_count,
                   MAX(last_seen) AS last_seen
            FROM vs_index_callers {_where(clauses)}
            GROUP BY caller ORDER BY request_count DESC, caller LIMIT 50""",
        params,
        "vs_index_callers",
    )
    return [
        {"caller": r.get("caller") or "unknown", "request_count": _as_int(r.get("request_count")),
         "error_count": _as_int(r.get("error_count")), "last_seen": r.get("last_seen")}
        for r in rows
    ]


def get_lakebase_health(days: int = 14, allowed_workspace_ids: Optional[List[str]] = None) -> List[Dict[str, Any]]:
    """Daily Lakebase connections and database size per project/branch."""
    if allowed_workspace_ids is not None and not allowed_workspace_ids:
        return []
    where = _where(["usage_date BETWEEN %(lo)s AND %(hi)s",
                    _ws_pred(allowed_workspace_ids)])
    rows = _safe_query(
        f"""SELECT CAST(usage_date AS TEXT) AS usage_date, project_id, branch_id,
                   MAX(project_name) AS project_name, MAX(branch_name) AS branch_name,
                   SUM(avg_connections) AS avg_connections,
                   MAX(max_connections) AS max_connections,
                   MAX(max_db_size_bytes) AS max_db_size_bytes
            FROM lakebase_health_daily {where}
            GROUP BY usage_date, project_id, branch_id
            ORDER BY usage_date, project_name""",
        {**_win(days), "ws": allowed_workspace_ids},
        "lakebase_health_daily",
    )
    return [
        {"usage_date": r["usage_date"], "project_id": r.get("project_id") or "",
         "project_name": r.get("project_name") or r.get("project_id") or "",
         "branch_id": r.get("branch_id") or "", "branch_name": r.get("branch_name") or "",
         "avg_connections": round(_as_float(r.get("avg_connections")), 2),
         "max_connections": _as_int(r.get("max_connections")),
         "max_db_size_bytes": _as_int(r.get("max_db_size_bytes"))}
        for r in rows
    ]


def get_lakebase_wait_events(
    limit: int = 25, allowed_workspace_ids: Optional[List[str]] = None,
) -> List[Dict[str, Any]]:
    """Top Lakebase wait events by total wait time over the workflow window."""
    if allowed_workspace_ids is not None and not allowed_workspace_ids:
        return []
    where = _where([_ws_pred(allowed_workspace_ids)])
    rows = _safe_query(
        f"""SELECT wait_class_name, wait_event_name, project_name, branch_name,
                   SUM(wait_event_count) AS wait_event_count,
                   SUM(wait_event_time) AS wait_event_time
            FROM lakebase_wait_events {where}
            GROUP BY wait_class_name, wait_event_name, project_name, branch_name
            ORDER BY wait_event_time DESC LIMIT %(limit)s""",
        {"limit": limit, "ws": allowed_workspace_ids},
        "lakebase_wait_events",
    )
    return [
        {"wait_class_name": r.get("wait_class_name") or "unknown",
         "wait_event_name": r.get("wait_event_name") or "unknown",
         "project_name": r.get("project_name") or "", "branch_name": r.get("branch_name") or "",
         "wait_event_count": _as_int(r.get("wait_event_count")),
         "wait_event_time": round(_as_float(r.get("wait_event_time")), 2)}
        for r in rows
    ]


_LB_COST_WINDOWS = (7, 30, 90)  # windows workflow 03 pre-aggregates


def get_lakebase_cost_by_project(days: int = 30, allowed_workspace_ids: Optional[List[str]] = None) -> List[Dict[str, Any]]:
    """Lakebase $ per project/branch over the window, with names from the health cache.
    The table holds pre-aggregated 7/30/90-day totals; ``days`` picks the smallest
    window that covers it (capped at 90)."""
    if allowed_workspace_ids is not None and not allowed_workspace_ids:
        return []
    window = next((w for w in _LB_COST_WINDOWS if w >= days), _LB_COST_WINDOWS[-1])
    ws_c = _ws_pred(allowed_workspace_ids, alias="c")
    ws_n = _ws_pred(allowed_workspace_ids)
    rows = _safe_query(
        f"""WITH names AS (
               SELECT project_id, branch_id,
                      MAX(project_name) AS project_name, MAX(branch_name) AS branch_name
               FROM lakebase_health_daily {_where([ws_n])}
               GROUP BY project_id, branch_id
            )
            SELECT c.project_id, c.branch_id,
                   MAX(n.project_name) AS project_name, MAX(n.branch_name) AS branch_name,
                   SUM(c.total_dbus) AS total_dbus, SUM(c.total_cost_usd) AS total_cost_usd
            FROM lakebase_cost_by_project c
            LEFT JOIN names n ON n.project_id = c.project_id AND n.branch_id = c.branch_id
            {_where(["c.window_days = %(window)s", ws_c])}
            GROUP BY c.project_id, c.branch_id
            ORDER BY total_cost_usd DESC LIMIT 50""",
        {"window": window, "ws": allowed_workspace_ids},
        "lakebase_cost_by_project",
    )
    return [
        {"project_id": r.get("project_id") or "", "branch_id": r.get("branch_id") or "",
         "project_name": r.get("project_name") or r.get("project_id") or "",
         "branch_name": r.get("branch_name") or "",
         "total_dbus": round(_as_float(r.get("total_dbus")), 4),
         "total_cost_usd": round(_as_float(r.get("total_cost_usd")), 4)}
        for r in rows
    ]


# ── Retrieval insights: reliability, spend vs usage, caller mix ─────────────
def get_vs_reliability(days: int = 30, allowed_workspace_ids: Optional[List[str]] = None) -> Dict[str, Any]:
    """Throttling (HTTP 429 — endpoint at capacity) kept apart from real failures:
    a daily series, the most-throttled workspaces and errors by status code."""
    empty: Dict[str, Any] = {"daily": [], "by_workspace": [], "by_status": [],
                             "totals": {"requests": 0, "queries": 0, "throttled": 0, "errors": 0}}
    if allowed_workspace_ids is not None and not allowed_workspace_ids:
        return empty
    params = {**_win(days), "ws": allowed_workspace_ids}
    where = _where(["usage_date BETWEEN %(lo)s AND %(hi)s", _ws_pred(allowed_workspace_ids)])
    daily = _safe_query(
        f"""SELECT CAST(usage_date AS TEXT) AS usage_date,
                   SUM(request_count) AS requests,
                   SUM(CASE WHEN action = 'queryVectorIndex' THEN request_count ELSE 0 END) AS queries,
                   SUM(COALESCE(throttled_count, 0)) AS throttled,
                   SUM(error_count) AS errors
            FROM vs_index_usage_daily {where}
            GROUP BY usage_date ORDER BY usage_date""",
        params, "vs_index_usage_daily (reliability)",
    )
    by_ws = _safe_query(
        f"""SELECT workspace_id, SUM(request_count) AS requests,
                   SUM(COALESCE(throttled_count, 0)) AS throttled, SUM(error_count) AS errors
            FROM vs_index_usage_daily {where}
            GROUP BY workspace_id
            HAVING SUM(error_count) > 0
            ORDER BY SUM(COALESCE(throttled_count, 0)) DESC, SUM(error_count) DESC
            LIMIT 10""",
        params, "vs_index_usage_daily (throttled workspaces)",
    )
    by_status = _safe_query(
        f"""SELECT status_code, action, SUM(error_count) AS error_count
            FROM vs_errors_daily {where}
            GROUP BY status_code, action ORDER BY SUM(error_count) DESC LIMIT 25""",
        params, "vs_errors_daily",
    )
    out_daily = [{
        "usage_date": r["usage_date"],
        "requests": _as_int(r.get("requests")),
        "queries": _as_int(r.get("queries")),
        "throttled": _as_int(r.get("throttled")),
        "other_errors": max(0, _as_int(r.get("errors")) - _as_int(r.get("throttled"))),
    } for r in daily]
    totals = {
        "requests": sum(d["requests"] for d in out_daily),
        "queries": sum(d["queries"] for d in out_daily),
        "throttled": sum(d["throttled"] for d in out_daily),
        "errors": sum(d["throttled"] + d["other_errors"] for d in out_daily),
    }
    return {
        "daily": out_daily,
        "by_workspace": [{
            "workspace_id": r.get("workspace_id") or "",
            "requests": _as_int(r.get("requests")),
            "throttled": _as_int(r.get("throttled")),
            "errors": _as_int(r.get("errors")),
        } for r in by_ws],
        "by_status": [{
            "status_code": _as_int(r.get("status_code")),
            "action": r.get("action") or "",
            "error_count": _as_int(r.get("error_count")),
        } for r in by_status],
        "totals": totals,
    }


def get_vs_spend_vs_usage(days: int = 30, allowed_workspace_ids: Optional[List[str]] = None) -> Dict[str, Any]:
    """Vector Search spend next to query volume.

    * daily cost with daily queries;
    * cost per 1k queries: serving spend of the workspaces that appear in the audit log
      divided by their queries (the rest have no query data to divide by);
    * "spend without traffic": serving cost on days an audited workspace logged no
      request. Workspaces absent from the audit log are reported as not covered.
    """
    empty: Dict[str, Any] = {"daily": [], "totals": {}}
    if allowed_workspace_ids is not None and not allowed_workspace_ids:
        return empty
    params = {**_win(days), "ws": allowed_workspace_ids}
    ws_b = _ws_pred(allowed_workspace_ids)
    cost = _safe_query(
        f"""SELECT CAST(usage_date AS TEXT) AS usage_date,
                   SUM(total_cost_usd) AS cost
            FROM kb_billing_daily
            {_where(["product = 'VECTOR_SEARCH'", "usage_date BETWEEN %(lo)s AND %(hi)s", ws_b])}
            GROUP BY usage_date ORDER BY usage_date""",
        params, "kb_billing_daily (spend vs usage)",
    )
    usage = _safe_query(
        f"""SELECT CAST(usage_date AS TEXT) AS usage_date,
                   SUM(CASE WHEN action = 'queryVectorIndex' THEN request_count ELSE 0 END) AS queries
            FROM vs_index_usage_daily
            {_where(["usage_date BETWEEN %(lo)s AND %(hi)s", ws_b])}
            GROUP BY usage_date""",
        params, "vs_index_usage_daily (spend vs usage)",
    )
    # Only workspaces that appear in the audit log at all can be judged: many billed
    # workspaces log no vectorSearch events, and counting them as "idle" would call
    # most spend idle. Their spend is reported separately as not covered by audit.
    idle = _safe_query(
        f"""WITH cov AS (SELECT MIN(usage_date) AS d0 FROM vs_index_usage_daily),
            b AS (
               SELECT usage_date, workspace_id, SUM(total_cost_usd) AS cost
               FROM kb_billing_daily, cov
               {_where(["product = 'VECTOR_SEARCH'", "workload_type = 'serving'",
                        "usage_date BETWEEN %(lo)s AND %(hi)s", "usage_date >= cov.d0", ws_b])}
               GROUP BY usage_date, workspace_id
            ),
            u AS (
               SELECT usage_date, workspace_id, SUM(request_count) AS requests,
                      SUM(CASE WHEN action = 'queryVectorIndex' THEN request_count ELSE 0 END) AS queries
               FROM vs_index_usage_daily
               {_where(["usage_date BETWEEN %(lo)s AND %(hi)s", ws_b])}
               GROUP BY usage_date, workspace_id
            ),
            audited AS (SELECT DISTINCT workspace_id FROM u)
            SELECT
              COALESCE(SUM(CASE WHEN a.workspace_id IS NOT NULL AND COALESCE(u.requests, 0) = 0 THEN b.cost END), 0) AS idle_cost,
              COUNT(DISTINCT CASE WHEN a.workspace_id IS NOT NULL AND COALESCE(u.requests, 0) = 0 THEN b.workspace_id END) AS idle_workspaces,
              COALESCE(SUM(CASE WHEN a.workspace_id IS NOT NULL THEN b.cost END), 0) AS audited_cost,
              COUNT(DISTINCT a.workspace_id) AS audited_workspaces,
              COALESCE(SUM(CASE WHEN a.workspace_id IS NULL THEN b.cost END), 0) AS unaudited_cost,
              COUNT(DISTINCT CASE WHEN a.workspace_id IS NULL THEN b.workspace_id END) AS unaudited_workspaces,
              COALESCE(SUM(b.cost), 0) AS serving_cost
            FROM b
            LEFT JOIN audited a ON a.workspace_id = b.workspace_id
            LEFT JOIN u ON u.usage_date = b.usage_date AND u.workspace_id = b.workspace_id""",
        params, "vs spend without traffic",
    )
    audited_q = _safe_query(
        f"""SELECT COALESCE(SUM(request_count), 0) AS queries FROM vs_index_usage_daily
            {_where(["usage_date BETWEEN %(lo)s AND %(hi)s", "action = 'queryVectorIndex'", ws_b])}""",
        params, "vs audited queries",
    )
    q_by_day = {r["usage_date"]: _as_int(r.get("queries")) for r in usage}
    daily = [{
        "usage_date": r["usage_date"],
        "cost": round(_as_float(r.get("cost")), 2),
        "queries": q_by_day.get(r["usage_date"], 0),
    } for r in cost]
    covered = [d for d in daily if d["usage_date"] in q_by_day]
    cov_queries = sum(d["queries"] for d in covered)
    i = idle[0] if idle else {}
    audited_cost = _as_float(i.get("audited_cost"))
    audited_queries = _as_int((audited_q[0] if audited_q else {}).get("queries"))
    total_cost = sum(d["cost"] for d in daily)
    return {
        "daily": daily,
        "totals": {
            "cost": round(total_cost, 2),
            "queries": cov_queries,
            "usage_days": len(covered),
            "usage_from": covered[0]["usage_date"] if covered else None,
            # serving spend of audited workspaces / their queries (others have no query data)
            "cost_per_1k_queries": (audited_cost / audited_queries * 1000) if audited_queries else None,
            "idle_cost": round(_as_float(i.get("idle_cost")), 2),
            "idle_workspaces": _as_int(i.get("idle_workspaces")),
            "audited_cost": round(audited_cost, 2),
            "audited_workspaces": _as_int(i.get("audited_workspaces")),
            "unaudited_cost": round(_as_float(i.get("unaudited_cost")), 2),
            "unaudited_workspaces": _as_int(i.get("unaudited_workspaces")),
            "serving_cost": round(_as_float(i.get("serving_cost")), 2),
        },
    }


def get_vs_caller_mix(days: int = 30, allowed_workspace_ids: Optional[List[str]] = None) -> Dict[str, Any]:
    """Requests by caller class (User / App / Genie / Service principal), totals + daily."""
    if allowed_workspace_ids is not None and not allowed_workspace_ids:
        return {"classes": [], "daily": []}
    params = {**_win(days), "ws": allowed_workspace_ids}
    where = _where(["usage_date BETWEEN %(lo)s AND %(hi)s", _ws_pred(allowed_workspace_ids)])
    classes = _safe_query(
        f"""SELECT caller_class, SUM(request_count) AS requests, SUM(error_count) AS errors,
                   SUM(throttled_count) AS throttled, MAX(distinct_callers) AS peak_identities,
                   COUNT(DISTINCT workspace_id) AS workspaces
            FROM vs_caller_class_daily {where}
            GROUP BY caller_class ORDER BY SUM(request_count) DESC""",
        params, "vs_caller_class_daily",
    )
    daily = _safe_query(
        f"""SELECT CAST(usage_date AS TEXT) AS usage_date, caller_class, SUM(request_count) AS requests
            FROM vs_caller_class_daily {where}
            GROUP BY usage_date, caller_class ORDER BY usage_date""",
        params, "vs_caller_class_daily (daily)",
    )
    return {
        "classes": [{
            "caller_class": r.get("caller_class") or "",
            "requests": _as_int(r.get("requests")),
            "errors": _as_int(r.get("errors")),
            "throttled": _as_int(r.get("throttled")),
            "workspaces": _as_int(r.get("workspaces")),
        } for r in classes],
        "daily": [{"usage_date": r["usage_date"], "caller_class": r.get("caller_class") or "",
                   "requests": _as_int(r.get("requests"))} for r in daily],
    }


# ── Lakebase insights: coverage & lifecycle, sessions, errors, top queries ─────

# SQLSTATE classes (first two characters) → what an operator should read.
LB_SQLSTATE_CLASS = {
    "08": "Connection failure", "28": "Authentication failed", "53": "Out of resources",
    "57": "Operator intervention (shutdown / cancel)", "40": "Transaction rollback / deadlock",
    "42": "Syntax error or access rule", "23": "Constraint violation", "22": "Bad data",
    "25": "Invalid transaction state", "55": "Object not in required state", "XX": "Internal error",
    "P0": "PL/pgSQL raise", "0A": "Feature not supported", "3D": "Database does not exist",
    "3F": "Schema does not exist", "54": "Program limit exceeded", "58": "System error",
}


def get_lakebase_coverage(allowed_workspace_ids: Optional[List[str]] = None) -> Dict[str, Any]:
    """How many billed Lakebase projects the health telemetry covers, and how active
    billed projects are (from the 7 / 30 / 90-day project cost snapshots)."""
    if allowed_workspace_ids is not None and not allowed_workspace_ids:
        return {"billed_projects": 0, "telemetry_projects": 0, "covered_projects": 0, "lifecycle": []}
    ws = _ws_pred(allowed_workspace_ids)
    params = {"ws": allowed_workspace_ids}
    life = _safe_query(
        f"""WITH p AS (
               SELECT project_id,
                      SUM(CASE WHEN window_days = 7 THEN total_cost_usd ELSE 0 END)  AS c7,
                      SUM(CASE WHEN window_days = 30 THEN total_cost_usd ELSE 0 END) AS c30,
                      SUM(CASE WHEN window_days = 90 THEN total_cost_usd ELSE 0 END) AS c90
               FROM lakebase_cost_by_project {_where([ws])}
               GROUP BY project_id
            )
            SELECT CASE WHEN c7 > 0 THEN 'active' WHEN c30 > 0 THEN 'idle_7d' ELSE 'idle_30d' END AS state,
                   COUNT(*) AS projects, SUM(c7) AS cost_7d, SUM(c30) AS cost_30d, SUM(c90) AS cost_90d
            FROM p WHERE c90 > 0 GROUP BY 1""",
        params, "lakebase_cost_by_project (lifecycle)",
    )
    cov = _safe_query(
        f"""WITH billed AS (
               SELECT DISTINCT project_id FROM lakebase_cost_by_project
               {_where(["window_days = 30", "total_cost_usd > 0", ws])}
            ),
            tele AS (
               SELECT DISTINCT project_id FROM lakebase_session_daily {_where(["project_id <> ''", ws])}
               UNION
               SELECT DISTINCT project_id FROM lakebase_health_daily {_where(["project_id <> ''", ws])}
            )
            SELECT (SELECT COUNT(*) FROM billed) AS billed_projects,
                   (SELECT COUNT(*) FROM tele) AS telemetry_projects,
                   (SELECT COUNT(*) FROM billed b JOIN tele t ON t.project_id = b.project_id) AS covered_projects""",
        params, "lakebase telemetry coverage",
    )
    c = cov[0] if cov else {}
    order = {"active": 0, "idle_7d": 1, "idle_30d": 2}
    return {
        "billed_projects": _as_int(c.get("billed_projects")),
        "telemetry_projects": _as_int(c.get("telemetry_projects")),
        "covered_projects": _as_int(c.get("covered_projects")),
        "lifecycle": sorted([{
            "state": r.get("state"),
            "projects": _as_int(r.get("projects")),
            "cost_7d": round(_as_float(r.get("cost_7d")), 2),
            "cost_30d": round(_as_float(r.get("cost_30d")), 2),
            "cost_90d": round(_as_float(r.get("cost_90d")), 2),
        } for r in life], key=lambda r: order.get(r["state"], 9)),
    }


def get_lakebase_sessions(days: int = 14, allowed_workspace_ids: Optional[List[str]] = None) -> Dict[str, Any]:
    """Daily session / transaction health and CPU backpressure, plus the projects with
    the most failures and the most backpressure."""
    if allowed_workspace_ids is not None and not allowed_workspace_ids:
        return {"daily": [], "projects": []}
    params = {**_win(days), "ws": allowed_workspace_ids}
    where = _where(["usage_date BETWEEN %(lo)s AND %(hi)s", _ws_pred(allowed_workspace_ids)])
    daily = _safe_query(
        f"""SELECT CAST(usage_date AS TEXT) AS usage_date,
                   SUM(xact_commit) AS commits, SUM(xact_rollback) AS rollbacks, SUM(deadlocks) AS deadlocks,
                   SUM(sessions_established) AS sessions, SUM(sessions_fatal) AS fatal,
                   SUM(sessions_killed) AS killed, SUM(sessions_abandoned) AS abandoned,
                   SUM(cpu_seconds) AS cpu_seconds, SUM(backpressure_seconds) AS backpressure_seconds
            FROM lakebase_session_daily {where}
            GROUP BY usage_date ORDER BY usage_date""",
        params, "lakebase_session_daily",
    )
    projects = _safe_query(
        f"""SELECT workspace_id, project_id, MAX(project_name) AS project_name,
                   SUM(xact_commit) AS commits, SUM(xact_rollback) AS rollbacks, SUM(deadlocks) AS deadlocks,
                   SUM(sessions_established) AS sessions,
                   SUM(sessions_fatal + sessions_killed + sessions_abandoned) AS failed_sessions,
                   SUM(cpu_seconds) AS cpu_seconds, SUM(backpressure_seconds) AS backpressure_seconds
            FROM lakebase_session_daily {where}
            GROUP BY workspace_id, project_id
            HAVING SUM(deadlocks) > 0 OR SUM(sessions_fatal + sessions_killed + sessions_abandoned) > 0
                OR SUM(backpressure_seconds) > 0
            ORDER BY SUM(backpressure_seconds) DESC,
                     SUM(deadlocks + sessions_fatal + sessions_killed + sessions_abandoned) DESC
            LIMIT 25""",
        params, "lakebase_session_daily (projects)",
    )
    keys = ("commits", "rollbacks", "deadlocks", "sessions", "fatal", "killed", "abandoned")
    return {
        "daily": [{"usage_date": r["usage_date"], **{k: _as_int(r.get(k)) for k in keys},
                   "cpu_seconds": round(_as_float(r.get("cpu_seconds")), 1),
                   "backpressure_seconds": round(_as_float(r.get("backpressure_seconds")), 1)} for r in daily],
        "projects": [{
            "workspace_id": r.get("workspace_id") or "",
            "project_id": r.get("project_id") or "",
            "project_name": r.get("project_name") or "",
            "commits": _as_int(r.get("commits")), "rollbacks": _as_int(r.get("rollbacks")),
            "deadlocks": _as_int(r.get("deadlocks")), "sessions": _as_int(r.get("sessions")),
            "failed_sessions": _as_int(r.get("failed_sessions")),
            "cpu_seconds": round(_as_float(r.get("cpu_seconds")), 1),
            "backpressure_seconds": round(_as_float(r.get("backpressure_seconds")), 1),
        } for r in projects],
    }


def get_lakebase_errors(allowed_workspace_ids: Optional[List[str]] = None) -> Dict[str, Any]:
    """Postgres ERROR / FATAL / PANIC lines over the last 7 days, grouped by SQLSTATE
    class, with the noisiest projects and a sample message per class."""
    if allowed_workspace_ids is not None and not allowed_workspace_ids:
        return {"classes": [], "projects": [], "daily": []}
    params = {"ws": allowed_workspace_ids}
    where = _where([_ws_pred(allowed_workspace_ids)])
    classes = _safe_query(
        f"""SELECT SUBSTRING(sqlstate, 1, 2) AS cls, severity, SUM(error_count) AS errors,
                   COUNT(DISTINCT project_id) AS projects, MAX(sample_message) AS sample_message
            FROM lakebase_errors_daily {where}
            GROUP BY 1, 2 ORDER BY SUM(error_count) DESC LIMIT 20""",
        params, "lakebase_errors_daily",
    )
    projects = _safe_query(
        # top_class = the class with the most errors (not the most rows) per project
        f"""WITH c AS (
               SELECT workspace_id, project_id, SUBSTRING(sqlstate, 1, 2) AS cls,
                      SUM(error_count) AS n
               FROM lakebase_errors_daily {where}
               GROUP BY 1, 2, 3
            ),
            top AS (
               SELECT DISTINCT ON (workspace_id, project_id) workspace_id, project_id, cls
               FROM c ORDER BY workspace_id, project_id, n DESC
            )
            SELECT e.workspace_id, e.project_id, MAX(e.project_name) AS project_name,
                   SUM(e.error_count) AS errors,
                   SUM(CASE WHEN e.severity IN ('FATAL', 'PANIC') THEN e.error_count ELSE 0 END) AS fatal,
                   MAX(top.cls) AS top_class
            FROM lakebase_errors_daily e
            JOIN top ON top.workspace_id = e.workspace_id AND top.project_id = e.project_id
            {_where([_ws_pred(allowed_workspace_ids, alias="e")])}
            GROUP BY e.workspace_id, e.project_id ORDER BY SUM(e.error_count) DESC LIMIT 15""",
        params, "lakebase_errors_daily (projects)",
    )
    daily = _safe_query(
        f"""SELECT CAST(usage_date AS TEXT) AS usage_date, severity, SUM(error_count) AS errors
            FROM lakebase_errors_daily {where}
            GROUP BY 1, 2 ORDER BY 1""",
        params, "lakebase_errors_daily (daily)",
    )
    return {
        "classes": [{
            "sqlstate_class": r.get("cls") or "",
            "label": LB_SQLSTATE_CLASS.get(r.get("cls") or "", "Other"),
            "severity": r.get("severity") or "",
            "errors": _as_int(r.get("errors")),
            "projects": _as_int(r.get("projects")),
            "sample_message": (r.get("sample_message") or "")[:300],
        } for r in classes],
        "projects": [{
            "workspace_id": r.get("workspace_id") or "",
            "project_id": r.get("project_id") or "",
            "project_name": r.get("project_name") or "",
            "errors": _as_int(r.get("errors")),
            "fatal": _as_int(r.get("fatal")),
            "top_class": LB_SQLSTATE_CLASS.get(r.get("top_class") or "", r.get("top_class") or ""),
        } for r in projects],
        "daily": [{"usage_date": r["usage_date"], "severity": r.get("severity") or "",
                   "errors": _as_int(r.get("errors"))} for r in daily],
    }


def get_lakebase_top_queries(allowed_workspace_ids: Optional[List[str]] = None, limit: int = 25) -> List[Dict[str, Any]]:
    """Heaviest statements by total execution time over the last 7 days."""
    if allowed_workspace_ids is not None and not allowed_workspace_ids:
        return []
    rows = _safe_query(
        f"""SELECT workspace_id, project_id, project_name, branch_name, queryid, query,
                   calls, total_exec_ms, rows
            FROM lakebase_top_queries {_where([_ws_pred(allowed_workspace_ids)])}
            ORDER BY total_exec_ms DESC LIMIT %(lim)s""",
        {"ws": allowed_workspace_ids, "lim": max(1, min(int(limit), 100))}, "lakebase_top_queries",
    )
    out = []
    for r in rows:
        calls = _as_int(r.get("calls"))
        total = _as_float(r.get("total_exec_ms"))
        out.append({
            "workspace_id": r.get("workspace_id") or "", "project_id": r.get("project_id") or "",
            "project_name": r.get("project_name") or "", "branch_name": r.get("branch_name") or "",
            "queryid": r.get("queryid") or "", "query": r.get("query") or "",
            "calls": calls, "total_exec_ms": round(total, 1),
            "mean_ms": round(total / calls, 2) if calls else None, "rows": _as_int(r.get("rows")),
        })
    return out

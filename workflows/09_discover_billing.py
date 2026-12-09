# Databricks notebook source
# MAGIC %md
# MAGIC # Billing Discovery Job
# MAGIC
# MAGIC Queries `system.billing.usage`, `system.billing.list_prices`,
# MAGIC `system.ai_gateway.usage` and `system.serving.endpoint_usage` and writes four Delta billing tables
# MAGIC for the sync task (`02_sync_to_lakebase`) to mirror into Lakebase.
# MAGIC
# MAGIC **Tables written:**
# MAGIC - `billing_serving_daily` — model-serving cost by date × workspace × endpoint × SKU
# MAGIC - `billing_token_daily` — token usage by date × workspace × endpoint
# MAGIC - `billing_product_daily` — all-product costs by date × workspace × product
# MAGIC - `billing_user_endpoint_daily` — per-user token usage by date × workspace × endpoint
# MAGIC - `billing_gateway_cost_daily` — gateway-attributed MODEL_SERVING cost by date × workspace × endpoint_id × SKU × run_by (Unity Gateway v3 only)
# MAGIC
# MAGIC Replaces the in-app refresh that used to run on app startup in
# MAGIC `backend/services/billing_service.py`. The app now only reads.
# MAGIC
# MAGIC **Data flow:** system tables → Delta → Lakebase (sync task) → app reads

# COMMAND ----------

# Dependencies come from the job's `default` environment (databricks.yml): databricks-sdk>=0.172,
# httpx, psycopg2-binary, requests, mlflow. Installing them here again (%pip + restartPython)
# cost ~1 min per task. For an interactive run, attach that environment or %pip install them.

# COMMAND ----------

import json
import time
_T0 = time.time()


def _tick(label: str) -> None:
    """Elapsed-time marker in the run output (find slow steps without a profiler)."""
    print(f"  ⏱ {time.time() - _T0:6.0f}s  {label}")
from datetime import datetime, timezone
from typing import Any, Dict, List, Optional

from databricks.sdk import WorkspaceClient
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import (
    StructType, StructField, StringType, LongType, IntegerType,
    DecimalType, TimestampType, DateType,
)

spark = SparkSession.builder.getOrCreate()


class IncompleteBillingDownload(RuntimeError):
    """Raised when a SQL result could not be fully downloaded (a chunk fetch/
    download failed, or fewer rows arrived than the manifest promised).

    Distinct from the generic SQL-failure RuntimeError so the per-query
    `except` blocks that intentionally degrade on a *missing schema* can still
    re-raise this one — a partial download must fail the task, never overwrite
    Delta with a short/empty result."""

# COMMAND ----------

# MAGIC %md
# MAGIC ## Configuration

# COMMAND ----------

dbutils.widgets.text("catalog", "", "Unity Catalog name")
dbutils.widgets.text("schema", "", "Schema name")
dbutils.widgets.text("warehouse_id", "", "SQL warehouse ID")
dbutils.widgets.text("billing_retention_days", "365", "Days of billing history to load")

CATALOG = dbutils.widgets.get("catalog")
SCHEMA = dbutils.widgets.get("schema")
WAREHOUSE_ID = dbutils.widgets.get("warehouse_id")
RETENTION_DAYS = int(dbutils.widgets.get("billing_retention_days") or "365")
# Overview's tables (all-product, gateway cost, AI spend per user, external spend) keep
# the full window for the date picker. The per-endpoint / token / per-user / tag tables
# only feed fixed short windows (Legacy, Admin), so they stay at 90 days: fewer rows
# through the Statement API's result download.
LEGACY_RETENTION_DAYS = min(RETENTION_DAYS, 90)

# Incremental refresh for the big Overview tables (all-product, gateway cost, AI spend per
# user): billing settles within a few days, so most runs re-read only the last
# INCREMENTAL_DAYS and replace those days (Delta replaceWhere; the sync deletes and
# re-inserts the same days). A full RETENTION_DAYS reload runs when the last one is older
# than FULL_REFRESH_EVERY_HOURS, when a table is missing, or when forced with the
# billing_refresh_mode widget = "full". Runs on a 30-minute schedule stay short.
dbutils.widgets.text("billing_refresh_mode", "auto", "auto | full")
INCREMENTAL_DAYS = 3
FULL_REFRESH_EVERY_HOURS = 20

if not CATALOG or not SCHEMA:
    raise ValueError(f"catalog and schema required (got {CATALOG!r}, {SCHEMA!r})")

spark.sql(f"CREATE SCHEMA IF NOT EXISTS {CATALOG}.{SCHEMA}")

SERVING_TABLE  = f"{CATALOG}.{SCHEMA}.billing_serving_daily"
TOKEN_TABLE    = f"{CATALOG}.{SCHEMA}.billing_token_daily"
PRODUCT_TABLE  = f"{CATALOG}.{SCHEMA}.billing_product_daily"
USER_EP_TABLE  = f"{CATALOG}.{SCHEMA}.billing_user_endpoint_daily"
USER_COST_TABLE = f"{CATALOG}.{SCHEMA}.billing_user_cost_daily"
TAG_COST_TABLE  = f"{CATALOG}.{SCHEMA}.billing_cost_by_tag"
EXT_SPEND_TABLE = f"{CATALOG}.{SCHEMA}.billing_external_model_spend"
# Same spend per day and workspace, so the Overview can follow its date range and scope.
EXT_SPEND_DAILY_TABLE = f"{CATALOG}.{SCHEMA}.billing_external_model_spend_daily"
GATEWAY_COST_TABLE = f"{CATALOG}.{SCHEMA}.billing_gateway_cost_daily"
AI_USER_COST_TABLE = f"{CATALOG}.{SCHEMA}.billing_ai_user_daily"
REFRESH_STATE_TABLE = f"{CATALOG}.{SCHEMA}.billing_refresh_state"

print(f"Target tables:")
print(f"  {SERVING_TABLE}")
print(f"  {TOKEN_TABLE}")
print(f"  {PRODUCT_TABLE}")
print(f"  {USER_EP_TABLE}")
print(f"  {USER_COST_TABLE}")
print(f"  {EXT_SPEND_TABLE}")
print(f"  {GATEWAY_COST_TABLE}")
print(f"Retention: {RETENTION_DAYS} days")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Schemas

# COMMAND ----------

TAG_COST_SCHEMA = StructType([
    StructField("tag_key", StringType(), False),
    StructField("tag_value", StringType(), False),
    StructField("total_cost_usd", DecimalType(18, 4), True),
    StructField("discovered_at", TimestampType(), False),
])

# External-model spend: per provider·model·endpoint $ for external LLMs routed
# through the Unity Gateway (OpenAI, Microsoft Foundry, …), from the native
# system.ai_gateway.external_model_spend table — actual billed cost, not an
# estimate. Window aggregate (retention window owned here); no date grain.
EXT_SPEND_SCHEMA = StructType([
    StructField("provider", StringType(), True),
    StructField("model", StringType(), True),
    StructField("endpoint_name", StringType(), True),
    StructField("call_count", LongType(), True),
    StructField("total_cost_usd", DecimalType(18, 6), True),
    StructField("last_seen", StringType(), True),
    StructField("discovered_at", TimestampType(), False),
])

EXT_SPEND_DAILY_SCHEMA = StructType([
    StructField("usage_date", DateType(), False),
    StructField("workspace_id", StringType(), False),
    StructField("provider", StringType(), False),
    StructField("model", StringType(), False),
    StructField("endpoint_name", StringType(), False),
    StructField("call_count", LongType(), True),
    StructField("total_cost_usd", DecimalType(18, 6), True),
    StructField("last_seen", StringType(), True),
    StructField("discovered_at", TimestampType(), False),
])

SERVING_SCHEMA = StructType([
    StructField("usage_date", StringType(), False),
    StructField("workspace_id", StringType(), False),
    StructField("endpoint_name", StringType(), False),
    StructField("sku_name", StringType(), True),
    StructField("total_dbus", DecimalType(18, 4), True),
    StructField("total_cost_usd", DecimalType(18, 4), True),
    StructField("discovered_at", TimestampType(), False),
])

TOKEN_SCHEMA = StructType([
    StructField("usage_date", StringType(), False),
    StructField("workspace_id", StringType(), False),
    StructField("endpoint_name", StringType(), False),
    StructField("request_count", LongType(), True),
    StructField("input_tokens", LongType(), True),
    StructField("output_tokens", LongType(), True),
    StructField("avg_input_tokens", DecimalType(12, 2), True),
    StructField("avg_output_tokens", DecimalType(12, 2), True),
    StructField("discovered_at", TimestampType(), False),
])

PRODUCT_SCHEMA = StructType([
    StructField("usage_date", StringType(), False),
    StructField("workspace_id", StringType(), False),
    StructField("billing_origin_product", StringType(), False),
    StructField("total_dbus", DecimalType(18, 4), True),
    StructField("total_cost_usd", DecimalType(18, 4), True),
    StructField("discovered_at", TimestampType(), False),
])

USER_EP_SCHEMA = StructType([
    StructField("usage_date", StringType(), False),
    StructField("workspace_id", StringType(), False),
    StructField("endpoint_name", StringType(), False),
    StructField("user_identity", StringType(), False),
    StructField("request_count", LongType(), True),
    StructField("input_tokens", LongType(), True),
    StructField("output_tokens", LongType(), True),
    StructField("discovered_at", TimestampType(), False),
])

# Actual per-user dollar cost from system.billing.usage v2 attribution
# (identity_metadata.run_by + usage_metadata.ai_gateway.endpoint_id). Unlike
# billing_user_endpoint_daily (tokens only, cost estimated by token-share),
# this carries real cost attributed by the platform — Unity Gateway PPT FM.
USER_COST_SCHEMA = StructType([
    StructField("usage_date", StringType(), False),
    StructField("workspace_id", StringType(), False),
    StructField("endpoint_id", StringType(), True),
    StructField("endpoint_name", StringType(), True),
    StructField("run_by", StringType(), False),
    StructField("total_dbus", DecimalType(18, 4), True),
    StructField("total_cost_usd", DecimalType(18, 4), True),
    StructField("discovered_at", TimestampType(), False),
])

# Gateway-attributed serving cost: MODEL_SERVING rows carrying
# usage_metadata.ai_gateway.endpoint_id (Unity Gateway v3). The v1 counterpart
# (billing_serving_daily) keys on usage_metadata.endpoint_name and is Legacy-only.
GATEWAY_COST_SCHEMA = StructType([
    StructField("usage_date", StringType(), False),
    StructField("workspace_id", StringType(), False),
    StructField("endpoint_id", StringType(), False),
    StructField("sku_name", StringType(), False),
    StructField("run_by", StringType(), False),
    StructField("total_dbus", DecimalType(18, 4), True),
    StructField("total_cost_usd", DecimalType(18, 4), True),
    StructField("discovered_at", TimestampType(), False),
])

# COMMAND ----------

# MAGIC %md
# MAGIC ## SQL Helper

# COMMAND ----------

_RATE_LIMIT_BACKOFF_S = (30, 60, 120)


def _is_rate_limited(msg: str) -> bool:
    m = (msg or "").upper()
    return "429" in m or "REQUEST_LIMIT_EXCEEDED" in m or "TOO MANY REQUESTS" in m


def _execute_sql(sql: str) -> List[Dict[str, Any]]:
    """Run SQL via the Statement Execution API with EXTERNAL_LINKS disposition
    so large result sets (e.g. the all-products query that returns ~800k rows)
    don't get truncated by INLINE's ~16MB response cap.

    Chunks are fetched by index from 0 to manifest.total_chunk_count - 1.
    The API does NOT chain ``next_chunk_index`` reliably for multi-chunk
    EXTERNAL_LINKS responses — we have to iterate explicitly. The initial
    response contains chunk 0's link; chunks 1..N-1 are fetched via
    ``/api/2.0/sql/statements/{sid}/result/chunks/{i}``.
    """
    if not WAREHOUSE_ID:
        print("  No warehouse ID")
        return []
    w = WorkspaceClient()
    body = {
        "warehouse_id": WAREHOUSE_ID,
        "statement": sql,
        "wait_timeout": "50s",
        "disposition": "EXTERNAL_LINKS",
        "format": "JSON_ARRAY",
    }
    # System tables are served over Delta Sharing; under org-wide UC load a statement
    # can fail with HTTP 429 / UC_REQUEST_LIMIT_EXCEEDED. That's transient, so back
    # off and resubmit (30s, 60s, 120s) instead of failing the whole task. Any other
    # failure still raises below.
    for attempt in range(len(_RATE_LIMIT_BACKOFF_S) + 1):
        try:
            resp = w.api_client.do("POST", "/api/2.0/sql/statements", body=body)
        except Exception as exc:
            if attempt < len(_RATE_LIMIT_BACKOFF_S) and _is_rate_limited(str(exc)):
                print(f"  rate-limited on submit; retrying in {_RATE_LIMIT_BACKOFF_S[attempt]}s")
                time.sleep(_RATE_LIMIT_BACKOFF_S[attempt])
                continue
            raise RuntimeError(f"SQL submission failed: {exc}") from exc
        status = resp.get("status", {}).get("state", "")
        sid = resp.get("statement_id", "")
        if status in ("PENDING", "RUNNING") and sid:
            for _ in range(40):  # ~2 min total
                time.sleep(3)
                try:
                    resp = w.api_client.do("GET", f"/api/2.0/sql/statements/{sid}")
                except Exception:
                    continue
                status = resp.get("status", {}).get("state", "")
                if status not in ("PENDING", "RUNNING"):
                    break
        msg = str(resp.get("status", {}).get("error", {}).get("message", ""))
        if status == "FAILED" and attempt < len(_RATE_LIMIT_BACKOFF_S) and _is_rate_limited(msg):
            print(f"  rate-limited (429); retrying in {_RATE_LIMIT_BACKOFF_S[attempt]}s")
            time.sleep(_RATE_LIMIT_BACKOFF_S[attempt])
            continue
        break
    if status != "SUCCEEDED":
        err = resp.get("status", {}).get("error", {})
        # Promote to a task failure. Returning [] silently here is what masked
        # the missing SELECT on system.billing.list_prices for weeks — every
        # billing_*_daily Lakebase table downstream of these queries was
        # written empty and the discovery task still reported SUCCESS.
        raise RuntimeError(
            f"SQL {status}: {err.get('error_code','')} {err.get('message','')[:500]}"
        )

    cols = [c["name"] for c in resp.get("manifest", {}).get("schema", {}).get("columns", [])]
    total_chunks = int(resp.get("manifest", {}).get("total_chunk_count") or 0)
    total_rows = int(resp.get("manifest", {}).get("total_row_count") or 0)
    print(f"  manifest: {total_rows} rows in {total_chunks} chunk(s)")

    import json as _json
    import urllib.request as _ureq
    rows: List[Dict[str, Any]] = []

    def _download_chunk_links(chunk_obj: dict, chunk_label: str) -> None:
        for link in chunk_obj.get("external_links") or []:
            url = link.get("external_link") or ""
            if not url:
                continue
            last_exc: Optional[Exception] = None
            for attempt in range(2):
                try:
                    with _ureq.urlopen(url, timeout=60) as r:
                        data = _json.loads(r.read())
                    for row in data:
                        rows.append(dict(zip(cols, row)))
                    last_exc = None
                    break
                except Exception as exc:
                    last_exc = exc
                    print(f"  ⚠️  {chunk_label} download failed (attempt {attempt + 1}/2): {exc}")
                    if attempt == 0:
                        time.sleep(1.5)  # brief backoff so a transient 429/stall can clear
            if last_exc is not None:
                raise IncompleteBillingDownload(f"{chunk_label} download failed: {last_exc}") from last_exc

    # Chunk 0's link is in the initial result. Re-use it.
    _download_chunk_links(resp.get("result") or {}, "chunk 0")

    # Chunks 1..N-1 must be fetched explicitly by index.
    for i in range(1, total_chunks):
        last_exc: Optional[Exception] = None
        chunk = None
        for attempt in range(2):
            try:
                chunk = w.api_client.do("GET", f"/api/2.0/sql/statements/{sid}/result/chunks/{i}")
                last_exc = None
                break
            except Exception as exc:
                last_exc = exc
                print(f"  ⚠️  chunk {i} fetch failed (attempt {attempt + 1}/2): {exc}")
                if attempt == 0:
                    time.sleep(1.5)  # brief backoff so a transient 429/stall can clear
        if last_exc is not None:
            raise IncompleteBillingDownload(f"chunk {i} fetch failed: {last_exc}") from last_exc
        _download_chunk_links(chunk, f"chunk {i}")

    print(f"  collected {len(rows)}/{total_rows} rows")
    if total_rows and len(rows) != total_rows:
        raise IncompleteBillingDownload(
            f"Incomplete billing download: collected {len(rows)}/{total_rows} rows; "
            "refusing to overwrite Delta with a partial result"
        )
    return rows


def _gateway_usage_readable() -> bool:
    """One probe per run: can this run read system.ai_gateway.usage?

    The table is account-admin scoped by default, so on many accounts the
    workflow identity can't read it. Without this probe the combined query would
    fail outright and (in these notebooks) overwrite good tables with empty ones
    or fail the task. Polls so a cold warehouse isn't mistaken for "no access".
    """
    try:
        client = WorkspaceClient().api_client
        resp = client.do("POST", "/api/2.0/sql/statements", body={
            "warehouse_id": WAREHOUSE_ID,
            "statement": "SELECT 1 FROM system.ai_gateway.usage LIMIT 1",
            "wait_timeout": "30s", "disposition": "INLINE", "format": "JSON_ARRAY"})
        sid = resp.get("statement_id")
        for _ in range(30):
            state = resp.get("status", {}).get("state", "")
            if state not in ("PENDING", "RUNNING") or not sid:
                break
            time.sleep(3)
            resp = client.do("GET", f"/api/2.0/sql/statements/{sid}")
        ok = resp.get("status", {}).get("state") == "SUCCEEDED"
        if not ok:
            err = resp.get("status", {}).get("error", {}).get("message", "")
            print(f"  ⚠️  system.ai_gateway.usage not readable ({err[:160]}) — counting endpoint_usage only")
        return ok
    except Exception as exc:
        print(f"  ⚠️  system.ai_gateway.usage probe failed ({exc}) — counting endpoint_usage only")
        return False


GATEWAY_USAGE_READABLE = _gateway_usage_readable()


def _model_requests_cte(since: str) -> str:
    """WITH clause defining `model_requests`: one row per model call since `since`.

    system.ai_gateway.usage logs every call through Unity Gateway, including the
    system.ai.* model services and ai_query retries that endpoint_usage misses.
    endpoint_usage adds the traffic that bypasses the gateway; its rows whose
    request id the gateway also logged are dropped, so nothing counts twice.

    If the gateway table isn't readable, falls back to endpoint_usage alone (the
    pre-gateway behaviour) rather than failing. Gateway rows without an
    endpoint_name are excluded (endpoint_name is a key column downstream).
    """
    eu = f"""
        SELECT u.request_time, u.workspace_id, se.endpoint_name, u.requester,
               u.input_token_count AS input_tokens, u.output_token_count AS output_tokens, u.status_code
        FROM system.serving.endpoint_usage u
        JOIN system.serving.served_entities se
            ON u.served_entity_id = se.served_entity_id
        {{anti}}
        WHERE u.request_time >= {since}"""
    if not GATEWAY_USAGE_READABLE:
        return f"""
    WITH model_requests AS ({eu.format(anti="")}
    )
    """
    return f"""
    WITH gw AS (
        SELECT request_id, event_time AS request_time, workspace_id, endpoint_name,
               requester, input_tokens, output_tokens, status_code
        FROM system.ai_gateway.usage
        WHERE event_time >= {since}
          AND service_type IS DISTINCT FROM 'MCP_SERVICE'  -- tool calls, no tokens
          AND endpoint_name IS NOT NULL
    ),
    model_requests AS (
        SELECT request_time, workspace_id, endpoint_name, requester,
               input_tokens, output_tokens, status_code
        FROM gw
        UNION ALL{eu.format(anti="LEFT ANTI JOIN gw ON gw.request_id = u.databricks_request_id")}
    )
    """

# COMMAND ----------

# MAGIC %md
# MAGIC ## Query 1: billing_serving_daily (model-serving cost by endpoint × SKU)

# COMMAND ----------

now = datetime.now(timezone.utc)


def _decide_refresh_mode() -> str:
    if (dbutils.widgets.get("billing_refresh_mode") or "auto").strip().lower() == "full":
        return "full"
    for t in (PRODUCT_TABLE, GATEWAY_COST_TABLE, AI_USER_COST_TABLE):
        if not spark.catalog.tableExists(t):
            return "full"
    try:
        last = spark.sql(f"SELECT MAX(last_full_refresh) AS t FROM {REFRESH_STATE_TABLE}").collect()[0]["t"]
    except Exception:
        return "full"
    if last is None:
        return "full"
    if last.tzinfo is None:
        last = last.replace(tzinfo=timezone.utc)
    return "full" if (now - last).total_seconds() > FULL_REFRESH_EVERY_HOURS * 3600 else "incremental"


BILLING_MODE = _decide_refresh_mode()
WINDOW_DAYS = RETENTION_DAYS if BILLING_MODE == "full" else INCREMENTAL_DAYS
# The same expression the queries filter on, as an ISO string for replaceWhere / the sync.
WINDOW_CUTOFF = spark.sql(f"SELECT CAST(current_date() - INTERVAL {WINDOW_DAYS} DAYS AS STRING) AS d").collect()[0]["d"]
print(f"Billing refresh: {BILLING_MODE} — Overview tables from {WINDOW_CUTOFF} ({WINDOW_DAYS} days)")


def _write_window(df, table: str) -> None:
    """Full refresh → overwrite; incremental → replace only usage_date >= WINDOW_CUTOFF."""
    w = df.write.mode("overwrite")
    if BILLING_MODE == "full":
        w.option("overwriteSchema", "true").saveAsTable(table)
    else:
        w.option("replaceWhere", f"usage_date >= '{WINDOW_CUTOFF}'").saveAsTable(table)

# ── Pricing rule (applied identically in every cost query in this file and in
#    03_discover_knowledge_bases.py / 13_discover_budgets.py) ──────────────────
#    list price = COALESCE(lp.pricing.effective_list.default, lp.pricing.default)
#    from system.billing.list_prices — the real SKU catalog, no invented rate.
#
#    VALUE: previously these joins fell back to a hardcoded $0.07/DBU here (and a
#    silent $0 in the product/tag/budget queries) when a SKU was missing from
#    list_prices. Same usage could therefore show cost = DBU × $0.07 on one page
#    and $0 on another, so Cost Overview, per-user $, KB billing and budget
#    consumption disagreed. Dropping the fallback makes an unpriced SKU yield
#    NULL, which SUM() excludes from total_cost_usd while total_dbus still counts
#    the usage — one consistent, non-fabricated number across every view.
_tick("start: "+' Querying system.billing.usage for model-serving co')
print(f"▸ Querying system.billing.usage for model-serving costs ({LEGACY_RETENTION_DAYS} days) …")
serving_rows = _execute_sql(f"""
    SELECT
        CAST(u.usage_date AS STRING)                AS usage_date,
        u.workspace_id,
        u.usage_metadata.endpoint_name              AS endpoint_name,
        u.sku_name,
        ROUND(SUM(u.usage_quantity), 4)             AS total_dbus,
        ROUND(SUM(u.usage_quantity *
            COALESCE(lp.pricing.effective_list.default, lp.pricing.default)
        ), 4)                                        AS total_cost_usd
    FROM system.billing.usage u
    LEFT JOIN system.billing.list_prices lp
        ON u.sku_name = lp.sku_name
        AND u.cloud   = lp.cloud
        AND u.usage_unit = lp.usage_unit
        AND lp.price_end_time IS NULL
    WHERE u.billing_origin_product = 'MODEL_SERVING'
      AND u.usage_date >= current_date() - INTERVAL {LEGACY_RETENTION_DAYS} DAYS
      AND u.usage_metadata.endpoint_name IS NOT NULL
      AND u.workspace_id IS NOT NULL
    GROUP BY u.usage_date, u.workspace_id, u.usage_metadata.endpoint_name, u.sku_name
""")
print(f"  ✅ {len(serving_rows)} serving-cost rows")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Query 2: billing_token_daily (token usage by endpoint)

# COMMAND ----------

_tick("start: "+' Querying system.ai_gateway.usage + endpoint_usage ')
print(f"▸ Querying system.ai_gateway.usage + endpoint_usage for token usage ({LEGACY_RETENTION_DAYS} days) …")
token_rows = _execute_sql(_model_requests_cte(f"current_timestamp() - INTERVAL {LEGACY_RETENTION_DAYS} DAYS") + """
    SELECT
        CAST(DATE(eu.request_time) AS STRING)       AS usage_date,
        eu.workspace_id,
        eu.endpoint_name,
        COUNT(*)                                     AS request_count,
        COALESCE(SUM(eu.input_tokens), 0)            AS input_tokens,
        COALESCE(SUM(eu.output_tokens), 0)           AS output_tokens,
        ROUND(AVG(eu.input_tokens), 2)               AS avg_input_tokens,
        ROUND(AVG(eu.output_tokens), 2)              AS avg_output_tokens
    FROM model_requests eu
    WHERE eu.workspace_id IS NOT NULL
    GROUP BY DATE(eu.request_time), eu.workspace_id, eu.endpoint_name
""")
print(f"  ✅ {len(token_rows)} token-usage rows")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Query 3: billing_product_daily (all-product costs by workspace)

# COMMAND ----------

_tick("start: "+' Querying system.billing.usage for all-product cost')
print(f"▸ Querying system.billing.usage for all-product costs ({WINDOW_DAYS} days, {BILLING_MODE}) …")
product_rows = _execute_sql(f"""
    SELECT
        CAST(u.usage_date AS STRING)                AS usage_date,
        u.workspace_id,
        u.billing_origin_product,
        ROUND(SUM(u.usage_quantity), 4)             AS total_dbus,
        ROUND(SUM(u.usage_quantity *
            COALESCE(lp.pricing.effective_list.default, lp.pricing.default)
        ), 4)                                        AS total_cost_usd
    FROM system.billing.usage u
    LEFT JOIN system.billing.list_prices lp
        ON u.sku_name = lp.sku_name
        AND u.cloud   = lp.cloud
        AND u.usage_unit = lp.usage_unit
        AND lp.price_end_time IS NULL
    WHERE u.usage_date >= current_date() - INTERVAL {WINDOW_DAYS} DAYS
      AND u.workspace_id IS NOT NULL
    GROUP BY u.usage_date, u.workspace_id, u.billing_origin_product
""")
print(f"  ✅ {len(product_rows)} product-cost rows")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Query 4: billing_user_endpoint_daily (per-user token usage by endpoint)

# COMMAND ----------

_tick("start: "+' Querying system.ai_gateway.usage + endpoint_usage ')
print(f"▸ Querying system.ai_gateway.usage + endpoint_usage for per-user usage ({LEGACY_RETENTION_DAYS} days) …")
user_ep_rows = _execute_sql(_model_requests_cte(f"current_timestamp() - INTERVAL {LEGACY_RETENTION_DAYS} DAYS") + """
    SELECT
        CAST(DATE(eu.request_time) AS STRING)        AS usage_date,
        eu.workspace_id,
        eu.endpoint_name,
        COALESCE(eu.requester, 'unknown')             AS user_identity,
        COUNT(*)                                       AS request_count,
        COALESCE(SUM(eu.input_tokens), 0)              AS input_tokens,
        COALESCE(SUM(eu.output_tokens), 0)             AS output_tokens
    FROM model_requests eu
    WHERE eu.workspace_id IS NOT NULL
    -- Group on the COALESCEd user_identity (not raw eu.requester) so a NULL and a
    -- literal 'unknown' requester collapse into ONE row. Grouping on raw requester
    -- emits two rows sharing the same (usage_date, workspace_id, endpoint_name,
    -- user_identity) PK → the Lakebase ON CONFLICT upsert fails with "cannot affect
    -- row a second time" (matches the pattern already used in queries 3/5/ext-spend).
    GROUP BY DATE(eu.request_time), eu.workspace_id, eu.endpoint_name, COALESCE(eu.requester, 'unknown')
""")
print(f"  ✅ {len(user_ep_rows)} user-endpoint rows")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Query 5: billing_user_cost_daily (ACTUAL per-user $ via UAG v2 attribution)
# MAGIC
# MAGIC Uses `identity_metadata.run_by` + `usage_metadata.ai_gateway.endpoint_id`,
# MAGIC available for Pay-Per-Token Foundation Models queried via Unity Gateway
# MAGIC endpoints. Degrades gracefully (empty) on workspaces where these v2 fields
# MAGIC are not yet populated.

# COMMAND ----------

_tick("start: "+' Querying system.billing.usage for actual per-user ')
print(f"▸ Querying system.billing.usage for actual per-user cost ({LEGACY_RETENTION_DAYS} days) …")
try:
    user_cost_rows = _execute_sql(f"""
        SELECT
            CAST(u.usage_date AS STRING)                       AS usage_date,
            u.workspace_id,
            u.usage_metadata.ai_gateway.endpoint_id            AS endpoint_id,
            -- endpoint_name is NOT part of the downstream PK
            -- (usage_date, workspace_id, endpoint_id, run_by); a single
            -- endpoint_id can carry more than one name in the window (renames,
            -- null vs populated), so aggregate it rather than grouping by it —
            -- otherwise the query emits duplicate-PK rows and the Lakebase
            -- ON CONFLICT upsert fails with "cannot affect row a second time".
            MAX(u.usage_metadata.endpoint_name)                AS endpoint_name,
            COALESCE(u.identity_metadata.run_by, 'unknown')    AS run_by,
            ROUND(SUM(u.usage_quantity), 4)                    AS total_dbus,
            ROUND(SUM(u.usage_quantity *
                COALESCE(lp.pricing.effective_list.default, lp.pricing.default)
            ), 4)                                              AS total_cost_usd
        FROM system.billing.usage u
        LEFT JOIN system.billing.list_prices lp
            ON u.sku_name = lp.sku_name
            AND u.cloud   = lp.cloud
            AND u.usage_unit = lp.usage_unit
            AND lp.price_end_time IS NULL
        WHERE u.billing_origin_product = 'MODEL_SERVING'
          AND u.usage_date >= current_date() - INTERVAL {LEGACY_RETENTION_DAYS} DAYS
          AND u.identity_metadata.run_by IS NOT NULL
          AND u.workspace_id IS NOT NULL
        GROUP BY u.usage_date, u.workspace_id,
                 u.usage_metadata.ai_gateway.endpoint_id,
                 u.identity_metadata.run_by
    """)
    print(f"  ✅ {len(user_cost_rows)} actual per-user cost rows")
except IncompleteBillingDownload:
    # A partial/failed download must fail the task — never overwrite Delta with a
    # short result (that's the whole point of the guard). Only genuine
    # missing-schema SQL failures below are allowed to degrade.
    raise
except Exception as exc:
    # v2 attribution fields (usage_metadata.ai_gateway / identity_metadata.run_by)
    # may not exist on older system.billing.usage schemas — degrade gracefully.
    user_cost_rows = []
    print(f"  ⚠️  per-user cost query unavailable (v2 attribution not present?): {exc}")

# AI-product spend per user (Governance › Cost Overview "top users by AI service").
# Billing names a person differently per product, so `principal` is the first of:
# run_by (who invoked it: Model Serving, AI Functions), run_as (who ran it: Genie,
# AI Functions, Agent Evaluation), created_by (who owns the resource: Vector Search,
# Agent Bricks, AI Gateway, AI Runtime, Model Serving endpoints). `basis` records which.
# Lakebase carries almost none, so most of it is unattributed (principal = '').
# Daily, so the Overview date picker can ask for any range (≈1.25M rows for 12 months
# on a large account; written with spark.sql, not the Statement API). Rows under 1 cent
# are dropped (< 0.02% of spend).
AI_PRODUCTS = ("MODEL_SERVING", "AI_FUNCTIONS", "VECTOR_SEARCH", "LAKEBASE", "DATABASE", "GENIE",
               "AGENT_BRICKS", "SUPERVISOR_AGENT", "AGENT_EVALUATION", "AI_GATEWAY", "AI_RUNTIME")
AI_USER_COST_SCHEMA = StructType([
    StructField("usage_date", StringType(), False),
    StructField("workspace_id", StringType(), False),
    StructField("product", StringType(), False),
    StructField("principal", StringType(), False),
    StructField("basis", StringType(), False),
    StructField("total_dbus", DecimalType(18, 4), True),
    StructField("total_cost_usd", DecimalType(18, 4), True),
    StructField("discovered_at", TimestampType(), False),
])

# COMMAND ----------

# COMMAND ----------

# MAGIC %md
# MAGIC ## Query 5b: billing_gateway_cost_daily (gateway-attributed MODEL_SERVING $, v3 only)
# MAGIC Same pricing join and failure semantics as Query 5. Keeps only rows the
# MAGIC Unity Gateway attributed (`usage_metadata.ai_gateway.endpoint_id`), so the
# MAGIC Governance cost views can be re-based off v1 `endpoint_name` attribution.

# COMMAND ----------

_tick("start: "+' Querying system.billing.usage for gateway-attribut')
print(f"▸ Querying system.billing.usage for gateway-attributed serving cost ({WINDOW_DAYS} days, {BILLING_MODE}) …")
try:
    gw_cost_rows = _execute_sql(f"""
        SELECT
            CAST(u.usage_date AS STRING)                       AS usage_date,
            u.workspace_id,
            u.usage_metadata.ai_gateway.endpoint_id            AS endpoint_id,
            COALESCE(u.sku_name, '')                           AS sku_name,
            COALESCE(u.identity_metadata.run_by, 'unknown')    AS run_by,
            ROUND(SUM(u.usage_quantity), 4)                    AS total_dbus,
            ROUND(SUM(u.usage_quantity *
                COALESCE(lp.pricing.effective_list.default, lp.pricing.default)
            ), 4)                                              AS total_cost_usd
        FROM system.billing.usage u
        LEFT JOIN system.billing.list_prices lp
            ON u.sku_name = lp.sku_name
            AND u.cloud   = lp.cloud
            AND u.usage_unit = lp.usage_unit
            AND lp.price_end_time IS NULL
        WHERE u.billing_origin_product = 'MODEL_SERVING'
          AND u.usage_date >= current_date() - INTERVAL {WINDOW_DAYS} DAYS
          AND u.usage_metadata.ai_gateway.endpoint_id IS NOT NULL
          AND u.workspace_id IS NOT NULL
        -- Group on the COALESCEd sku_name / run_by (same expressions as the SELECT) so
        -- NULL and '' collapse into one row and the downstream PK stays unique.
        GROUP BY u.usage_date, u.workspace_id, u.usage_metadata.ai_gateway.endpoint_id,
                 COALESCE(u.sku_name, ''), COALESCE(u.identity_metadata.run_by, 'unknown')
    """)
    print(f"  ✅ {len(gw_cost_rows)} gateway-attributed cost rows")
except IncompleteBillingDownload:
    # Partial/failed download must fail the task (see Query 5).
    raise
except Exception as exc:
    # Failed query → None: keep the previous snapshot rather than blanking every
    # Governance / Workspaces cost view (first run with no table → empty table).
    gw_cost_rows = None
    print(f"  ⚠️  gateway cost query failed — keeping previous snapshot if any: {exc}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Query 5c: billing_ai_user_daily (AI-product spend per user per day)
# MAGIC Runs through spark.sql and writes Delta directly (too many rows for the Statement
# MAGIC API's result download). Failure keeps the previous snapshot.

# COMMAND ----------

_ai_in = ", ".join(f"'{p}'" for p in AI_PRODUCTS)
_tick("start: "+' Querying system.billing.usage for AI-product spend')
print(f"▸ Querying system.billing.usage for AI-product spend per user per day ({WINDOW_DAYS} days, {BILLING_MODE}) …")
try:
    _ai_df = spark.sql(f"""
        SELECT CAST(u.usage_date AS STRING)                    AS usage_date,
               u.workspace_id,
               u.billing_origin_product                        AS product,
               COALESCE(u.identity_metadata.run_by, u.identity_metadata.run_as,
                        u.identity_metadata.created_by, '')    AS principal,
               CASE WHEN u.identity_metadata.run_by IS NOT NULL THEN 'invoked'
                    WHEN u.identity_metadata.run_as IS NOT NULL THEN 'run_as'
                    WHEN u.identity_metadata.created_by IS NOT NULL THEN 'owner'
                    ELSE 'none' END                            AS basis,
               CAST(ROUND(SUM(u.usage_quantity), 4) AS DECIMAL(18,4)) AS total_dbus,
               CAST(ROUND(SUM(u.usage_quantity *
                   COALESCE(lp.pricing.effective_list.default, lp.pricing.default)), 4) AS DECIMAL(18,4))
                                                               AS total_cost_usd
        FROM system.billing.usage u
        LEFT JOIN system.billing.list_prices lp
            ON u.sku_name = lp.sku_name
            AND u.cloud   = lp.cloud
            AND u.usage_unit = lp.usage_unit
            AND lp.price_end_time IS NULL
        WHERE u.billing_origin_product IN ({_ai_in})
          AND u.usage_date >= current_date() - INTERVAL {WINDOW_DAYS} DAYS
          AND u.workspace_id IS NOT NULL
        GROUP BY 1, 2, 3, 4, 5
        HAVING SUM(u.usage_quantity * COALESCE(lp.pricing.effective_list.default, lp.pricing.default)) >= 0.01
    """).withColumn("discovered_at", F.lit(now))
    _write_window(_ai_df, AI_USER_COST_TABLE)
    ai_user_count = spark.table(AI_USER_COST_TABLE).count()
    print(f"  ✅ {ai_user_count} AI-product user-day rows → {AI_USER_COST_TABLE}")
except Exception as exc:
    ai_user_count = None
    print(f"  ⚠️  AI-product user cost query failed — keeping previous snapshot if any: {exc}")
    if not spark.catalog.tableExists(AI_USER_COST_TABLE):
        spark.createDataFrame([], AI_USER_COST_SCHEMA).write.mode("overwrite").saveAsTable(AI_USER_COST_TABLE)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Write to Delta (overwrite — Delta is the canonical source)

# COMMAND ----------

from decimal import Decimal

_tick("start: Delta writes")


def _dec(x, places=4):
    return Decimal(str(round(float(x or 0), places)))


# Serving
if serving_rows:
    rows = [(r.get("usage_date",""), r.get("workspace_id",""), r.get("endpoint_name",""),
             r.get("sku_name","") or "",
             _dec(r.get("total_dbus"), 4), _dec(r.get("total_cost_usd"), 4), now)
            for r in serving_rows]
    spark.createDataFrame(rows, SERVING_SCHEMA).write.mode("overwrite").saveAsTable(SERVING_TABLE)
else:
    spark.createDataFrame([], SERVING_SCHEMA).write.mode("overwrite").saveAsTable(SERVING_TABLE)
print(f"✅ Wrote {len(serving_rows)} rows to {SERVING_TABLE}")

# Token
if token_rows:
    rows = [(r.get("usage_date",""), r.get("workspace_id",""), r.get("endpoint_name",""),
             int(r.get("request_count") or 0),
             int(r.get("input_tokens") or 0), int(r.get("output_tokens") or 0),
             _dec(r.get("avg_input_tokens"), 2), _dec(r.get("avg_output_tokens"), 2), now)
            for r in token_rows]
    spark.createDataFrame(rows, TOKEN_SCHEMA).write.mode("overwrite").saveAsTable(TOKEN_TABLE)
else:
    spark.createDataFrame([], TOKEN_SCHEMA).write.mode("overwrite").saveAsTable(TOKEN_TABLE)
print(f"✅ Wrote {len(token_rows)} rows to {TOKEN_TABLE}")

# Product
if product_rows:
    rows = [(r.get("usage_date",""), r.get("workspace_id",""), r.get("billing_origin_product",""),
             _dec(r.get("total_dbus"), 4), _dec(r.get("total_cost_usd"), 4), now)
            for r in product_rows]
    _write_window(spark.createDataFrame(rows, PRODUCT_SCHEMA), PRODUCT_TABLE)
else:
    _write_window(spark.createDataFrame([], PRODUCT_SCHEMA), PRODUCT_TABLE)
print(f"✅ Wrote {len(product_rows)} rows to {PRODUCT_TABLE}")

# User × Endpoint
if user_ep_rows:
    rows = [(r.get("usage_date",""), r.get("workspace_id",""), r.get("endpoint_name",""),
             r.get("user_identity","unknown") or "unknown",
             int(r.get("request_count") or 0),
             int(r.get("input_tokens") or 0), int(r.get("output_tokens") or 0), now)
            for r in user_ep_rows]
    spark.createDataFrame(rows, USER_EP_SCHEMA).write.mode("overwrite").saveAsTable(USER_EP_TABLE)
else:
    spark.createDataFrame([], USER_EP_SCHEMA).write.mode("overwrite").saveAsTable(USER_EP_TABLE)
print(f"✅ Wrote {len(user_ep_rows)} rows to {USER_EP_TABLE}")

# User cost (actual, v2 attribution)
if user_cost_rows:
    rows = [(r.get("usage_date",""), r.get("workspace_id",""),
             r.get("endpoint_id"), r.get("endpoint_name"),
             r.get("run_by","unknown") or "unknown",
             _dec(r.get("total_dbus"), 4), _dec(r.get("total_cost_usd"), 4), now)
            for r in user_cost_rows]
    spark.createDataFrame(rows, USER_COST_SCHEMA).write.mode("overwrite").saveAsTable(USER_COST_TABLE)
else:
    spark.createDataFrame([], USER_COST_SCHEMA).write.mode("overwrite").saveAsTable(USER_COST_TABLE)
print(f"✅ Wrote {len(user_cost_rows)} rows to {USER_COST_TABLE}")

# Gateway-attributed cost
if gw_cost_rows:
    rows = [(r.get("usage_date",""), r.get("workspace_id",""), r.get("endpoint_id","") or "",
             r.get("sku_name","") or "", r.get("run_by","unknown") or "unknown",
             _dec(r.get("total_dbus"), 4), _dec(r.get("total_cost_usd"), 4), now)
            for r in gw_cost_rows]
    _write_window(spark.createDataFrame(rows, GATEWAY_COST_SCHEMA), GATEWAY_COST_TABLE)
    print(f"✅ Wrote {len(gw_cost_rows)} rows to {GATEWAY_COST_TABLE} ({BILLING_MODE})")
elif gw_cost_rows is None and spark.catalog.tableExists(GATEWAY_COST_TABLE):
    print(f"  ↺ keeping previous snapshot of {GATEWAY_COST_TABLE}")
else:
    # Incremental: an empty result clears only the re-read days, never the 12 months.
    _write_window(spark.createDataFrame([], GATEWAY_COST_SCHEMA), GATEWAY_COST_TABLE)
    print(f"ℹ️  0 rows — {GATEWAY_COST_TABLE} days from {WINDOW_CUTOFF} cleared ({BILLING_MODE})")


# COMMAND ----------

# MAGIC %md
# MAGIC ## Query 6: billing_cost_by_tag (MODEL_SERVING $ attributed by custom_tag)
# MAGIC Explodes custom_tags for an allowlist of business/cost-attribution keys and
# MAGIC joins list_prices for USD. System tags (EndpointId, ServingType, …) are
# MAGIC excluded so the view is meaningful cost attribution, not tag noise.

# COMMAND ----------

_tick("start: "+' Querying system.billing.usage for cost-by-tag ({LE')
print(f"▸ Querying system.billing.usage for cost-by-tag ({LEGACY_RETENTION_DAYS} days) …")
tag_cost_rows = _execute_sql(f"""
    WITH priced AS (
        SELECT u.custom_tags,
               u.usage_quantity * COALESCE(lp.pricing.effective_list.default, lp.pricing.default) AS usd
        FROM system.billing.usage u
        LEFT JOIN system.billing.list_prices lp
            ON u.sku_name = lp.sku_name AND u.cloud = lp.cloud
            AND u.usage_unit = lp.usage_unit AND lp.price_end_time IS NULL
        WHERE u.billing_origin_product = 'MODEL_SERVING'
          AND u.usage_date >= current_date() - INTERVAL {LEGACY_RETENTION_DAYS} DAYS
          AND u.custom_tags IS NOT NULL
    )
    SELECT lower(k)              AS tag_key,
           custom_tags[k]        AS tag_value,
           ROUND(SUM(usd), 4)    AS total_cost_usd
    FROM priced LATERAL VIEW explode(map_keys(custom_tags)) t AS k
    WHERE lower(k) IN ('project','team','environment','app','agent','owner',
                       'cost_center','business_unit','use_case','source')
      AND custom_tags[k] IS NOT NULL AND custom_tags[k] != ''
    GROUP BY lower(k), custom_tags[k]
    HAVING SUM(usd) > 0
    ORDER BY total_cost_usd DESC
""")
print(f"  ✅ {len(tag_cost_rows)} cost-by-tag rows")

if tag_cost_rows:
    rows = [(r.get("tag_key", ""), r.get("tag_value", ""), _dec(r.get("total_cost_usd"), 4), now)
            for r in tag_cost_rows]
    spark.createDataFrame(rows, TAG_COST_SCHEMA).write.mode("overwrite").saveAsTable(TAG_COST_TABLE)
else:
    spark.createDataFrame([], TAG_COST_SCHEMA).write.mode("overwrite").saveAsTable(TAG_COST_TABLE)
print(f"✅ Wrote {len(tag_cost_rows)} rows to {TAG_COST_TABLE}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Query 7: billing_external_model_spend (external LLM $ via Unity Gateway)
# MAGIC Actual billed cost for external models (OpenAI, Microsoft Foundry, …) routed
# MAGIC through the Unity Gateway, from the native `system.ai_gateway.external_model_spend`
# MAGIC table. Not an estimate — real dollars. Rolled up per provider·model·endpoint.

# COMMAND ----------

_tick("start: "+' Querying system.ai_gateway.external_model_spend ({')
print(f"▸ Querying system.ai_gateway.external_model_spend ({RETENTION_DAYS} days) …")
try:
    ext_spend_rows = _execute_sql(f"""
        SELECT COALESCE(usage_metadata.provider, '')      AS provider,
               COALESCE(usage_metadata.model, '')         AS model,
               COALESCE(usage_metadata.endpoint_name, '') AS endpoint_name,
               COUNT(*)                                   AS call_count,
               ROUND(SUM(usage_quantity), 6)              AS total_cost_usd,
               CAST(MAX(usage_end_time) AS STRING)        AS last_seen
        FROM system.ai_gateway.external_model_spend
        WHERE usage_date >= current_date() - INTERVAL {RETENTION_DAYS} DAYS
        -- COALESCE the grouping keys so NULL and '' collapse into ONE group here.
        -- The Lakebase sync coerces NULL→'' to satisfy the NOT NULL PK; if we
        -- didn't collapse here too, a NULL group and a '' group would both map to
        -- the same PK inside one INSERT → "ON CONFLICT cannot affect row a second
        -- time" → the whole external-spend table is left empty (TRUNCATE already
        -- committed). Group on the coerced value to keep 09's grain == the PK.
        GROUP BY COALESCE(usage_metadata.provider, ''),
                 COALESCE(usage_metadata.model, ''),
                 COALESCE(usage_metadata.endpoint_name, '')
        -- Gate on the ROUNDED value so what we keep matches what we store: a
        -- sub-micro-dollar sum that rounds to 0.000000 shouldn't survive as a
        -- "$0.0000 with N calls" row.
        HAVING ROUND(SUM(usage_quantity), 6) > 0
        ORDER BY total_cost_usd DESC
    """)
except IncompleteBillingDownload:
    # A partial/failed download must fail the task — never overwrite Delta with a
    # short result. Only a genuine missing/unreadable table degrades below.
    raise
except Exception as exc:
    # Fail-open: the table is newish (Unity Gateway external-model routing) and may
    # not exist / be readable on every account. Degrade to empty rather than fail
    # the whole billing discovery run.
    print(f"  ⚠️  external_model_spend query unavailable: {exc}")
    ext_spend_rows = []
print(f"  ✅ {len(ext_spend_rows)} external-model-spend rows")

if ext_spend_rows:
    rows = [(r.get("provider"), r.get("model"), r.get("endpoint_name"),
             int(r.get("call_count") or 0), _dec(r.get("total_cost_usd"), 6),
             r.get("last_seen"), now)
            for r in ext_spend_rows]
    spark.createDataFrame(rows, EXT_SPEND_SCHEMA).write.mode("overwrite").saveAsTable(EXT_SPEND_TABLE)
else:
    spark.createDataFrame([], EXT_SPEND_SCHEMA).write.mode("overwrite").saveAsTable(EXT_SPEND_TABLE)
print(f"✅ Wrote {len(ext_spend_rows)} rows to {EXT_SPEND_TABLE}")

# Per day and workspace (a few hundred rows): the window aggregate above can't follow the
# Overview's date range or a workspace scope.
try:
    ext_daily = _execute_sql(f"""
        SELECT CAST(usage_date AS STRING)                 AS usage_date,
               COALESCE(CAST(workspace_id AS STRING), '') AS workspace_id,
               COALESCE(usage_metadata.provider, '')      AS provider,
               COALESCE(usage_metadata.model, '')         AS model,
               COALESCE(usage_metadata.endpoint_name, '') AS endpoint_name,
               COUNT(*)                                   AS call_count,
               ROUND(SUM(usage_quantity), 6)              AS total_cost_usd,
               CAST(MAX(usage_end_time) AS STRING)        AS last_seen
        FROM system.ai_gateway.external_model_spend
        WHERE usage_date >= current_date() - INTERVAL {RETENTION_DAYS} DAYS
        GROUP BY 1, 2, 3, 4, 5
        HAVING ROUND(SUM(usage_quantity), 6) > 0
    """)
    from datetime import date as _date
    spark.createDataFrame(
        [(_date.fromisoformat(r["usage_date"]), r["workspace_id"], r["provider"], r["model"], r["endpoint_name"],
          int(r.get("call_count") or 0), _dec(r.get("total_cost_usd"), 6), r.get("last_seen"), now)
         for r in ext_daily], EXT_SPEND_DAILY_SCHEMA,
    ).write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(EXT_SPEND_DAILY_TABLE)
    print(f"✅ Wrote {len(ext_daily)} rows to {EXT_SPEND_DAILY_TABLE}")
except IncompleteBillingDownload:
    raise
except Exception as exc:
    print(f"  ⚠️  daily external-model spend unavailable: {exc}")

# COMMAND ----------

_tick("end: Delta writes")
# Record a completed full refresh, and tell the sync task which days changed.
if BILLING_MODE == "full" and product_rows and gw_cost_rows is not None and ai_user_count is not None:
    spark.createDataFrame([(now,)], "last_full_refresh TIMESTAMP") \
        .write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(REFRESH_STATE_TABLE)
try:
    dbutils.jobs.taskValues.set(key="billing_mode", value=BILLING_MODE)
    dbutils.jobs.taskValues.set(key="billing_cutoff", value=WINDOW_CUTOFF)
except Exception as exc:  # not running as a job task (interactive run)
    print(f"  (task values not set: {exc})")

_tick("done")
result = {
    "status": "success",
    "serving_rows": len(serving_rows),
    "token_rows": len(token_rows),
    "product_rows": len(product_rows),
    "user_endpoint_rows": len(user_ep_rows),
    "user_cost_rows": len(user_cost_rows),
    "gateway_cost_rows": len(gw_cost_rows) if gw_cost_rows is not None else "kept_previous",
    "ai_user_daily_rows": ai_user_count if ai_user_count is not None else "kept_previous",
    "tag_cost_rows": len(tag_cost_rows),
    "ext_spend_rows": len(ext_spend_rows),
    "retention_days": RETENTION_DAYS,
    "legacy_retention_days": LEGACY_RETENTION_DAYS,
    "refresh_mode": BILLING_MODE,
    "window_cutoff": WINDOW_CUTOFF,
    "discovered_at": now.isoformat(),
}
print(json.dumps(result, indent=2))
dbutils.notebook.exit(json.dumps(result))

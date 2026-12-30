# Databricks notebook source
# MAGIC %md
# MAGIC # Gateway Usage Discovery Job
# MAGIC
# MAGIC Queries `system.ai_gateway.usage` plus the `system.serving.endpoint_usage`
# MAGIC rows the gateway did not log, and writes results to Delta tables for Lakebase sync.
# MAGIC
# MAGIC **Tables written:** `gateway_usage_daily`, `gateway_usage_hourly` (all model traffic, Legacy tab) and
# MAGIC `legacy_endpoint_traffic` (v1 `endpoint_usage` rows the gateway did NOT log, 30d — migration-readiness panel).
# MAGIC
# MAGIC **Data flow:** system.ai_gateway.usage + system.serving.endpoint_usage → Delta tables → Lakebase (sync task)

# COMMAND ----------

# Dependencies come from the job's `default` environment (databricks.yml): databricks-sdk>=0.172,
# httpx, psycopg2-binary, requests, mlflow. Installing them here again (%pip + restartPython)
# cost ~1 min per task. For an interactive run, attach that environment or %pip install them.

# COMMAND ----------

import json
import time
from datetime import datetime, timezone
from typing import Any, Dict, List

from databricks.sdk import WorkspaceClient
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import (
    StructType, StructField, StringType, LongType, IntegerType, BooleanType, TimestampType,
)

spark = SparkSession.builder.getOrCreate()

# COMMAND ----------

# MAGIC %md
# MAGIC ## Configuration

# COMMAND ----------

dbutils.widgets.text("catalog", "", "Unity Catalog name")
dbutils.widgets.text("schema", "", "Schema name")
dbutils.widgets.text("warehouse_id", "", "SQL warehouse ID")

CATALOG = dbutils.widgets.get("catalog")
SCHEMA = dbutils.widgets.get("schema")
WAREHOUSE_ID = dbutils.widgets.get("warehouse_id")

if not CATALOG or not SCHEMA:
    raise ValueError(f"catalog and schema required (got {CATALOG!r}, {SCHEMA!r})")

spark.sql(f"CREATE SCHEMA IF NOT EXISTS {CATALOG}.{SCHEMA}")

GW_USAGE_DAILY_TABLE = f"{CATALOG}.{SCHEMA}.gateway_usage_daily"
GW_USAGE_HOURLY_TABLE = f"{CATALOG}.{SCHEMA}.gateway_usage_hourly"
LEGACY_TRAFFIC_TABLE = f"{CATALOG}.{SCHEMA}.legacy_endpoint_traffic"
LEGACY_TOTALS_TABLE = f"{CATALOG}.{SCHEMA}.legacy_endpoint_traffic_totals"
LEGACY_DAILY_TABLE = f"{CATALOG}.{SCHEMA}.legacy_traffic_daily"
LEGACY_DAILY_DAYS = 90  # migration progress trend
LEGACY_ENDPOINT_DAILY_TABLE = f"{CATALOG}.{SCHEMA}.legacy_endpoint_traffic_daily"

print(f"Target tables: {GW_USAGE_DAILY_TABLE}, {GW_USAGE_HOURLY_TABLE}, {LEGACY_TRAFFIC_TABLE}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Schemas

# COMMAND ----------

GW_DAILY_SCHEMA = StructType([
    StructField("usage_date", StringType(), False),
    StructField("endpoint_name", StringType(), False),
    StructField("requester", StringType(), True),
    StructField("request_count", LongType(), True),
    StructField("input_tokens", LongType(), True),
    StructField("output_tokens", LongType(), True),
    StructField("error_count", LongType(), True),
    StructField("rate_limited_count", LongType(), True),
    StructField("discovered_at", TimestampType(), False),
])

GW_HOURLY_SCHEMA = StructType([
    StructField("hour", StringType(), False),
    StructField("endpoint_name", StringType(), True),
    StructField("request_count", LongType(), True),
    StructField("input_tokens", LongType(), True),
    StructField("output_tokens", LongType(), True),
    StructField("error_count", LongType(), True),
    StructField("rate_limited_count", LongType(), True),
    StructField("discovered_at", TimestampType(), False),
])

# v1 traffic the gateway did not log (30d). One row per workspace x endpoint x requester.
LEGACY_TRAFFIC_SCHEMA = StructType([
    StructField("workspace_id", StringType(), False),
    StructField("endpoint_name", StringType(), False),
    StructField("requester", StringType(), False),
    StructField("request_count", LongType(), True),
    StructField("input_tokens", LongType(), True),
    StructField("output_tokens", LongType(), True),
    StructField("first_seen", StringType(), True),
    StructField("last_seen", StringType(), True),
    StructField("is_pay_per_token", BooleanType(), True),
    StructField("gateway_readable", BooleanType(), True),
    StructField("discovered_at", TimestampType(), False),
])
LEGACY_TRAFFIC_CAP = 5000  # top rows by request_count; the panel is a ranking, not an export

# Exact totals for the panel's KPIs (the capped ranking above can't be summed): one row
# per workspace plus an account-wide row with workspace_id = '*'.
LEGACY_TOTALS_SCHEMA = StructType([
    StructField("workspace_id", StringType(), False),
    StructField("endpoints", LongType(), True),
    StructField("pay_per_token_endpoints", LongType(), True),
    StructField("requesters", LongType(), True),
    StructField("requests", LongType(), True),
    StructField("input_tokens", LongType(), True),
    StructField("output_tokens", LongType(), True),
    StructField("discovered_at", TimestampType(), False),
])

# COMMAND ----------

# MAGIC %md
# MAGIC ## SQL Helper

# COMMAND ----------

def _all_chunks(resp: dict) -> list:
    """All result rows of a SUCCEEDED INLINE statement, following next_chunk_index.

    INLINE results are paged: the response carries only chunk 0 (~43k rows here) and
    the rest must be fetched from /result/chunks/{i}. Reading only data_array
    silently truncated large results. A failed page raises (the task retries)
    rather than letting a truncated table be written."""
    result = resp.get("result", {}) or {}
    rows = list(result.get("data_array") or [])
    nxt, sid = result.get("next_chunk_index"), resp.get("statement_id")
    if nxt is not None and sid:
        from databricks.sdk import WorkspaceClient  # local: not every notebook imports it at module level
        client = WorkspaceClient().api_client
        while nxt is not None:
            chunk = client.do("GET", f"/api/2.0/sql/statements/{sid}/result/chunks/{nxt}")
            rows.extend(chunk.get("data_array") or [])
            nxt = chunk.get("next_chunk_index")
    expected = (resp.get("manifest") or {}).get("total_row_count")
    if expected is not None and len(rows) != int(expected):
        raise RuntimeError(f"SQL result incomplete: got {len(rows)} of {expected} rows")
    return rows


# System tables are served over Delta Sharing; for short windows they report
# DELTA_SHARING_PROVISIONING_STATE_NOT_ACTIVE ("currently not usable"), and under load
# UC_REQUEST_LIMIT_EXCEEDED / 429. Those are retried with backoff instead of being taken
# as "no data" — a run that still fails keeps the previous snapshot (see the writes).
_TRANSIENT_MARKERS = ("DELTA_SHARING_PROVISIONING_STATE_NOT_ACTIVE", "UC_REQUEST_LIMIT_EXCEEDED",
                      "TEMPORARILY_UNAVAILABLE", "429", "Too Many Requests")
_TRANSIENT_BACKOFF_S = (20, 60, 120)


def _is_transient(msg: str) -> bool:
    return any(m in (msg or "") for m in _TRANSIENT_MARKERS)


def _execute_sql(sql):
    """Rows of a SUCCEEDED statement, or None when it FAILED (callers keep the previous
    snapshot on None rather than writing an empty table). Transient system-table errors
    are retried with backoff first."""
    if not WAREHOUSE_ID:
        print("  No warehouse ID")
        return None
    w = WorkspaceClient()
    body = {"warehouse_id": WAREHOUSE_ID, "statement": sql,
            "wait_timeout": "50s", "disposition": "INLINE", "format": "JSON_ARRAY"}
    for attempt in range(len(_TRANSIENT_BACKOFF_S) + 1):
        try:
            resp = w.api_client.do("POST", "/api/2.0/sql/statements", body=body)
        except Exception as exc:
            if attempt < len(_TRANSIENT_BACKOFF_S) and _is_transient(str(exc)):
                print(f"  transient error on submit; retrying in {_TRANSIENT_BACKOFF_S[attempt]}s")
                time.sleep(_TRANSIENT_BACKOFF_S[attempt])
                continue
            print(f"  SQL failed: {exc}")
            return None
        status = resp.get("status", {}).get("state", "")
        sid = resp.get("statement_id", "")
        if status in ("PENDING", "RUNNING") and sid:
            for _ in range(20):
                time.sleep(3)
                try:
                    resp = w.api_client.do("GET", f"/api/2.0/sql/statements/{sid}")
                except Exception:
                    continue
                status = resp.get("status", {}).get("state", "")
                if status not in ("PENDING", "RUNNING"):
                    break
        msg = str(resp.get("status", {}).get("error", {}).get("message", ""))
        if status == "FAILED" and attempt < len(_TRANSIENT_BACKOFF_S) and _is_transient(msg):
            print(f"  transient error ({msg[:90]}); retrying in {_TRANSIENT_BACKOFF_S[attempt]}s")
            time.sleep(_TRANSIENT_BACKOFF_S[attempt])
            continue
        break
    if status != "SUCCEEDED":
        print(f"  SQL {status}: {msg[:200]}")
        return None
    cols = [c["name"] for c in resp.get("manifest", {}).get("schema", {}).get("columns", [])]
    return [dict(zip(cols, row)) for row in _all_chunks(resp)]


GATEWAY_PROBE_TRANSIENT = False   # the probe failed only for a transient reason


def _gateway_usage_readable() -> bool:
    """One probe per run: can this run read system.ai_gateway.usage?

    The table is account-admin scoped by default, so on many accounts the
    workflow identity can't read it. Without this probe the combined query would
    fail outright and (in these notebooks) overwrite good tables with empty ones
    or fail the task. Polls so a cold warehouse isn't mistaken for "no access".
    """
    global GATEWAY_PROBE_TRANSIENT
    try:
        client = WorkspaceClient().api_client
        for attempt in range(len(_TRANSIENT_BACKOFF_S) + 1):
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
            err = resp.get("status", {}).get("error", {}).get("message", "")
            if (resp.get("status", {}).get("state") != "SUCCEEDED" and _is_transient(err)
                    and attempt < len(_TRANSIENT_BACKOFF_S)):
                print(f"  transient probe error; retrying in {_TRANSIENT_BACKOFF_S[attempt]}s")
                time.sleep(_TRANSIENT_BACKOFF_S[attempt])
                continue
            break
        ok = resp.get("status", {}).get("state") == "SUCCEEDED"
        if not ok:
            GATEWAY_PROBE_TRANSIENT = _is_transient(err)
            print(f"  ⚠️  system.ai_gateway.usage not readable ({err[:160]}) — "
                  + ("transient: keeping the previous gateway snapshots" if GATEWAY_PROBE_TRANSIENT
                     else "counting endpoint_usage only"))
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


def _legacy_traffic_sql(since: str) -> str:
    """v1 endpoint_usage rows whose request id the gateway did NOT log (the v1 arm of
    _model_requests_cte, with the same anti-join). If the gateway table is unreadable
    there is no anti-join, so all v1 traffic counts as legacy."""
    ctes = []
    anti = ""
    if GATEWAY_USAGE_READABLE:
        ctes.append(f"""gw AS (
        SELECT request_id FROM system.ai_gateway.usage
        WHERE event_time >= {since}
          AND service_type IS DISTINCT FROM 'MCP_SERVICE'  -- tool calls, no tokens
          AND endpoint_name IS NOT NULL)""")
        anti = "LEFT ANTI JOIN gw ON gw.request_id = u.databricks_request_id"
    ctes.append(f"""legacy AS (
        SELECT u.workspace_id, se.endpoint_name, u.requester, u.request_time,
               u.input_token_count, u.output_token_count
        FROM system.serving.endpoint_usage u
        JOIN system.serving.served_entities se
            ON u.served_entity_id = se.served_entity_id
        {anti}
        WHERE u.request_time >= {since})""")
    return "WITH " + ",\n    ".join(ctes)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Query Gateway Usage (Last 90 Days)

# COMMAND ----------

now = datetime.now(timezone.utc)

# Daily per-endpoint, per-user usage
print("▸ Querying system.ai_gateway.usage + endpoint_usage for daily gateway usage ...")
daily_rows = (_execute_sql(_model_requests_cte("date_sub(current_date(), 90)") + """
    SELECT
        CAST(DATE(u.request_time) AS STRING) AS usage_date,
        u.endpoint_name,
        u.requester,
        COUNT(*) AS request_count,
        COALESCE(SUM(u.input_tokens), 0) AS input_tokens,
        COALESCE(SUM(u.output_tokens), 0) AS output_tokens,
        SUM(CASE WHEN u.status_code >= 400 THEN 1 ELSE 0 END) AS error_count,
        SUM(CASE WHEN u.status_code = 429 THEN 1 ELSE 0 END) AS rate_limited_count
    FROM model_requests u
    GROUP BY DATE(u.request_time), u.endpoint_name, u.requester
"""))
if GATEWAY_PROBE_TRANSIENT:
    daily_rows = None   # an endpoint_usage-only count would undercount: keep the previous one
print(f"  ✅ {len(daily_rows)} daily usage rows" if daily_rows is not None else "  ⚠️  daily usage unavailable")

# COMMAND ----------

# Hourly per-endpoint usage (last 7 days for time series)
print("▸ Querying hourly usage (last 7 days) ...")
hourly_rows = (_execute_sql(_model_requests_cte("date_sub(current_date(), 7)") + """
    SELECT
        CAST(DATE_TRUNC('HOUR', u.request_time) AS STRING) AS hour,
        u.endpoint_name,
        COUNT(*) AS request_count,
        COALESCE(SUM(u.input_tokens), 0) AS input_tokens,
        COALESCE(SUM(u.output_tokens), 0) AS output_tokens,
        SUM(CASE WHEN u.status_code >= 400 THEN 1 ELSE 0 END) AS error_count,
        SUM(CASE WHEN u.status_code = 429 THEN 1 ELSE 0 END) AS rate_limited_count
    FROM model_requests u
    GROUP BY DATE_TRUNC('HOUR', u.request_time), u.endpoint_name
    ORDER BY hour
"""))
if GATEWAY_PROBE_TRANSIENT:
    hourly_rows = None
print(f"  ✅ {len(hourly_rows)} hourly usage rows" if hourly_rows is not None else "  ⚠️  hourly usage unavailable")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Legacy (v1) traffic the gateway did not log, last 30 days
# MAGIC Feeds the migration-readiness panel on the Legacy AI Gateway tab. Not a
# MAGIC Unity Gateway view: it lists the callers/endpoints still on serving endpoints.

# COMMAND ----------

print(f"▸ Querying legacy endpoint traffic (v1 not logged by gateway, 30d; gateway_readable={GATEWAY_USAGE_READABLE}) …")
legacy_rows = _execute_sql(_legacy_traffic_sql("date_sub(current_date(), 30)") + f"""
    SELECT
        COALESCE(workspace_id, '')                  AS workspace_id,
        endpoint_name,
        COALESCE(requester, 'unknown')              AS requester,
        COUNT(*)                                    AS request_count,
        COALESCE(SUM(input_token_count), 0)         AS input_tokens,
        COALESCE(SUM(output_token_count), 0)        AS output_tokens,
        CAST(MIN(request_time) AS STRING)           AS first_seen,
        CAST(MAX(request_time) AS STRING)           AS last_seen
    FROM legacy
    WHERE endpoint_name IS NOT NULL
    GROUP BY COALESCE(workspace_id, ''), endpoint_name, COALESCE(requester, 'unknown')
    ORDER BY request_count DESC
    LIMIT {LEGACY_TRAFFIC_CAP}
""")
print(f"  {'✅ ' + str(len(legacy_rows)) + ' legacy traffic rows' if legacy_rows is not None else '⚠️  legacy traffic query failed'}")

legacy_totals = _execute_sql(_legacy_traffic_sql("date_sub(current_date(), 30)") + """
    SELECT
        CASE WHEN GROUPING(workspace_id) = 1 THEN '*' ELSE COALESCE(workspace_id, '') END AS workspace_id,
        COUNT(DISTINCT workspace_id, endpoint_name)                         AS endpoints,
        COUNT(DISTINCT CASE WHEN endpoint_name LIKE 'databricks-%'
                            THEN CONCAT(workspace_id, '/', endpoint_name) END) AS pay_per_token_endpoints,
        COUNT(DISTINCT requester)                                           AS requesters,
        COUNT(*)                                                            AS requests,
        COALESCE(SUM(input_token_count), 0)                                 AS input_tokens,
        COALESCE(SUM(output_token_count), 0)                                AS output_tokens
    FROM legacy
    WHERE endpoint_name IS NOT NULL
    GROUP BY GROUPING SETS ((workspace_id), ())
""")
print(f"  {'✅ ' + str(len(legacy_totals)) + ' legacy total rows' if legacy_totals is not None else '⚠️  legacy totals query failed'}")

# Daily legacy requests per workspace × kind (pay-per-token vs custom), 90 days — the
# Migration Helper's progress trend (legacy vs Unity Gateway over time).
legacy_daily = _execute_sql(_legacy_traffic_sql(f"date_sub(current_date(), {LEGACY_DAILY_DAYS})") + """
    SELECT CAST(DATE(request_time) AS STRING)                     AS usage_date,
           COALESCE(workspace_id, '')                             AS workspace_id,
           endpoint_name LIKE 'databricks-%'                      AS is_pay_per_token,
           COUNT(*)                                               AS requests,
           COUNT(DISTINCT endpoint_name)                          AS endpoints,
           COUNT(DISTINCT requester)                              AS requesters
    FROM legacy
    WHERE endpoint_name IS NOT NULL
    GROUP BY 1, 2, 3
""")
print(f"  {'✅ ' + str(len(legacy_daily)) + ' legacy daily rows' if legacy_daily is not None else '⚠️  legacy daily query failed'}")
if GATEWAY_PROBE_TRANSIENT:
    # Without the gateway anti-join every v1 row counts as legacy: keep the previous
    # legacy snapshots rather than overwrite them with inflated counts.
    legacy_rows = legacy_totals = legacy_daily = None
    print("  ↺ gateway probe failed transiently — keeping the previous legacy snapshots")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Write to Delta

# COMMAND ----------

KEPT_PREVIOUS = []


def _keep_or_empty(schema, table: str, label: str) -> None:
    """A failed read keeps the previous snapshot; only a first run creates it empty."""
    if spark.catalog.tableExists(table):
        KEPT_PREVIOUS.append(table.split(".")[-1])
        print(f"  ↺ {label} read failed — keeping the previous {table}")
    else:
        spark.createDataFrame([], schema).write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(table)


if daily_rows is None:
    _keep_or_empty(GW_DAILY_SCHEMA, GW_USAGE_DAILY_TABLE, "daily usage")
elif daily_rows:
    rows = [(r.get("usage_date",""), r.get("endpoint_name",""), r.get("requester",""),
             int(r.get("request_count") or 0), int(r.get("input_tokens") or 0),
             int(r.get("output_tokens") or 0), int(r.get("error_count") or 0),
             int(r.get("rate_limited_count") or 0), now)
            for r in daily_rows]
    spark.createDataFrame(rows, GW_DAILY_SCHEMA).write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(GW_USAGE_DAILY_TABLE)
    print(f"✅ Wrote {len(rows)} rows to {GW_USAGE_DAILY_TABLE}")
else:
    spark.createDataFrame([], GW_DAILY_SCHEMA).write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(GW_USAGE_DAILY_TABLE)

if hourly_rows is None:
    _keep_or_empty(GW_HOURLY_SCHEMA, GW_USAGE_HOURLY_TABLE, "hourly usage")
elif hourly_rows:
    rows = [(r.get("hour",""), r.get("endpoint_name",""),
             int(r.get("request_count") or 0), int(r.get("input_tokens") or 0),
             int(r.get("output_tokens") or 0), int(r.get("error_count") or 0),
             int(r.get("rate_limited_count") or 0), now)
            for r in hourly_rows]
    spark.createDataFrame(rows, GW_HOURLY_SCHEMA).write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(GW_USAGE_HOURLY_TABLE)
    print(f"✅ Wrote {len(rows)} rows to {GW_USAGE_HOURLY_TABLE}")
else:
    spark.createDataFrame([], GW_HOURLY_SCHEMA).write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(GW_USAGE_HOURLY_TABLE)

# COMMAND ----------

# Legacy traffic: a failed query keeps the previous snapshot (never blank the panel).
if legacy_rows is None and spark.catalog.tableExists(LEGACY_TRAFFIC_TABLE):
    print(f"  ↺ legacy traffic query failed — keeping previous snapshot of {LEGACY_TRAFFIC_TABLE}")
    legacy_count = None
else:
    _legacy = legacy_rows or []
    rows = [(r.get("workspace_id", "") or "", r.get("endpoint_name", "") or "",
             r.get("requester", "") or "unknown",
             int(r.get("request_count") or 0), int(r.get("input_tokens") or 0),
             int(r.get("output_tokens") or 0), r.get("first_seen"), r.get("last_seen"),
             (r.get("endpoint_name") or "").startswith("databricks-"),
             GATEWAY_USAGE_READABLE, now)
            for r in _legacy]
    spark.createDataFrame(rows, LEGACY_TRAFFIC_SCHEMA).write.mode("overwrite") \
        .option("overwriteSchema", "true").saveAsTable(LEGACY_TRAFFIC_TABLE)
    legacy_count = len(rows)
    print(f"✅ Wrote {legacy_count} rows to {LEGACY_TRAFFIC_TABLE}")

if legacy_totals is None and spark.catalog.tableExists(LEGACY_TOTALS_TABLE):
    print(f"  ↺ legacy totals query failed — keeping previous snapshot of {LEGACY_TOTALS_TABLE}")
else:
    rows = [(r.get("workspace_id", "") or "", int(r.get("endpoints") or 0),
             int(r.get("pay_per_token_endpoints") or 0), int(r.get("requesters") or 0),
             int(r.get("requests") or 0), int(r.get("input_tokens") or 0),
             int(r.get("output_tokens") or 0), now)
            for r in (legacy_totals or [])]
    spark.createDataFrame(rows, LEGACY_TOTALS_SCHEMA).write.mode("overwrite") \
        .option("overwriteSchema", "true").saveAsTable(LEGACY_TOTALS_TABLE)
    print(f"✅ Wrote {len(rows)} rows to {LEGACY_TOTALS_TABLE}")

# Legacy traffic per day × workspace × endpoint × caller (90d, ~54k rows on a large
# account) so the Migration Helper's endpoint / caller / readiness totals follow the
# page's date range, with exact distinct counts. Written through Spark (too many rows
# for the Statement API's INLINE result); a failed read keeps the previous table.
legacy_endpoint_daily_count = None
_LEGACY_ENDPOINT_DAILY_SCHEMA = ("usage_date STRING, workspace_id STRING, endpoint_name STRING, requester STRING, "
                                 "is_pay_per_token BOOLEAN, request_count BIGINT, input_tokens BIGINT, "
                                 "output_tokens BIGINT, first_seen STRING, last_seen STRING, discovered_at TIMESTAMP")
_LEGACY_ENDPOINT_DAILY_SQL = _legacy_traffic_sql(f"date_sub(current_date(), {LEGACY_DAILY_DAYS})") + """
        SELECT CAST(DATE(request_time) AS STRING)              AS usage_date,
               COALESCE(workspace_id, '')                      AS workspace_id,
               endpoint_name,
               COALESCE(requester, 'unknown')                  AS requester,
               endpoint_name LIKE 'databricks-%'               AS is_pay_per_token,
               COUNT(*)                                        AS request_count,
               COALESCE(SUM(input_token_count), 0)             AS input_tokens,
               COALESCE(SUM(output_token_count), 0)            AS output_tokens,
               CAST(MIN(request_time) AS STRING)               AS first_seen,
               CAST(MAX(request_time) AS STRING)               AS last_seen
        FROM legacy
        WHERE endpoint_name IS NOT NULL
        GROUP BY 1, 2, 3, 4, 5
    """
try:
    if GATEWAY_PROBE_TRANSIENT:
        raise RuntimeError("gateway probe failed transiently (no anti-join): keeping the previous table")
    spark.sql(_LEGACY_ENDPOINT_DAILY_SQL).withColumn("discovered_at", F.lit(now)).write.mode("overwrite") \
        .option("overwriteSchema", "true").saveAsTable(LEGACY_ENDPOINT_DAILY_TABLE)
    legacy_endpoint_daily_count = spark.table(LEGACY_ENDPOINT_DAILY_TABLE).count()
    print(f"✅ Wrote {legacy_endpoint_daily_count} rows to {LEGACY_ENDPOINT_DAILY_TABLE}")
except Exception as exc:
    print(f"  ⚠️  legacy endpoint daily via Spark failed, trying the warehouse: {str(exc)[:300]}")
    # Same query through the Statement API (how the other legacy reads here run).
    _led_rows = None if GATEWAY_PROBE_TRANSIENT else _execute_sql(_LEGACY_ENDPOINT_DAILY_SQL)
    if _led_rows is not None:
        spark.createDataFrame(
            [(r.get("usage_date"), r.get("workspace_id", "") or "", r.get("endpoint_name", "") or "",
              r.get("requester", "") or "unknown", str(r.get("is_pay_per_token")).lower() == "true",
              int(r.get("request_count") or 0), int(r.get("input_tokens") or 0), int(r.get("output_tokens") or 0),
              r.get("first_seen"), r.get("last_seen"), now) for r in _led_rows],
            _LEGACY_ENDPOINT_DAILY_SCHEMA,
        ).write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(LEGACY_ENDPOINT_DAILY_TABLE)
        legacy_endpoint_daily_count = len(_led_rows)
        print(f"✅ Wrote {legacy_endpoint_daily_count} rows to {LEGACY_ENDPOINT_DAILY_TABLE}")
    elif spark.catalog.tableExists(LEGACY_ENDPOINT_DAILY_TABLE):
        KEPT_PREVIOUS.append(LEGACY_ENDPOINT_DAILY_TABLE.split(".")[-1])
        print(f"  ↺ keeping previous snapshot of {LEGACY_ENDPOINT_DAILY_TABLE}")
    else:
        spark.createDataFrame([], _LEGACY_ENDPOINT_DAILY_SCHEMA) \
            .write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(LEGACY_ENDPOINT_DAILY_TABLE)

if legacy_daily is None and spark.catalog.tableExists(LEGACY_DAILY_TABLE):
    print(f"  ↺ legacy daily query failed — keeping previous snapshot of {LEGACY_DAILY_TABLE}")
else:
    spark.createDataFrame(
        # The Statement API returns booleans as "true" / "false" strings (bool("false") is True).
        [(r.get("usage_date"), r.get("workspace_id", "") or "", str(r.get("is_pay_per_token")).lower() == "true",
          int(r.get("requests") or 0), int(r.get("endpoints") or 0), int(r.get("requesters") or 0), now)
         for r in (legacy_daily or [])],
        "usage_date STRING, workspace_id STRING, is_pay_per_token BOOLEAN, requests BIGINT, endpoints BIGINT, "
        "requesters BIGINT, discovered_at TIMESTAMP",
    ).write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(LEGACY_DAILY_TABLE)
    print(f"✅ Wrote {len(legacy_daily or [])} rows to {LEGACY_DAILY_TABLE}")

result = {
    "status": "success",
    "legacy_daily_rows": len(legacy_daily) if legacy_daily is not None else None,
    "legacy_endpoint_daily_rows": legacy_endpoint_daily_count,
    "daily_rows": len(daily_rows) if daily_rows is not None else None,
    "hourly_rows": len(hourly_rows) if hourly_rows is not None else None,
    "kept_previous": KEPT_PREVIOUS,
    "legacy_traffic_rows": legacy_count,   # None = previous snapshot kept
    "gateway_readable": GATEWAY_USAGE_READABLE,
    "discovered_at": now.isoformat(),
}
print(json.dumps(result, indent=2))
dbutils.notebook.exit(json.dumps(result))

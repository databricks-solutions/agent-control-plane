# Databricks notebook source
# MAGIC %md
# MAGIC # User Analytics Discovery Job
# MAGIC
# MAGIC Queries `system.ai_gateway.usage` (Unity Gateway v3 traffic only) for user activity
# MAGIC and the heatmap, and writes results to Delta tables for Lakebase sync.
# MAGIC
# MAGIC v1 (`system.serving.endpoint_usage`) is deliberately NOT read here: the user-activity
# MAGIC views are v3-only. If the gateway table is unreadable, or a query fails, the previous
# MAGIC snapshot is kept rather than overwritten with empty data.
# MAGIC
# MAGIC **Data flow:** system.ai_gateway.usage → Delta tables → Lakebase (sync task)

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
from pyspark.sql.types import (
    StructType, StructField, StringType, LongType, IntegerType, TimestampType,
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

UA_DAILY_TABLE = f"{CATALOG}.{SCHEMA}.user_analytics_daily"
UA_HEATMAP_TABLE = f"{CATALOG}.{SCHEMA}.user_analytics_heatmap"

print(f"Target tables: {UA_DAILY_TABLE}, {UA_HEATMAP_TABLE}")
print(f"Warehouse: {WAREHOUSE_ID}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Delta Table Schemas

# COMMAND ----------

UA_DAILY_SCHEMA = StructType([
    StructField("usage_date", StringType(), False),
    StructField("requester", StringType(), False),
    StructField("endpoint_name", StringType(), False),
    StructField("request_count", LongType(), True),
    StructField("total_tokens", LongType(), True),
    StructField("discovered_at", TimestampType(), False),
])

UA_HEATMAP_SCHEMA = StructType([
    StructField("dow", IntegerType(), False),
    StructField("hour", IntegerType(), False),
    StructField("request_count", LongType(), True),
    StructField("period_days", IntegerType(), False),
    StructField("discovered_at", TimestampType(), False),
])

# COMMAND ----------

# MAGIC %md
# MAGIC ## SQL Statements API Helper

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


def _execute_sql(sql):
    """Execute SQL via SQL Statements API. Returns the rows, or None when the query
    FAILED — callers keep the previous snapshot on None instead of writing empty."""
    if not WAREHOUSE_ID:
        print("  No warehouse ID — cannot query system tables")
        return None
    w = WorkspaceClient()
    body = {
        "warehouse_id": WAREHOUSE_ID,
        "statement": sql,
        "wait_timeout": "50s",
        "disposition": "INLINE",
        "format": "JSON_ARRAY",
    }
    try:
        resp = w.api_client.do("POST", "/api/2.0/sql/statements", body=body)
    except Exception as exc:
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
    if status != "SUCCEEDED":
        err = resp.get("status", {}).get("error", {})
        print(f"  SQL {status}: {err.get('message', '')[:200]}")
        return None
    cols = [c["name"] for c in resp.get("manifest", {}).get("schema", {}).get("columns", [])]
    return [dict(zip(cols, row)) for row in _all_chunks(resp)]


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
            print(f"  ⚠️  system.ai_gateway.usage not readable ({err[:160]}) — keeping previous user-analytics snapshot")
        return ok
    except Exception as exc:
        print(f"  ⚠️  system.ai_gateway.usage probe failed ({exc}) — keeping previous user-analytics snapshot")
        return False


GATEWAY_USAGE_READABLE = _gateway_usage_readable()


def _gateway_requests_cte(since: str) -> str:
    """WITH clause defining `model_requests`: one row per Unity Gateway model call since `since`.

    Gateway-only (system.ai_gateway.usage, v3). No system.serving.endpoint_usage arm —
    user activity and the heatmap are v3 views; v1 traffic lives on the Legacy tab only.
    MCP tool calls (no tokens) and rows without an endpoint_name are excluded.
    """
    return f"""
    WITH model_requests AS (
        SELECT event_time AS request_time, workspace_id, endpoint_name, requester,
               input_tokens, output_tokens, status_code
        FROM system.ai_gateway.usage
        WHERE event_time >= {since}
          AND service_type IS DISTINCT FROM 'MCP_SERVICE'  -- tool calls, no tokens
          AND endpoint_name IS NOT NULL
    )
    """


def _write_or_keep(table: str, schema, rows, to_tuple):
    """`rows` None → query failed or gateway unreadable: keep the previous snapshot
    (on a first run, create the empty table so downstream sync finds it). `rows` [] →
    the query succeeded with no data, so write an empty table (truthful)."""
    if rows is None:
        if spark.catalog.tableExists(table):
            print(f"  ↺ no fresh data — keeping previous snapshot of {table}")
            return None
        rows = []
    data = [to_tuple(r) for r in rows]
    spark.createDataFrame(data, schema).write.mode("overwrite").saveAsTable(table)
    print(f"✅ Wrote {len(data)} rows to {table}")
    return len(data)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Query User Activity (Last 90 Days)

# COMMAND ----------

now = datetime.now(timezone.utc)

# Without a readable gateway table there is nothing v3 to aggregate: skip the queries
# and keep the previous snapshots (no endpoint_usage fallback).
if GATEWAY_USAGE_READABLE:
    print("▸ Querying system.ai_gateway.usage for daily user activity ...")
    daily_rows = _execute_sql(_gateway_requests_cte("date_sub(current_date(), 90)") + """
        SELECT
            CAST(DATE(u.request_time) AS STRING) AS usage_date,
            u.requester,
            u.endpoint_name,
            COUNT(*) AS request_count,
            COALESCE(SUM(u.input_tokens + u.output_tokens), 0) AS total_tokens
        FROM model_requests u
        WHERE u.requester IS NOT NULL
        GROUP BY DATE(u.request_time), u.requester, u.endpoint_name
    """)
    print(f"  {'✅ ' + str(len(daily_rows)) + ' daily user activity rows' if daily_rows is not None else '⚠️  daily query failed'}")
else:
    daily_rows = None

# COMMAND ----------

if GATEWAY_USAGE_READABLE:
    print("▸ Querying heatmap data ...")
    heatmap_rows_30 = _execute_sql(_gateway_requests_cte("date_sub(current_date(), 30)") + """
        SELECT
            DAYOFWEEK(request_time) - 1 AS dow,
            HOUR(request_time) AS hour,
            COUNT(*) AS request_count
        FROM model_requests
        WHERE requester IS NOT NULL
        GROUP BY DAYOFWEEK(request_time), HOUR(request_time)
    """)
    heatmap_rows_90 = _execute_sql(_gateway_requests_cte("date_sub(current_date(), 90)") + """
        SELECT
            DAYOFWEEK(request_time) - 1 AS dow,
            HOUR(request_time) AS hour,
            COUNT(*) AS request_count
        FROM model_requests
        WHERE requester IS NOT NULL
        GROUP BY DAYOFWEEK(request_time), HOUR(request_time)
    """)
    print(f"  heatmap buckets: 30d={'failed' if heatmap_rows_30 is None else len(heatmap_rows_30)}, "
          f"90d={'failed' if heatmap_rows_90 is None else len(heatmap_rows_90)}")
else:
    heatmap_rows_30 = heatmap_rows_90 = None

# COMMAND ----------

# MAGIC %md
# MAGIC ## Write to Delta Tables

# COMMAND ----------

n_daily = _write_or_keep(
    UA_DAILY_TABLE, UA_DAILY_SCHEMA, daily_rows,
    lambda r: (
        r.get("usage_date", ""),
        r.get("requester", ""),
        r.get("endpoint_name", ""),
        int(r.get("request_count") or 0),
        int(r.get("total_tokens") or 0),
        now,
    ),
)

# COMMAND ----------

# Heatmap: 30d and 90d buckets share one table (period_days column). Both must be
# available to write; otherwise keep the previous snapshot as a whole.
if heatmap_rows_30 is None or heatmap_rows_90 is None:
    heatmap_all = None
else:
    heatmap_all = [
        (int(r.get("dow") or 0), int(r.get("hour") or 0), int(r.get("request_count") or 0), 30)
        for r in heatmap_rows_30
    ] + [
        (int(r.get("dow") or 0), int(r.get("hour") or 0), int(r.get("request_count") or 0), 90)
        for r in heatmap_rows_90
    ]
n_heatmap = _write_or_keep(
    UA_HEATMAP_TABLE, UA_HEATMAP_SCHEMA, heatmap_all,
    lambda r: (r[0], r[1], r[2], r[3], now),
)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Summary

# COMMAND ----------

result = {
    "status": "success",
    "gateway_readable": GATEWAY_USAGE_READABLE,
    "daily_rows": n_daily,            # None = previous snapshot kept
    "heatmap_rows": n_heatmap,        # None = previous snapshot kept
    "heatmap_30d": len(heatmap_rows_30) if heatmap_rows_30 is not None else None,
    "heatmap_90d": len(heatmap_rows_90) if heatmap_rows_90 is not None else None,
    "discovered_at": now.isoformat(),
}
print(json.dumps(result, indent=2))
dbutils.notebook.exit(json.dumps(result))

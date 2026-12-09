# Databricks notebook source
# MAGIC %md
# MAGIC # Knowledge Bases / Retrieval & Memory Discovery Job
# MAGIC
# MAGIC Discovers Vector Search endpoints/indexes and Lakebase instances,
# MAGIC then writes results to Delta tables for Lakebase sync. Also aggregates
# MAGIC Vector Search query usage (system.access.audit), Lakebase health
# MAGIC (system.lakebase.*) and per-project Lakebase cost (system.billing.usage).
# MAGIC
# MAGIC **Data flow:** REST APIs + system tables → Delta tables → Lakebase (sync task)

# COMMAND ----------

# Dependencies come from the job's `default` environment (databricks.yml): databricks-sdk>=0.172,
# httpx, psycopg2-binary, requests, mlflow. Installing them here again (%pip + restartPython)
# cost ~1 min per task. For an interactive run, attach that environment or %pip install them.

# COMMAND ----------

import json
import os
from datetime import datetime, timezone
from datetime import timedelta as _timedelta
from typing import Any, Dict, List
from urllib.parse import quote

from databricks.sdk import WorkspaceClient
from pyspark.sql import SparkSession
from pyspark.sql.types import (
    StructType, StructField, StringType, IntegerType, BooleanType, TimestampType,
    LongType, DoubleType,
)

spark = SparkSession.builder.getOrCreate()

# COMMAND ----------

# MAGIC %md
# MAGIC ## Configuration

# COMMAND ----------

dbutils.widgets.text("catalog", "", "Unity Catalog name")
dbutils.widgets.text("schema", "", "Schema name")
dbutils.widgets.text("warehouse_id", "", "SQL warehouse ID for billing queries")
# Retrieval & Memory windows. Each is bounded so the system-table scans stay cheap:
# audit is partitioned on event_date, gauges / wait counters are scanned on ts.
dbutils.widgets.text("usage_window_days", "30", "Vector Search audit usage window (days)")
dbutils.widgets.text("lakebase_window_days", "14", "Lakebase gauge window (days)")
dbutils.widgets.text("wait_window_days", "7", "Lakebase wait-event window (days)")
dbutils.widgets.text("lakebase_cost_window_days", "90", "Lakebase per-project cost window (days)")

CATALOG = dbutils.widgets.get("catalog")
SCHEMA = dbutils.widgets.get("schema")
WAREHOUSE_ID = dbutils.widgets.get("warehouse_id")
USAGE_DAYS = int(dbutils.widgets.get("usage_window_days") or "30")
LB_HEALTH_DAYS = int(dbutils.widgets.get("lakebase_window_days") or "14")
WAIT_DAYS = int(dbutils.widgets.get("wait_window_days") or "7")
LB_COST_DAYS = int(dbutils.widgets.get("lakebase_cost_window_days") or "90")

# Incremental refresh for kb_billing_daily (same model as 09_discover_billing): billing
# settles within a few days, so most runs re-read only the last KB_INCREMENTAL_DAYS and
# replace those days (Delta replaceWhere; the sync deletes and re-inserts the same days).
# A full KB_RETENTION_DAYS reload runs when the last one is older than
# KB_FULL_REFRESH_EVERY_HOURS, when the table is missing, or with kb_refresh_mode = full.
dbutils.widgets.text("kb_refresh_mode", "auto", "auto | full")
KB_RETENTION_DAYS = 90
KB_INCREMENTAL_DAYS = 3
KB_FULL_REFRESH_EVERY_HOURS = 20

if not CATALOG or not SCHEMA:
    raise ValueError(f"catalog and schema required (got {CATALOG!r}, {SCHEMA!r})")

spark.sql(f"CREATE SCHEMA IF NOT EXISTS {CATALOG}.{SCHEMA}")

VS_ENDPOINTS_TABLE = f"{CATALOG}.{SCHEMA}.vector_search_endpoints"
VS_INDEXES_TABLE = f"{CATALOG}.{SCHEMA}.vector_search_indexes"
LAKEBASE_INSTANCES_TABLE = f"{CATALOG}.{SCHEMA}.lakebase_instances"
KB_BILLING_TABLE = f"{CATALOG}.{SCHEMA}.kb_billing_daily"
KB_REFRESH_STATE_TABLE = f"{CATALOG}.{SCHEMA}.kb_refresh_state"
VS_USAGE_TABLE = f"{CATALOG}.{SCHEMA}.vs_index_usage_daily"
VS_CALLERS_TABLE = f"{CATALOG}.{SCHEMA}.vs_index_callers"
VS_ERRORS_TABLE = f"{CATALOG}.{SCHEMA}.vs_errors_daily"
VS_CALLER_CLASS_TABLE = f"{CATALOG}.{SCHEMA}.vs_caller_class_daily"
LB_HEALTH_TABLE = f"{CATALOG}.{SCHEMA}.lakebase_health_daily"
LB_WAIT_TABLE = f"{CATALOG}.{SCHEMA}.lakebase_wait_events"
LB_COST_PROJECT_TABLE = f"{CATALOG}.{SCHEMA}.lakebase_cost_by_project"
LB_SESSION_TABLE = f"{CATALOG}.{SCHEMA}.lakebase_session_daily"
LB_ERRORS_TABLE = f"{CATALOG}.{SCHEMA}.lakebase_errors_daily"
LB_TOP_QUERIES_TABLE = f"{CATALOG}.{SCHEMA}.lakebase_top_queries"

print(f"Target tables: {VS_ENDPOINTS_TABLE}, {VS_INDEXES_TABLE}, {LAKEBASE_INSTANCES_TABLE}, {KB_BILLING_TABLE}")
print(f"Retrieval & Memory tables: {VS_USAGE_TABLE}, {VS_CALLERS_TABLE}, {LB_HEALTH_TABLE}, {LB_WAIT_TABLE}, {LB_COST_PROJECT_TABLE}")
print(f"Warehouse: {WAREHOUSE_ID} | windows: usage={USAGE_DAYS}d lakebase={LB_HEALTH_DAYS}d wait={WAIT_DAYS}d lb_cost={LB_COST_DAYS}d")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Delta Table Schemas

# COMMAND ----------

VS_ENDPOINTS_SCHEMA = StructType([
    StructField("endpoint_name", StringType(), False),
    StructField("endpoint_id", StringType(), True),
    StructField("status", StringType(), True),
    StructField("endpoint_type", StringType(), True),
    StructField("num_indexes", IntegerType(), True),
    StructField("creator", StringType(), True),
    StructField("created_at", StringType(), True),
    StructField("discovered_at", TimestampType(), False),
])

VS_INDEXES_SCHEMA = StructType([
    StructField("index_name", StringType(), False),
    StructField("endpoint_name", StringType(), False),
    StructField("index_type", StringType(), True),
    StructField("primary_key", StringType(), True),
    StructField("creator", StringType(), True),
    StructField("detailed_state", StringType(), True),
    StructField("indexed_row_count", IntegerType(), True),
    StructField("ready", BooleanType(), True),
    StructField("status_message", StringType(), True),
    StructField("source_table", StringType(), True),
    StructField("embedding_model", StringType(), True),
    StructField("pipeline_type", StringType(), True),
    StructField("discovered_at", TimestampType(), False),
])

LAKEBASE_SCHEMA = StructType([
    StructField("instance_name", StringType(), False),
    StructField("instance_id", StringType(), True),
    StructField("state", StringType(), True),
    StructField("capacity", StringType(), True),
    StructField("pg_version", StringType(), True),
    StructField("read_write_dns", StringType(), True),
    StructField("read_only_dns", StringType(), True),
    StructField("creator", StringType(), True),
    StructField("created_at", StringType(), True),
    StructField("discovered_at", TimestampType(), False),
])

# COMMAND ----------

# MAGIC %md
# MAGIC ## Discover Vector Search

# COMMAND ----------

w = WorkspaceClient()
now = datetime.now(timezone.utc)

# Discover endpoints
print("▸ Discovering Vector Search endpoints ...")
try:
    ep_resp = w.api_client.do("GET", "/api/2.0/vector-search/endpoints")
    vs_endpoints = ep_resp.get("endpoints", [])
    print(f"  ✅ {len(vs_endpoints)} endpoints found")
except Exception as exc:
    print(f"  ⚠️  Vector Search endpoint discovery failed: {exc}")
    vs_endpoints = []

# COMMAND ----------

# Discover indexes per endpoint (with detailed status)
print("▸ Discovering Vector Search indexes ...")
vs_indexes = []

for ep in vs_endpoints:
    ep_name = ep.get("name", "")
    if not ep_name:
        continue
    try:
        idx_resp = w.api_client.do("GET", "/api/2.0/vector-search/indexes",
                                    query={"endpoint_name": ep_name})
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
                if idx_name:
                    detail = w.api_client.do("GET", f"/api/2.0/vector-search/indexes/{idx_name}")
                    st = detail.get("status", {})
                    detailed_state = st.get("detailed_state", "")
                    indexed_row_count = st.get("indexed_row_count", 0) or 0
                    ready = bool(st.get("ready", False))
                    status_message = (st.get("message", "") or "")[:500]
                    ds = detail.get("delta_sync_index_spec", {})
                    source_table = ds.get("source_table", "")
                    emb_cols = ds.get("embedding_source_columns", [])
                    if emb_cols and isinstance(emb_cols, list) and len(emb_cols) > 0:
                        embedding_model = emb_cols[0].get("embedding_model_endpoint_name", "")
                    pipeline_type = ds.get("pipeline_type", "")
            except Exception as exc:
                print(f"    ⚠️  Index detail failed for {idx_name}: {exc}")

            vs_indexes.append({
                "index_name": idx_name,
                "endpoint_name": ep_name,
                "index_type": idx.get("index_type", ""),
                "primary_key": idx.get("primary_key", ""),
                "creator": idx.get("creator", ""),
                "detailed_state": detailed_state,
                "indexed_row_count": indexed_row_count,
                "ready": ready,
                "status_message": status_message,
                "source_table": source_table,
                "embedding_model": embedding_model,
                "pipeline_type": pipeline_type,
            })
    except Exception as exc:
        print(f"  ⚠️  Index discovery failed for {ep_name}: {exc}")

print(f"  ✅ {len(vs_indexes)} indexes found")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Discover Lakebase Instances

# COMMAND ----------

print("▸ Discovering Lakebase instances ...")


def _normalize_lb_project(p: dict) -> dict:
    """Map an Autoscaling `/postgres/projects` record into the Provisioned
    instance dict shape (the keys the `lb_rows` builder reads)."""
    st = p.get("status", {}) or {}
    lim = st.get("default_endpoint_settings", {}) or {}
    min_cu = lim.get("autoscaling_limit_min_cu")
    cap = ""
    if min_cu is not None:
        # max may be absent OR present-but-null — fall back to min in both cases
        # (a bare dict default only covers the missing-key case, so `int(None)` would raise).
        max_cu = lim.get("autoscaling_limit_max_cu") or min_cu
        cap = f"CU_{int(min_cu)}-{int(max_cu)}"
    return {
        # Use the UNIQUE project_id (not the free-form display_name) — this becomes
        # lakebase_instances.instance_name, the PRIMARY KEY upserted in 02_sync, so a
        # non-unique name would silently overwrite another backend's row.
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


def _discover_lakebase_instances():
    """List Lakebase via BOTH the Provisioned (`/database/instances`) and the
    Autoscaling (`/postgres/projects`) APIs, merged + deduped by uid.

    Autoscaling-only workspaces expose nothing under `/database/instances`, so
    the Provisioned-only path found 0 and the smoke check then failed on an empty
    `lakebase_instances` table (gh #73). Provisioned entries are richer (DNS,
    capacity, state), so when the same backend appears under both APIs the
    Provisioned shape wins and the project is skipped as a duplicate."""
    out, seen_uids = [], set()

    # Provisioned instances (preferred — richer fields).
    try:
        resp = w.api_client.do("GET", "/api/2.0/database/instances")
        for inst in resp.get("database_instances", []):
            out.append(inst)
            if inst.get("uid"):
                seen_uids.add(inst["uid"])
        print(f"  ✅ {len(out)} Provisioned instance(s)")
    except Exception as exc:
        print(f"  ⚠️  Provisioned instance discovery failed: {exc}")

    # Autoscaling projects (normalized into the Provisioned dict shape).
    added, page = 0, None
    try:
        for _ in range(50):  # hard page cap — defends against a non-advancing cursor
            path = "/api/2.0/postgres/projects" + (f"?page_token={quote(page, safe='')}" if page else "")
            resp = w.api_client.do("GET", path)
            projects = resp.get("projects", [])
            if not projects:
                break
            for p in projects:
                if p.get("uid") in seen_uids:
                    continue  # same backend already listed as Provisioned
                try:
                    out.append(_normalize_lb_project(p))
                except Exception as exc:  # one malformed record must not drop the rest
                    print(f"    ⚠️  skipped a project record: {exc}")
                    continue
                if p.get("uid"):
                    seen_uids.add(p["uid"])
                added += 1
            nxt = resp.get("next_page_token")
            if not nxt or nxt == page:  # cursor didn't advance → stop
                break
            page = nxt
        if added:
            print(f"  ✅ {added} Autoscaling project(s)")
    except Exception as exc:
        print(f"  ⚠️  Autoscaling project discovery failed: {exc}")

    return out


lb_instances = _discover_lakebase_instances()
print(f"  ✅ {len(lb_instances)} Lakebase backend(s) total")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Write to Delta Tables

# COMMAND ----------

# Write VS endpoints
ep_rows = [(
    ep.get("name", ""),
    ep.get("id", ""),
    ep.get("endpoint_status", {}).get("state", "UNKNOWN"),
    ep.get("endpoint_type", ""),
    ep.get("num_indexes", 0),
    ep.get("creator", ""),
    str(ep.get("creation_timestamp", "")),
    now,
) for ep in vs_endpoints]

if ep_rows:
    ep_df = spark.createDataFrame(ep_rows, VS_ENDPOINTS_SCHEMA)
    ep_df.write.mode("overwrite").saveAsTable(VS_ENDPOINTS_TABLE)
    print(f"✅ Wrote {len(ep_rows)} endpoints to {VS_ENDPOINTS_TABLE}")
else:
    spark.createDataFrame([], VS_ENDPOINTS_SCHEMA).write.mode("overwrite").saveAsTable(VS_ENDPOINTS_TABLE)
    print(f"ℹ️  No endpoints — empty table written")

# COMMAND ----------

# Write VS indexes
idx_rows = [(
    idx["index_name"], idx["endpoint_name"], idx["index_type"],
    idx["primary_key"], idx["creator"], idx["detailed_state"],
    idx["indexed_row_count"], idx["ready"], idx["status_message"],
    idx["source_table"], idx["embedding_model"], idx["pipeline_type"],
    now,
) for idx in vs_indexes]

if idx_rows:
    idx_df = spark.createDataFrame(idx_rows, VS_INDEXES_SCHEMA)
    idx_df.write.mode("overwrite").saveAsTable(VS_INDEXES_TABLE)
    print(f"✅ Wrote {len(idx_rows)} indexes to {VS_INDEXES_TABLE}")
else:
    spark.createDataFrame([], VS_INDEXES_SCHEMA).write.mode("overwrite").saveAsTable(VS_INDEXES_TABLE)
    print(f"ℹ️  No indexes — empty table written")

# COMMAND ----------

# Write Lakebase instances
lb_rows = [(
    inst.get("name", ""),
    inst.get("uid", ""),
    inst.get("state", "UNKNOWN"),
    inst.get("capacity", ""),
    inst.get("pg_version", ""),
    inst.get("read_write_dns", ""),
    inst.get("read_only_dns", ""),
    inst.get("creator", ""),
    inst.get("creation_time", ""),
    now,
) for inst in lb_instances]

if lb_rows:
    lb_df = spark.createDataFrame(lb_rows, LAKEBASE_SCHEMA)
    lb_df.write.mode("overwrite").saveAsTable(LAKEBASE_INSTANCES_TABLE)
    print(f"✅ Wrote {len(lb_rows)} instances to {LAKEBASE_INSTANCES_TABLE}")
else:
    spark.createDataFrame([], LAKEBASE_SCHEMA).write.mode("overwrite").saveAsTable(LAKEBASE_INSTANCES_TABLE)
    print(f"ℹ️  No instances — empty table written")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Query Billing Data (system.billing.usage)

# COMMAND ----------

import time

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


def _execute_sql(sql, strict: bool = False):
    """Execute via SQL Statements API. Returns [] on failure, or None when strict=True
    (a failed or truncated result must not be mistaken for "no rows")."""
    fail = None if strict else []
    if not WAREHOUSE_ID:
        print("  No warehouse ID — cannot query billing")
        return fail
    try:
        resp = w.api_client.do("POST", "/api/2.0/sql/statements", body={
            "warehouse_id": WAREHOUSE_ID, "statement": sql,
            "wait_timeout": "50s", "disposition": "INLINE", "format": "JSON_ARRAY"})
    except Exception as exc:
        print(f"  SQL failed: {exc}")
        return fail
    status = resp.get("status", {}).get("state", "")
    sid = resp.get("statement_id", "")
    if status in ("PENDING", "RUNNING") and sid:
        for _ in range(60):  # up to ~50 s + 3 min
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
        print(f"  SQL {status}: {err.get('message', '')[:300]}")
        return fail
    if resp.get("manifest", {}).get("truncated"):
        print("  ⚠️ result TRUNCATED at the 25 MiB inline limit — narrow the query window")
        if strict:
            return None
    cols = [c["name"] for c in resp.get("manifest", {}).get("schema", {}).get("columns", [])]
    return [dict(zip(cols, row)) for row in _all_chunks(resp)]

# COMMAND ----------

from pyspark.sql.types import DoubleType as _DoubleType

KB_BILLING_SCHEMA = StructType([
    StructField("usage_date", StringType(), False),
    StructField("product", StringType(), False),
    StructField("workspace_id", StringType(), False),
    StructField("endpoint_name", StringType(), True),
    StructField("workload_type", StringType(), True),
    StructField("total_dbus", _DoubleType(), True),
    StructField("total_cost_usd", _DoubleType(), True),
    StructField("discovered_at", TimestampType(), False),
])

def _decide_kb_refresh_mode() -> str:
    if (dbutils.widgets.get("kb_refresh_mode") or "auto").strip().lower() == "full":
        return "full"
    if not spark.catalog.tableExists(KB_BILLING_TABLE):
        return "full"
    try:
        last = spark.sql(f"SELECT MAX(last_full_refresh) AS t FROM {KB_REFRESH_STATE_TABLE}").collect()[0]["t"]
    except Exception:
        return "full"
    if last is None:
        return "full"
    if last.tzinfo is None:
        last = last.replace(tzinfo=timezone.utc)
    return "full" if (now - last).total_seconds() > KB_FULL_REFRESH_EVERY_HOURS * 3600 else "incremental"


KB_MODE = _decide_kb_refresh_mode()
KB_WINDOW_DAYS = KB_RETENTION_DAYS if KB_MODE == "full" else KB_INCREMENTAL_DAYS
# One cutoff for the query, the Delta replaceWhere and the sync (ISO date string).
KB_CUTOFF = spark.sql(f"SELECT CAST(current_date() - INTERVAL {KB_WINDOW_DAYS} DAYS AS STRING) AS d").collect()[0]["d"]
print(f"KB billing refresh: {KB_MODE} — from {KB_CUTOFF} ({KB_WINDOW_DAYS} days)")

all_billing_rows = []
kb_billing_failed = False

# INLINE results stop at 25 MiB (manifest.truncated) — a 60-day slice of all three
# products overflowed and silently kept only its first ~2 weeks, leaving a hole in the
# 90-day history. Query one week at a time (~80k rows, well under the cap). An
# incremental run is a single 3-day slice.
_KB_PRODUCTS = "'VECTOR_SEARCH', 'LAKEBASE', 'DATABASE'"
_kb_slices = []
_d = KB_WINDOW_DAYS
while _d > 0:
    _kb_slices.append((_d, max(_d - 7, 0)))
    _d -= 7
for start_back, end_back in _kb_slices:
    label = f"Vector Search / Lakebase (days -{start_back}..-{end_back})"
    product_filter = _KB_PRODUCTS
    # >= the cutoff on the first slice so the query covers exactly what replaceWhere replaces
    lo = f"DATE'{KB_CUTOFF}'" if start_back == KB_WINDOW_DAYS else f"current_date() - INTERVAL {start_back} DAYS"
    date_filter = (f"AND u.usage_date >= {lo} "
                   f"AND u.usage_date {'<=' if end_back == 0 else '<'} current_date() - INTERVAL {end_back} DAYS")
    print(f"▸ Querying system.billing.usage for {label} ...")
    rows = _execute_sql(strict=True, sql=f"""
        SELECT
            CAST(u.usage_date AS STRING) AS usage_date,
            u.billing_origin_product AS product,
            CAST(u.workspace_id AS STRING) AS workspace_id,
            COALESCE(u.usage_metadata.endpoint_name, '') AS endpoint_name,
            CASE
                WHEN u.sku_name LIKE '%STORAGE%' THEN 'storage'
                WHEN u.sku_name LIKE '%INFERENCE%' OR u.sku_name LIKE '%SERVING%' THEN 'serving'
                WHEN u.sku_name LIKE '%JOBS%' THEN 'jobs'
                ELSE 'compute'
            END AS workload_type,
            ROUND(SUM(u.usage_quantity), 4) AS total_dbus,
            -- List price = COALESCE(effective_list.default, default) with NO
            -- hardcoded fallback. This drops the fabricated $0.07/DBU that made
            -- KB billing disagree with Cost Overview / budgets for the same SKU;
            -- an unpriced SKU now yields NULL (excluded from cost) while
            -- total_dbus still counts the usage. Matches 09/13.
            ROUND(SUM(u.usage_quantity *
                COALESCE(lp.pricing.effective_list.default, lp.pricing.default)
            ), 4) AS total_cost_usd
        FROM system.billing.usage u
        LEFT JOIN system.billing.list_prices lp
            ON u.sku_name = lp.sku_name AND u.cloud = lp.cloud
            AND u.usage_unit = lp.usage_unit AND lp.price_end_time IS NULL
        WHERE u.billing_origin_product IN ({product_filter})
          {date_filter}
        GROUP BY u.usage_date, u.billing_origin_product, u.workspace_id,
                 u.usage_metadata.endpoint_name, workload_type
    """)
    if rows is None:
        # A missing slice must not be written over good data (it left a Sep–Nov hole once).
        kb_billing_failed = True
        print(f"  ⚠️ {label} failed — keeping the previous kb_billing_daily")
        break
    print(f"  ✅ {len(rows)} rows for {label}")
    all_billing_rows.extend(rows)

print(f"Total billing rows: {len(all_billing_rows)}{' (FAILED, not written)' if kb_billing_failed else ''}")

# COMMAND ----------

# Write billing to Delta: full → overwrite; incremental → replace only days >= KB_CUTOFF.
# A failed query writes nothing (previous rows kept) and does not count as a full refresh.
if kb_billing_failed:
    KB_MODE_WRITTEN = "none"
else:
    billing_data = [(
        r.get("usage_date", ""), r.get("product", ""), r.get("workspace_id", ""),
        r.get("endpoint_name", ""), r.get("workload_type", "other"),
        float(r.get("total_dbus") or 0), float(r.get("total_cost_usd") or 0), now,
    ) for r in all_billing_rows]
    _kb_w = spark.createDataFrame(billing_data, KB_BILLING_SCHEMA).write.mode("overwrite")
    if KB_MODE == "full":
        _kb_w.option("overwriteSchema", "true").saveAsTable(KB_BILLING_TABLE)
        spark.createDataFrame([(now,)], "last_full_refresh TIMESTAMP") \
            .write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(KB_REFRESH_STATE_TABLE)
    else:
        _kb_w.option("replaceWhere", f"usage_date >= '{KB_CUTOFF}'").saveAsTable(KB_BILLING_TABLE)
    KB_MODE_WRITTEN = KB_MODE
    print(f"✅ Wrote {len(billing_data)} billing rows to {KB_BILLING_TABLE} ({KB_MODE}, from {KB_CUTOFF})")
# Tell the sync task which days changed ("none" → it skips kb_billing_daily).
try:
    dbutils.jobs.taskValues.set(key="kb_billing_mode", value=KB_MODE_WRITTEN)
    dbutils.jobs.taskValues.set(key="kb_billing_cutoff", value=KB_CUTOFF)
except Exception as exc:  # interactive run
    print(f"  (task values not set: {exc})")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Retrieval & Memory: Vector Search usage, Lakebase health and cost
# MAGIC
# MAGIC Read-only aggregates for the "Retrieval & Memory" page, all read with
# MAGIC `spark.sql` (serverless) from system tables and bounded by a window.
# MAGIC Tables written: `vs_index_usage_daily`, `vs_index_callers`, `vs_errors_daily`, `vs_caller_class_daily`,
# MAGIC `lakebase_health_daily`, `lakebase_wait_events`, `lakebase_cost_by_project`.
# MAGIC
# MAGIC Failure contract (same as `11_discover_ai_gateway_usage`): a query that
# MAGIC FAILS keeps the previous snapshot; a query that genuinely returns 0 rows
# MAGIC writes an empty table (truthful); the very first run writes empty so
# MAGIC downstream sync / smoke check still find the table.

# COMMAND ----------

VS_USAGE_SCHEMA = StructType([
    StructField("usage_date", StringType(), False),
    StructField("workspace_id", StringType(), False),
    StructField("index_name", StringType(), False),
    StructField("action", StringType(), False),
    StructField("request_count", LongType(), True),
    StructField("error_count", LongType(), True),
    StructField("distinct_callers", LongType(), True),
    StructField("discovered_at", TimestampType(), False),
    StructField("throttled_count", LongType(), True),   # HTTP 429 (endpoint capacity)
])

# Vector Search errors per (day, workspace, action, HTTP status) — error classes.
VS_ERRORS_SCHEMA = StructType([
    StructField("usage_date", StringType(), False),
    StructField("workspace_id", StringType(), False),
    StructField("action", StringType(), False),
    StructField("status_code", IntegerType(), False),
    StructField("error_count", LongType(), True),
    StructField("discovered_at", TimestampType(), False),
])

# Who calls Vector Search per (day, workspace, caller class): User / App / Genie / Service principal.
VS_CALLER_CLASS_SCHEMA = StructType([
    StructField("usage_date", StringType(), False),
    StructField("workspace_id", StringType(), False),
    StructField("caller_class", StringType(), False),
    StructField("request_count", LongType(), True),
    StructField("error_count", LongType(), True),
    StructField("throttled_count", LongType(), True),
    StructField("distinct_callers", LongType(), True),
    StructField("discovered_at", TimestampType(), False),
])

VS_CALLERS_SCHEMA = StructType([
    StructField("workspace_id", StringType(), False),
    StructField("index_name", StringType(), False),
    StructField("caller", StringType(), False),
    StructField("request_count", LongType(), True),
    StructField("error_count", LongType(), True),
    StructField("last_seen", StringType(), True),
    StructField("discovered_at", TimestampType(), False),
])

LB_HEALTH_SCHEMA = StructType([
    StructField("usage_date", StringType(), False),
    StructField("workspace_id", StringType(), False),
    StructField("project_id", StringType(), True),
    StructField("project_name", StringType(), True),
    StructField("branch_id", StringType(), True),
    StructField("branch_name", StringType(), True),
    StructField("endpoint_id", StringType(), True),
    StructField("endpoint_name", StringType(), True),
    StructField("avg_connections", DoubleType(), True),
    StructField("max_connections", LongType(), True),
    StructField("max_db_size_bytes", LongType(), True),
    StructField("discovered_at", TimestampType(), False),
])

LB_WAIT_SCHEMA = StructType([
    StructField("workspace_id", StringType(), False),
    StructField("project_id", StringType(), True),
    StructField("project_name", StringType(), True),
    StructField("branch_name", StringType(), True),
    StructField("wait_class_name", StringType(), True),
    StructField("wait_event_name", StringType(), True),
    StructField("wait_event_count", LongType(), True),
    StructField("wait_event_time", DoubleType(), True),
    StructField("discovered_at", TimestampType(), False),
])

LB_COST_PROJECT_SCHEMA = StructType([
    StructField("window_days", IntegerType(), False),   # one of LB_COST_WINDOWS
    StructField("workspace_id", StringType(), False),
    StructField("project_id", StringType(), False),
    StructField("branch_id", StringType(), True),
    StructField("total_dbus", DoubleType(), True),
    StructField("total_cost_usd", DoubleType(), True),
    StructField("discovered_at", TimestampType(), False),
])

# Session / transaction health + compute pressure per (day, project, branch).
LB_SESSION_SCHEMA = StructType([
    StructField("usage_date", StringType(), False),
    StructField("workspace_id", StringType(), False),
    StructField("project_id", StringType(), True),
    StructField("project_name", StringType(), True),
    StructField("branch_id", StringType(), True),
    StructField("branch_name", StringType(), True),
    StructField("xact_commit", LongType(), True),
    StructField("xact_rollback", LongType(), True),
    StructField("deadlocks", LongType(), True),
    StructField("sessions_established", LongType(), True),
    StructField("sessions_fatal", LongType(), True),
    StructField("sessions_killed", LongType(), True),
    StructField("sessions_abandoned", LongType(), True),
    StructField("cpu_seconds", DoubleType(), True),
    StructField("backpressure_seconds", DoubleType(), True),
    StructField("discovered_at", TimestampType(), False),
])

# Postgres ERROR / FATAL / PANIC log lines per (day, project, severity, SQLSTATE).
LB_ERRORS_SCHEMA = StructType([
    StructField("usage_date", StringType(), False),
    StructField("workspace_id", StringType(), False),
    StructField("project_id", StringType(), True),
    StructField("project_name", StringType(), True),
    StructField("branch_name", StringType(), True),
    StructField("severity", StringType(), True),
    StructField("sqlstate", StringType(), True),
    StructField("error_count", LongType(), True),
    StructField("sample_message", StringType(), True),
    StructField("discovered_at", TimestampType(), False),
])

# Heaviest statements per workspace over the query window (pg_stat_statements deltas).
LB_TOP_QUERIES_SCHEMA = StructType([
    StructField("workspace_id", StringType(), False),
    StructField("project_id", StringType(), True),
    StructField("project_name", StringType(), True),
    StructField("branch_name", StringType(), True),
    StructField("dbid", StringType(), True),
    StructField("queryid", StringType(), True),
    StructField("query", StringType(), True),
    StructField("calls", LongType(), True),
    StructField("total_exec_ms", DoubleType(), True),
    StructField("rows", LongType(), True),
    StructField("discovered_at", TimestampType(), False),
])

_KEPT_PREVIOUS: List[str] = []
# Per-index caller cap for vs_index_callers — the drilldown shows the top callers.
VS_CALLERS_PER_INDEX = 50
# Per-workspace cap for lakebase_wait_events (top by wait time).
LB_WAITS_PER_WORKSPACE = 50
# Agent Bricks / managed index traffic is audited as the same vectorSearch service.
_VS_DATA_PLANE_ACTIONS = "('queryVectorIndex', 'scanVectorIndex', 'upsertDataVectorIndex', 'deleteDataVectorIndex')"


def _spark_rows(sql: str, label: str):
    """Bounded spark.sql read. Returns dict rows, [] for a genuine empty result,
    or None when the query FAILED (the caller then keeps the previous snapshot)."""
    try:
        return [r.asDict() for r in spark.sql(sql).collect()]
    except Exception as exc:
        print(f"  ⚠️  {label} unavailable: {str(exc)[:300]}")
        return None


def _warehouse_rows(sql: str, label: str):
    """Run a heavy system-table scan with a small result on the SQL warehouse (Photon):
    the same Lakebase health query took ~4 min in this notebook vs ~20 s there. Same
    contract as _spark_rows (dict rows, [] for empty, None on failure); if the warehouse
    call fails, the query runs on Spark as before."""
    import time as _t
    t0 = _t.time()
    rows = _execute_sql(sql, strict=True)
    if rows is None:
        print(f"  ↺ {label}: warehouse query failed — running it on Spark")
        return _spark_rows(sql, label)
    print(f"  ⏱ {label}: {len(rows)} rows from the SQL warehouse in {_t.time() - t0:.1f}s")
    return rows


def _empty_or_keep(schema, table: str, failed: bool) -> None:
    """Failed query + previous snapshot → keep it (one transient error must not
    blank the page). Otherwise overwrite with an empty table (truthful, or first run)."""
    if failed and spark.catalog.tableExists(table):
        _KEPT_PREVIOUS.append(table.split(".")[-1])
        print(f"  ↺ query failed — keeping previous snapshot of {table}")
        return
    spark.createDataFrame([], schema).write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(table)


DAILY_LOOKBACK_DAYS = 3
DAILY_FULL_EVERY_DAYS = 7


def _daily_window(table: str, full_days: int):
    """For a table of daily rows: ('full', <lo timestamp expr>, None) when it is missing,
    its window changed or its last full load is a week old; otherwise ('incremental',
    <start of the cutoff day>, cutoff) so only the last DAILY_LOOKBACK_DAYS are re-read."""
    full_lo = f"current_timestamp() - INTERVAL {full_days} DAYS"
    import time as _t
    t0 = _t.time()
    try:
        if not spark.catalog.tableExists(table):
            return "full", full_lo, None
        t1 = _t.time()
        props = {r["key"]: r["value"] for r in spark.sql(f"SHOW TBLPROPERTIES {table}").collect()}
        print(f"  ⏱ window check {table.split('.')[-1]}: exists {t1 - t0:.1f}s, properties {_t.time() - t1:.1f}s")
        last = props.get("acp.last_full", "")
        age_days = (datetime.now(timezone.utc) - datetime.fromisoformat(last)).days if last else 999
        if props.get("acp.window_days") != str(full_days) or age_days >= DAILY_FULL_EVERY_DAYS:
            return "full", full_lo, None
        cutoff = (datetime.now(timezone.utc).date() - _timedelta(days=DAILY_LOOKBACK_DAYS)).isoformat()  # no Spark job: avoids waiting for executors after warehouse work
        return "incremental", f"TIMESTAMP'{cutoff} 00:00:00'", cutoff
    except Exception:
        return "full", full_lo, None


def _write_daily(rows, schema, table: str, to_row, window, full_days: int) -> int:
    """_write_snapshot for daily tables: a full window overwrites and stamps the table;
    an incremental one replaces only usage_date >= cutoff (an empty result clears those
    days, which is the truth), then trims days past the window. A failed query keeps
    the previous rows."""
    mode, _lo, cutoff = window
    if mode == "full":
        n = _write_snapshot(rows, schema, table, to_row)
        if rows is not None:
            try:
                spark.sql(f"ALTER TABLE {table} SET TBLPROPERTIES ('acp.window_days' = '{full_days}', "
                          f"'acp.last_full' = '{datetime.now(timezone.utc).isoformat()}')")
            except Exception as exc:
                print(f"  (could not stamp {table}: {exc})")
        return n
    if rows is None:
        _KEPT_PREVIOUS.append(table.split(".")[-1])
        print(f"  ↺ query failed — keeping previous rows of {table}")
        return 0
    import time as _t
    t0 = _t.time()
    data = [to_row(r) for r in rows]
    df = spark.createDataFrame(data, schema)
    t1 = _t.time()
    df.write.mode("overwrite").option("replaceWhere", f"usage_date >= '{cutoff}'").saveAsTable(table)
    t2 = _t.time()
    spark.sql(f"DELETE FROM {table} WHERE usage_date < CAST(current_date() - INTERVAL {full_days} DAYS AS STRING)")
    print(f"✅ Replaced {len(data)} rows from {cutoff} in {table} (incremental) — "
          f"dataframe {t1 - t0:.1f}s, write {t2 - t1:.1f}s, trim {_t.time() - t2:.1f}s")
    return len(data)


def _schema_select(schema):
    """SELECT list casting a query's columns to `schema` in order, with the notebook
    path's null handling (strings '', numbers 0); None for an unmapped type."""
    cols = []
    for f in schema.fields:
        if f.name == "discovered_at":
            cols.append("current_timestamp() AS discovered_at")
        elif isinstance(f.dataType, StringType):
            cols.append(f"COALESCE(CAST({f.name} AS STRING), '') AS {f.name}")
        elif isinstance(f.dataType, DoubleType):
            cols.append(f"COALESCE(CAST({f.name} AS DOUBLE), 0.0) AS {f.name}")
        elif isinstance(f.dataType, (LongType, IntegerType)):
            cols.append(f"COALESCE(CAST({f.name} AS BIGINT), 0) AS {f.name}")
        else:
            return None
    return cols


def _warehouse_overwrite(table: str, schema, query_sql: str, label: str):
    """Full snapshot in ONE warehouse statement (INSERT OVERWRITE ... SELECT), so no rows
    pass through the notebook. None → caller uses the notebook path (missing table,
    unmapped type, or failure)."""
    import time as _t
    cols = _schema_select(schema)
    if cols is None or not spark.catalog.tableExists(table):
        return None
    t0 = _t.time()
    res = _execute_sql(f"INSERT OVERWRITE {table} SELECT {', '.join(cols)} FROM ({query_sql}) q", strict=True)
    if res is None:
        print(f"  ↺ {label}: warehouse write failed — using the notebook path")
        return None
    n = int((res[0] if res else {}).get("num_inserted_rows") or 0)
    print(f"✅ Wrote {n} rows to {table} on the SQL warehouse in {_t.time() - t0:.1f}s")
    return n


def _warehouse_write_daily(table: str, schema, query_sql: str, window, full_days: int, label: str):
    """3-day refresh of a daily table in ONE warehouse statement:
    INSERT INTO <table> REPLACE WHERE usage_date >= cutoff SELECT <the query>, then the
    trim. No rows pass through the notebook: writing them from here stalled ~100 s on
    roughly one table per run (in the notebook's write job, before the commit).
    Columns are cast to the table's schema in order, with the same null handling as
    the notebook path (strings '' , numbers 0). Returns the rows written, or None when
    the caller should use the notebook path instead (full reload, or any failure)."""
    import time as _t
    mode, _lo, cutoff = window
    if mode != "incremental":
        return None
    cols = _schema_select(schema)
    if cols is None:
        return None   # a type this mapping doesn't cover: use the notebook path
    t0 = _t.time()
    res = _execute_sql(f"""INSERT INTO {table} REPLACE WHERE usage_date >= '{cutoff}'
                           SELECT {', '.join(cols)} FROM ({query_sql}) q""", strict=True)
    if res is None:
        print(f"  ↺ {label}: warehouse write failed — using the notebook path")
        return None
    n = int((res[0] if res else {}).get("num_inserted_rows") or 0)
    t1 = _t.time()
    _execute_sql(f"DELETE FROM {table} WHERE usage_date < CAST(current_date() - INTERVAL {full_days} DAYS AS STRING)",
                 strict=True)
    print(f"✅ Replaced {n} rows from {cutoff} in {table} on the SQL warehouse — "
          f"query + write {t1 - t0:.1f}s, trim {_t.time() - t1:.1f}s")
    return n


def _write_snapshot(rows, schema, table: str, to_row) -> int:
    """Write a query result to Delta, or fall back to _empty_or_keep."""
    if rows:
        data = [to_row(r) for r in rows]
        spark.createDataFrame(data, schema).write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(table)
        print(f"✅ Wrote {len(data)} rows to {table}")
        return len(data)
    _empty_or_keep(schema, table, failed=rows is None)
    if rows is not None:
        print(f"ℹ️  0 rows for {table} — empty table written")
    return 0


def _s(v) -> str:
    return "" if v is None else str(v)


def _n(v) -> int:
    return int(v) if v is not None else 0


def _f(v) -> float:
    return float(v) if v is not None else 0.0

# COMMAND ----------

# Vector Search data-plane usage per (day, workspace, index, action). System audit is
# account-wide but carries workspace_id, so the app can scope it per caller.
# ── Incremental local caches of the system tables these sources scan ─────────────
# The four Vector Search audit roll-ups below each re-read 30 days of system.access.audit
# (~4.4 min together). A cache keeps
# only the rows and columns the queries read (same names and nesting, so the queries are
# unchanged apart from the table name). Normal runs replace only the last
# CACHE_LOOKBACK_DAYS (late-arriving rows included); a full reload runs when the cache is
# missing, its window changed, or weekly. The window and last full load are table
# properties on the cache itself (tasks run in parallel; no shared state table). Any
# failure returns the source table, so the queries read it exactly as before.
# Copy of the helper in 01_discover_agents.py (also in 07_discover_uc_otel_traces.py) — keep the three in sync.
CACHE_LOOKBACK_DAYS = 3
CACHE_FULL_EVERY_DAYS = 7
CACHE_SECONDS: Dict[str, float] = {}


def _cached_source(name: str, select_sql: str, window_days: int, source: str) -> str:
    """Refresh `_cache_<name>` from `select_sql` (with a `{lo}` DATE placeholder and an
    `event_date` column) and return its name, or `source` on any failure.

    Full reload when the cache is missing, its window or query changed (`acp.sql_hash`),
    it is older than CACHE_FULL_EVERY_DAYS, or it predates `acp.last_refresh`. Otherwise
    replace from the earlier of today - CACHE_LOOKBACK_DAYS and the last refresh date, so
    days the job missed (paused, failing) are refilled, not left as a gap until the
    weekly reload."""
    import hashlib
    import time as _t
    from datetime import date as _date, timedelta as _td
    tbl = f"{CATALOG}.{SCHEMA}._cache_{name}"
    t0 = _t.time()
    sql_hash = hashlib.sha1(select_sql.encode()).hexdigest()[:16]
    today = datetime.now(timezone.utc).date()   # no Spark job: avoids waiting for executors
    try:
        full, last_refresh = True, None
        if spark.catalog.tableExists(tbl):
            props = {r["key"]: r["value"] for r in spark.sql(f"SHOW TBLPROPERTIES {tbl}").collect()}
            fresh = False
            try:
                fresh = (datetime.now(timezone.utc)
                         - datetime.fromisoformat(props.get("acp.last_full", ""))).days < CACHE_FULL_EVERY_DAYS
            except ValueError:
                fresh = False
            try:
                last_refresh = _date.fromisoformat(props.get("acp.last_refresh", ""))
            except ValueError:
                last_refresh = None
            full = not (fresh and props.get("acp.window_days") == str(window_days)
                        and props.get("acp.sql_hash") == sql_hash
                        and last_refresh is not None and (today - last_refresh).days < window_days)
        if full:
            spark.sql(f"CREATE OR REPLACE TABLE {tbl} AS "
                      + select_sql.format(lo=f"current_date() - INTERVAL {window_days} DAYS"))
            spark.sql(f"ALTER TABLE {tbl} SET TBLPROPERTIES ('acp.window_days' = '{window_days}', "
                      f"'acp.last_full' = '{datetime.now(timezone.utc).isoformat()}', "
                      f"'acp.sql_hash' = '{sql_hash}', 'acp.last_refresh' = '{today.isoformat()}')")
            mode = "full"
        else:
            cutoff = min(today - _td(days=CACHE_LOOKBACK_DAYS), last_refresh).isoformat()
            (spark.sql(select_sql.format(lo=f"DATE'{cutoff}'")).write.mode("overwrite")
                .option("replaceWhere", f"event_date >= '{cutoff}'").option("mergeSchema", "true")
                .saveAsTable(tbl))
            spark.sql(f"DELETE FROM {tbl} WHERE event_date < current_date() - INTERVAL {window_days} DAYS")
            spark.sql(f"ALTER TABLE {tbl} SET TBLPROPERTIES ('acp.last_refresh' = '{today.isoformat()}')")
            mode = f"incremental from {cutoff}"
        CACHE_SECONDS[name] = round(_t.time() - t0, 1)
        print(f"  ▸ cache {name}: {mode} in {CACHE_SECONDS[name]}s")
        return tbl
    except Exception as exc:
        CACHE_SECONDS[name] = round(_t.time() - t0, 1)
        print(f"  ⚠️ cache {name} unavailable, reading {source}: {str(exc)[:200]}")
        return source



_VS_AUDIT_SQL = f"""
    SELECT event_date, event_time, service_name, action_name, workspace_id,
           named_struct('email', user_identity.email) AS user_identity,
           named_struct('acting_resource_type', identity_metadata.acting_resource_type) AS identity_metadata,
           map_filter(request_params, (k, v) -> k = 'name') AS request_params,
           named_struct('status_code', response.status_code) AS response
    FROM system.access.audit
    WHERE service_name = 'vectorSearch' AND action_name IN {_VS_DATA_PLANE_ACTIONS}
      AND event_date >= {{lo}}"""
VS_AUDIT_SRC = _cached_source("vs_audit", _VS_AUDIT_SQL, USAGE_DAYS, "system.access.audit")

print(f"▸ Querying system.access.audit vectorSearch usage (last {USAGE_DAYS}d) ...")
vs_usage_raw = _spark_rows(f"""
    SELECT CAST(event_date AS STRING)                                  AS usage_date,
           COALESCE(CAST(workspace_id AS STRING), '')                  AS workspace_id,
           request_params['name']                                      AS index_name,
           action_name                                                 AS action,
           COUNT(*)                                                    AS request_count,
           SUM(CASE WHEN CAST(response.status_code AS INT) >= 400
                    THEN 1 ELSE 0 END)                                 AS error_count,
           SUM(CASE WHEN CAST(response.status_code AS INT) = 429
                    THEN 1 ELSE 0 END)                                 AS throttled_count,
           COUNT(DISTINCT user_identity.email)                         AS distinct_callers
    FROM {VS_AUDIT_SRC}
    WHERE service_name = 'vectorSearch'
      AND action_name IN {_VS_DATA_PLANE_ACTIONS}
      AND event_date >= current_date() - INTERVAL {USAGE_DAYS} DAYS
      AND request_params['name'] IS NOT NULL
    GROUP BY 1, 2, 3, 4
""", "Vector Search audit usage")
_n_vs_usage = _write_snapshot(vs_usage_raw, VS_USAGE_SCHEMA, VS_USAGE_TABLE, lambda r: (
    _s(r["usage_date"]), _s(r["workspace_id"]), _s(r["index_name"]), _s(r["action"]),
    _n(r["request_count"]), _n(r["error_count"]), _n(r["distinct_callers"]), now,
    _n(r["throttled_count"]),
))

# COMMAND ----------

# Error classes: 429 (throttling — the endpoint is at capacity) dominates on prod and
# must not be read as "the index is broken", so the page splits errors by status.
print(f"▸ Querying system.access.audit vectorSearch errors by status (last {USAGE_DAYS}d) ...")
vs_errors_raw = _spark_rows(f"""
    SELECT CAST(event_date AS STRING)                  AS usage_date,
           COALESCE(CAST(workspace_id AS STRING), '')  AS workspace_id,
           action_name                                 AS action,
           CAST(response.status_code AS INT)           AS status_code,
           COUNT(*)                                    AS error_count
    FROM {VS_AUDIT_SRC}
    WHERE service_name = 'vectorSearch'
      AND action_name IN {_VS_DATA_PLANE_ACTIONS}
      AND event_date >= current_date() - INTERVAL {USAGE_DAYS} DAYS
      AND CAST(response.status_code AS INT) >= 400
    GROUP BY 1, 2, 3, 4
""", "Vector Search errors by status")
_n_vs_errors = _write_snapshot(vs_errors_raw, VS_ERRORS_SCHEMA, VS_ERRORS_TABLE, lambda r: (
    _s(r["usage_date"]), _s(r["workspace_id"]), _s(r["action"]), _n(r["status_code"]),
    _n(r["error_count"]), now,
))

# COMMAND ----------

# Caller classes. acting_resource_type names app / Genie service principals; when it is
# empty an email identity is a user and anything else (a UUID) is a service principal.
print(f"▸ Querying system.access.audit vectorSearch caller classes (last {USAGE_DAYS}d) ...")
vs_cc_raw = _spark_rows(f"""
    SELECT CAST(event_date AS STRING)                  AS usage_date,
           COALESCE(CAST(workspace_id AS STRING), '')  AS workspace_id,
           CASE
             WHEN identity_metadata.acting_resource_type LIKE '%Genie%' THEN 'Genie'
             WHEN identity_metadata.acting_resource_type LIKE '%Application%' THEN 'App'
             WHEN COALESCE(identity_metadata.acting_resource_type, '') <> '' THEN 'Service principal'
             WHEN user_identity.email LIKE '%@%' THEN 'User'
             ELSE 'Service principal'
           END                                         AS caller_class,
           COUNT(*)                                    AS request_count,
           SUM(CASE WHEN CAST(response.status_code AS INT) >= 400 THEN 1 ELSE 0 END) AS error_count,
           SUM(CASE WHEN CAST(response.status_code AS INT) = 429 THEN 1 ELSE 0 END) AS throttled_count,
           COUNT(DISTINCT user_identity.email)         AS distinct_callers
    FROM {VS_AUDIT_SRC}
    WHERE service_name = 'vectorSearch'
      AND action_name IN {_VS_DATA_PLANE_ACTIONS}
      AND event_date >= current_date() - INTERVAL {USAGE_DAYS} DAYS
    GROUP BY 1, 2, 3
""", "Vector Search caller classes")
_n_vs_cc = _write_snapshot(vs_cc_raw, VS_CALLER_CLASS_SCHEMA, VS_CALLER_CLASS_TABLE, lambda r: (
    _s(r["usage_date"]), _s(r["workspace_id"]), _s(r["caller_class"]),
    _n(r["request_count"]), _n(r["error_count"]), _n(r["throttled_count"]),
    _n(r["distinct_callers"]), now,
))

# COMMAND ----------

# Top callers per index over the usage window (drilldown). Capped per index.
print(f"▸ Querying system.access.audit top callers per index (last {USAGE_DAYS}d) ...")
vs_callers_raw = _spark_rows(f"""
    WITH agg AS (
        SELECT COALESCE(CAST(workspace_id AS STRING), '')              AS workspace_id,
               request_params['name']                                  AS index_name,
               COALESCE(user_identity.email, 'unknown')                AS caller,
               COUNT(*)                                                AS request_count,
               SUM(CASE WHEN CAST(response.status_code AS INT) >= 400
                        THEN 1 ELSE 0 END)                             AS error_count,
               CAST(MAX(event_time) AS STRING)                         AS last_seen
        FROM {VS_AUDIT_SRC}
        WHERE service_name = 'vectorSearch'
          AND action_name IN {_VS_DATA_PLANE_ACTIONS}
          AND event_date >= current_date() - INTERVAL {USAGE_DAYS} DAYS
          AND request_params['name'] IS NOT NULL
        GROUP BY 1, 2, 3
    )
    SELECT workspace_id, index_name, caller, request_count, error_count, last_seen
    FROM (
        SELECT agg.*,
               ROW_NUMBER() OVER (PARTITION BY workspace_id, index_name
                                  ORDER BY request_count DESC) AS rn
        FROM agg
    ) ranked
    WHERE rn <= {VS_CALLERS_PER_INDEX}
""", "Vector Search top callers")
_n_vs_callers = _write_snapshot(vs_callers_raw, VS_CALLERS_SCHEMA, VS_CALLERS_TABLE, lambda r: (
    _s(r["workspace_id"]), _s(r["index_name"]), _s(r["caller"]),
    _n(r["request_count"]), _n(r["error_count"]), _s(r["last_seen"]), now,
))

# COMMAND ----------

# Lakebase system tables (database_gauges, wait_event_counters) leave workspace_id NULL,
# so the workspace is derived from LAKEBASE billing: each project_id maps to exactly one
# workspace there (checked on prod). Projects with no billing in 90d get '' and are
# only visible to account admins (fail closed in the app).
LB_PROJECT_WS_CTE = """
    project_ws AS (
        SELECT usage_metadata.project_id                AS project_id,
               CAST(MAX(workspace_id) AS STRING)        AS workspace_id
        FROM system.billing.usage
        WHERE billing_origin_product = 'LAKEBASE'
          AND usage_metadata.project_id IS NOT NULL
          AND usage_date >= current_date() - INTERVAL 90 DAYS
        GROUP BY usage_metadata.project_id
    )"""

LB_TOP_QUERIES_PER_WORKSPACE = 25

# COMMAND ----------

# Heaviest statements: pg_stat_statements_counters rows are per-interval deltas too.
print(f"▸ Querying system.lakebase.pg_stat_statements_counters (last {WAIT_DAYS}d) ...")
lb_top_q_raw = _spark_rows(f"""
    WITH {LB_PROJECT_WS_CTE},
    agg AS (
        SELECT COALESCE(NULLIF(CAST(q.workspace_id AS STRING), ''), pw.workspace_id, '') AS workspace_id,
               COALESCE(q.project_id, '')   AS project_id,
               COALESCE(MAX(q.project_name), '') AS project_name,
               COALESCE(q.branch_name, '')  AS branch_name,
               COALESCE(CAST(q.dbid AS STRING), '') AS dbid,
               CAST(q.queryid AS STRING)    AS queryid,
               SUBSTRING(MAX(q.query), 1, 500) AS query,
               SUM(COALESCE(q.calls, 0))           AS calls,
               SUM(COALESCE(q.total_exec_time, 0)) AS total_exec_ms,
               SUM(COALESCE(q.rows, 0))            AS rows
        FROM system.lakebase.pg_stat_statements_counters q
        LEFT JOIN project_ws pw ON pw.project_id = q.project_id
        WHERE q.ts >= current_timestamp() - INTERVAL {WAIT_DAYS} DAYS
          AND COALESCE(q.toplevel, true)
        GROUP BY 1, 2, 4, 5, 6
    )
    SELECT * FROM (
        SELECT agg.*, ROW_NUMBER() OVER (PARTITION BY workspace_id ORDER BY total_exec_ms DESC) AS rn
        FROM agg
    ) ranked
    WHERE rn <= {LB_TOP_QUERIES_PER_WORKSPACE}
""", "Lakebase top queries")
_n_lb_top_q = _write_snapshot(lb_top_q_raw, LB_TOP_QUERIES_SCHEMA, LB_TOP_QUERIES_TABLE, lambda r: (
    _s(r["workspace_id"]), _s(r["project_id"]), _s(r["project_name"]), _s(r["branch_name"]),
    _s(r["dbid"]), _s(r["queryid"]), _s(r["query"]), _n(r["calls"]), _f(r["total_exec_ms"]),
    _n(r["rows"]), now,
))

# COMMAND ----------

# Lakebase cost per project/branch, pre-aggregated for fixed windows. A day grain is
# far too large to mirror on big accounts (~1.08M rows / 90d on the FE account) and the
# app only ever shows a window total, so store one row per (window, workspace,
# project, branch) — ~36k rows there. Same list-price join as the KB billing block
# above. Rows without a project_id (serverless SKUs mis-tagged LAKEBASE) are excluded
# here — they stay in kb_billing_daily for the product total.
LB_COST_WINDOWS = sorted({7, 30, LB_COST_DAYS})
print(f"▸ Querying system.billing.usage LAKEBASE cost by project (windows {LB_COST_WINDOWS}d) ...")
lb_cost_raw = _spark_rows(f"""
    WITH daily AS (
        SELECT u.usage_date,
               COALESCE(CAST(u.workspace_id AS STRING), '')              AS workspace_id,
               u.usage_metadata.project_id                               AS project_id,
               COALESCE(u.usage_metadata.branch_id, '')                  AS branch_id,
               SUM(u.usage_quantity)                                     AS dbus,
               SUM(u.usage_quantity *
                   COALESCE(lp.pricing.effective_list.default, lp.pricing.default)) AS cost
        FROM system.billing.usage u
        LEFT JOIN system.billing.list_prices lp
            ON u.sku_name = lp.sku_name AND u.cloud = lp.cloud
            AND u.usage_unit = lp.usage_unit AND lp.price_end_time IS NULL
        WHERE u.billing_origin_product = 'LAKEBASE'
          AND u.usage_metadata.project_id IS NOT NULL
          AND u.usage_date >= current_date() - INTERVAL {max(LB_COST_WINDOWS)} DAYS
        GROUP BY 1, 2, 3, 4
    )
    SELECT w.window_days, d.workspace_id, d.project_id, d.branch_id,
           ROUND(SUM(d.dbus), 4) AS total_dbus,
           ROUND(SUM(d.cost), 4) AS total_cost_usd
    FROM daily d
    CROSS JOIN (SELECT explode(array({", ".join(str(x) for x in LB_COST_WINDOWS)})) AS window_days) w
    WHERE d.usage_date >= current_date() - make_interval(0, 0, 0, w.window_days)
    GROUP BY 1, 2, 3, 4
""", "Lakebase cost by project")
_n_lb_cost = _write_snapshot(lb_cost_raw, LB_COST_PROJECT_SCHEMA, LB_COST_PROJECT_TABLE, lambda r: (
    int(r["window_days"]), _s(r["workspace_id"]), _s(r["project_id"]), _s(r["branch_id"]),
    _f(r["total_dbus"]), _f(r["total_cost_usd"]), now,
))

# COMMAND ----------

# MAGIC %md
# MAGIC ## Lakebase databases registered in Unity Catalog (metastore-wide)
# MAGIC Each registered database is a `MANAGED_ONLINE_CATALOG` whose properties name its
# MAGIC project, branch and **workspace** — the only account-wide Lakebase inventory
# MAGIC available (the Lakebase list APIs are workspace-scoped). Unregistered databases
# MAGIC in other workspaces aren't visible here.

# COMMAND ----------

LB_UC_CATALOGS_TABLE = f"{CATALOG}.{SCHEMA}.lakebase_uc_catalogs"
LB_UC_CATALOGS_SCHEMA = StructType([
    StructField("catalog_name", StringType(), False),
    StructField("owner", StringType(), True),
    StructField("database_name", StringType(), True),
    StructField("project_id", StringType(), True),    # project / instance uid
    StructField("branch_id", StringType(), True),
    StructField("workspace_id", StringType(), True),
    StructField("comment", StringType(), True),
    StructField("discovered_at", TimestampType(), False),
])


def _discover_lakebase_uc_catalogs():
    """Rows for every Lakebase-backed catalog the run-as identity can list, or None on failure."""
    try:
        out = []
        for c in w.catalogs.list(include_browse=True):
            ctype = getattr(c.catalog_type, "value", c.catalog_type)
            if ctype != "MANAGED_ONLINE_CATALOG":
                continue
            props, opts = c.properties or {}, c.options or {}
            out.append({
                "catalog_name": c.name,
                "owner": c.owner,
                "database_name": opts.get("database"),
                "project_id": props.get("database_project_id") or props.get("database_instance_id"),
                "branch_id": props.get("database_branch_id"),
                "workspace_id": props.get("workspace_id"),
                "comment": c.comment,
            })
        return out
    except Exception as exc:
        print(f"  ⚠️  Lakebase UC catalog discovery failed: {str(exc)[:300]}")
        return None


_lb_uc = _discover_lakebase_uc_catalogs()
_n_lb_uc = _write_snapshot(_lb_uc, LB_UC_CATALOGS_SCHEMA, LB_UC_CATALOGS_TABLE, lambda r: (
    r["catalog_name"], _s(r["owner"]), _s(r["database_name"]), _s(r["project_id"]),
    _s(r["branch_id"]), _s(r["workspace_id"]), _s(r["comment"]), now))

# COMMAND ----------

# The Lakebase daily roll-ups run LAST, on the SQL warehouse. While the notebook waits
# on the warehouse its serverless compute releases idle executors, and the next Spark
# step that needs them waited 1-3 min to get them back (that stall hit the health
# write, the errors write, a trivial SELECT, then the top-queries scan as each one was
# moved). With all Spark work done before this block, nothing waits for executors.

# Lakebase connections + database size, per project/branch/endpoint per day.
# gauges are sampled per compute; sum across databases and computes per sample,
# then take avg/max of that per-sample total over the day.
LBH_WINDOW = _daily_window(LB_HEALTH_TABLE, LB_HEALTH_DAYS)
print(f"▸ Querying system.lakebase.database_gauges health ({LBH_WINDOW[0]}, last {LB_HEALTH_DAYS}d) ...")
_LBH_SQL = f"""
    WITH {LB_PROJECT_WS_CTE},
    per_sample AS (
        SELECT CAST(g.ts AS DATE)                                                       AS usage_date,
               COALESCE(NULLIF(CAST(g.workspace_id AS STRING), ''), pw.workspace_id, '') AS workspace_id,
               COALESCE(g.project_id, '')                                               AS project_id,
               COALESCE(g.project_name, '')                                             AS project_name,
               COALESCE(g.branch_id, '')                                                AS branch_id,
               COALESCE(g.branch_name, '')                                              AS branch_name,
               COALESCE(g.endpoint_id, '')                                              AS endpoint_id,
               COALESCE(g.endpoint_name, '')                                            AS endpoint_name,
               g.ts                                                                     AS ts,
               SUM(COALESCE(g.numbackends, 0))                                          AS conns,
               SUM(COALESCE(g.size, 0))                                                 AS db_bytes
        FROM system.lakebase.database_gauges g
        LEFT JOIN project_ws pw ON pw.project_id = g.project_id
        WHERE g.ts >= {LBH_WINDOW[1]}
        GROUP BY 1, 2, 3, 4, 5, 6, 7, 8, 9
    )
    SELECT CAST(usage_date AS STRING)     AS usage_date,
           workspace_id, project_id, project_name, branch_id, branch_name,
           endpoint_id, endpoint_name,
           ROUND(AVG(conns), 2)           AS avg_connections,
           MAX(conns)                     AS max_connections,
           MAX(db_bytes)                  AS max_db_size_bytes
    FROM per_sample
    GROUP BY 1, 2, 3, 4, 5, 6, 7, 8
"""
_n_lb_health = _warehouse_write_daily(LB_HEALTH_TABLE, LB_HEALTH_SCHEMA, _LBH_SQL, LBH_WINDOW, LB_HEALTH_DAYS, "Lakebase health gauges")
if _n_lb_health is None:
    lb_health_raw = _warehouse_rows(_LBH_SQL, "Lakebase health gauges")
    _n_lb_health = _write_daily(lb_health_raw, LB_HEALTH_SCHEMA, LB_HEALTH_TABLE, lambda r: (
        _s(r["usage_date"]), _s(r["workspace_id"]), _s(r["project_id"]), _s(r["project_name"]),
        _s(r["branch_id"]), _s(r["branch_name"]), _s(r["endpoint_id"]), _s(r["endpoint_name"]),
        _f(r["avg_connections"]), _n(r["max_connections"]), _n(r["max_db_size_bytes"]), now,
    ), LBH_WINDOW, LB_HEALTH_DAYS)

# COMMAND ----------

# Lakebase wait events. wait_event_counters rows are per-interval deltas
# (previous_ts → ts), so SUM over the window is the true total. Top N per workspace.
print(f"▸ Querying system.lakebase.wait_event_counters (last {WAIT_DAYS}d) ...")
_LBW_SQL = f"""
    WITH {LB_PROJECT_WS_CTE},
    agg AS (
        SELECT COALESCE(NULLIF(CAST(w.workspace_id AS STRING), ''), pw.workspace_id, '') AS workspace_id,
               COALESCE(w.project_id, '')                   AS project_id,
               COALESCE(w.project_name, '')                 AS project_name,
               COALESCE(w.branch_name, '')                  AS branch_name,
               COALESCE(w.wait_class_name, 'unknown')       AS wait_class_name,
               COALESCE(w.wait_event_name, 'unknown')       AS wait_event_name,
               SUM(COALESCE(w.wait_event_count, 0))         AS wait_event_count,
               SUM(COALESCE(w.wait_event_time, 0))          AS wait_event_time
        FROM system.lakebase.wait_event_counters w
        LEFT JOIN project_ws pw ON pw.project_id = w.project_id
        WHERE w.ts >= current_timestamp() - INTERVAL {WAIT_DAYS} DAYS
        GROUP BY 1, 2, 3, 4, 5, 6
    )
    SELECT workspace_id, project_id, project_name, branch_name, wait_class_name,
           wait_event_name, wait_event_count, wait_event_time
    FROM (
        SELECT agg.*,
               ROW_NUMBER() OVER (PARTITION BY workspace_id
                                  ORDER BY wait_event_time DESC) AS rn
        FROM agg
    ) ranked
    WHERE rn <= {LB_WAITS_PER_WORKSPACE}
"""
_n_lb_wait = _warehouse_overwrite(LB_WAIT_TABLE, LB_WAIT_SCHEMA, _LBW_SQL, "Lakebase wait events")
if _n_lb_wait is None:
    lb_wait_raw = _warehouse_rows(_LBW_SQL, "Lakebase wait events")
    _n_lb_wait = _write_snapshot(lb_wait_raw, LB_WAIT_SCHEMA, LB_WAIT_TABLE, lambda r: (
        _s(r["workspace_id"]), _s(r["project_id"]), _s(r["project_name"]), _s(r["branch_name"]),
        _s(r["wait_class_name"]), _s(r["wait_event_name"]),
        _n(r["wait_event_count"]), _f(r["wait_event_time"]), now,
    ))

# COMMAND ----------

# Session and transaction health. database_counters / compute_counters rows are
# per-interval deltas (previous_ts → ts, ~30 s), so SUM per day is the day's total.
LBS_WINDOW = _daily_window(LB_SESSION_TABLE, LB_HEALTH_DAYS)
print(f"▸ Querying system.lakebase.database_counters + compute_counters ({LBS_WINDOW[0]}, last {LB_HEALTH_DAYS}d) ...")
_LBS_SQL = f"""
    WITH {LB_PROJECT_WS_CTE},
    dbc AS (
        SELECT CAST(c.ts AS DATE) AS usage_date, c.project_id, COALESCE(c.branch_id, '') AS branch_id,
               MAX(NULLIF(CAST(c.workspace_id AS STRING), '')) AS workspace_id,
               MAX(c.project_name) AS project_name, MAX(c.branch_name) AS branch_name,
               SUM(COALESCE(c.xact_commit, 0))          AS xact_commit,
               SUM(COALESCE(c.xact_rollback, 0))        AS xact_rollback,
               SUM(COALESCE(c.deadlocks, 0))            AS deadlocks,
               SUM(COALESCE(c.sessions_established, 0)) AS sessions_established,
               SUM(COALESCE(c.sessions_fatal, 0))       AS sessions_fatal,
               SUM(COALESCE(c.sessions_killed, 0))      AS sessions_killed,
               SUM(COALESCE(c.sessions_abandoned, 0))   AS sessions_abandoned
        FROM system.lakebase.database_counters c
        WHERE c.ts >= {LBS_WINDOW[1]}
        GROUP BY 1, 2, 3
    ),
    cc AS (
        SELECT CAST(k.ts AS DATE) AS usage_date, k.project_id, COALESCE(k.branch_id, '') AS branch_id,
               SUM(COALESCE(k.host_cpu_seconds, 0))                AS cpu_seconds,
               SUM(COALESCE(k.backpressure_throttling_seconds, 0)) AS backpressure_seconds
        FROM system.lakebase.compute_counters k
        WHERE k.ts >= {LBS_WINDOW[1]}
        GROUP BY 1, 2, 3
    )
    SELECT CAST(d.usage_date AS STRING) AS usage_date,
           COALESCE(d.workspace_id, pw.workspace_id, '') AS workspace_id,
           COALESCE(d.project_id, '') AS project_id, COALESCE(d.project_name, '') AS project_name,
           d.branch_id, COALESCE(d.branch_name, '') AS branch_name,
           d.xact_commit, d.xact_rollback, d.deadlocks, d.sessions_established, d.sessions_fatal,
           d.sessions_killed, d.sessions_abandoned,
           ROUND(COALESCE(cc.cpu_seconds, 0), 2) AS cpu_seconds,
           ROUND(COALESCE(cc.backpressure_seconds, 0), 2) AS backpressure_seconds
    FROM dbc d
    LEFT JOIN cc ON cc.usage_date = d.usage_date AND cc.project_id = d.project_id AND cc.branch_id = d.branch_id
    LEFT JOIN project_ws pw ON pw.project_id = d.project_id
"""
_n_lb_session = _warehouse_write_daily(LB_SESSION_TABLE, LB_SESSION_SCHEMA, _LBS_SQL, LBS_WINDOW, LB_HEALTH_DAYS, "Lakebase session health")
if _n_lb_session is None:
    lb_session_raw = _warehouse_rows(_LBS_SQL, "Lakebase session health")
    _n_lb_session = _write_daily(lb_session_raw, LB_SESSION_SCHEMA, LB_SESSION_TABLE, lambda r: (
        _s(r["usage_date"]), _s(r["workspace_id"]), _s(r["project_id"]), _s(r["project_name"]),
        _s(r["branch_id"]), _s(r["branch_name"]),
        _n(r["xact_commit"]), _n(r["xact_rollback"]), _n(r["deadlocks"]), _n(r["sessions_established"]),
        _n(r["sessions_fatal"]), _n(r["sessions_killed"]), _n(r["sessions_abandoned"]),
        _f(r["cpu_seconds"]), _f(r["backpressure_seconds"]), now,
    ), LBS_WINDOW, LB_HEALTH_DAYS)

# COMMAND ----------

# Postgres errors by SQLSTATE (ERROR / FATAL / PANIC). One sample message per group.
LBE_WINDOW = _daily_window(LB_ERRORS_TABLE, WAIT_DAYS)
print(f"▸ Querying system.lakebase.postgres_logs errors ({LBE_WINDOW[0]}, last {WAIT_DAYS}d) ...")
_LBE_SQL = f"""
    WITH {LB_PROJECT_WS_CTE}
    SELECT CAST(CAST(l.ts AS DATE) AS STRING)                                         AS usage_date,
           COALESCE(NULLIF(CAST(l.workspace_id AS STRING), ''), pw.workspace_id, '')  AS workspace_id,
           COALESCE(l.project_id, '')                                                 AS project_id,
           COALESCE(MAX(l.project_name), '')                                          AS project_name,
           COALESCE(l.branch_name, '')                                                AS branch_name,
           l.severity                                                                 AS severity,
           COALESCE(l.sqlstate, '')                                                   AS sqlstate,
           COUNT(*)                                                                   AS error_count,
           SUBSTRING(MAX(l.message), 1, 300)                                          AS sample_message
    FROM system.lakebase.postgres_logs l
    LEFT JOIN project_ws pw ON pw.project_id = l.project_id
    WHERE l.ts >= {LBE_WINDOW[1]}
      AND l.severity IN ('ERROR', 'FATAL', 'PANIC')
    GROUP BY 1, 2, 3, 5, 6, 7
"""
_n_lb_errors = _warehouse_write_daily(LB_ERRORS_TABLE, LB_ERRORS_SCHEMA, _LBE_SQL, LBE_WINDOW, WAIT_DAYS, "Lakebase postgres errors")
if _n_lb_errors is None:
    lb_errors_raw = _warehouse_rows(_LBE_SQL, "Lakebase postgres errors")
    _n_lb_errors = _write_daily(lb_errors_raw, LB_ERRORS_SCHEMA, LB_ERRORS_TABLE, lambda r: (
        _s(r["usage_date"]), _s(r["workspace_id"]), _s(r["project_id"]), _s(r["project_name"]),
        _s(r["branch_name"]), _s(r["severity"]), _s(r["sqlstate"]), _n(r["error_count"]),
        _s(r["sample_message"]), now,
    ), LBE_WINDOW, WAIT_DAYS)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Summary

# COMMAND ----------

result = {
    "status": "success",
    "vector_search_endpoints": len(vs_endpoints),
    "vector_search_indexes": len(vs_indexes),
    "lakebase_instances": len(lb_instances),
    "kb_billing_rows": len(all_billing_rows),
    "kb_billing_mode": KB_MODE_WRITTEN,
    "cache_seconds": CACHE_SECONDS,
    "kb_billing_cutoff": KB_CUTOFF,
    "vs_index_usage_rows": _n_vs_usage,
    "vs_index_caller_rows": _n_vs_callers,
    "vs_error_rows": _n_vs_errors,
    "vs_caller_class_rows": _n_vs_cc,
    "lakebase_session_rows": _n_lb_session,
    "lakebase_error_rows": _n_lb_errors,
    "lakebase_top_query_rows": _n_lb_top_q,
    "lakebase_health_rows": _n_lb_health,
    "lakebase_wait_event_rows": _n_lb_wait,
    "lakebase_cost_by_project_rows": _n_lb_cost,
    "lakebase_uc_catalog_rows": _n_lb_uc,
    "kept_previous": _KEPT_PREVIOUS,
    "discovered_at": now.isoformat(),
}
print(json.dumps(result, indent=2))
dbutils.notebook.exit(json.dumps(result))

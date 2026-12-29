# Databricks notebook source
# MAGIC %md
# MAGIC # Discover UC-stored MLflow Traces (Tier 2b)
# MAGIC
# MAGIC Discovery routes by table-name suffix over `system.information_schema.tables`.
# MAGIC The two MLflow trace storage formats produce distinctive table-name
# MAGIC patterns (`*_otel_spans` and `trace_logs_*`), so suffix routing is
# MAGIC reliable. Pure schema-based scanning over `information_schema.columns`
# MAGIC is exhaustive in theory but too slow at metastore scale, and per-table
# MAGIC `DESCRIBE` calls also blow up the run time. The data-query paths are
# MAGIC tolerant of column variations, so a name-matching table with an unexpected
# MAGIC schema is reported as an error and skipped, not a crash.
# MAGIC
# MAGIC Two shapes recognized today:
# MAGIC
# MAGIC   - **OTel spans (row per span)** — `<prefix>_otel_spans` Delta tables
# MAGIC     produced by MLflow 3.11+ with `trace_location=UnityCatalog(...)`.
# MAGIC     Columns include `trace_id`, `span_id`, `start_time_unix_nano`.
# MAGIC
# MAGIC   - **Row per trace** — `trace_logs_<experiment_id>` Delta tables
# MAGIC     produced by Databricks-native MLflow UC trace storage. Columns
# MAGIC     include `trace_id`, `spans` (ARRAY), `request_time`, `request`,
# MAGIC     `response`, `assessments`, etc.
# MAGIC
# MAGIC Adding a new format = add one name pattern + extend the shape verifier.
# MAGIC UC governance is the only auth boundary — no per-workspace API calls,
# MAGIC no SP-on-each-workspace setup. Writes to Delta tables
# MAGIC `observability_traces_uc_otel` (summary) and
# MAGIC `observability_trace_details_uc_otel` (full span data) which the sync
# MAGIC workflow upserts into the shared Lakebase cache.

# COMMAND ----------

# Dependencies come from the job's `default` environment (databricks.yml): databricks-sdk>=0.172,
# httpx, psycopg2-binary, requests, mlflow. Installing them here again (%pip + restartPython)
# cost ~1 min per task. For an interactive run, attach that environment or %pip install them.

# COMMAND ----------

import json
import re
import os
from datetime import datetime, timedelta, timezone
from typing import Any, Dict, List, Optional, Tuple

from pyspark.sql import functions as F
from pyspark.sql import SparkSession
from pyspark.sql.types import (
    StructType, StructField, StringType, LongType, TimestampType, DoubleType, DateType,
)

spark = SparkSession.builder.getOrCreate()
_NUMERIC = re.compile(r"^[0-9]{1,30}$")  # MLflow experiment ids

# COMMAND ----------

dbutils.widgets.text("catalog", "", "Unity Catalog name (Delta target)")
dbutils.widgets.text("schema", "", "Schema name (Delta target)")
dbutils.widgets.text("trace_retention_days", "90", "Trace retention window (days)")
dbutils.widgets.text("max_traces_per_table", "1000",
                     "Cap on traces pulled per source table per run (prevents runaway).")

CATALOG = dbutils.widgets.get("catalog")
SCHEMA = dbutils.widgets.get("schema")

try:
    RETENTION_DAYS = max(1, int(dbutils.widgets.get("trace_retention_days") or "90"))
except ValueError:
    RETENTION_DAYS = 90

try:
    MAX_TRACES_PER_TABLE = max(10, int(dbutils.widgets.get("max_traces_per_table") or "1000"))
except ValueError:
    MAX_TRACES_PER_TABLE = 1000

NOW = datetime.now(timezone.utc)
RETENTION_CUTOFF_NS = int((NOW - timedelta(days=RETENTION_DAYS)).timestamp() * 1_000_000_000)
RETENTION_CUTOFF_TS = (NOW - timedelta(days=RETENTION_DAYS))

if not CATALOG or not SCHEMA:
    raise ValueError(f"catalog and schema required (got {CATALOG!r}, {SCHEMA!r})")

TRACES_TABLE = f"{CATALOG}.{SCHEMA}.observability_traces_uc_otel"
DETAILS_TABLE = f"{CATALOG}.{SCHEMA}.observability_trace_details_uc_otel"
TOOL_USAGE_TABLE = f"{CATALOG}.{SCHEMA}.agent_tool_usage"
# Exact trace counts per source table, workspace and day over the whole retention window.
# The trace list above keeps only the newest MAX_TRACES_PER_TABLE per table (with full
# span detail), so counts taken from it stop at the cap on busy tables.
TRACE_DAILY_TABLE = f"{CATALOG}.{SCHEMA}.observability_trace_daily_uc"
EVAL_SCORES_TABLE = f"{CATALOG}.{SCHEMA}.agent_eval_scores"
AI_AUDIT_SUMMARY_TABLE = f"{CATALOG}.{SCHEMA}.ai_audit_summary"
AI_AUDIT_RECENT_TABLE = f"{CATALOG}.{SCHEMA}.ai_audit_recent"

print(f"Trace summary target: {TRACES_TABLE}")
print(f"Trace detail target:  {DETAILS_TABLE}")
print(f"Tool usage target:    {TOOL_USAGE_TABLE}")
print(f"Eval scores target:   {EVAL_SCORES_TABLE}")
print(f"AI audit targets:     {AI_AUDIT_SUMMARY_TABLE}, {AI_AUDIT_RECENT_TABLE}")
print(f"Retention: {RETENTION_DAYS} days")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Delta schemas (shared with REST-discovered defaults)

# COMMAND ----------

TRACES_SCHEMA = StructType([
    StructField("request_id", StringType(), False),
    StructField("workspace_id", StringType(), False),
    StructField("experiment_id", StringType(), True),
    StructField("trace_name", StringType(), True),
    StructField("state", StringType(), True),
    StructField("request_time", StringType(), True),
    StructField("execution_duration", LongType(), True),
    StructField("model_id", StringType(), True),
    StructField("session_id", StringType(), True),
    StructField("trace_user", StringType(), True),
    StructField("source", StringType(), True),
    StructField("tags", StringType(), True),
    StructField("data_source", StringType(), True),
    StructField("discovered_at", TimestampType(), False),
])

DETAILS_SCHEMA = StructType([
    StructField("workspace_id",  StringType(), False),
    StructField("request_id",    StringType(), False),
    StructField("experiment_id", StringType(), True),
    StructField("trace_info",    StringType(), True),
    StructField("trace_data",    StringType(), True),
    StructField("request_raw",   StringType(), True),
    StructField("response_raw",  StringType(), True),
    StructField("size_bytes",    LongType(),   True),
    StructField("source_type",   StringType(), True),
    StructField("cached_at",     TimestampType(), False),
])

# Agent tool/asset usage: TOOL + RETRIEVER spans rolled up per experiment. Answers
# "what UC functions / vector indexes does this agent's traces touch". One row per
# (experiment_id, tool_name, span_type). Grain is EXPERIMENT (agent traces live under
# an experiment); the app has no experiment→discovered-agent mapping yet.
TRACE_DAILY_SCHEMA = StructType([
    StructField("source_table",    StringType(), False),
    StructField("usage_date",      DateType(),   False),
    StructField("workspace_id",    StringType(), False),
    StructField("experiment_id",   StringType(), False),
    StructField("data_source",     StringType(), False),   # uc_otel | uc_trace_logs
    StructField("traces",          LongType(),   False),
    StructField("errors",          LongType(),   False),
    StructField("duration_ms_sum", LongType(),   True),
    StructField("timed_traces",    LongType(),   True),    # traces with a duration
    StructField("discovered_at",   TimestampType(), False),
])

TOOL_USAGE_SCHEMA = StructType([
    StructField("experiment_id", StringType(), True),
    StructField("tool_name",     StringType(), False),
    StructField("span_type",     StringType(), False),   # TOOL | RETRIEVER
    StructField("call_count",    LongType(),   True),
    StructField("trace_count",   LongType(),   True),
    StructField("error_count",   LongType(),   True),     # spans with status_code != OK
    StructField("total_latency_ms", DoubleType(), True),  # summed span duration (for avg = /call_count)
    StructField("last_seen",     StringType(), True),
    StructField("discovered_at", TimestampType(), False),
])

# Agent eval scores (F7): MLflow-3 online-eval / labeled assessments rolled up per
# experiment. Each trace's `assessments` array holds one entry per scorer
# (LLM judge or human). One row per (experiment_id, scorer_name, source_type)
# with pass/fail counts + pass_rate for yes/no verdicts. Same EXPERIMENT grain
# as tool usage (no experiment→discovered-agent mapping yet).
EVAL_SCORES_SCHEMA = StructType([
    StructField("experiment_id",    StringType(), True),
    StructField("scorer_name",      StringType(), False),   # e.g. safety, relevance_to_query
    StructField("source_type",      StringType(), True),    # LLM_JUDGE | HUMAN | CODE
    StructField("assessment_count", LongType(),   True),
    StructField("pass_count",       LongType(),   True),
    StructField("fail_count",       LongType(),   True),
    StructField("pass_rate",        DoubleType(), True),     # pass/(pass+fail); null if no yes/no verdicts
    StructField("last_seen",        StringType(), True),
    StructField("discovered_at",    TimestampType(), False),
])

# AI audit trail (#8) — governed AI activity from system.access.audit, restricted
# to AI-related service_names. Two tables: a per-(service, action) SUMMARY rollup
# and a capped RECENT-events feed. Metastore/account-wide (audit is account-level).
AI_AUDIT_SERVICES = [
    "agents", "agentFramework", "agentEvaluation", "supervisorAgent", "supervisor_agent",
    "mlflowExperiment", "mlflowTrace", "mlflowAcledArtifact", "modelRegistry",
    "genie", "genieChat", "aibiGenie", "mcpService", "vectorSearch",
    "aiGateway", "aiGatewaySkills",
]
AI_AUDIT_SUMMARY_SCHEMA = StructType([
    StructField("service_name",  StringType(), False),
    StructField("action_name",   StringType(), False),
    StructField("event_count",   LongType(),   True),
    StructField("actor_count",   LongType(),   True),
    StructField("error_count",   LongType(),   True),   # response.status_code >= 400
    StructField("workspace_count", LongType(), True),
    StructField("last_seen",     StringType(), True),
    StructField("discovered_at", TimestampType(), False),
])
AI_AUDIT_RECENT_SCHEMA = StructType([
    StructField("event_time",    StringType(), True),
    StructField("service_name",  StringType(), True),
    StructField("action_name",   StringType(), True),
    StructField("actor",         StringType(), True),
    StructField("status_code",   LongType(),   True),
    StructField("workspace_id",  StringType(), True),
    StructField("discovered_at", TimestampType(), False),
])

# COMMAND ----------

# MAGIC %md
# MAGIC ## Schema-based discovery

# COMMAND ----------

# Discovery: name patterns over `system.information_schema.tables`.
# The two patterns are distinctive enough that we can route to the right
# normalizer based on suffix alone — no per-table column lookup needed.
# The data queries themselves are tolerant of column variations (try-fallback
# in the trace_logs path), so a table that matches the name pattern but has
# an unexpected schema will be reported as an error and skipped, not crash
# the run.

print("▸ Scanning system.information_schema.tables for trace-shaped tables ...")

candidate_rows = spark.sql("""
    SELECT table_catalog, table_schema, table_name
    FROM system.information_schema.tables
    WHERE (table_name LIKE '%\\_otel\\_spans' ESCAPE '\\\\'
        OR table_name LIKE 'trace\\_logs\\_%' ESCAPE '\\\\')
      AND table_type IN ('MANAGED', 'EXTERNAL')
    ORDER BY table_catalog, table_schema, table_name
""").collect()

print(f"  candidate tables (by name): {len(candidate_rows)}")

otel_tables: List[Tuple[str, str, str]] = []
trace_log_tables: List[Tuple[str, str, str]] = []

for r in candidate_rows:
    cat, sch, tbl = r["table_catalog"], r["table_schema"], r["table_name"]
    if tbl.endswith("_otel_spans"):
        otel_tables.append((cat, sch, tbl))
    elif tbl.startswith("trace_logs_"):
        trace_log_tables.append((cat, sch, tbl))

print(f"  ✅ OTel-spans-shape tables:    {len(otel_tables)}")
for t in otel_tables: print(f"     - {t[0]}.{t[1]}.{t[2]}")
print(f"  ✅ row-per-trace-shape tables: {len(trace_log_tables)}")
for t in trace_log_tables: print(f"     - {t[0]}.{t[1]}.{t[2]}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Process OTel-shape tables (row per span → group into traces)

# COMMAND ----------

all_trace_rows: List[tuple] = []
all_detail_rows: List[tuple] = []
per_table_stats: List[Dict[str, Any]] = []


def _classify_perm_error(msg: str) -> bool:
    return any(s in msg for s in (
        "INSUFFICIENT_PERMISSIONS",
        "PERMISSION_DENIED",
        "UnauthorizedAccessException",
        "USE CATALOG",
        "USE SCHEMA",
    ))


# One Spark query per OTel table. They used to run one after another (~6.5 s each, 76
# tables → ~8 min, most returning 0 new traces); they are independent, so run them on a
# small thread pool (Spark accepts concurrent queries from threads) and merge the results
# in the original table order — same rows, same output as the sequential loop.
OTEL_WORKERS = 8


# Where a span says which workspace it came from: Databricks Apps telemetry sets the
# resource attribute workspace.id; Unity Gateway spans carry a workspace_id attribute.
# Read through a JSON string, not the VARIANT path functions: on the job's serverless
# Photon those fail to compile in this query (PHOTON_EXPR_COMPILATION_FAILED). Tables on
# the older OTel schema have map<string,string> attributes instead, hence the second form.
_OTEL_WS_EXPRS = [
    """COALESCE(get_json_object(CAST(s.resource.attributes AS STRING), "$['workspace.id']"),
                get_json_object(CAST(s.attributes AS STRING), '$.workspace_id'),
                get_json_object(CAST(s.attributes AS STRING), "$['workspace.id']"))""",
    """COALESCE(element_at(s.resource.attributes, 'workspace.id'),
                element_at(s.attributes, 'workspace_id'),
                element_at(s.attributes, 'workspace.id'))""",
]
_NO_WS_EXPR = "CAST(NULL AS STRING)"


def _otel_daily(full: str, label: str, ws_expr: str) -> List[tuple]:
    """Exact per-day trace counts for one OTel table over the retention window: one row
    per (day, workspace). A trace is dated by its earliest span; state and duration come
    from its root span."""
    rows = spark.sql(f"""
        SELECT CAST(timestamp_millis(first_ns DIV 1000000) AS DATE) AS usage_date,
               COALESCE(ws, '')     AS workspace_id,
               COUNT(*)             AS traces,
               SUM(is_error)        AS errors,
               SUM(dur_ms)          AS duration_ms_sum,
               COUNT(dur_ms)        AS timed_traces
        FROM (
          SELECT s.trace_id,
                 MIN(s.start_time_unix_nano) AS first_ns,
                 MAX(CASE WHEN s.parent_span_id IS NULL OR s.parent_span_id = ''
                          THEN (s.end_time_unix_nano - s.start_time_unix_nano) DIV 1000000 END) AS dur_ms,
                 MAX(CASE WHEN (s.parent_span_id IS NULL OR s.parent_span_id = '')
                           AND upper(COALESCE(s.status.code, '')) IN ('ERROR', 'STATUS_CODE_ERROR', '2')
                          THEN 1 ELSE 0 END) AS is_error,
                 MAX({ws_expr}) AS ws
          FROM {full} s
          WHERE s.start_time_unix_nano >= {RETENTION_CUTOFF_NS}
          GROUP BY s.trace_id
        )
        GROUP BY 1, 2
    """).collect()
    return [(label, r["usage_date"], r["workspace_id"], "", "uc_otel", int(r["traces"] or 0),
             int(r["errors"] or 0), int(r["duration_ms_sum"] or 0), int(r["timed_traces"] or 0), NOW)
            for r in rows if r["usage_date"] is not None]


def _process_otel_table(cat: str, sch: str, tbl: str):
    """Rows for one OTel spans table: (trace rows, detail rows, stats, log line, daily rows)."""
    _traces: List[tuple] = []
    _details: List[tuple] = []
    _daily: List[tuple] = []
    full = f"`{cat}`.`{sch}`.`{tbl}`"
    label = f"{cat}.{sch}.{tbl}"
    prefix = tbl[:-len("_otel_spans")] if tbl.endswith("_otel_spans") else tbl

    def _traces_sql(ws_expr: str) -> str:
        return f"""
            WITH recent_trace_ids AS (
              SELECT trace_id, MAX(start_time_unix_nano) AS latest_ns
              FROM {full}
              WHERE start_time_unix_nano >= {RETENTION_CUTOFF_NS}
              GROUP BY trace_id
              ORDER BY latest_ns DESC
              LIMIT {MAX_TRACES_PER_TABLE}
            ),
            spans AS (
              SELECT s.trace_id, s.span_id, s.parent_span_id, s.name,
                     s.start_time_unix_nano, s.end_time_unix_nano,
                     CAST(s.attributes AS STRING) AS attributes_json,
                     to_json(s.status)            AS status_json,  -- CAST gave message-and-code text, not JSON
                     s.kind,
                     {ws_expr}                    AS ws
              FROM {full} s
              JOIN recent_trace_ids r USING (trace_id)
              WHERE s.start_time_unix_nano >= {RETENTION_CUTOFF_NS}
            ),
            roots AS (
              SELECT trace_id, name AS root_name,
                     start_time_unix_nano AS root_start_ns,
                     end_time_unix_nano AS root_end_ns,
                     attributes_json AS root_attrs,
                     status_json AS root_status
              FROM spans
              WHERE parent_span_id IS NULL OR parent_span_id = ''
            ),
            agg AS (
              SELECT trace_id,
                     COLLECT_LIST(NAMED_STRUCT(
                       'span_id', span_id, 'parent_span_id', parent_span_id,
                       'name', name, 'kind', kind,
                       'start_time_unix_nano', start_time_unix_nano,
                       'end_time_unix_nano', end_time_unix_nano,
                       'attributes', attributes_json, 'status', status_json
                     )) AS span_list,
                     COUNT(*) AS span_count,
                     MAX(ws) AS ws
              FROM spans GROUP BY trace_id
            )
            SELECT roots.trace_id, roots.root_name, roots.root_start_ns,
                   roots.root_end_ns, roots.root_attrs, roots.root_status,
                   agg.span_list, agg.span_count, agg.ws
            FROM roots JOIN agg USING (trace_id)
        """

    traces_df = None
    try:
        last_exc = None
        for ws_expr in _OTEL_WS_EXPRS:
            try:
                traces_df = spark.sql(_traces_sql(ws_expr)).collect()
                break
            except Exception as exc:
                if _classify_perm_error(str(exc)):
                    raise
                last_exc = exc   # attributes of another type: try the next form
        if traces_df is None:
            # Read it as before, without a per-trace workspace.
            print(f"  ↺ {label}: no per-trace workspace ({str(last_exc)[:160]})")
            ws_expr = _NO_WS_EXPR
            traces_df = spark.sql(_traces_sql(ws_expr)).collect()
    except Exception as exc:
        if _classify_perm_error(str(exc)):
            return _traces, _details, {"table": label, "shape": "otel_spans", "skipped": "no UC grants"}, None, _daily
        else:
            return _traces, _details, {"table": label, "shape": "otel_spans", "error": str(exc)[:200]}, f"  ⚠️  {label}: {str(exc)[:100]}", _daily
    try:
        _daily = _otel_daily(full, label, ws_expr)
    except Exception as exc:
        print(f"  ⚠️  daily counts {label}: {str(exc)[:120]}")

    n = 0
    for row in traces_df:
        trace_id = row["trace_id"]
        request_id = f"trace:/{cat}.{sch}.{prefix}/{trace_id}"
        root_attrs = {}
        try:
            root_attrs = json.loads(row["root_attrs"]) if row["root_attrs"] else {}
        except Exception:
            pass
        request_raw = json.dumps(root_attrs.get("mlflow.spanInputs")) if "mlflow.spanInputs" in root_attrs else ""
        response_raw = json.dumps(root_attrs.get("mlflow.spanOutputs")) if "mlflow.spanOutputs" in root_attrs else ""
        # Trace state from the root span, as MLflow does: ERROR when the root span
        # recorded an error, otherwise OK (OTel UNSET = no error recorded).
        raw_status = row["root_status"] or ""
        code = ""
        try:
            status_obj = json.loads(raw_status) if raw_status.startswith("{\"") else {}
            code = str(status_obj.get("status_code") or status_obj.get("code") or "")
        except Exception:
            status_obj = {}
        if not code:  # older "{message, STATUS_CODE_X}" text form
            m = re.search(r"STATUS_CODE_[A-Z]+", raw_status)
            code = m.group(0) if m else ""
        state = "ERROR" if code.upper() in ("ERROR", "STATUS_CODE_ERROR", "2") else "OK"
        start_ms = int(row["root_start_ns"]) // 1_000_000 if row["root_start_ns"] else 0
        end_ms   = int(row["root_end_ns"]) // 1_000_000 if row["root_end_ns"] else 0
        duration_ms = max(0, end_ms - start_ms) if (start_ms and end_ms) else None

        ws = row["ws"] or ""
        _traces.append((
            request_id, ws, "", row["root_name"] or "", state,
            str(start_ms) if start_ms else "", duration_ms,
            "", "", "", "",
            json.dumps({"otel_table": label, "trace_id": trace_id}),
            "uc_otel", NOW,
        ))

        spans_list = []
        for s in (row["span_list"] or []):
            d = s.asDict() if hasattr(s, "asDict") else dict(s)
            for k in ("start_time_unix_nano", "end_time_unix_nano"):
                if k in d and d[k] is not None:
                    d[k] = int(d[k])
            spans_list.append(d)
        td = json.dumps({"spans": spans_list, "trace_id": trace_id, "trace_uri": request_id, "otel_table": label})
        ti = json.dumps({"trace_id": trace_id, "name": row["root_name"] or "",
                         "start_time_unix_nano": int(row["root_start_ns"]) if row["root_start_ns"] else 0,
                         "end_time_unix_nano": int(row["root_end_ns"]) if row["root_end_ns"] else 0,
                         "span_count": int(row["span_count"]), "state": state})
        _details.append((
            ws, request_id, "", ti, td, request_raw, response_raw,
            len(ti) + len(td), "uc_otel", NOW,
        ))
        n += 1

    total = sum(d[5] for d in _daily)
    capped = f" (newest of {total} in {RETENTION_DAYS}d)" if total > n else ""
    return (_traces, _details, {"table": label, "shape": "otel_spans", "traces": n, "traces_in_window": total},
            f"  ✅ otel_spans  {label}: {n} trace(s){capped}", _daily)


from concurrent.futures import ThreadPoolExecutor

with ThreadPoolExecutor(max_workers=OTEL_WORKERS) as _pool:
    _otel_results = list(_pool.map(lambda t: _process_otel_table(*t), otel_tables))
all_daily_rows: List[tuple] = []
for _traces, _details, _stat, _msg, _daily in _otel_results:
    all_trace_rows.extend(_traces)
    all_detail_rows.extend(_details)
    all_daily_rows.extend(_daily)
    per_table_stats.append(_stat)
    if _msg:
        print(_msg)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Process row-per-trace tables (`trace_logs_*` shape)

# COMMAND ----------

for cat, sch, tbl in trace_log_tables:
    full = f"`{cat}`.`{sch}`.`{tbl}`"
    label = f"{cat}.{sch}.{tbl}"
    _tbl_exp = tbl[len("trace_logs_"):] if _NUMERIC.match(tbl[len("trace_logs_"):]) else ""

    try:
        # Exact per-day counts over the window (the rows below are only the newest N).
        for r in spark.sql(f"""
            SELECT CAST(request_time AS DATE) AS usage_date,
                   COALESCE(CAST(trace_location.mlflow_experiment.experiment_id AS STRING), '') AS experiment_id,
                   COUNT(*) AS traces,
                   SUM(CASE WHEN upper(COALESCE(state, '')) IN ('ERROR', 'FAILED') THEN 1 ELSE 0 END) AS errors,
                   SUM(execution_duration_ms) AS duration_ms_sum,
                   COUNT(execution_duration_ms) AS timed_traces
            FROM {full}
            WHERE request_time >= TIMESTAMP '{RETENTION_CUTOFF_TS.strftime('%Y-%m-%d %H:%M:%S')}'
            GROUP BY 1, 2
        """).collect():
            if r["usage_date"] is not None:
                all_daily_rows.append((label, r["usage_date"], "", r["experiment_id"] or _tbl_exp, "uc_trace_logs",
                                       int(r["traces"] or 0), int(r["errors"] or 0),
                                       int(r["duration_ms_sum"] or 0), int(r["timed_traces"] or 0), NOW))
    except Exception as exc:
        if not _classify_perm_error(str(exc)):
            print(f"  ⚠️  daily counts {label}: {str(exc)[:120]}")

    try:
        # Schema reference (from inspection): trace_id, request_time (TIMESTAMP),
        # state, execution_duration_ms (LONG), request, response, request_preview,
        # response_preview, trace_metadata (MAP), tags (MAP), trace_location (STRUCT),
        # assessments (ARRAY), spans (ARRAY).
        # Some columns may be missing on older variants; we use try/except pattern
        # via tolerant column projection.
        rows = spark.sql(f"""
            SELECT trace_id,
                   client_request_id,
                   request_time,
                   state,
                   execution_duration_ms,
                   request,
                   response,
                   request_preview,
                   response_preview,
                   trace_metadata,
                   tags,
                   to_json(trace_location) AS trace_location_json,
                   to_json(assessments)    AS assessments_json,
                   to_json(spans)          AS spans_json
            FROM {full}
            WHERE request_time >= TIMESTAMP '{RETENTION_CUTOFF_TS.strftime('%Y-%m-%d %H:%M:%S')}'
            ORDER BY request_time DESC
            LIMIT {MAX_TRACES_PER_TABLE}
        """).collect()
    except Exception as exc:
        msg = str(exc)
        if _classify_perm_error(msg):
            per_table_stats.append({"table": label, "shape": "trace_logs", "skipped": "no UC grants"})
            continue
        # If columns differ, retry with a minimal projection
        try:
            rows = spark.sql(f"""
                SELECT trace_id, request_time, state, execution_duration_ms,
                       request, response,
                       to_json(spans) AS spans_json
                FROM {full}
                WHERE request_time >= TIMESTAMP '{RETENTION_CUTOFF_TS.strftime('%Y-%m-%d %H:%M:%S')}'
                ORDER BY request_time DESC
                LIMIT {MAX_TRACES_PER_TABLE}
            """).collect()
            # Pad missing columns with None for downstream code
            class _Row:
                def __init__(self, src):
                    self._d = {**{k: None for k in (
                        'client_request_id','request_preview','response_preview',
                        'trace_metadata','tags','trace_location_json','assessments_json'
                    )}, **{k: src[k] for k in src.asDict()}}
                def __getitem__(self, k): return self._d.get(k)
                def asDict(self): return self._d
            rows = [_Row(r) for r in rows]
        except Exception as exc2:
            per_table_stats.append({"table": label, "shape": "trace_logs", "error": str(exc2)[:200]})
            print(f"  ⚠️  {label}: {str(exc2)[:100]}")
            continue

    n = 0
    for row in rows:
        trace_id = row["trace_id"]
        if not trace_id:
            continue
        # Use the table-qualified URI as the cache key — globally unique
        request_id = f"trace:/{cat}.{sch}.{tbl}/{trace_id}"

        rt = row["request_time"]
        start_ms = int(rt.timestamp() * 1000) if rt else 0
        duration_ms = int(row["execution_duration_ms"]) if row["execution_duration_ms"] is not None else None

        # Best-effort root span name + span count from spans JSON
        root_name = ""
        n_spans = 0
        spans_str = row["spans_json"] or ""
        try:
            spans_arr = json.loads(spans_str) if spans_str else []
            if isinstance(spans_arr, list):
                n_spans = len(spans_arr)
                if spans_arr:
                    root = next((s for s in spans_arr if not s.get("parent_id") and not s.get("parent_span_id")), spans_arr[0])
                    root_name = root.get("name", "") or ""
        except Exception:
            pass

        state = (row["state"] or "UNKNOWN").upper() if isinstance(row["state"], str) else "UNKNOWN"

        # MAP columns come back from collect() as Python dicts. Use them as-is
        # for the parser (which expects `trace_info.trace_metadata` and `tags`
        # to be dicts), and prefer the `mlflow.traceName` tag for the display
        # name when present.
        meta_dict = dict(row["trace_metadata"] or {})
        tags_dict = dict(row["tags"] or {})
        if not root_name and tags_dict.get("mlflow.traceName"):
            root_name = tags_dict["mlflow.traceName"]

        # Synthesize sizeStats so the deep-dive "Spans" tile populates. If the
        # producer already wrote one, leave it alone.
        if "mlflow.trace.sizeStats" not in meta_dict:
            meta_dict["mlflow.trace.sizeStats"] = json.dumps({
                "num_spans": n_spans,
                "total_size_bytes": len(spans_str),
            })

        exp_id = ""
        try:
            exp_id = str(((json.loads(row["trace_location_json"] or "{}") or {}).get("mlflow_experiment") or {})
                         .get("experiment_id") or "")
        except Exception:
            pass
        exp_id = exp_id or _tbl_exp
        all_trace_rows.append((
            request_id, "", exp_id, root_name, state,
            str(start_ms) if start_ms else "", duration_ms,
            meta_dict.get("mlflow.modelId", ""),
            meta_dict.get("mlflow.trace.session", ""),
            meta_dict.get("mlflow.user", ""),
            meta_dict.get("mlflow.source.name", ""),
            json.dumps({"trace_log_table": label, "trace_id": trace_id, **{k: v for k, v in tags_dict.items() if isinstance(v, str)}}),
            "uc_trace_logs", NOW,
        ))

        request_raw = row["request"] or ""
        response_raw = row["response"] or ""

        # Populate the standard MLflow trace_info shape so the existing parser
        # surfaces token usage / model id / span count / state without UC-specific
        # branching. Fields the parser reads:
        #   trace_metadata.mlflow.trace.tokenUsage   → token_usage tile
        #   trace_metadata.mlflow.trace.sizeStats    → spans tile (num_spans)
        #   trace_metadata.mlflow.modelId            → model tile
        #   tags.mlflow.traceName                    → header title
        ti = json.dumps({
            "trace_id": trace_id,
            "name": root_name,
            "request_time": str(start_ms) if start_ms else "",
            "request_time_ms": start_ms,
            "execution_duration": duration_ms,
            "duration_ms": duration_ms,
            "state": state,
            "client_request_id": row["client_request_id"] or "",
            "request_preview": row["request_preview"] or "",
            "response_preview": row["response_preview"] or "",
            "request": request_raw,
            "response": response_raw,
            "trace_metadata": meta_dict,
            "tags": tags_dict,
        })

        td_payload = {
            "trace_id": trace_id,
            "trace_uri": request_id,
            "trace_logs_table": label,
            "spans_json": spans_str,
            "trace_metadata": meta_dict,
            "tags": tags_dict,
            "trace_location_json": row["trace_location_json"] or "",
            "assessments_json": row["assessments_json"] or "",
        }
        td = json.dumps(td_payload)
        all_detail_rows.append((
            "", request_id, exp_id, ti, td, request_raw, response_raw,
            len(ti) + len(td), "uc_trace_logs", NOW,
        ))
        n += 1

    print(f"  ✅ trace_logs  {label}: {n} trace(s)")
    per_table_stats.append({"table": label, "shape": "trace_logs", "traces": n})

# COMMAND ----------

# MAGIC %md
# MAGIC ## Write Delta snapshots

# COMMAND ----------

spark.sql(f"CREATE SCHEMA IF NOT EXISTS {CATALOG}.{SCHEMA}")

# Workspace for traces whose spans don't name one: MLflow trace tables belong to an
# experiment (from trace_location, or the table name when it is `<experiment_id>_otel_spans`
# / `trace_logs_<experiment_id>`), and system.mlflow.experiments_latest says which
# workspace owns it. Rows still unattributed keep '' (the app shows them as unknown).
def _table_experiment(source_table: str) -> str:
    tbl = source_table.rsplit(".", 1)[-1]
    for pre, suf in (("", "_otel_spans"), ("trace_logs_", "")):
        if tbl.startswith(pre) and tbl.endswith(suf):
            core = tbl[len(pre):len(tbl) - len(suf) if suf else None]
            if _NUMERIC.match(core):
                return core
    return ""


def _row_table(tags_json: str) -> str:
    try:
        t = json.loads(tags_json or "{}")
        return t.get("otel_table") or t.get("trace_log_table") or ""
    except Exception:
        return ""


_need = {r[2] or _table_experiment(_row_table(r[11])) for r in all_trace_rows if not r[1]}
_need |= {r[3] or _table_experiment(r[0]) for r in all_daily_rows if not r[2]}
_need.discard("")
EXP_WS: Dict[str, str] = {}
if _need:
    try:
        _ids = ", ".join(f"'{e}'" for e in sorted(_need) if _NUMERIC.match(e))
        for r in spark.sql(f"""
            SELECT experiment_id, MAX(workspace_id) AS workspace_id
            FROM system.mlflow.experiments_latest
            WHERE experiment_id IN ({_ids})
            GROUP BY experiment_id
        """).collect():
            EXP_WS[str(r["experiment_id"])] = str(r["workspace_id"] or "")
    except Exception as exc:
        print(f"  ⚠️  experiment → workspace lookup failed: {str(exc)[:150]}")


def _fill(ws: str, exp: str, source_table: str) -> Tuple[str, str]:
    exp = exp or _table_experiment(source_table)
    return (ws or EXP_WS.get(exp, ""), exp)


_by_rid = {}
for i, r in enumerate(all_trace_rows):
    ws, exp = _fill(r[1], r[2], _row_table(r[11]))
    if (ws, exp) != (r[1], r[2]):
        all_trace_rows[i] = (r[0], ws, exp) + tuple(r[3:])
    _by_rid[r[0]] = (ws, exp)
for i, r in enumerate(all_detail_rows):
    ws, exp = _by_rid.get(r[1], (r[0], r[2]))
    if (ws, exp) != (r[0], r[2]):
        all_detail_rows[i] = (ws, r[1], exp) + tuple(r[3:])
for i, r in enumerate(all_daily_rows):
    ws, exp = _fill(r[2], r[3], r[0])
    if (ws, exp) != (r[2], r[3]):
        all_daily_rows[i] = (r[0], r[1], ws, exp) + tuple(r[4:])

# Filling can give two rows the same (table, day, workspace, experiment): add them up.
_merged: Dict[tuple, list] = {}
for r in all_daily_rows:
    k = (r[0], r[1], r[2], r[3])
    if k in _merged:
        m = _merged[k]
        for j in (5, 6, 7, 8):
            m[j] += r[j]
    else:
        _merged[k] = list(r)
all_daily_rows = [tuple(v) for v in _merged.values()]

_unattributed = sum(1 for r in all_trace_rows if not r[1])
print(f"▸ Workspace attribution: {len(all_trace_rows) - _unattributed} of {len(all_trace_rows)} cached traces "
      f"({len(EXP_WS)} experiments resolved)")

spark.createDataFrame(all_daily_rows, TRACE_DAILY_SCHEMA).write.mode("overwrite") \
    .option("overwriteSchema", "true").saveAsTable(TRACE_DAILY_TABLE)
_in_window = sum(r[5] for r in all_daily_rows)
print(f"✅ Wrote {len(all_daily_rows)} daily rows ({_in_window} traces in {RETENTION_DAYS}d, "
      f"{len(all_trace_rows)} cached with detail) to {TRACE_DAILY_TABLE}")

if all_trace_rows:
    df = spark.createDataFrame(all_trace_rows, TRACES_SCHEMA)
    df.write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(TRACES_TABLE)
    n = spark.read.table(TRACES_TABLE).count()
    print(f"✅ Wrote {n} trace summaries to {TRACES_TABLE}")
else:
    spark.createDataFrame([], TRACES_SCHEMA).write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(TRACES_TABLE)
    print(f"ℹ️  No UC traces — empty {TRACES_TABLE}")

if all_detail_rows:
    df = spark.createDataFrame(all_detail_rows, DETAILS_SCHEMA)
    df.write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(DETAILS_TABLE)
    n = spark.read.table(DETAILS_TABLE).count()
    print(f"✅ Wrote {n} trace details to {DETAILS_TABLE}")
else:
    spark.createDataFrame([], DETAILS_SCHEMA).write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(DETAILS_TABLE)
    print(f"ℹ️  No UC trace details — empty {DETAILS_TABLE}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Agent tool/asset usage (TOOL + RETRIEVER spans → per-experiment rollup)
# MAGIC
# MAGIC Explodes the `spans` array from the `trace_logs_*` tables and keeps TOOL/RETRIEVER
# MAGIC spans: TOOL span name is the UC function identity, RETRIEVER span name is the
# MAGIC vector index touched. Rolled up per (experiment, tool, type). Fail-open per table.
# MAGIC
# MAGIC NOTE: covers the `trace_logs_*` shape (validated). The `*_otel_spans` (OTel
# MAGIC row-per-span) shape is a follow-up — no such tables exist here to validate against.

# COMMAND ----------

tool_usage_rows = []
for cat, sch, tbl in trace_log_tables:
    full = f"`{cat}`.`{sch}`.`{tbl}`"
    label = f"{cat}.{sch}.{tbl}"
    try:
        # Cap the source to the same recent-N window as the detail loop (bounds the
        # explode so a large table can't OOM/timeout, and keeps trace counts
        # consistent with the Traces tab).
        agg = spark.sql(f"""
            WITH src AS (
                SELECT trace_id, request_time, trace_location, spans
                FROM {full}
                WHERE request_time >= TIMESTAMP '{RETENTION_CUTOFF_TS.strftime('%Y-%m-%d %H:%M:%S')}'
                ORDER BY request_time DESC
                LIMIT {MAX_TRACES_PER_TABLE}
            )
            SELECT trace_location.mlflow_experiment.experiment_id           AS experiment_id,
                   s.name                                                   AS tool_name,
                   trim(BOTH '"' FROM s.attributes['mlflow.spanType'])       AS span_type,
                   COUNT(*)                                                 AS call_count,
                   COUNT(DISTINCT trace_id)                                 AS trace_count,
                   SUM(CASE WHEN upper(COALESCE(s.status_code, '')) NOT IN ('OK', 'STATUS_CODE_OK', '')
                            THEN 1 ELSE 0 END)                              AS error_count,
                   SUM((unix_micros(s.end_time) - unix_micros(s.start_time)) / 1000.0) AS total_latency_ms,
                   CAST(MAX(request_time) AS STRING)                        AS last_seen
            FROM src LATERAL VIEW explode(spans) t AS s
            WHERE trim(BOTH '"' FROM s.attributes['mlflow.spanType']) IN ('TOOL', 'RETRIEVER')
              AND s.name IS NOT NULL
            GROUP BY 1, 2, 3
        """).collect()
        for r in agg:
            tool_usage_rows.append((r["experiment_id"], r["tool_name"], r["span_type"],
                                    int(r["call_count"] or 0), int(r["trace_count"] or 0),
                                    int(r["error_count"] or 0),
                                    float(r["total_latency_ms"] or 0.0),
                                    r["last_seen"], NOW))
        print(f"  ✅ tool-usage {label}: {len(agg)} (tool,type) rows")
    except Exception as exc:
        if _classify_perm_error(str(exc)):
            per_table_stats.append({"table": label, "shape": "tool_usage", "skipped": "no UC grants"})
        else:
            per_table_stats.append({"table": label, "shape": "tool_usage", "error": str(exc)[:200]})

if tool_usage_rows:
    spark.createDataFrame(tool_usage_rows, TOOL_USAGE_SCHEMA).write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(TOOL_USAGE_TABLE)
    print(f"✅ Wrote {len(tool_usage_rows)} tool-usage rows to {TOOL_USAGE_TABLE}")
else:
    spark.createDataFrame([], TOOL_USAGE_SCHEMA).write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(TOOL_USAGE_TABLE)
    print(f"ℹ️  No tool-usage rows — empty {TOOL_USAGE_TABLE}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Agent eval scores (F7 — MLflow-3 assessments → per-experiment rollup)
# MAGIC
# MAGIC Explodes the `assessments` array from `trace_logs_*` and keeps entries that
# MAGIC carry a `feedback.value` (a judge/human verdict; pure `expectation` labels are
# MAGIC excluded). Rolls up per (experiment, scorer, source_type) with pass/fail counts
# MAGIC (yes/true/pass vs no/false/fail) and pass_rate. Fail-open per table. Same
# MAGIC caveat as tool usage: EXPERIMENT grain (no experiment→agent mapping yet).

# COMMAND ----------

eval_scores_rows = []
for cat, sch, tbl in trace_log_tables:
    full = f"`{cat}`.`{sch}`.`{tbl}`"
    label = f"{cat}.{sch}.{tbl}"
    try:
        # Cap to the same recent-N window as the other trace_logs loops so the
        # explode stays bounded and counts line up with the Traces tab.
        agg = spark.sql(f"""
            WITH src AS (
                SELECT trace_id, request_time, trace_location, assessments
                FROM {full}
                WHERE request_time >= TIMESTAMP '{RETENTION_CUTOFF_TS.strftime('%Y-%m-%d %H:%M:%S')}'
                  AND assessments IS NOT NULL
                ORDER BY request_time DESC
                LIMIT {MAX_TRACES_PER_TABLE}
            )
            SELECT trace_location.mlflow_experiment.experiment_id            AS experiment_id,
                   a.name                                                    AS scorer_name,
                   a.source.source_type                                      AS source_type,
                   COUNT(*)                                                  AS assessment_count,
                   SUM(CASE WHEN lower(trim(BOTH '"' FROM a.feedback.value))
                            IN ('yes','true','pass') THEN 1 ELSE 0 END)      AS pass_count,
                   SUM(CASE WHEN lower(trim(BOTH '"' FROM a.feedback.value))
                            IN ('no','false','fail') THEN 1 ELSE 0 END)      AS fail_count,
                   CAST(MAX(a.create_time) AS STRING)                        AS last_seen
            FROM src LATERAL VIEW explode(assessments) t AS a
            WHERE a.feedback.value IS NOT NULL
              AND a.name IS NOT NULL
            GROUP BY 1, 2, 3
        """).collect()
        for r in agg:
            pc = int(r["pass_count"] or 0)
            fc = int(r["fail_count"] or 0)
            # pass_rate only meaningful for yes/no verdicts; null when a scorer
            # emits neither (e.g. numeric-only feedback) so the UI can hide it.
            pass_rate = (pc / (pc + fc)) if (pc + fc) > 0 else None
            eval_scores_rows.append((r["experiment_id"], r["scorer_name"], r["source_type"],
                                     int(r["assessment_count"] or 0), pc, fc, pass_rate,
                                     r["last_seen"], NOW))
        print(f"  ✅ eval-scores {label}: {len(agg)} (scorer,source) rows")
    except Exception as exc:
        if _classify_perm_error(str(exc)):
            per_table_stats.append({"table": label, "shape": "eval_scores", "skipped": "no UC grants"})
        else:
            per_table_stats.append({"table": label, "shape": "eval_scores", "error": str(exc)[:200]})

if eval_scores_rows:
    spark.createDataFrame(eval_scores_rows, EVAL_SCORES_SCHEMA).write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(EVAL_SCORES_TABLE)
    print(f"✅ Wrote {len(eval_scores_rows)} eval-score rows to {EVAL_SCORES_TABLE}")
else:
    spark.createDataFrame([], EVAL_SCORES_SCHEMA).write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(EVAL_SCORES_TABLE)
    print(f"ℹ️  No eval-score rows — empty {EVAL_SCORES_TABLE}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## AI audit trail (#8 — governed AI activity from system.access.audit)
# MAGIC
# MAGIC Two tables from the account-level audit log, restricted to AI service_names:
# MAGIC a per-(service, action) SUMMARY rollup and a capped RECENT-events feed.
# MAGIC Fail-open: audit may not be readable at the discovery principal's scope.
# MAGIC
# MAGIC NOTE: this is a NON-TRACE source (system.access.audit is account-level audit,
# MAGIC not UC OTEL traces). It lives in this workflow as pragmatic co-location with
# MAGIC the other agent-observability rollups (agent_tool_usage, agent_eval_scores)
# MAGIC since the app has no dedicated audit workflow.

# COMMAND ----------

_audit_svc_list = ", ".join(f"'{s}'" for s in AI_AUDIT_SERVICES)
audit_summary_rows = []
audit_recent_rows = []
# The AI-audit outputs all come from the same slice of system.access.audit (~74M rows over
# 90 days; each run used to scan it four times, ~95 s each in parallel). They are computed
# from `_cache_ai_audit_daily` instead: one row per day × workspace × service × action ×
# actor (~0.8M rows), which keeps every distinct-actor / distinct-workspace count exact.
# Normal runs re-read only the last CACHE_LOOKBACK_DAYS of audit. The recent-events feed
# reads raw audit for the last two days only. If the cache fails, the original raw-audit
# queries run. Failure handling is per output, as before: a failed summary / recent read
# leaves it empty, a failed daily table keeps its previous snapshot.
import time as _time
from concurrent.futures import ThreadPoolExecutor
AUDIT_STEP_SECONDS: Dict[str, float] = {}

# Incremental cache of a system-table slice (same helper as 01_discover_agents.py,
# 03_discover_knowledge_bases.py and 11 — keep the four copies in sync). Normal runs replace only the
# last CACHE_LOOKBACK_DAYS (late-arriving rows included); a full reload runs when the cache
# is missing, its window changed, or weekly. Any failure returns `source`.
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


_AI_AUDIT_CACHE_SQL = f"""
    SELECT event_date,
           workspace_id,
           service_name,
           COALESCE(action_name, '')                                    AS action_name,
           user_identity.email                                          AS actor,
           COUNT(*)                                                     AS events,
           SUM(CASE WHEN response.status_code >= 400 THEN 1 ELSE 0 END) AS errors,
           MAX(event_time)                                              AS last_event_time
    FROM system.access.audit
    WHERE event_date >= {{lo}} AND service_name IN ({_audit_svc_list})
    GROUP BY event_date, workspace_id, service_name, COALESCE(action_name, ''), user_identity.email"""
_t_cache = _time.time()
AI_AUDIT_SRC = _cached_source("ai_audit_daily", _AI_AUDIT_CACHE_SQL, RETENTION_DAYS, "system.access.audit")
AUDIT_STEP_SECONDS["cache"] = round(_time.time() - _t_cache, 1)
_AUDIT_CACHED = AI_AUDIT_SRC != "system.access.audit"

# Daily AI audit activity, so Observability › AI Audit can chart and filter by date:
#  - per day × workspace × service (the stacked chart; workspace-filterable)
#  - per day × service × action (the activity table; account-wide)
# Distinct actors are per day (a person active on two days counts on both).
AI_AUDIT_DAILY_SERVICE_TABLE = f"{CATALOG}.{SCHEMA}.ai_audit_daily_service"
AI_AUDIT_DAILY_ACTION_TABLE = f"{CATALOG}.{SCHEMA}.ai_audit_daily_action"


def _timed_audit(label, fn):
    t0 = _time.time()
    try:
        return fn()
    finally:
        AUDIT_STEP_SECONDS[label] = round(_time.time() - t0, 1)


def _audit_summary():
    # SUMMARY: per (service, action) over the window. audit is date-partitioned on
    # event_date, so filter on it (not event_time) for partition pruning.
    _sum = spark.sql(f"""
        SELECT service_name,
               COALESCE(action_name, '')                                 AS action_name,
               COUNT(*)                                                   AS event_count,
               COUNT(DISTINCT user_identity.email)                        AS actor_count,
               SUM(CASE WHEN response.status_code >= 400 THEN 1 ELSE 0 END) AS error_count,
               COUNT(DISTINCT workspace_id)                               AS workspace_count,
               CAST(MAX(event_time) AS STRING)                            AS last_seen
        FROM system.access.audit
        WHERE event_date >= current_date() - INTERVAL {RETENTION_DAYS} DAYS
          AND service_name IN ({_audit_svc_list})
        GROUP BY service_name, COALESCE(action_name, '')
        ORDER BY event_count DESC
    """).collect()
    return [
        (r["service_name"], r["action_name"], int(r["event_count"] or 0), int(r["actor_count"] or 0),
         int(r["error_count"] or 0), int(r["workspace_count"] or 0), r["last_seen"], NOW)
        for r in _sum
    ]


def _audit_recent():
    # RECENT: capped feed of the most recent AI audit events for a live activity
    # view. LIMIT matches the backend read cap (no over-fetch). source_ip is
    # deliberately NOT selected — it's account-wide PII with no UI consumer.
    # The newest 500 are almost always within two days: read only those partitions,
    # and the whole window only when that comes up short.
    def _q(days):
        return spark.sql(f"""
            SELECT CAST(event_time AS STRING) AS event_time, service_name,
                   COALESCE(action_name, '')  AS action_name,
                   user_identity.email        AS actor,
                   response.status_code       AS status_code,
                   workspace_id
            FROM system.access.audit
            WHERE event_date >= current_date() - INTERVAL {days} DAYS
              AND service_name IN ({_audit_svc_list})
            ORDER BY event_time DESC
            LIMIT 500
        """).collect()
    _recent = _q(min(2, RETENTION_DAYS))
    if len(_recent) < 500 and RETENTION_DAYS > 2:
        _recent = _q(RETENTION_DAYS)
    return [
        (r["event_time"], r["service_name"], r["action_name"], r["actor"],
         int(r["status_code"]) if r["status_code"] is not None else None,
         r["workspace_id"], NOW)
        for r in _recent
    ]


def _audit_daily(tbl, sql_text):
    spark.sql(sql_text).withColumn("discovered_at", F.lit(NOW)) \
        .write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(tbl)
    return spark.table(tbl).count()


def _audit_summary_cached():
    _sum = spark.sql(f"""
        SELECT service_name, action_name,
               SUM(events)                       AS event_count,
               COUNT(DISTINCT actor)             AS actor_count,
               SUM(errors)                       AS error_count,
               COUNT(DISTINCT workspace_id)      AS workspace_count,
               CAST(MAX(last_event_time) AS STRING) AS last_seen
        FROM {AI_AUDIT_SRC}
        WHERE event_date >= current_date() - INTERVAL {RETENTION_DAYS} DAYS
        GROUP BY service_name, action_name
        ORDER BY event_count DESC
    """).collect()
    return [
        (r["service_name"], r["action_name"], int(r["event_count"] or 0), int(r["actor_count"] or 0),
         int(r["error_count"] or 0), int(r["workspace_count"] or 0), r["last_seen"], NOW)
        for r in _sum
    ]


_audit_jobs_cached = {
    "summary": _audit_summary_cached,
    "recent": _audit_recent,
    "daily_service": lambda: _audit_daily(AI_AUDIT_DAILY_SERVICE_TABLE, f"""
        SELECT CAST(event_date AS STRING) AS usage_date, COALESCE(CAST(workspace_id AS STRING), '') AS workspace_id,
               service_name, SUM(events) AS events, SUM(errors) AS errors, COUNT(DISTINCT actor) AS actors
        FROM {AI_AUDIT_SRC}
        WHERE event_date >= current_date() - INTERVAL {RETENTION_DAYS} DAYS
        GROUP BY 1, 2, 3"""),
    "daily_action": lambda: _audit_daily(AI_AUDIT_DAILY_ACTION_TABLE, f"""
        SELECT CAST(event_date AS STRING) AS usage_date, service_name, action_name,
               SUM(events) AS events, SUM(errors) AS errors,
               COUNT(DISTINCT actor) AS actors, COUNT(DISTINCT workspace_id) AS workspaces
        FROM {AI_AUDIT_SRC}
        WHERE event_date >= current_date() - INTERVAL {RETENTION_DAYS} DAYS
        GROUP BY 1, 2, 3"""),
}

_audit_jobs = _audit_jobs_cached if _AUDIT_CACHED else {
    "summary": _audit_summary,
    "recent": _audit_recent,
    "daily_service": lambda: _audit_daily(AI_AUDIT_DAILY_SERVICE_TABLE, f"""
        SELECT CAST(event_date AS STRING) AS usage_date, COALESCE(CAST(workspace_id AS STRING), '') AS workspace_id,
               service_name, COUNT(*) AS events,
               SUM(CASE WHEN response.status_code >= 400 THEN 1 ELSE 0 END) AS errors,
               COUNT(DISTINCT user_identity.email) AS actors
        FROM system.access.audit
        WHERE event_date >= current_date() - INTERVAL {RETENTION_DAYS} DAYS AND service_name IN ({_audit_svc_list})
        GROUP BY 1, 2, 3"""),
    "daily_action": lambda: _audit_daily(AI_AUDIT_DAILY_ACTION_TABLE, f"""
        SELECT CAST(event_date AS STRING) AS usage_date, service_name, COALESCE(action_name, '') AS action_name,
               COUNT(*) AS events,
               SUM(CASE WHEN response.status_code >= 400 THEN 1 ELSE 0 END) AS errors,
               COUNT(DISTINCT user_identity.email) AS actors,
               COUNT(DISTINCT workspace_id) AS workspaces
        FROM system.access.audit
        WHERE event_date >= current_date() - INTERVAL {RETENTION_DAYS} DAYS AND service_name IN ({_audit_svc_list})
        GROUP BY 1, 2, 3"""),
}
_t_audit = _time.time()
with ThreadPoolExecutor(max_workers=len(_audit_jobs)) as _pool:
    _audit_futures = {k: _pool.submit(_timed_audit, k, fn) for k, fn in _audit_jobs.items()}
_audit_out, _audit_err = {}, {}
for k, f in _audit_futures.items():
    try:
        _audit_out[k] = f.result()
    except Exception as exc:
        _audit_err[k] = exc

audit_summary_rows = _audit_out.get("summary", [])
audit_recent_rows = _audit_out.get("recent", [])
if "summary" in _audit_out:
    print(f"  ✅ audit summary: {len(audit_summary_rows)} (service,action) rows")
if "recent" in _audit_out:
    print(f"  ✅ audit recent: {len(audit_recent_rows)} events")
_first_err = _audit_err.get("summary") or _audit_err.get("recent")
if _first_err is not None:
    if _classify_perm_error(str(_first_err)):
        per_table_stats.append({"table": "system.access.audit", "shape": "ai_audit", "skipped": "no audit grants"})
        print("  ℹ️  system.access.audit not readable at this scope — skipping AI audit trail")
    else:
        per_table_stats.append({"table": "system.access.audit", "shape": "ai_audit", "error": str(_first_err)[:200]})
        print(f"  ⚠️  AI audit query failed: {_first_err}")

spark.createDataFrame(audit_summary_rows, AI_AUDIT_SUMMARY_SCHEMA).write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(AI_AUDIT_SUMMARY_TABLE)

audit_daily_counts = {}
for _key, _tbl in (("daily_service", AI_AUDIT_DAILY_SERVICE_TABLE), ("daily_action", AI_AUDIT_DAILY_ACTION_TABLE)):
    _name = _tbl.split(".")[-1]
    if _key in _audit_out:
        audit_daily_counts[_name] = _audit_out[_key]
        print(f"✅ Wrote {audit_daily_counts[_name]} rows to {_tbl}")
    else:
        audit_daily_counts[_name] = None
        print(f"  ⚠️  {_tbl} unavailable (previous snapshot kept): {str(_audit_err.get(_key))[:200]}")
spark.createDataFrame(audit_recent_rows, AI_AUDIT_RECENT_SCHEMA).write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(AI_AUDIT_RECENT_TABLE)
print(f"✅ Wrote {len(audit_summary_rows)} summary + {len(audit_recent_rows)} recent rows to AI audit tables")
print(f"▸ AI audit reads in {_time.time() - _t_audit:.1f}s (parallel, after the cache refresh): {AUDIT_STEP_SECONDS}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Genie usage per space per day (audit) — Observability › Tool & Asset Usage

# COMMAND ----------

GENIE_USAGE_TABLE = f"{CATALOG}.{SCHEMA}.genie_usage_daily"
GENIE_USAGE_DAYS = 30
genie_rows = 0
try:
    spark.sql(f"""
        SELECT CAST(event_date AS STRING)                                AS usage_date,
               COALESCE(CAST(workspace_id AS STRING), '')                AS workspace_id,
               request_params['space_id']                                AS space_id,
               COUNT(*)                                                  AS messages,
               COUNT(DISTINCT request_params['conversation_id'])         AS follow_up_conversations,
               SUM(CASE WHEN action_name = 'genieStartConversationMessage' THEN 1 ELSE 0 END) AS new_conversations,
               COUNT(DISTINCT user_identity.email)                       AS users,
               SUM(CASE WHEN response.status_code >= 400 THEN 1 ELSE 0 END) AS errors
        FROM system.access.audit
        WHERE event_date >= current_date() - INTERVAL {GENIE_USAGE_DAYS} DAYS
          AND service_name IN ('aibiGenie', 'genieChat')
          AND action_name IN ('genieStartConversationMessage', 'genieCreateConversationMessage',
                              'createConversationMessage')
          AND request_params['space_id'] IS NOT NULL
        GROUP BY 1, 2, 3
    """).withColumn("discovered_at", F.lit(NOW)) \
        .write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(GENIE_USAGE_TABLE)
    genie_rows = spark.table(GENIE_USAGE_TABLE).count()
    print(f"✅ Wrote {genie_rows} rows to {GENIE_USAGE_TABLE}")
except Exception as exc:
    print(f"  ⚠️  Genie usage unavailable (previous snapshot kept): {str(exc)[:200]}")
    if not spark.catalog.tableExists(GENIE_USAGE_TABLE):
        spark.createDataFrame([], "usage_date STRING, workspace_id STRING, space_id STRING, messages BIGINT, "
                              "follow_up_conversations BIGINT, new_conversations BIGINT, users BIGINT, errors BIGINT, "
                              "discovered_at TIMESTAMP").write.mode("overwrite").saveAsTable(GENIE_USAGE_TABLE)

# COMMAND ----------

result = {
    "status": "success",
    "genie_usage_rows": genie_rows,
    "ai_audit_daily": audit_daily_counts,
    "otel_tables_found": len(otel_tables),
    "trace_log_tables_found": len(trace_log_tables),
    "tool_usage_rows": len(tool_usage_rows),
    "eval_scores_rows": len(eval_scores_rows),
    "ai_audit_summary_rows": len(audit_summary_rows),
    "ai_audit_recent_rows": len(audit_recent_rows),
    "traces": len(all_trace_rows),
    "details": len(all_detail_rows),
    "retention_days": RETENTION_DAYS,
    "per_table": per_table_stats[:40],
    "discovered_at": NOW.isoformat(),
}
print(json.dumps(result, indent=2))
dbutils.notebook.exit(json.dumps(result))

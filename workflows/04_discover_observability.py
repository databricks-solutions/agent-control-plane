# Databricks notebook source
# MAGIC %md
# MAGIC # Observability Discovery Job
# MAGIC
# MAGIC Discovers MLflow traces across all workspaces in the account using the
# MAGIC Databricks SDK's `WorkspaceClient(host=remote_host)`. The notebook
# MAGIC runner (account admin) can authenticate against any workspace.
# MAGIC
# MAGIC Also queries `system.mlflow.*` system tables for experiments and runs.
# MAGIC
# MAGIC **Data flow:** SDK cross-workspace APIs + System Tables → Delta tables → Lakebase (sync task)

# COMMAND ----------

# Dependencies come from the job's `default` environment (databricks.yml): databricks-sdk>=0.172,
# httpx, psycopg2-binary, requests, mlflow. Installing them here again (%pip + restartPython)
# cost ~1 min per task. For an interactive run, attach that environment or %pip install them.

# COMMAND ----------

import json
import os
import time
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import datetime, timedelta, timezone
from typing import Any, Dict, List, Optional, Tuple

from databricks.sdk import WorkspaceClient
from pyspark.sql import SparkSession
from pyspark.sql.types import (
    StructType, StructField, StringType, LongType, TimestampType,
)

spark = SparkSession.builder.getOrCreate()

# COMMAND ----------

# MAGIC %md
# MAGIC ## Configuration

# COMMAND ----------

dbutils.widgets.text("catalog", "", "Unity Catalog name")
dbutils.widgets.text("schema", "", "Schema name")
dbutils.widgets.text("warehouse_id", "", "SQL warehouse ID for system table queries")
dbutils.widgets.text("account_id", "", "Databricks account ID")
dbutils.widgets.text("lakebase_dns", "", "Lakebase host (DNS)")
dbutils.widgets.text("lakebase_database", "control_plane", "Lakebase database name")
dbutils.widgets.text("lakebase_instance", "", "Lakebase instance name (Provisioned only)")
dbutils.widgets.text("lakebase_endpoint_path", "", "Lakebase endpoint path (Autoscaling only)")
dbutils.widgets.text("trace_retention_days", "90", "Trace cache retention window (days)")
# ── Tier 3 (parked) controls ─────────────────────────────────
# Cross-workspace MLflow REST fan-out is parked; default-off. The destination
# workspace's gateway rejects cross-workspace REST calls from Databricks
# Serverless / Apps Compute (HTTP 403 cert validation). Cross-workspace
# observability is served by the UC SQL paths in the sibling tasks
# (07_discover_uc_otel_traces) instead.
# Set this to "true" only for experimentation when platform constraints lift.
dbutils.widgets.text("enable_cross_workspace_rest_fanout", "false",
                     "Tier 3 prototype — default false. See module docstring.")
dbutils.widgets.text("discovery_sp_secret_scope", "", "Tier 3 only: secret scope with SP creds.")
dbutils.widgets.text("narrow_test_workspace_id", "", "Tier 3 only: limit fan-out to this workspace_id.")

CATALOG = dbutils.widgets.get("catalog")
SCHEMA = dbutils.widgets.get("schema")
WAREHOUSE_ID = dbutils.widgets.get("warehouse_id")
ACCOUNT_ID = dbutils.widgets.get("account_id")
LAKEBASE_DNS = dbutils.widgets.get("lakebase_dns")
LAKEBASE_DATABASE = dbutils.widgets.get("lakebase_database")
LAKEBASE_INSTANCE = dbutils.widgets.get("lakebase_instance")
LAKEBASE_ENDPOINT_PATH = dbutils.widgets.get("lakebase_endpoint_path")

if ACCOUNT_ID:
    os.environ["DATABRICKS_ACCOUNT_ID"] = ACCOUNT_ID
TRACES_TABLE = f"{CATALOG}.{SCHEMA}.observability_traces"
TRACE_DETAILS_TABLE = f"{CATALOG}.{SCHEMA}.observability_trace_details"
MODEL_REGISTRY_TABLE = f"{CATALOG}.{SCHEMA}.mlflow_registered_models"
MODEL_VERSIONS_TABLE = f"{CATALOG}.{SCHEMA}.mlflow_model_versions"

try:
    RETENTION_DAYS = max(1, int(dbutils.widgets.get("trace_retention_days") or "90"))
except ValueError:
    RETENTION_DAYS = 90
RETENTION_CUTOFF_MS = int((datetime.now(timezone.utc) - timedelta(days=RETENTION_DAYS)).timestamp() * 1000)

CROSS_WS_FANOUT_ENABLED = (
    (dbutils.widgets.get("enable_cross_workspace_rest_fanout") or "false").strip().lower()
    in ("true", "1", "yes", "on")
)
SP_SECRET_SCOPE = dbutils.widgets.get("discovery_sp_secret_scope") or ""
NARROW_TEST_WS = (dbutils.widgets.get("narrow_test_workspace_id") or "").strip()

# Tier 3 SP creds are only relevant when cross-workspace fan-out is explicitly
# enabled. Skip the secret-scope read otherwise to keep the run output clean.
SP_CLIENT_ID = ""
SP_CLIENT_SECRET = ""
if CROSS_WS_FANOUT_ENABLED and SP_SECRET_SCOPE:
    try:
        SP_CLIENT_ID = dbutils.secrets.get(scope=SP_SECRET_SCOPE, key="client_id")
        SP_CLIENT_SECRET = dbutils.secrets.get(scope=SP_SECRET_SCOPE, key="client_secret")
        print(f"  Loaded discovery SP creds from secret scope '{SP_SECRET_SCOPE}'")
    except Exception as exc:
        print(f"  WARNING: could not load SP creds from '{SP_SECRET_SCOPE}': {exc}")

if not CATALOG or not SCHEMA:
    raise ValueError(f"catalog and schema required (got {CATALOG!r}, {SCHEMA!r})")

spark.sql(f"CREATE SCHEMA IF NOT EXISTS {CATALOG}.{SCHEMA}")
print(f"Target: {TRACES_TABLE}")
print(f"Detail target: {TRACE_DETAILS_TABLE}")
print(f"Retention: {RETENTION_DAYS} days (cutoff_ms={RETENTION_CUTOFF_MS})")
print(f"Warehouse: {WAREHOUSE_ID}")
print(f"Cross-workspace REST fan-out (Tier 3): {'ENABLED (experimental)' if CROSS_WS_FANOUT_ENABLED else 'disabled (default — local workspace only)'}")
if CROSS_WS_FANOUT_ENABLED:
    print(f"  SP auth: {'enabled' if SP_CLIENT_ID else 'disabled'}")
    print(f"  Narrow test workspace: {NARROW_TEST_WS or '(none, full fan-out)'}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Delta Table Schema

# COMMAND ----------

# UC registered models (Model Registry), enumerated via REST on the deploy
# workspace. Cached so the Observability → MLflow Assets tab reads Lakebase
# instead of a live REST search on every load. `name` is the 3-part UC FQN.
MODEL_REGISTRY_SCHEMA = StructType([
    StructField("name", StringType(), False),
    StructField("workspace_id", StringType(), True),
    StructField("user_id", StringType(), True),
    StructField("last_updated_timestamp", LongType(), True),
    StructField("creation_timestamp", LongType(), True),
    StructField("description", StringType(), True),
    StructField("aliases", StringType(), True),          # JSON string
    StructField("latest_versions", StringType(), True),  # JSON string
    StructField("discovered_at", TimestampType(), False),
])

# All versions per registered model, enumerated via the model-versions search
# REST endpoint. Cached so the Model Registry drill-down reads Lakebase instead
# of a live search on every model expand. `name` is the 3-part UC FQN.
MODEL_VERSIONS_SCHEMA = StructType([
    StructField("name", StringType(), False),
    StructField("version", StringType(), False),
    StructField("workspace_id", StringType(), True),
    StructField("user_id", StringType(), True),
    StructField("creation_timestamp", LongType(), True),
    StructField("last_updated_timestamp", LongType(), True),
    StructField("status", StringType(), True),
    StructField("description", StringType(), True),
    StructField("source", StringType(), True),
    StructField("run_id", StringType(), True),
    StructField("aliases", StringType(), True),  # JSON string
    StructField("discovered_at", TimestampType(), False),
])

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

TRACE_DETAILS_SCHEMA = StructType([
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

# COMMAND ----------

# MAGIC %md
# MAGIC ## Discover Workspace Hosts
# MAGIC
# MAGIC Use the system table experiments to find which workspaces have MLflow data,
# MAGIC then resolve their hosts via the Accounts API.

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
    """Execute SQL via SQL Statements API."""
    if not WAREHOUSE_ID:
        print("  ⚠️  No warehouse ID — cannot query system tables")
        return []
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
        print(f"  ⚠️  SQL failed: {exc}")
        return []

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
        print(f"  ⚠️  SQL {status}: {err.get('message', '')[:200]}")
        return []
    cols = [c["name"] for c in resp.get("manifest", {}).get("schema", {}).get("columns", [])]
    return [dict(zip(cols, row)) for row in _all_chunks(resp)]

# COMMAND ----------

# Get workspace IDs that have experiments (from system tables)
print("▸ Finding workspaces with MLflow experiments ...")
ws_rows = _execute_sql("""
    SELECT DISTINCT CAST(workspace_id AS STRING) AS workspace_id
    FROM system.mlflow.experiments_latest
    WHERE delete_time IS NULL
""")
experiment_workspace_ids = set(r["workspace_id"] for r in ws_rows if r.get("workspace_id"))
print(f"  ✅ {len(experiment_workspace_ids)} workspaces have MLflow experiments")

# COMMAND ----------

# Resolve workspace hosts from Lakebase workspace_registry table
print("▸ Resolving workspace hosts from Lakebase workspace_registry ...")
workspace_hosts = {}
_host_resolution_log = []

import uuid
import psycopg2
import requests as _http

def _get_lakebase_conn():
    """Connect to Lakebase using SDK credentials. Supports both Autoscaling and Provisioned."""
    w = WorkspaceClient()
    me = w.current_user.me()
    pg_user = me.user_name
    pg_password = None
    host = w.config.host.rstrip("/")

    def _get_token():
        try:
            return w.config.authenticate().get("Authorization", "").replace("Bearer ", "")
        except Exception:
            return dbutils.notebook.entry_point.getDbutils().notebook().getContext().apiToken().get()

    # Autoscaling Lakebase: explicit endpoint path
    if LAKEBASE_ENDPOINT_PATH:
        try:
            token = _get_token()
            resp = _http.post(f"{host}/api/2.0/postgres/credentials",
                headers={"Authorization": f"Bearer {token}", "Content-Type": "application/json"},
                json={"endpoint": LAKEBASE_ENDPOINT_PATH})
            resp.raise_for_status()
            pg_password = resp.json().get("token", "")
            if pg_password:
                print(f"  Autoscaling credential OK (endpoint={LAKEBASE_ENDPOINT_PATH})")
        except Exception as e:
            print(f"  Autoscaling credential failed: {e}")

    # Provisioned SDK
    if not pg_password and LAKEBASE_INSTANCE and hasattr(w, "database"):
        try:
            creds = w.database.generate_database_credential(instance_names=[LAKEBASE_INSTANCE])
            pg_password = creds.token
        except Exception as e:
            print(f"  Provisioned SDK credential failed: {e}")

    # Fallback to Provisioned REST
    if not pg_password and LAKEBASE_INSTANCE:
        token = _get_token()
        resp = _http.post(f"{host}/api/2.0/database/credentials",
            headers={"Authorization": f"Bearer {token}", "Content-Type": "application/json"},
            json={"instance_names": [LAKEBASE_INSTANCE], "request_id": str(uuid.uuid4())})
        resp.raise_for_status()
        pg_password = resp.json().get("token", "")

    if not pg_password:
        raise RuntimeError("Could not generate Lakebase credentials — set lakebase_endpoint_path (Autoscaling) or lakebase_instance (Provisioned)")

    return psycopg2.connect(host=LAKEBASE_DNS, port=5432, database=LAKEBASE_DATABASE,
        user=pg_user, password=pg_password, sslmode="require", connect_timeout=15)

# Cross-workspace host resolution (Tier 3) only runs when explicitly enabled.
# When disabled (default), the workflow processes only the local workspace —
# the Tier 1 path. Cross-workspace observability is served by the UC SQL
# discovery tasks (07, 08), not by this REST fan-out.
# ── Populate workspace_registry (id → name / host / deployment) ──────────────
# UNCONDITIONAL: the app reads workspace_registry from Lakebase for the workspace
# picker's human-readable names AND the "Open in MLflow" host links, so it must be
# filled even when cross-workspace REST fan-out (Tier 3) is OFF — which is the
# default, and why b4nc10's registry was empty. Sourced from the cached
# system.access.workspaces_latest (the workflow's one system-table read); the app
# itself never queries it. Fail-open so a Lakebase/permission hiccup never fails run.
try:
    _wsl_rows = _execute_sql(
        "SELECT CAST(workspace_id AS STRING) AS workspace_id, "
        "       workspace_url, workspace_name "
        "FROM system.access.workspaces_latest "
        "WHERE status = 'RUNNING' AND workspace_url IS NOT NULL"
    )
    _reg_rows = []
    for r in _wsl_rows:
        ws_id = str(r.get("workspace_id") or "")
        host = (r.get("workspace_url") or "").rstrip("/")
        name = r.get("workspace_name") or ""
        if not ws_id or not host:
            continue
        dep = host.replace("https://", "").split(".")[0]
        _reg_rows.append((ws_id, host, name, dep))
    if _reg_rows:
        _reg_conn = _get_lakebase_conn()
        try:
            with _reg_conn.cursor() as cur:
                # Ensure the table exists (the app creates it too, but the workflow
                # may run before the app's startup hook has).
                cur.execute(
                    """CREATE TABLE IF NOT EXISTS workspace_registry (
                           workspace_id    TEXT PRIMARY KEY,
                           workspace_host  TEXT NOT NULL,
                           workspace_name  TEXT DEFAULT '',
                           deployment_name TEXT DEFAULT '',
                           last_updated    TIMESTAMP WITH TIME ZONE DEFAULT NOW()
                       )"""
                )
                for ws_id, host, name, dep in _reg_rows:
                    cur.execute(
                        """INSERT INTO workspace_registry (workspace_id, workspace_host, workspace_name, deployment_name, last_updated)
                           VALUES (%s, %s, %s, %s, NOW())
                           ON CONFLICT (workspace_id) DO UPDATE SET
                               workspace_host  = EXCLUDED.workspace_host,
                               workspace_name  = EXCLUDED.workspace_name,
                               deployment_name = EXCLUDED.deployment_name,
                               last_updated    = NOW()""",
                        (ws_id, host, name, dep),
                    )
            _reg_conn.commit()
            _named = sum(1 for _, _, n, _ in _reg_rows if n)
            print(f"  ✅ workspace_registry: upserted {len(_reg_rows)} workspaces ({_named} with names) from system.access.workspaces_latest")
        finally:
            try: _reg_conn.close()
            except Exception: pass
    else:
        print("  ⚠️  system.access.workspaces_latest returned no usable rows — workspace_registry not updated")
except Exception as exc:
    print(f"  ⚠️  workspace_registry population failed ({type(exc).__name__}: {exc})")

_lb_conn_for_refresh = None
if CROSS_WS_FANOUT_ENABLED:
    try:
        _lb_conn_for_refresh = _get_lakebase_conn()
        with _lb_conn_for_refresh.cursor() as cur:
            cur.execute("SELECT workspace_id, workspace_host FROM workspace_registry WHERE workspace_host IS NOT NULL")
            for row in cur.fetchall():
                ws_id = str(row[0])
                if ws_id in experiment_workspace_ids:
                    workspace_hosts[ws_id] = row[1]
        _host_resolution_log.append(f"lakebase: {len(workspace_hosts)} hosts matched")
        print(f"  ✅ Lakebase workspace_registry: {len(workspace_hosts)} hosts matched (of {len(experiment_workspace_ids)} with experiments)")
    except Exception as exc:
        _host_resolution_log.append(f"lakebase: {type(exc).__name__}: {str(exc)[:200]}")
        print(f"  ⚠️  Lakebase workspace_registry read failed: {exc}")

    # Fallback: enumerate workspaces via system.access.workspaces_latest (no
    # Accounts API auth scopes needed — queryable from any workspace with the SQL
    # warehouse). Fills in any workspace that has experiments but isn't in the
    # registry yet.
    _unresolved = experiment_workspace_ids - set(workspace_hosts.keys())
    _ws_to_upsert = []
    if _unresolved:
        print(f"▸ Resolving {len(_unresolved)} remaining workspace(s) via system.access.workspaces_latest ...")
        try:
            rows = _execute_sql(
                "SELECT CAST(workspace_id AS STRING) AS workspace_id, "
                "       workspace_url, workspace_name "
                "FROM system.access.workspaces_latest "
                "WHERE status = 'RUNNING' AND workspace_url IS NOT NULL"
            )
            added = 0
            for r in rows:
                ws_id = str(r.get("workspace_id") or "")
                host = (r.get("workspace_url") or "").rstrip("/")
                name = r.get("workspace_name") or ""
                if not ws_id or not host:
                    continue
                dep = host.replace("https://", "").split(".")[0]
                _ws_to_upsert.append((ws_id, host, name, dep))
                if ws_id in experiment_workspace_ids and ws_id not in workspace_hosts:
                    workspace_hosts[ws_id] = host
                    added += 1
            _host_resolution_log.append(f"system.access.workspaces_latest: +{added} hosts (of {len(_unresolved)} unresolved)")
            print(f"  ✅ system.access.workspaces_latest: added {added} hosts (of {len(_unresolved)} unresolved)")
        except Exception as exc:
            _host_resolution_log.append(f"system.access.workspaces_latest: {type(exc).__name__}: {str(exc)[:200]}")
            print(f"  ⚠️  system.access.workspaces_latest failed: {exc}")

        if _ws_to_upsert and _lb_conn_for_refresh is not None:
            try:
                with _lb_conn_for_refresh.cursor() as cur:
                    for ws_id, host, name, dep in _ws_to_upsert:
                        cur.execute(
                            """INSERT INTO workspace_registry (workspace_id, workspace_host, workspace_name, deployment_name, last_updated)
                               VALUES (%s, %s, %s, %s, NOW())
                               ON CONFLICT (workspace_id) DO UPDATE SET
                                   workspace_host = EXCLUDED.workspace_host,
                                   workspace_name = EXCLUDED.workspace_name,
                                   deployment_name = EXCLUDED.deployment_name,
                                   last_updated = NOW()""",
                            (ws_id, host, name, dep),
                        )
                    _lb_conn_for_refresh.commit()
                print(f"  ✅ Persisted {len(_ws_to_upsert)} workspaces to workspace_registry")
            except Exception as exc:
                print(f"  ⚠️  workspace_registry upsert failed: {exc}")

    if _lb_conn_for_refresh is not None:
        try:
            _lb_conn_for_refresh.close()
        except Exception:
            pass
else:
    _host_resolution_log.append("cross-workspace fan-out disabled (Tier 1 only)")
    print("  ℹ️  Cross-workspace fan-out disabled — local workspace only")

# Always include the current workspace — the workflow runs as the user
# who has full access to their own MLflow experiments and traces
try:
    _local_w = WorkspaceClient()
    _local_host = _local_w.config.host.rstrip("/")
    # Numeric workspace id (what every other table uses). The orgId Spark conf isn't
    # set on serverless, which left this keyed by the URL name.
    _local_ws_id = ""
    try:
        _local_ws_id = str(_local_w.get_workspace_id() or "")
    except Exception:
        pass
    if not _local_ws_id:
        try:
            _local_ws_id = spark.conf.get("spark.databricks.clusterUsageTags.orgId", "")
        except Exception:
            _local_ws_id = ""
    if _local_host and _local_ws_id:
        workspace_hosts[_local_ws_id] = _local_host
        _host_resolution_log.append(f"current workspace: {_local_ws_id} → {_local_host}")
        print(f"  ✅ Added current workspace: {_local_ws_id} → {_local_host}")
    elif _local_host:
        # Use host as a fallback key if we can't get the workspace ID
        workspace_hosts["local"] = _local_host
        _host_resolution_log.append(f"current workspace: local → {_local_host}")
        print(f"  ✅ Added current workspace: local → {_local_host}")
except Exception as exc:
    print(f"  ⚠️  Could not add current workspace: {exc}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Fetch Traces via SDK Cross-Workspace

# COMMAND ----------

def _get_sp_workspace_token(host: str) -> Optional[str]:
    """Mint a workspace-scoped SP token via M2M client_credentials. Returns None
    if SP creds aren't configured or exchange fails."""
    if not SP_CLIENT_ID or not SP_CLIENT_SECRET:
        return None
    try:
        r = _http.post(
            f"{host.rstrip('/')}/oidc/v1/token",
            data={
                "grant_type": "client_credentials",
                "client_id": SP_CLIENT_ID,
                "client_secret": SP_CLIENT_SECRET,
                "scope": "all-apis",
            },
            timeout=30,
        )
        if r.status_code == 200:
            return r.json().get("access_token") or None
    except Exception:
        pass
    return None


def fetch_traces_for_workspace(ws_id, host, max_traces=100):
    """Fetch traces + details from a remote workspace.

    Auth strategy: prefer an SP-minted workspace token (when SP creds + workspace
    grant are configured). Fall back to the runner's OAuth via WorkspaceClient(host=...).
    SP path returns data the runner can't see (other users' MLflow data); OAuth
    fallback only works for the local workspace.

    Uses raw `requests` (via `_http`) for remote MLflow calls because Databricks
    Serverless Compute's egress filter rejects cross-workspace SDK HTTP calls
    with "Cert validation failed". The /oidc/v1/token exchange and raw HTTP both
    bypass that filter.

    Returns (summaries, details, diag). Both filtered by RETENTION_CUTOFF_MS.
    """
    diag = {"ws_id": ws_id, "host": host, "status": "?", "exp_count": 0,
            "trace_count": 0, "detail_count": 0, "detail_errors": 0,
            "auth": "?", "error": None}
    try:
        sp_token = _get_sp_workspace_token(host)
        # Mask env vars so SDK uses the explicit host (not the local workspace)
        saved_env = {}
        for key in ["DATABRICKS_HOST", "DATABRICKS_ACCOUNT_ID"]:
            if key in os.environ:
                saved_env[key] = os.environ.pop(key)
        try:
            if sp_token:
                # Raw HTTP path with SP workspace token
                token = sp_token
                diag["auth"] = "sp"
                def _api_post(path, body):
                    r = _http.post(f"{host.rstrip('/')}{path}",
                        headers={"Authorization": f"Bearer {token}", "Content-Type": "application/json"},
                        json=body, timeout=30)
                    if r.status_code >= 400:
                        raise RuntimeError(f"HTTP {r.status_code} {path}: {r.text[:300]}")
                    return r.json()
                def _api_get(path, params):
                    r = _http.get(f"{host.rstrip('/')}{path}",
                        headers={"Authorization": f"Bearer {token}"},
                        params=params, timeout=30)
                    if r.status_code >= 400:
                        raise RuntimeError(f"HTTP {r.status_code} {path}: {r.text[:300]}")
                    return r.json()
            else:
                # The local workspace: reuse the notebook's own client. A fresh
                # WorkspaceClient(host=...) with DATABRICKS_HOST masked fell through to
                # databricks-cli auth, which serverless rejects, so this path returned
                # nothing on every run. Remote workspaces without SP creds still try it.
                if host.rstrip("/") == _local_host:
                    w = _local_w
                    diag["auth"] = "notebook"
                else:
                    w = WorkspaceClient(host=host)
                    diag["auth"] = "runner_oauth"
                def _api_post(path, body):
                    return w.api_client.do("POST", path, body=body)
                def _api_get(path, params):
                    return w.api_client.do("GET", path, query=params)

            # Get experiments
            exp_resp = _api_post("/api/2.0/mlflow/experiments/search",
                {"max_results": 50, "order_by": ["last_update_time DESC"]})
            experiments = exp_resp.get("experiments", [])
            diag["exp_count"] = len(experiments)

            exp_ids = [e["experiment_id"] for e in experiments if e.get("experiment_id")]
            if not exp_ids:
                diag["status"] = "ok_no_experiments"
                return [], [], diag

            # Get traces per experiment (summaries first, details after)
            all_traces: List[Dict[str, Any]] = []
            all_details: List[Dict[str, Any]] = []
            for eid in exp_ids:
                try:
                    trace_resp = _api_get("/api/2.0/mlflow/traces",
                        {"experiment_ids": eid, "max_results": max_traces})
                    for t in trace_resp.get("traces", []):
                        info = t.get("info", {})
                        meta = info.get("trace_metadata", {})
                        tags = info.get("tags", {})
                        rid = t.get("request_id") or info.get("request_id", "")
                        if not rid:
                            continue
                        ts_ms = t.get("timestamp_ms") or info.get("timestamp_ms") or 0
                        try:
                            ts_ms = int(ts_ms)
                        except (TypeError, ValueError):
                            ts_ms = 0
                        # Time-window filter: skip traces older than retention cutoff
                        if ts_ms and ts_ms < RETENTION_CUTOFF_MS:
                            continue
                        all_traces.append({
                            "request_id": rid,
                            "workspace_id": ws_id,
                            "experiment_id": eid,
                            "trace_name": tags.get("mlflow.traceName", ""),
                            "state": info.get("state", t.get("state", "")),
                            "request_time": str(ts_ms or ""),
                            "execution_duration": info.get("execution_duration"),
                            "model_id": meta.get("mlflow.modelId", ""),
                            "session_id": meta.get("mlflow.trace.session", ""),
                            "trace_user": meta.get("mlflow.user", ""),
                            "source": meta.get("mlflow.source.name", ""),
                            "tags": json.dumps(tags),
                            "data_source": "rest_api",
                        })

                        # Fetch full detail (spans + payloads) for the cache.
                        try:
                            detail_resp = _api_get(f"/api/2.0/mlflow/traces/{rid}", {})
                            trace_obj = detail_resp.get("trace", {}) or detail_resp
                            trace_info_obj = trace_obj.get("trace_info", {}) or {}
                            trace_data = trace_obj.get("trace_data", {}) or {}
                            ti_json = json.dumps(trace_info_obj)
                            td_json = json.dumps(trace_data)
                            all_details.append({
                                "workspace_id": ws_id,
                                "request_id": rid,
                                "experiment_id": eid,
                                "trace_info": ti_json,
                                "trace_data": td_json,
                                "request_raw": trace_info_obj.get("request") or trace_data.get("request") or "",
                                "response_raw": trace_info_obj.get("response") or trace_data.get("response") or "",
                                "size_bytes": len(ti_json) + len(td_json),
                                "source_type": "mlflow_rest",
                            })
                        except Exception as detail_exc:
                            diag["detail_errors"] += 1
                            if not diag["error"]:
                                diag["error"] = f"detail rid={rid}: {str(detail_exc)[:120]}"
                except Exception as exc:
                    diag["error"] = f"trace query exp={eid}: {exc}"

            diag["trace_count"] = len(all_traces)
            diag["detail_count"] = len(all_details)
            diag["status"] = "ok"
            return all_traces, all_details, diag
        finally:
            os.environ.update(saved_env)
    except Exception as exc:
        diag["status"] = "error"
        diag["error"] = str(exc)[:200]
        return [], [], diag

# COMMAND ----------

# MAGIC %md
# MAGIC ## Fan Out Across Workspaces

# COMMAND ----------

all_traces = []
all_details = []
all_diagnostics = []
now = datetime.now(timezone.utc)

# Narrow-scope filter (rollout testing): keep only the target workspace if set.
if NARROW_TEST_WS:
    workspace_hosts = {k: v for k, v in workspace_hosts.items() if str(k) == NARROW_TEST_WS}
    _host_resolution_log.append(f"narrow filter: {len(workspace_hosts)} host(s) match {NARROW_TEST_WS}")
    print(f"  ▸ Narrow filter active — fanning out to {len(workspace_hosts)} workspace(s) only")

print(f"▸ Fetching traces (+ details) from {len(workspace_hosts)} workspaces via SDK ...")

if workspace_hosts:
    with ThreadPoolExecutor(max_workers=min(len(workspace_hosts), 5)) as pool:
        futures = {
            pool.submit(fetch_traces_for_workspace, ws_id, host): ws_id
            for ws_id, host in workspace_hosts.items()
        }
        for fut in as_completed(futures, timeout=300):
            ws_id = futures[fut]
            try:
                traces, details, diag = fut.result()
                all_traces.extend(traces)
                all_details.extend(details)
                all_diagnostics.append(diag)
                msg = (f"ws={ws_id} auth={diag.get('auth','?')}: {diag['exp_count']} exps, "
                       f"{diag['trace_count']} traces, {diag['detail_count']} details "
                       f"({diag['detail_errors']} detail errors)")
                if diag.get("error"):
                    print(f"  ⚠️  {msg} — {diag['error'][:100]}")
                else:
                    print(f"  ✅ {msg}")
            except Exception as exc:
                print(f"  ⚠️  ws={ws_id} failed: {exc}")
                all_diagnostics.append({"ws_id": ws_id, "status": "exception", "error": str(exc)[:200]})

ws_with_traces = sum(1 for d in all_diagnostics if d.get("trace_count", 0) > 0)
ws_with_errors = sum(1 for d in all_diagnostics if d.get("status") == "error")
print(f"\n✅ Total: {len(all_traces)} traces, {len(all_details)} details "
      f"from {ws_with_traces} workspaces ({ws_with_errors} errors)")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Write to Delta Table

# COMMAND ----------

if all_traces:
    trace_rows = []
    for t in all_traces:
        trace_rows.append((
            t["request_id"],
            t["workspace_id"],
            t.get("experiment_id", ""),
            t.get("trace_name", ""),
            t.get("state", ""),
            t.get("request_time", ""),
            t.get("execution_duration"),
            t.get("model_id", ""),
            t.get("session_id", ""),
            t.get("trace_user", ""),
            t.get("source", ""),
            t.get("tags", "{}"),
            t.get("data_source", "rest_api"),
            now,
        ))
    traces_df = spark.createDataFrame(trace_rows, TRACES_SCHEMA)
    traces_df.write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(TRACES_TABLE)
    count = spark.read.table(TRACES_TABLE).count()
    print(f"✅ Wrote {count} traces to Delta: {TRACES_TABLE}")
else:
    # Write empty table to ensure it exists
    empty_df = spark.createDataFrame([], TRACES_SCHEMA)
    empty_df.write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(TRACES_TABLE)
    print("ℹ️  No traces found — empty Delta table written")

# COMMAND ----------

# Write trace detail snapshot (full spans + payloads) for the cross-workspace cache.
if all_details:
    detail_rows = [(
        d["workspace_id"],
        d["request_id"],
        d.get("experiment_id", ""),
        d.get("trace_info", "{}"),
        d.get("trace_data", "{}"),
        d.get("request_raw", "") or "",
        d.get("response_raw", "") or "",
        int(d.get("size_bytes") or 0),
        d.get("source_type", "mlflow_rest"),
        now,
    ) for d in all_details]
    details_df = spark.createDataFrame(detail_rows, TRACE_DETAILS_SCHEMA)
    details_df.write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(TRACE_DETAILS_TABLE)
    detail_count = spark.read.table(TRACE_DETAILS_TABLE).count()
    print(f"✅ Wrote {detail_count} trace details to Delta: {TRACE_DETAILS_TABLE}")
else:
    empty_df = spark.createDataFrame([], TRACE_DETAILS_SCHEMA)
    empty_df.write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(TRACE_DETAILS_TABLE)
    print("ℹ️  No trace details to write — empty Delta table written")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Registered models (UC Model Registry → Lakebase cache)
# MAGIC
# MAGIC Enumerate UC registered models via REST on the deploy workspace so the app's
# MAGIC Model Registry view reads Lakebase instead of a live search on every load.
# MAGIC Deploy-workspace scope (same as the app's previous live call). Fail-open.

# COMMAND ----------

model_rows = []
# Resolve the deploy workspace id defensively — spark.conf.get raises
# CONFIG_NOT_AVAILABLE on serverless (the 2-arg default is NOT honored for this
# key), which would otherwise abort the whole enumeration below.
try:
    _mw_ws_id = spark.conf.get("spark.databricks.clusterUsageTags.orgId")
except Exception:
    _mw_ws_id = None
if not _mw_ws_id:
    # Fall back to the local workspace id resolved earlier for host mapping.
    _mw_ws_id = _local_ws_id if "_local_ws_id" in dir() else None
try:
    _mw = WorkspaceClient()
    page_token = None
    pages = 0
    while pages < 50:  # safety bound; 100/page → up to 5k models
        params = {"max_results": 100}
        if page_token:
            params["page_token"] = page_token
        resp = _mw.api_client.do(
            "GET", "/api/2.0/mlflow/unity-catalog/registered-models/search", query=params
        )
        for m in (resp.get("registered_models") or []):
            model_rows.append((
                m.get("name", ""),
                _mw_ws_id,
                m.get("user_id"),
                int(m["last_updated_timestamp"]) if m.get("last_updated_timestamp") is not None else None,
                int(m["creation_timestamp"]) if m.get("creation_timestamp") is not None else None,
                # search endpoint returns `description`, not `comment`
                m.get("description") or m.get("comment"),
                json.dumps(m.get("aliases") or []),
                json.dumps(m.get("latest_versions") or []),
                now,
            ))
        page_token = resp.get("next_page_token")
        pages += 1
        if not page_token:
            break
    print(f"  ✅ enumerated {len(model_rows)} registered models")
except Exception as exc:
    print(f"  ⚠️  registered-models enumeration unavailable: {exc}")
    model_rows = []

if model_rows:
    spark.createDataFrame(model_rows, MODEL_REGISTRY_SCHEMA).write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(MODEL_REGISTRY_TABLE)
else:
    spark.createDataFrame([], MODEL_REGISTRY_SCHEMA).write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(MODEL_REGISTRY_TABLE)
print(f"✅ Wrote {len(model_rows)} rows to {MODEL_REGISTRY_TABLE}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Model versions (UC Model Registry → Lakebase cache)
# MAGIC
# MAGIC Enumerate every version per registered model via the model-versions search
# MAGIC REST endpoint so the app's per-model drill-down reads Lakebase instead of a
# MAGIC live search on every expand. Bounded (versions/model + total) and fail-open.

# COMMAND ----------

# Bounds so a metastore with many models/versions can't make this task unbounded.
_MV_PER_MODEL = 200      # newest versions kept per model
_MV_TOTAL_CAP = 50000    # hard cap across all models
version_rows = []
if model_rows:
    _mvw = WorkspaceClient()
    _model_names = [m[0] for m in model_rows if m[0]]
    def _fetch_versions(mname):
        """Newest-first versions for one model, capped at _MV_PER_MODEL. Orders by
        last_updated_timestamp DESC so the cap keeps the NEWEST versions (not an
        arbitrary page order); retries once without order_by if the endpoint rejects
        it, so an unsupported order_by never silently zeroes a model. Escapes single
        quotes in the name so a name with an apostrophe can't break the filter."""
        name_esc = mname.replace("'", "''")
        for order_by in (["last_updated_timestamp DESC"], None):
            got, token = [], None
            try:
                while len(got) < _MV_PER_MODEL:
                    p = {"filter": f"name='{name_esc}'", "max_results": 50}
                    if order_by:
                        p["order_by"] = order_by
                    if token:
                        p["page_token"] = token
                    resp = _mvw.api_client.do(
                        "GET", "/api/2.0/mlflow/unity-catalog/model-versions/search", query=p
                    )
                    batch = resp.get("model_versions") or []
                    got.extend(batch)
                    token = resp.get("next_page_token")
                    if not token or not batch:
                        break
                return got[:_MV_PER_MODEL]
            except Exception as exc:
                if order_by is None:  # unordered attempt also failed → give up on this model
                    print(f"  ⚠️  version enumeration failed for {mname}: {exc}")
                    return []
        return []

    for _mname in _model_names:
        if len(version_rows) >= _MV_TOTAL_CAP:
            print(f"  ⚠️  hit total version cap ({_MV_TOTAL_CAP}) — stopping enumeration")
            break
        for v in _fetch_versions(_mname):
            version_rows.append((
                v.get("name", _mname),
                str(v.get("version", "")),
                _mw_ws_id,
                v.get("user_id"),
                int(v["creation_timestamp"]) if v.get("creation_timestamp") is not None else None,
                int(v["last_updated_timestamp"]) if v.get("last_updated_timestamp") is not None else None,
                v.get("status"),
                v.get("description") or v.get("comment"),
                v.get("source"),
                v.get("run_id"),
                json.dumps(v.get("aliases") or []),
                now,
            ))
    print(f"  ✅ enumerated {len(version_rows)} model versions across {len(_model_names)} models")

try:
    _mv_table_exists = spark.catalog.tableExists(MODEL_VERSIONS_TABLE)
except Exception:
    _mv_table_exists = False

if version_rows:
    spark.createDataFrame(version_rows, MODEL_VERSIONS_SCHEMA).write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(MODEL_VERSIONS_TABLE)
    print(f"✅ Wrote {len(version_rows)} rows to {MODEL_VERSIONS_TABLE}")
elif model_rows and _mv_table_exists:
    # Models exist but enumeration produced zero versions — almost certainly a
    # transient/permission failure this run (real models virtually always have
    # ≥1 version). Preserve the last-good table instead of overwriting it empty,
    # which would blank the Model Registry drill-down for every model until the
    # next fully-successful run. Self-heals on the next good run.
    print(f"⚠️  0 versions enumerated for {len(model_rows)} models — preserving existing {MODEL_VERSIONS_TABLE} (assumed transient)")
else:
    # No registered models at all, or the table doesn't exist yet → (re)initialize empty.
    spark.createDataFrame([], MODEL_VERSIONS_SCHEMA).write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(MODEL_VERSIONS_TABLE)
    print(f"✅ Wrote 0 rows to {MODEL_VERSIONS_TABLE}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Summary

# COMMAND ----------

# Diagnostic summary
error_types = {}
for d in all_diagnostics:
    if d.get("error"):
        err = d["error"]
        if "403" in err:
            error_types["403_forbidden"] = error_types.get("403_forbidden", 0) + 1
        elif "400" in err:
            error_types["400_bad_request"] = error_types.get("400_bad_request", 0) + 1
        elif "error" in d.get("status", ""):
            error_types["other"] = error_types.get("other", 0) + 1

total_detail_errors = sum(d.get("detail_errors", 0) for d in all_diagnostics)
auth_breakdown = {"sp": 0, "runner_oauth": 0, "?": 0}
for d in all_diagnostics:
    auth_breakdown[d.get("auth", "?")] = auth_breakdown.get(d.get("auth", "?"), 0) + 1
result = {
    "status": "success",
    "workspaces_with_experiments": len(experiment_workspace_ids),
    "workspaces_with_hosts": len(workspace_hosts),
    "workspaces_queried": len(all_diagnostics),
    "workspaces_with_traces": ws_with_traces,
    "total_traces": len(all_traces),
    "total_trace_details": len(all_details),
    "total_detail_errors": total_detail_errors,
    "registered_models": len(model_rows),
    "model_versions": len(version_rows),
    "retention_days": RETENTION_DAYS,
    "sp_auth_enabled": bool(SP_CLIENT_ID),
    "narrow_test_ws": NARROW_TEST_WS or None,
    "auth_breakdown": auth_breakdown,
    "error_breakdown": error_types,
    "sample_errors": [d["error"][:150] for d in all_diagnostics if d.get("error")][:5],
    "account_id_set": bool(ACCOUNT_ID),
    "sample_hosts": dict(list(workspace_hosts.items())[:3]),
    "host_resolution_log": _host_resolution_log,
    "discovered_at": now.isoformat(),
}
print(json.dumps(result, indent=2))
dbutils.notebook.exit(json.dumps(result))

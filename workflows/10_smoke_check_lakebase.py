# Databricks notebook source
# MAGIC %md
# MAGIC # Lakebase smoke check
# MAGIC
# MAGIC Final task in the discovery workflow. Connects to Lakebase and asserts
# MAGIC every table the deployed app reads from exists. Surfaces row counts so a
# MAGIC silent-empty-table failure (like the gateway_usage_daily transaction
# MAGIC bug) shows up here as a workflow FAILED instead of as empty UI screens.
# MAGIC
# MAGIC Three categories:
# MAGIC
# MAGIC | Category    | Behaviour                                              |
# MAGIC |-------------|--------------------------------------------------------|
# MAGIC | `required`  | Must exist AND have ≥1 row. Failure raises.           |
# MAGIC | `expected`  | Must exist. 0 rows is allowed (quiet workspace) but   |
# MAGIC |             | logged at WARN. Doc gap if perpetually empty.         |
# MAGIC | `optional`  | App-managed; created on first user action. Existence  |
# MAGIC |             | NOT required.                                          |

# COMMAND ----------

# Dependencies come from the job's `default` environment (databricks.yml): databricks-sdk>=0.172,
# httpx, psycopg2-binary, requests, mlflow. Installing them here again (%pip + restartPython)
# cost ~1 min per task. For an interactive run, attach that environment or %pip install them.

# COMMAND ----------

import json
import psycopg2
from databricks.sdk import WorkspaceClient

dbutils.widgets.text("lakebase_dns", "", "Lakebase host (DNS)")
dbutils.widgets.text("lakebase_database", "control_plane", "Lakebase database")
dbutils.widgets.text("lakebase_instance", "", "Lakebase instance name (Provisioned only)")
dbutils.widgets.text("lakebase_endpoint_path", "", "Lakebase endpoint path (Autoscaling only)")

DNS = dbutils.widgets.get("lakebase_dns")
DB = dbutils.widgets.get("lakebase_database")
INSTANCE = dbutils.widgets.get("lakebase_instance")
ENDPOINT_PATH = dbutils.widgets.get("lakebase_endpoint_path")

if not DNS:
    raise ValueError("lakebase_dns must be set via job parameters")
if not INSTANCE and not ENDPOINT_PATH:
    raise ValueError("Either lakebase_instance or lakebase_endpoint_path must be set")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Table contract
# MAGIC
# MAGIC Source: every `FROM <table>` reference in `control-plane-app/backend/services/`.
# MAGIC Required tables are those the dashboard relies on for non-empty rendering of a
# MAGIC primary KPI. Expected tables are populated by discovery but may be 0 in a quiet
# MAGIC workspace. Optional tables are app-managed (created lazily on user action).

# COMMAND ----------

REQUIRED = [
    # Sync workflow → Delta → Lakebase. If any of these are missing or empty
    # post-sync, a primary dashboard tab WILL render empty and we want CI red.
    "discovered_agents",
    "billing_user_endpoint_daily",
    "billing_user_cost_daily",
    "billing_token_daily",
    "billing_product_daily",
    "gateway_usage_daily",
    "gateway_usage_hourly",
    "user_analytics_daily",
    "user_analytics_heatmap",
    "uag_usage_summary",
    "uag_usage_breakdown",
]

EXPECTED = [
    # Populated by discovery but legitimately empty in some workspaces.
    # We assert existence; row count of 0 produces a WARN, not a failure.
    "billing_serving_daily",         # may be empty if no model serving in last 90d
    "billing_cost_by_tag",           # MODEL_SERVING $ by custom_tag; empty if no tagged serving usage
    "billing_external_model_spend",  # external LLM $ via Unity Gateway; empty if no external-model routing
    "lakebase_uc_catalogs",          # UC-registered Lakebase databases; empty when none are registered
    "lakebase_instances",            # account Lakebase inventory; legitimately empty on some workspaces (gh #73) — existence asserted, 0 rows only warns
    "observability_traces",
    "observability_trace_details",
    "observability_experiments",
    "observability_runs",
    "vector_search_endpoints",       # workspace may have no Vector Search endpoints
    "vector_search_indexes",         # endpoints can exist with 0 indexes
    "vector_search_health_history",
    "kb_billing_daily",              # only populated when Vector Search indexes exist
    "uag_mcp_tool_daily",            # only populated when MCP services route through UAG v2
    "uag_guardrail_daily",           # only populated when endpoints have UAG v2 guardrails active
    "uag_usage_timeseries_daily",    # daily UAG v2 usage series; empty when no v2 traffic
    "agent_tool_usage",              # TOOL/RETRIEVER span rollup; empty when no traced agents
    "agent_eval_scores",             # MLflow-3 assessment rollup; empty when no eval'd traces
    "ai_audit_summary",              # AI activity rollup from system.access.audit; empty if audit unreadable
    "ai_audit_recent",               # recent AI audit events; empty if audit unreadable
    "mlflow_registered_models",       # UC registered models (deploy-ws); empty if none / not readable
    "mlflow_model_versions",          # all versions per registered model; empty if none / not readable
    "uag_coding_agent_usage",        # coding-agent activity; empty when no coding-agent traffic
    "uag_throttling_daily",          # 429/5xx per endpoint; empty when no throttling/errors
    "uag_fallback_routing_daily",    # smart-routing fallbacks per endpoint; empty when no fallbacks
    "vs_index_usage_daily",          # Vector Search index query/error usage from audit; empty when no VS traffic in window
    "vs_index_callers",              # top callers per VS index; empty when no VS traffic in window
    "vs_errors_daily",               # VS errors by HTTP status; empty when no VS errors in window
    "vs_caller_class_daily",         # VS requests by caller class; empty when no VS traffic in window
    "lakebase_health_daily",         # Lakebase connections / DB size per project; empty if gauges unreadable
    "lakebase_wait_events",          # Lakebase wait events per workspace; empty if counters unreadable
    "lakebase_cost_by_project",      # Lakebase $ per project_id; empty when no project-tagged LAKEBASE usage
    "lakebase_session_daily",        # Lakebase sessions / transactions per project; empty if counters unreadable
    "lakebase_errors_daily",         # Postgres errors by SQLSTATE; empty if logs unreadable / no errors
    "lakebase_top_queries",          # heaviest statements per workspace; empty if pg_stat_statements unreadable
    "uag_budget_status",             # account Budgets API config inventory; empty without account creds
    "serving_endpoints_inventory",   # account-wide served-entity inventory; empty if served_entities unreadable
    "model_services_inventory",      # v3 UC model services; empty if model-services API unreadable
    "gateway_services_inventory",    # v3 UC services (model / MCP / provider / agent) + config; empty if lists unreadable
    "uag_service_usage",             # per-service traffic from system.ai_gateway.usage; empty when no gateway traffic
    "uag_endpoint_service_map",      # endpoint_id → service (attributes gateway billing); empty when no gateway traffic
    "uag_usage_daily_fact",          # filterable daily gateway fact (30d); empty when no gateway traffic
    "uag_service_tags",              # service tag map; empty when services carry no tags
    "uag_daily_activity",            # daily active / MCP / coding-agent users
    "uag_coding_sessions_daily",     # coding-agent sessions by harness/surface; empty without coding agents
    "uag_coding_sessions_top",       # top coding sessions by estimated spend
    "uag_service_unit_cost",         # $/1M tokens, $/1k requests per service; empty without attributed billing
    "uag_cost_by_service_tag",       # spend by service tag; empty without tags or attributed billing
    "uag_model_performance",         # per-model latency / TTFB / tokens-per-sec (7d)
    "uag_skill_usage",               # skill loads from audit (aiGatewaySkills); empty when skills unused
    "uag_skill_users",               # skill loads per user
    "billing_gateway_cost_daily",    # gateway-attributed MODEL_SERVING $ (ai_gateway.endpoint_id); empty without attributed billing
    "legacy_endpoint_traffic",       # v1 endpoint_usage traffic the gateway did not log (30d); empty when no legacy traffic
    "billing_ai_user_daily",           # AI-product spend per user per day (Cost Overview)
    "ai_audit_daily_service",          # AI audit events per day × workspace × service (90d)
    "ai_audit_daily_action",           # AI audit events per day × service × action (90d)
    "legacy_traffic_daily",            # legacy requests per day (90d) — Migration Helper progress
    "legacy_endpoint_traffic_totals",  # exact KPIs for the migration-readiness panel
    "uag_token_efficiency",          # tokens / reasoning / cache by model x coding agent (30d)
    "uag_request_tag_coverage",      # request-tag coverage per service; empty until request_tags is populated
    "uag_request_tag_keys",          # top request-tag keys (30d); empty until request_tags is populated
    "uag_smart_routing_daily",       # coding-agent requests / spend / baseline spend, routed vs not (90d)
    "uag_smart_routing_activity",    # daily sessions / users, all vs routed
    "uag_smart_routing_totals",      # exact 7/30/90-day session / user counts, all vs routed
    "uag_usage_dims_daily",          # status codes / MCP methods / routing outcomes per day (30d)
    "uag_mcp_tool_usage_daily",      # MCP tool calls per day × workspace × service × tool (30d)
    "uag_guardrail_usage_daily",     # guardrail-checked requests per day × service (30d)
    "genie_usage_daily",             # Genie messages per space per day (30d, audit)
    "uag_user_spend",                # est. spend, cache hit, active days, long-context per user (30d)
    "uag_user_mix",                  # per-user model / service mix (30d)
    "uag_cost_daily",                # request-level cost by model x token type (365d); empty without system.ai_gateway.cost
    "uag_cost_budget_daily",         # spend per budget per day; empty when no budgets match charges
    "uag_request_tag_spend_daily",   # spend by request tag (30d); empty until callers send request_tags
    "uag_cost_coverage_daily",       # attributed vs billed foundation-model spend per day
    "uag_spend_source",              # date actual request cost starts (one row)
    "uag_coding_model_daily",        # coding-agent traffic per harness × model
    "uag_service_principal_names",   # SP application id → display name
    "uag_budget_denied_daily",       # requests a budget policy blocked
    "uag_identity_delegation_daily", # run_by ≠ run_as (apps / jobs acting for users)
    "uag_ai_function_daily",         # AI Functions calls, failures, latency, pages
    "uag_ai_function_callers_daily", # who ran which AI Function from where
    "uag_ai_function_billing_daily", # billed AI Functions spend
    "uag_requester_source_daily",    # requesters by calling source
    "uag_model_performance_daily",   # per-model latency / TTFB / tokens-per-sec per day (30d)
    "uag_token_efficiency_daily",    # token mix per model × coding agent per day (30d)
    "uag_request_tag_coverage_daily",  # tagged vs all requests per service per day (30d)
    "uag_request_tag_keys_daily",    # request-tag keys per service per day; empty until callers send tags
    "uag_service_usage_daily",       # traffic per Unity Gateway service per day (30d)
    "uag_endpoint_reliability_daily",  # 429 / 5xx / fallbacks per endpoint per day (30d)
    "uag_smart_routing_user_daily",  # coding-agent users per day, routed or not (90d)
    "uag_status_code_daily",         # requests per service × model × HTTP status per day (30d)
    "uag_coding_user_daily",         # coding-agent users per harness per day (30d)
    "uag_coding_session_daily",      # coding sessions per day: tokens, cost, subagents (30d)
    "uag_coding_session_model_daily",  # coding sessions per model per day (30d)
    "legacy_endpoint_traffic_daily", # legacy traffic per endpoint × caller per day (90d)
    "observability_trace_daily_uc",  # exact UC trace counts per table / workspace / day
    "billing_external_model_spend_daily",  # external LLM $ per day and workspace
    "observability_experiment_runs",  # newest 1,000 runs per experiment (drill-down)
    "uag_requester_service_daily",   # requests per user per service per day (90d, Admin)
    "billing_cache_meta",
    # App-managed tables created in Phase 7 of 02_sync_to_lakebase. These were
    # historically created lazily by the app's startup hook, but the app SP
    # does not always have Lakebase DDL privileges — when it doesn't, the
    # Tools page rendered empty with a 500 from /api/tools/overview while the
    # job still reported SUCCESS. Asserted as EXPECTED (existence required,
    # 0 rows allowed before first user activity).
    "tool_registry",
    "request_logs",
    # App registries now ensured in Phase 7 too (canonical DDL: backend/app_schema.py).
    # Promoted from OPTIONAL → EXPECTED so a missing table (which 500'd /agents,
    # /kpis, /analytics/cost on a fresh deploy) is caught here instead of in prod.
    "agent_registry",
    "model_registry",
    "gateway_budgets",
]

OPTIONAL = [
    # Created lazily by the app on first user action. Don't assert existence.
    "workspace_registry",
    "agent_permissions_cache",
    # wf15 inventories: created only once a scan has succeeded, so "absent" means
    # "not discovered yet" and the app shows unknown (an empty table means none).
    "uc_skills_inventory",
    "gateway_guardrail_policies",
]

# COMMAND ----------

# MAGIC %md
# MAGIC ## Connect

# COMMAND ----------

w = WorkspaceClient()
me = w.current_user.me().user_name

if INSTANCE:
    creds = w.database.generate_database_credential(instance_names=[INSTANCE])
    token = creds.token
else:
    # Autoscaling endpoint path
    import requests
    auth_h = w.config.authenticate()
    resp = requests.post(
        f"{w.config.host.rstrip('/')}/api/2.0/postgres/credentials",
        headers={**auth_h, "Content-Type": "application/json"},
        json={"endpoint": ENDPOINT_PATH},
        timeout=20,
    )
    resp.raise_for_status()
    token = resp.json().get("token", "")

print(f"Connecting to Lakebase {DNS}/{DB} as {me}")

conn = psycopg2.connect(
    host=DNS, port=5432, dbname=DB, user=me, password=token,
    sslmode="require", connect_timeout=15,
)
conn.autocommit = True

# COMMAND ----------

# MAGIC %md
# MAGIC ## Run checks

# COMMAND ----------

def list_user_tables(cur) -> set:
    cur.execute(
        "SELECT tablename FROM pg_tables "
        "WHERE schemaname = 'public'"
    )
    return {r[0] for r in cur.fetchall()}

def safe_count(cur, table: str):
    try:
        cur.execute(f'SELECT COUNT(*) FROM "{table}"')
        return cur.fetchone()[0], None
    except psycopg2.Error as exc:
        return None, str(exc).strip()

results = {"required": [], "expected": [], "optional": []}
failures = []
warnings = []

with conn.cursor() as cur:
    present = list_user_tables(cur)

    for t in REQUIRED:
        if t not in present:
            failures.append(f"MISSING required table: {t}")
            results["required"].append({"table": t, "status": "MISSING", "rows": None})
            continue
        rows, err = safe_count(cur, t)
        if err:
            failures.append(f"COUNT failed on required table {t}: {err}")
            results["required"].append({"table": t, "status": "ERROR", "rows": None, "error": err})
            continue
        if rows == 0:
            failures.append(f"EMPTY required table: {t}")
            results["required"].append({"table": t, "status": "EMPTY", "rows": 0})
        else:
            results["required"].append({"table": t, "status": "OK", "rows": rows})

    for t in EXPECTED:
        if t not in present:
            failures.append(f"MISSING expected table: {t}")
            results["expected"].append({"table": t, "status": "MISSING", "rows": None})
            continue
        rows, err = safe_count(cur, t)
        if err:
            warnings.append(f"COUNT failed on expected table {t}: {err}")
            results["expected"].append({"table": t, "status": "ERROR", "rows": None, "error": err})
            continue
        if rows == 0:
            warnings.append(f"empty expected table: {t}")
            results["expected"].append({"table": t, "status": "EMPTY", "rows": 0})
        else:
            results["expected"].append({"table": t, "status": "OK", "rows": rows})

    for t in OPTIONAL:
        if t not in present:
            results["optional"].append({"table": t, "status": "ABSENT", "rows": None})
            continue
        rows, err = safe_count(cur, t)
        results["optional"].append({
            "table": t,
            "status": "OK" if not err else "ERROR",
            "rows": rows,
            **({"error": err} if err else {}),
        })

conn.close()

# COMMAND ----------

# MAGIC %md
# MAGIC ## Report

# COMMAND ----------

print("=" * 70)
print("Lakebase smoke check report")
print("=" * 70)

for category in ["required", "expected", "optional"]:
    print(f"\n### {category.upper()} ({len(results[category])} tables)")
    for r in sorted(results[category], key=lambda x: (x["status"] != "OK", x["table"])):
        rows = r.get("rows")
        rows_s = f"{rows:>10,}" if isinstance(rows, int) else f"{'-':>10}"
        marker = {
            "OK": "✅",
            "EMPTY": "⚠️ ",
            "MISSING": "❌",
            "ERROR": "❌",
            "ABSENT": "·  ",
        }.get(r["status"], "?  ")
        line = f"  {marker} {r['table']:<40s} {rows_s} rows  ({r['status']})"
        if r.get("error"):
            line += f"  [{r['error'][:80]}]"
        print(line)

print("\n" + "=" * 70)
if warnings:
    print(f"WARNINGS ({len(warnings)}):")
    for w_ in warnings:
        print(f"  ⚠️  {w_}")

summary = {
    "status": "FAIL" if failures else "PASS",
    "failures": failures,
    "warnings": warnings,
    "results": results,
}
# Always print the JSON so it shows up in task logs even when we raise.
print("\nSMOKE_RESULT_JSON:", json.dumps(summary))

if failures:
    print(f"\nFAILURES ({len(failures)}):")
    for f_ in failures:
        print(f"  ❌ {f_}")
    print("=" * 70)
    # Raise — this propagates as a task failure, which is what we want CI to gate on.
    # We deliberately do NOT call dbutils.notebook.exit() here: that would mark the
    # task SUCCEEDED with the JSON as its return value, hiding the FAIL from the
    # workflow-level result_state.
    #
    # Inline the failure list and a tight per-table breakdown into the exception
    # message because notebook stdout is not surfaced through `jobs get-run-output`
    # on failure — the message body is the only post-mortem channel that actually
    # round-trips back to a CI runner via the API.
    breakdown_lines = []
    for cat in ["required", "expected"]:
        for r in results[cat]:
            if r["status"] != "OK":
                rows = r.get("rows")
                rows_s = str(rows) if isinstance(rows, int) else "-"
                breakdown_lines.append(f"  [{cat}] {r['table']:<35s} {r['status']:<8s} rows={rows_s}")
    raise RuntimeError(
        "Lakebase smoke check FAILED: "
        + "; ".join(failures)
        + "\nBreakdown:\n"
        + "\n".join(breakdown_lines)
    )

print("\n✅ All required tables present and populated.")
if warnings:
    print(f"   ({len(warnings)} non-fatal warning(s) — see above)")
print("=" * 70)
dbutils.notebook.exit(json.dumps(summary))

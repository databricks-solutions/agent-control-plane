#!/usr/bin/env python3
"""
Bootstrap the Agent Control Plane Genie space.

Creates (or updates) a Databricks Genie space curated against ACP's
analytical Delta tables in Unity Catalog. The space is consumed by the
"Ask" tab in the ACP web app via an iframe.

The script is idempotent: pass --space-id to update an existing space,
or run without it to create a new one (the new space's id is printed at
the end — save it into your app's `.env` as `GENIE_SPACE_ID`).

Usage:
    # 1. Authenticate
    databricks auth login --host https://<your-workspace>.cloud.databricks.com

    # 2. Set env vars (or pass --catalog / --warehouse-id / --parent-path)
    export CATALOG=serverless_b4nc10_catalog
    export SCHEMA=control_plane
    export GENIE_WAREHOUSE_ID=<warehouse-id>
    export GENIE_PARENT_PATH=/Workspace/Users/$(whoami)@databricks.com/genie

    # 3. Create the space
    python3 setup_genie_space.py

    # 3. (alt) Update an existing space
    python3 setup_genie_space.py --space-id 01f15...

    # 3. (alt) Dump the serialized_space JSON without calling the API
    python3 setup_genie_space.py --print-payload

Requires `databricks-sdk` (already in the project's runtime deps).
"""
from __future__ import annotations

import argparse
import json
import os
import re
import sys
from copy import deepcopy
from typing import Any, Dict, List, Optional
from uuid import uuid4


# =====================================================================
# Space definition — code-as-config
# =====================================================================

SPACE_TITLE = "Agent Control Plane Analytics"
SPACE_DESCRIPTION = (
    "Natural-language interface to Unity Gateway (v3) usage and spend: services, users, "
    "tokens, cost by service and tag, and coding agents. Also agents, observability and "
    "knowledge bases. Tables are refreshed every 30 min by the ACP discovery workflow."
)

# Top-of-space instructions. Genie injects these as a system prompt.
INSTRUCTIONS = """\
This space queries the Agent Control Plane's analytical Delta tables in {catalog}.{schema}.
Data is refreshed every ~30 minutes by a discovery workflow. Usage and spend are Unity Gateway (v3)
traffic: UC services (models, MCP servers, providers, agents) routed through the gateway.
system.billing.usage data lags ~24h on the platform side; downstream tables inherit that lag.

KEY CONVENTIONS:
- Services: gateway_services_inventory lists every Unity Gateway service (model, MCP, provider, agent)
  with owner, rate limits, inference table and routing. uag_service_usage is 7-day traffic per service:
  requests, errors, 429s, unique users, tokens, p95 latency.
- Usage: uag_usage_daily_fact is the filterable daily fact (30d) by service, destination model,
  model_creator (Anthropic, OpenAI, Google, xAI, Open source, Other — from the model name; '' for MCP),
  requester type, source and API type. est_spend_usd is ESTIMATED model spend (tokens × the gateway
  endpoint's $/token); for actual $ use billing_gateway_cost_daily. uag_usage_timeseries_daily is the daily requests / tokens series.
  uag_usage_summary is per gateway endpoint, incl. cached tokens and latency percentiles.
- Users: user_analytics_daily and user_analytics_heatmap show who called which gateway endpoint and when
  (requester, requests, tokens). user_analytics_heatmap is day-of-week x hour.
- Tokens and coding agents: uag_token_efficiency is per destination model x coding agent (30d):
  requests, input / output tokens, reasoning tokens, cache read / creation tokens, unique users.
  coding_agent = '' means the traffic did not come from a coding agent.
- Cost: billing_gateway_cost_daily is ACTUAL model spend ($) for traffic routed through Unity Gateway,
  per day x gateway endpoint x SKU x user (run_by). It is the cost of the models served, not a gateway fee:
  Unity Gateway itself only bills inference-table and trace ingestion.
  billing_user_cost_daily is the per-user $ view. uag_service_unit_cost gives $ per 1M tokens and per
  1k requests per service. uag_cost_by_service_tag rolls service cost up by service tag (team, project, ...).
  billing_external_model_spend is actual $ for external models (OpenAI, Bedrock, Foundry, ...) via the gateway.
  billing_product_daily is ALL-PRODUCT $ and is only for cross-product context.
- usage_date is a DATE; trends should bucket by usage_date or DATE_TRUNC.
When asked about a service, prefer uag_service_usage; for cost per service use uag_service_unit_cost or
uag_cost_by_service_tag; for cost per user use billing_user_cost_daily; for tokens by model or coding agent
use uag_token_efficiency; for daily trends use uag_usage_timeseries_daily or uag_usage_daily_fact.
"""


# Kept in sync with workflows/17_setup_genie_space.py (_CURATED_TABLES): Unity Gateway (v3)
# tables only; v1 (per-serving-endpoint) tables feed the Legacy AI Gateway tab.
_CURATED_TABLES = [
    "discovered_agents", "user_analytics_daily", "user_analytics_heatmap",
    "observability_traces", "vector_search_endpoints", "vector_search_indexes", "kb_billing_daily",
    "lakebase_instances", "billing_product_daily",
    # Unity Gateway (UC services) — v3
    "gateway_services_inventory", "uag_service_usage", "uag_usage_summary", "uag_usage_timeseries_daily",
    "uag_usage_daily_fact", "uag_token_efficiency", "uag_service_unit_cost", "uag_cost_by_service_tag",
    "billing_gateway_cost_daily", "billing_user_cost_daily", "billing_external_model_spend",
]


def _tables(catalog: str, schema: str) -> List[str]:
    """Curated analytical Delta tables Genie can query."""
    return [f"{catalog}.{schema}.{t}" for t in _CURATED_TABLES]


SAMPLE_QUESTIONS = [
    "Which Unity Gateway services had the most requests in the last 7 days?",
    "Top 10 users by token consumption this week across all gateway services",
    "Which services had the highest error or 429 rate in the past 7 days?",
    "Daily active users over the past 30 days",
    "Compare total tokens this month vs last month, broken down by destination model",
    "Which coding agents generate the most reasoning tokens, and what share is cache reads?",
    "What share of requests and estimated model spend goes to each model creator this month?",
    "Top 5 services by model spend last week",
    "Total model spend via Unity Gateway last month by service tag (team, project, cost_center)",
    "What is the cost per 1M tokens for each service?",
    "Which users had the highest model spend via Unity Gateway this month?",
    "Show me the daily model spend trend by SKU over the past 30 days",
    "How much external model spend (OpenAI, Bedrock, Foundry) did we incur last month, by model?",
]


# =====================================================================
# Benchmarks — evaluate the space against expected SQL behavior
# =====================================================================
# Disabled by default. Flip INCLUDE_BENCHMARKS to True (or pass
# --include-benchmarks) once we're ready to iterate on the eval set
# — they need a tuning pass against Genie's actual generated SQL.

INCLUDE_BENCHMARKS = False

# Genie benchmarks accept only SQL-format expected answers (the API
# enum BenchmarkAnswerFormat has just SQL and UNSPECIFIED — there is
# no TEXT/PROSE format). The benchmark runner compares the model's
# generated SQL against this expected SQL using an LLM judge that
# tolerates equivalent variations (different aliases, equivalent
# JOIN orderings, etc.).
#
# Designed to catch regressions in the things that matter most:
#   - cost ($) vs tokens disambiguation — the #1 way Genie can be wrong here
#   - cross-table JOIN reasoning
#   - workspace / date filtering
#   - the user-identity column naming quirk (requester vs user_identity vs user_id)
#   - dormancy / no-data handling

_C = "serverless_b4nc10_catalog.control_plane"  # short alias used in expected SQL — Genie
                                                 # accepts the fully-qualified form too.


def _benchmark_sqls(catalog: str, schema: str) -> List[Dict[str, str]]:
    """Build the benchmarks list with the right catalog/schema baked in."""
    q = f"{catalog}.{schema}"
    benchmarks = [
        # --- Cost vs tokens disambiguation (critical) ---
        {
            "question": "How much did we spend on Model Serving last month?",
            "expected_sql": f"""SELECT SUM(total_cost_usd) AS total_cost_usd
FROM {q}.billing_serving_daily
WHERE usage_date >= DATE_TRUNC('MONTH', CURRENT_DATE - INTERVAL 1 MONTH)
  AND usage_date <  DATE_TRUNC('MONTH', CURRENT_DATE)""",
        },
        {
            "question": "How many tokens were consumed last month?",
            "expected_sql": f"""SELECT SUM(input_tokens + output_tokens) AS total_tokens
FROM {q}.gateway_usage_daily
WHERE usage_date >= DATE_TRUNC('MONTH', CURRENT_DATE - INTERVAL 1 MONTH)
  AND usage_date <  DATE_TRUNC('MONTH', CURRENT_DATE)""",
        },

        # --- Cross-table JOIN reasoning ---
        {
            "question": "Show me each endpoint's cost and request count for the past 7 days",
            "expected_sql": f"""SELECT
  b.endpoint_name,
  SUM(b.total_cost_usd) AS total_cost_usd,
  SUM(g.request_count)  AS total_requests
FROM {q}.billing_serving_daily b
JOIN {q}.gateway_usage_daily g
  ON b.usage_date    = g.usage_date
 AND b.workspace_id  = g.workspace_id
 AND b.endpoint_name = g.endpoint_name
WHERE b.usage_date >= CURRENT_DATE - INTERVAL 7 DAY
GROUP BY b.endpoint_name
ORDER BY total_cost_usd DESC""",
        },

        # --- User identity naming quirk ---
        {
            "question": "Show me Alice's token usage this week",
            "expected_sql": f"""SELECT SUM(input_tokens + output_tokens) AS total_tokens
FROM {q}.gateway_usage_daily
WHERE LOWER(requester) LIKE '%alice%'
  AND usage_date >= CURRENT_DATE - INTERVAL 7 DAY""",
        },

        # --- Workspace filtering (string type) ---
        {
            "question": "What were the top 3 endpoints by cost in workspace 7474647387698456 last week?",
            "expected_sql": f"""SELECT endpoint_name, SUM(total_cost_usd) AS total_cost_usd
FROM {q}.billing_serving_daily
WHERE workspace_id = '7474647387698456'
  AND usage_date >= CURRENT_DATE - INTERVAL 7 DAY
GROUP BY endpoint_name
ORDER BY total_cost_usd DESC
LIMIT 3""",
        },

        # --- Date arithmetic (two non-overlapping windows) ---
        {
            "question": "Compare total token usage this week vs last week",
            "expected_sql": f"""SELECT
  SUM(CASE WHEN usage_date >= CURRENT_DATE - INTERVAL 7 DAY
            THEN input_tokens + output_tokens ELSE 0 END) AS tokens_this_week,
  SUM(CASE WHEN usage_date >= CURRENT_DATE - INTERVAL 14 DAY
            AND usage_date <  CURRENT_DATE - INTERVAL 7 DAY
            THEN input_tokens + output_tokens ELSE 0 END) AS tokens_last_week
FROM {q}.gateway_usage_daily
WHERE usage_date >= CURRENT_DATE - INTERVAL 14 DAY""",
        },

        # --- Agent-type breakdown ---
        {
            "question": "How many serving endpoints, apps, and Genie spaces are deployed in total?",
            "expected_sql": f"""SELECT type, COUNT(*) AS count
FROM {q}.discovered_agents
WHERE type IN ('serving_endpoint', 'databricks_app', 'genie_space')
GROUP BY type
ORDER BY type""",
        },

        # --- Cost-per-token efficiency (cross-table division) ---
        {
            "question": "What's the cost per 1000 tokens for each Model Serving endpoint last week?",
            "expected_sql": f"""SELECT
  b.endpoint_name,
  SUM(b.total_cost_usd) * 1000.0
    / NULLIF(SUM(g.input_tokens + g.output_tokens), 0) AS cost_per_1k_tokens
FROM {q}.billing_serving_daily b
JOIN {q}.gateway_usage_daily g
  ON b.usage_date    = g.usage_date
 AND b.workspace_id  = g.workspace_id
 AND b.endpoint_name = g.endpoint_name
WHERE b.usage_date >= CURRENT_DATE - INTERVAL 7 DAY
GROUP BY b.endpoint_name
ORDER BY cost_per_1k_tokens DESC""",
        },

        # --- Dormancy (NOT IN / anti-join) ---
        {
            "question": "Which serving endpoints had zero requests in the past 14 days?",
            "expected_sql": f"""SELECT DISTINCT endpoint_name
FROM {q}.discovered_agents
WHERE type = 'serving_endpoint'
  AND endpoint_name NOT IN (
    SELECT DISTINCT endpoint_name
    FROM {q}.gateway_usage_daily
    WHERE usage_date >= CURRENT_DATE - INTERVAL 14 DAY
  )""",
        },

        # --- Top-N concentration (window + ratio) ---
        {
            "question": "What percentage of total tokens did the top 5 users consume this month?",
            "expected_sql": f"""WITH user_totals AS (
  SELECT requester,
         SUM(input_tokens + output_tokens) AS user_tokens
  FROM {q}.gateway_usage_daily
  WHERE usage_date >= DATE_TRUNC('MONTH', CURRENT_DATE)
  GROUP BY requester
),
ranked AS (
  SELECT user_tokens, RANK() OVER (ORDER BY user_tokens DESC) AS rnk
  FROM user_totals
)
SELECT ROUND(
  SUM(CASE WHEN rnk <= 5 THEN user_tokens ELSE 0 END) * 100.0
  / NULLIF(SUM(user_tokens), 0), 1
) AS top5_share_percent
FROM ranked""",
        },
    ]
    # Only keep benchmarks whose tables are still curated (v1 tables were removed).
    curated = {f"{q}.{t}" for t in _CURATED_TABLES}
    return [b for b in benchmarks
            if all(ref in curated for ref in re.findall(rf"{re.escape(q)}\.\w+", b["expected_sql"]))]


# =====================================================================
# Serialized-space builder (self-contained — no external deps)
# =====================================================================

def _new_id() -> str:
    return uuid4().hex


def build_serialized_space(catalog: str, schema: str) -> Dict[str, Any]:
    """Return the inner serialized_space dict (later JSON-stringified)."""
    table_ids = sorted(_tables(catalog, schema))

    space: Dict[str, Any] = {
        "version": 2,
        "data_sources": {
            "tables": [{"identifier": t} for t in table_ids],
        },
        "instructions": {
            "text_instructions": [
                {
                    "id": _new_id(),
                    "content": [INSTRUCTIONS.format(catalog=catalog, schema=schema)],
                }
            ],
        },
        "config": {
            "sample_questions": [
                {"id": _new_id(), "question": [q]} for q in SAMPLE_QUESTIONS
            ],
        },
    }

    if INCLUDE_BENCHMARKS:
        space["benchmarks"] = {
            "questions": [
                {
                    "id": _new_id(),
                    "question": [b["question"]],
                    "answer": [
                        {
                            "format": "SQL",
                            "content": b["expected_sql"].splitlines(keepends=True),
                        }
                    ],
                }
                for b in _benchmark_sqls(catalog, schema)
            ],
        }

    return space


# =====================================================================
# API client
# =====================================================================

def _api(w, method: str, path: str, body: Optional[dict] = None) -> dict:
    """Call the Databricks REST API via the SDK's api_client."""
    if body is not None:
        return w.api_client.do(method, path, body=body)
    return w.api_client.do(method, path)


def create_space(
    w,
    title: str,
    description: str,
    parent_path: str,
    warehouse_id: str,
    serialized_space_json: str,
) -> dict:
    body = {
        "title": title,
        "description": description,
        "parent_path": parent_path,
        "warehouse_id": warehouse_id,
        "serialized_space": serialized_space_json,
    }
    return _api(w, "POST", "/api/2.0/genie/spaces", body)


def update_space(
    w,
    space_id: str,
    title: str,
    description: str,
    warehouse_id: str,
    serialized_space_json: str,
) -> dict:
    body = {
        "title": title,
        "description": description,
        "warehouse_id": warehouse_id,
        "serialized_space": serialized_space_json,
    }
    return _api(w, "PATCH", f"/api/2.0/genie/spaces/{space_id}", body)


# =====================================================================
# Main
# =====================================================================

def _resolve_parent_path(explicit: Optional[str], w) -> str:
    if explicit:
        return explicit
    try:
        me = w.current_user.me()
        return f"/Workspace/Users/{me.user_name}/genie"
    except Exception:
        raise SystemExit(
            "Could not determine parent_path. Pass --parent-path or set GENIE_PARENT_PATH."
        )


def _ensure_parent_path(w, parent_path: str) -> None:
    """Create the workspace folder if it doesn't exist (idempotent)."""
    try:
        w.workspace.mkdirs(parent_path)
    except Exception as exc:
        # Most workspace SDK shapes throw on existing path, but some surface it
        # as a no-op success. Swallow only the "already exists" variant.
        msg = str(exc).lower()
        if "exists" not in msg and "already" not in msg:
            print(f"  ⚠ could not mkdir {parent_path}: {exc}", file=sys.stderr)


def main() -> int:
    parser = argparse.ArgumentParser(description="Create or update the ACP Genie space.")
    parser.add_argument("--catalog", default=os.environ.get("CATALOG"),
                        help="UC catalog with the analytical Delta tables")
    parser.add_argument("--schema", default=os.environ.get("SCHEMA", "control_plane"),
                        help="Schema (default: control_plane)")
    parser.add_argument("--warehouse-id", default=os.environ.get("GENIE_WAREHOUSE_ID"),
                        help="SQL warehouse ID that Genie should query against")
    parser.add_argument("--parent-path", default=os.environ.get("GENIE_PARENT_PATH"),
                        help="Workspace path for the space (defaults to /Workspace/Users/<you>/genie)")
    parser.add_argument("--space-id", default=os.environ.get("GENIE_SPACE_ID"),
                        help="Update an existing space instead of creating a new one")
    parser.add_argument("--profile", default=os.environ.get("DATABRICKS_CONFIG_PROFILE"),
                        help="CLI profile (defaults to DEFAULT or env)")
    parser.add_argument("--print-payload", action="store_true",
                        help="Dump the serialized_space JSON to stdout without calling the API")
    args = parser.parse_args()

    if not args.catalog:
        print("ERROR: --catalog (or CATALOG env var) is required", file=sys.stderr)
        return 1

    serialized = build_serialized_space(args.catalog, args.schema)
    serialized_json = json.dumps(serialized, indent=2)

    if args.print_payload:
        print(serialized_json)
        return 0

    if not args.warehouse_id:
        print("ERROR: --warehouse-id (or GENIE_WAREHOUSE_ID env var) is required", file=sys.stderr)
        return 1

    # Lazy import so --print-payload works without the SDK installed
    from databricks.sdk import WorkspaceClient
    w = WorkspaceClient(profile=args.profile) if args.profile else WorkspaceClient()

    parent_path = _resolve_parent_path(args.parent_path, w)

    if args.space_id:
        print(f"Updating Genie space {args.space_id} ...")
        resp = update_space(
            w, args.space_id,
            title=SPACE_TITLE,
            description=SPACE_DESCRIPTION,
            warehouse_id=args.warehouse_id,
            serialized_space_json=serialized_json,
        )
        print(f"  ✅ updated.")
        sid = args.space_id
    else:
        _ensure_parent_path(w, parent_path)
        print(f"Creating new Genie space '{SPACE_TITLE}' in {parent_path} ...")
        resp = create_space(
            w,
            title=SPACE_TITLE,
            description=SPACE_DESCRIPTION,
            parent_path=parent_path,
            warehouse_id=args.warehouse_id,
            serialized_space_json=serialized_json,
        )
        sid = resp.get("space_id") or resp.get("id") or ""
        if not sid:
            print(f"  ⚠ no space_id in response — full response: {json.dumps(resp, indent=2)[:500]}")
            return 1
        print(f"  ✅ created. space_id: {sid}")
        host = (w.config.host or "").rstrip("/")
        if host:
            # /genie/rooms/{id} is the UI route; /genie/spaces/{id} is the REST API.
            print(f"  URL: {host}/genie/rooms/{sid}")
        print()
        print("Next steps:")
        print(f"  1. Add to your app's .env:   GENIE_SPACE_ID={sid}")
        print(f"  2. Set FEATURE_GENIE_ENABLED=true and redeploy the app.")
    return 0


if __name__ == "__main__":
    sys.exit(main())

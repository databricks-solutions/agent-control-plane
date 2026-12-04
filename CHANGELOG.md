# Changelog

All notable changes to this project will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

### Added
- **Observability › Tool & Asset Usage now has data:** MCP tool calls through Unity
  Gateway (calls, errors, latency), Vector Search index queries and Genie messages per
  space, with KPIs, an activity trend per day / week / month and a 30-day date picker.
  Span-level tool calls from traces still show when traces carry them.
- **Unity Gateway › Migration Helper** (was Legacy AI Gateway). For every serving
  endpoint still taking traffic outside Unity Gateway: what it moves to (the matching
  `system.ai.*` model service) and what it takes — switch now, no Unity Gateway model
  yet, create a provider service (external models), or not supported yet (custom
  models, feature specs) — plus its top callers. KPIs for the share of model traffic
  still on legacy endpoints, how much is ready to switch, endpoints to move and callers
  to contact; legacy vs Unity Gateway requests per day / week / month (90 days of
  legacy history, new `legacy_traffic_daily`); a "callers to contact" list with a
  copy-emails button.
- **Workspaces: spend by workspace as stacked bars.** Each bar is the period's total,
  split into the chosen workspaces plus "All other workspaces". New **Cost by Product**
  chart (all products, stacked by product, all workspaces by default with a picker).
  The page has the date picker and Day / Week / Month grouping.
- **Usage Explorer** gains tokens per day, status code / MCP method / routing outcome
  breakdowns, MCP tools (requests, errors, latency) and guardrail coverage, all under
  the Explorer's date, workspace and service-tag filters.

### Removed
- The fixed 7-day "Unity Gateway Usage" section on Unity Gateway › Usage (its unique
  charts moved into Usage Explorer; per-model latency stays on Performance).
- The legacy v1/v2 serving views: Serving Endpoint Cost, legacy Overview, Model Usage,
  Operations, Endpoint Inventory, Metrics, Permissions and Rate Limits & Guardrails.
- Workspaces › Agent Inventory (same as the Agents page) and Top Gateway Services (same
  as Overview › Cost by Service).
- **Date range picker with day / week / month grouping** (Overview). Presets for the last
  7, 14 and 28 days, 3, 6 and 12 months, month to date and last month, plus any custom
  from–to range; the choice is remembered per page. Every Overview card follows it,
  including Model Spend by Model Creator and Unit Economics, which used to be fixed at
  30 days. Billing history kept by the app grows from 90 days to 12 months.
- **Spend by Service Tag, rebuilt.** A searchable picker over tag keys and key = value
  pairs. Pick a key to compare its values, or a key = value for that tag's spend, trend
  and spend by service, workspace and user — for the selected dates and workspaces
  (it used to be 30 days, account-wide only).
- **Model spend by user** (Governance › By Gateway Service). Every person and service
  principal calling Unity Gateway in the last 30 days, with estimated spend (tokens ×
  each model's $/token) next to billed spend, share, active days, average daily spend,
  cache hit rate, spend on long-context requests (> 400k input tokens) and their top
  model. Search, sort, and click a user for their model, service and workspace mix.
- **Unity Gateway › Smart Routing.** For coding agents that run through the gateway:
  estimated savings against each agent's baseline model (Claude Opus 5.5 for Claude
  Code, GPT 6.1 Sol for Codex), the share of requests, sessions and users routed, weekly
  routed vs baseline cost, routed sessions and users per day, the model mix routed vs
  not, the models the router picked, and router versions. 7 / 30 / 90-day windows with
  workspace and agent filters. Savings price the same tokens at each model's blended
  $/token from billing; negative savings (routing to a pricier model) are shown as such.
  Opt-out rate isn't logged by the platform, so it isn't shown.
- **Governance › Cost Overview covers every AI product.** Daily AI spend stacked by
  product (Model Serving, Vector Search, Lakebase, Genie, AI Functions, Agent Bricks,
  Supervisor Agent, Agent Evaluation, AI Runtime, Unity Gateway inference tables) and
  the top users by AI spend, stacked by product. Billing names a person per product
  as the caller, the run-as identity or the resource owner; the table shows which
  ("Mixed" when it varies by product), and spend with no person is shown as
  unattributed. By Gateway Service now opens with model spend by creator and shows
  top users × service as a stacked bar. The Token Usage and All Products tabs are gone.
- **Databricks brand colours throughout.** Charts, badges and Tailwind utility
  colours are mapped onto the brand palette (primary first, extended where a chart
  needs more series). In dark mode, Navy series switch to a light Navy so they stay
  visible.
- **Model creator** — Unity Gateway usage is now grouped by who made the model
  (Anthropic, OpenAI, Google, xAI, open source, other), classified from the destination
  model's name since the usage table's `provider` is the host. Usage Explorer gets a
  "Model Creator" breakdown and a daily requests / tokens / estimated-spend chart with
  each creator's share; Governance › By Gateway Service shows model spend by creator
  (estimated from tokens × each endpoint's $/token, as billing is per endpoint).
- **Access panels — manage who can use an object, as yourself.** Unity Gateway
  services (model, MCP, model-provider), UC functions, Vector Search indexes and
  endpoints, Lakebase, Genie spaces and apps now show their grants, and you can
  grant or revoke from the app. Changes run with your own sign-in, so the platform
  checks your privileges (MANAGE or ownership) and the audit log shows you — object
  owners don't need to be workspace admins. Unity Catalog grants go through SQL
  `GRANT` / `REVOKE` (Databricks Apps can't request the scope the UC permissions
  API needs), which requires `CAN_USE` on the app's SQL warehouse. Inherited grants
  are shown for context. Agent services and skills are read-only for now: they
  have no SQL grant syntax yet. Workspace objects can only be managed in the app's
  own workspace.
- **Lakebase across workspaces.** The Lakebase Instances table now also lists
  databases in other workspaces that are registered in Unity Catalog (discovered
  metastore-wide as `MANAGED_ONLINE_CATALOG` catalogs, new `lakebase_uc_catalogs`
  table), with a Workspace column and the database's UC catalogs. Each row's Access
  panel shows the catalog's UC grants (any workspace) and the project's own
  permissions (this workspace only). Unregistered databases in other workspaces
  still appear only in the cost views — the table says so.
- **Admin page access changes now run as you too.** Its agent permission editor
  (Genie spaces and apps in this workspace) and its UC grant form (functions,
  schemas) go through the same path as the Access panels, so the change is checked
  against and attributed to the signed-in admin instead of the app's service
  principal. Serving endpoints and cross-workspace changes keep their existing path.
- **Legacy migration readiness** (Unity Gateway › Legacy AI Gateway): endpoints still
  receiving Model Serving traffic that bypasses Unity Gateway over the last 30 days, with
  their callers and pay-per-token vs custom split — what to move before turning on
  "Enforce Unity Gateway".
- **Token efficiency** (Performance tab): per model and coding agent — reasoning share
  of output, cache-read share of input, cache-write tokens, tokens per request.
- **Request-tag coverage** (Usage tab): share of requests carrying request tags, per
  service (lowest first), and the most-used tag keys — for service policies that
  require request tags.

### Changed
- **Governance is now "Overview"** in the sidebar and page title; the route (`/`) is unchanged.
- **Unity Gateway data everywhere except the Legacy tab.** Pages outside Unity Gateway ›
  Legacy AI Gateway no longer read per-serving-endpoint (v1) data:
  - Governance cost, cost by user and workspace costs are **model spend via Unity
    Gateway** — serving cost for gateway-routed traffic (`billing_gateway_cost_daily`).
    Unity Gateway itself only bills inference-table and trace ingestion, so this is the
    cost of the models it routes to, not a gateway fee. Token usage comes from Unity
    Gateway usage.
    Non-gateway serving spend stays visible in All Products and on the Legacy tab.
  - Governance "By Serving Endpoint" and the Agents "Model Usage" / "Operations" tabs
    moved to the Legacy tab. "Cost by Tag" (serving-endpoint tags) was removed — spend
    by service tag covers it.
  - Agents on Model Serving stay listed, with a "Model Serving (legacy)" badge; agent
    detail shows Unity Gateway metrics or points to the Legacy tab.
  - Workspaces shows top Unity Gateway services instead of top endpoints.
  - Admin principals and resource options are Unity Gateway services and requesters.
  - User activity counts Unity Gateway traffic only; Ask Genie curates Unity Gateway
    tables and questions (an existing space keeps its old tables until updated).
- AI Audit now includes Unity Gateway and skills audit events.

### Removed
- The gateway inference-log pipeline (no page read it), unused `/analytics`, `/kpis`,
  `/requests`, `/topology` and `/gateway-logs` routes, the activity feed, the
  Governance and Workspaces refresh buttons (they did nothing), and the duplicate MCP
  activity card on Tools (it lives on Unity Gateway › Usage).

### Fixed
- **Observability › Experiments:** opening an experiment now lists that experiment's runs
  (all of them, newest first, up to 1,000), read live; before it showed the account's
  newest cached runs, and its run table and KPIs read the wrong row shape. All active
  experiments are listed (was capped at 5,000). The separate Runs tab is removed.
- **Trace totals** count every cached trace in the window, not just the newest 10,000,
  and Unity Catalog traces get their real status (all were stored as UNKNOWN). The
  180- and 365-day trace windows are gone (the cache keeps 90 days).
- By Gateway Service: "Model Spend via Unity Gateway" and "Top Service Share" summed only
  the 50 largest services; they now use the full total.
- Unit Economics follows the workspace filter (it ignored it before).
- **Estimated model spend was rounded to $0 or $1 per million tokens.** The per-endpoint
  $/token behind Usage Explorer spend, the model-creator card and coding-session spend
  was computed in DECIMAL with six decimal places, so e.g. Claude Opus 5.5 came out at
  $1 / 1M tokens instead of ≈ $0.62, and cheap models at $0. Rates are now DOUBLE.
- Picking a service principal in a principal search now fills in its application
  id, which grants and permission lists require, instead of its display name.
- The Lakebase Instances table showed "—" for every name (it read `name`; the
  synced column is `instance_name`).

## [0.1.4] - 2026-10-29

**Unity Gateway first.** This release reorganizes the app around Unity Gateway (UC
services) as the primary source of truth for AI usage, cost and governance, brings
it to parity with the built-in Unity Gateway usage dashboard, and fixes several
data-correctness bugs that were silently under-reporting usage on large accounts.
Legacy per-serving-endpoint views remain, clearly labeled, as the only source for
custom CPU/GPU endpoints and agents on Model Serving.

### Added
- **Unity Gateway Services hub** (new default tab). Every UC service — model, MCP,
  model-provider and agent services — with owner, rate limits, inference table,
  routing destinations and live UC grants, merged with 7-day traffic (requests,
  users, error %, 429s, p95). Services seen in traffic but not listable by the
  discovery identity still appear (traffic only).
- **Usage-dashboard parity** with the built-in Unity Gateway usage dashboard:
  - **Usage Explorer** — date range (30 days), workspace multi-select and
    service-tag filters over a daily fact; KPIs, trend, 7 breakdowns, top services,
    and daily active / MCP / coding-agent users. Workspace admins now see usage for
    the workspaces they administer.
  - **Coding Agents** tab — sessions/day, estimated spend/day, harness × surface,
    reasoning-effort mix, and the top 200 sessions by estimated spend
    (`session_metadata`).
  - **Performance** tab — per-model p50/p95 latency, streaming time-to-first-byte,
    output tokens/sec (streaming only), cache-read share, error and 429 rates.
  - **Auth method** (PAT vs OAuth) and **MCP method** (tools/call vs list vs
    initialize) breakdowns.
  - **Tools › Skills** — skill loads, bundle fetches and adopting users (audit
    `aiGatewaySkills`).
- **Governance › By Gateway Service** — gateway-attributed serving cost per UC
  service and per user × service, effective $/1M tokens and $/1k requests, and
  spend by service tag.
- **Retrieval & Memory** (formerly Knowledge Bases) — Vector Search index usage
  (queries, errors, top callers per index, Agent Bricks badge) from the audit log;
  Lakebase operational health (connections, database size, top wait events) from
  `system.lakebase.*`; Lakebase cost by project.
- **Budget management** — live read of native account budgets plus create / edit /
  delete through the account Budgets API (account-admin gated; the platform owns
  storage and enforcement).
- **App-served agent discovery** — account-wide app discovery from
  `system.access.audit` with a multi-signal agent taxonomy (confirmed / structural /
  candidate), and a unified tiered model classifier (MLflow artifact → name regex →
  LLM → compute type) for empty-task custom models.
- **Ask Genie** — enabled by default, moved to the header, and its space is now
  auto-provisioned by the discovery workflow (`setup_genie_space` task) and resolved
  by the app with no redeploy. Curated tables include the Unity Gateway tables.
- **Workspace picker** — multi-select, searchable by name or id, across all pages;
  workspace names shown instead of raw ids on the Workspaces page
  (thanks @sigmalgebra, #75).
- **Workspace-admin scoping** — non-account admins see the workspaces they
  administer (read visibility; writes stay admin-gated).
- **Access mode toggle (Admin → App Settings).** A runtime, admin-editable
  setting controls how much a non-admin sees: **`open`** (default) — any
  authenticated user sees all workspaces read-only, for teams that want a shared
  dashboard — or **`strict`** — the per-user workspace scoping (account admins
  see all, workspace admins see the workspaces they administer, others see
  nothing). Workspace *or* account admins can flip it from the new App Settings
  tab. It affects **read visibility only** — every mutation stays gated by
  `require_admin`/`require_account_admin`, and cross-workspace SP-credential
  paths are unchanged. Persisted in a Lakebase `app_settings` table (distinct
  from the deploy-time `OBO_ENABLED` env flag); backend `GET`/`PUT /settings`.

### Changed
- **Unity Gateway page restructured**: Services → Usage → Coding Agents →
  Performance → Budgets → Legacy AI Gateway. The served-entity inventory moved under
  Legacy; header controls only show where they apply; legacy data loads only on
  that tab. Stale internal "UAG v2" identifiers renamed (routes `/gateway/unity-usage`
  and `/unity-timeseries`; the old `/uag-v2-*` paths remain as aliases).
- **v1 data labeled honestly** — endpoint-level AI Gateway config is no longer
  called "Unity Gateway"; Governance "Endpoint Costs" → "By Serving Endpoint";
  Agents "Metrics" → "Model Usage".
- **Per-endpoint usage tables now mean all model traffic** (see Fixed) — the Genie
  instructions say so, and note that one model can appear under both its gateway
  service name (`system.ai.<model>`) and its serving-endpoint name.
- **Consistent "Unity Gateway" naming.** Renamed remaining "AI Gateway" /
  "Mosaic AI Gateway" / "Unity AI Gateway" product references to **Unity
  Gateway** across the README, docs, UI labels/headings, and code
  comments/docstrings; the deprecated v1 view keeps its "Legacy AI Gateway"
  label. Technical identifiers are unchanged —
  the `system.ai_gateway.*` system tables, the `ai_gateway` serving-endpoint
  config field, the `/ai-gateway` route, and the `uag_*` cache tables keep
  their names.
- **Frontend delivery resilience** (review finding #8). Route pages are now
  code-split with `React.lazy` (each is its own on-demand chunk) and the
  heaviest vendor libraries (`react`, `recharts`, `@xyflow/react`) split into
  long-cached chunks — the entry bundle drops from ~770 kB to ~180 kB. Added a
  top-level `ErrorBoundary` so a render error shows a recoverable message
  instead of a blank screen, and the header connection badge now reflects the
  live `/health/status` check (Connected / Degraded / Disconnected) instead of
  being hardcoded to "Connected". The identity pill now distinguishes
  **Account Admin** (purple) from **Workspace Admin** (amber) instead of a
  generic "Admin".
- App-registry DDL has a single source (`backend/app_schema.py`) with smoke-check
  coverage; README, architecture graphic and installation docs refreshed
  (budgets setup, account-admin requirements).

### Fixed
- **Large SQL results were silently truncated.** The Statement API returns INLINE
  results in chunks (~43k rows each); several workflow helpers and the backend read
  only the first. On prod the 90-day per-user/endpoint query returned 96,975 rows in
  3 chunks but only 43,253 were written, so User Activity and per-endpoint usage were
  undercounted. All helpers now follow every chunk and verify the row count; a failed
  page fails the task instead of writing a partial table.
- **Per-user and per-endpoint usage now count Unity Gateway traffic.** The
  user-analytics, gateway-usage and billing discovery notebooks read only
  `system.serving.endpoint_usage`, which misses `system.ai.*` model services and
  most `ai_query` traffic (each retry is a separate gateway call). They now read
  `system.ai_gateway.usage` and add only the `endpoint_usage` rows whose request id
  the gateway did not log, so nothing counts twice. On one account this took 90 days
  from 0.45M to 17.8M requests, and a Claude Code user from 4.5K to 2.4B tokens.
  If `system.ai_gateway.usage` isn't readable, they fall back to `endpoint_usage`
  alone instead of failing. (Thanks @sigmalgebra, #78.)
- **Genie spaces on serverless keep their real title and workspace.** On
  serverless compute `01_discover_agents` couldn't read the notebook-context
  `orgId`, so `_get_workspace_id()` fell back to a hash of the host URL and every
  API-sourced row (e.g. `/api/2.0/genie/spaces`) was stored under that phantom
  `workspace_id`. Those rows never deduped against the audit-log rows for the
  same space, so each space appeared twice — titled, under a fake workspace, and
  as `Genie Space <id>` under the real one — and `strict`-mode users only saw
  the placeholder. The ID is now also resolved from
  `spark.databricks.clusterUsageTags.orgId` and the `x-databricks-org-id` header
  (SCIM `/Me`) before the hash fallback, and when the Genie API row wins dedup it
  keeps the audit-log usage stats (`conversation_count`, `unique_users`,
  `tables`, `warehouse_id`). (Thanks @Shubham0809, #68.)
- **Workspace admins no longer see "No workspace access".** `get_allowed_workspace_ids`
  resolved a non-account-admin's scope solely from the `workspace_admins` cache
  (populated via the account permission-assignments API). When that cache is empty
  or the account API is unreachable, a verified workspace admin fell through to
  `[]` and the whole dashboard blanked. It now also trusts `user.is_admin` for the
  deploy workspace the caller's token authenticated against — unioned with any
  cross-workspace cache rows — so an admin always sees the deploy workspace.
- Config no longer performs a live Databricks identity call at import time
  (it hung `pytest` collection offline); the diagnostic runs at app startup.
- Removed the orphaned `test_budgets_service.py` (tested a module deleted in
  #13); added a GitHub Actions CI workflow (backend lint+tests, frontend
  typecheck+build) and declared `ruff` as a dev dependency.
- **Numbers that were wrong or always empty**: Ask Genie surfaced upstream errors as
  HTTP 200 and timed out after 90 s; AgentDetail metrics and Admin "Users / Consumers"
  read a table nothing writes (`request_logs`) — now built from synced tables and
  scoped to the agent's workspace; User Activity cost / agents / agent list were
  hard-coded to 0; empty states now distinguish "account-admin only" from "no
  traffic"; Vector Search uptime showed 100% with no data.
- **Operations page usage was always empty** — it selected a column
  (`endpoint_usage.execution_time_ms`) that doesn't exist; counts now come from
  `endpoint_usage` and latency from `system.ai_gateway.usage`.
- **Lakebase Autoscaling-only workspaces failed every discovery run** — discovery now
  lists both Provisioned instances and Autoscaling projects (deduped), and
  `lakebase_instances` is no longer required by the smoke check.
- **Discovery resilience** — task retries (2 × 2 min), backoff on Unity Catalog 429
  rate limits, and failed queries keep the previous snapshot instead of overwriting
  a good table with an empty one.
- Sync and billing: last-good Lakebase data kept on a failed sync, intra-batch upsert
  conflicts deduped, real list prices (no $0.07 / $0 fallbacks), `workspace_registry`
  populated unconditionally, two multi-select runtime bugs, app-managed tables
  ensured at startup.

### Removed
- Dead frontend code: unrouted Operations / Topology pages and 30 unused hooks
  (~1.6k lines).

### Security
- **Removed caller-controlled credential-forwarding paths.** Deleted the
  `/admin/probe-cross-workspace` diagnostic route, which read the discovery SP
  secrets and forwarded them to an arbitrary caller-supplied `target_host`.
  (If a build with this route was ever deployed, rotate the `acp-discovery` SP
  client secret.)
- **Removed the dead Agent Playground surface** (chat + session persistence),
  which forwarded the app SP bearer token to a caller-supplied `app_url` and
  stored conversations with no per-user ownership boundary. The one live piece
  (queryable serving-endpoint list) moved to `GET /serving/queryable-endpoints`.
- **Strict authentication + write-gating.** Added `require_user` (401 for the
  service-principal fallback when OBO is enabled) and gated every mutation
  (discovery/cache refreshes, agent updates, workspace-registry writes, tool &
  vector-search sync, MLflow cache refresh, Genie chat) behind `require_user` /
  `require_admin` instead of the permissive `get_current_user`.
- **No-OBO deployments no longer blank out.** The SP fallback is treated as
  unrestricted only when `OBO_ENABLED=false` — consistently across reads
  (`access_scope`), `require_user`, and the `require_admin` /
  `require_account_admin` gates, so admin mutations stay reachable in a
  single-SP deployment. With OBO on, a token-less request fails closed.
  Account-console host is now derived per-cloud (AWS/Azure/GCP) instead of
  hardcoding the AWS host.
- **Unknown `/api` and `/ws` paths return a real JSON 404** instead of the SPA
  HTML with a 200 (which masked typos/removed routes).
- **Workspace-registry hosts are validated before the SP token exchange.** The
  registry host is used to mint the app service principal's OAuth token
  (`client_credentials` → `{host}/oidc/v1/token`) for cross-workspace calls, so
  a bad host would leak the SP `client_id`/`secret`. Hosts are now checked
  against a Databricks-operated apex allowlist (`*.databricks.com` /
  `*.azuredatabricks.net` / `*.databricks.us` / `*.databricks.azure.us`, https
  only — covering every region/cloud) at store time (`_upsert_workspace`), at
  read time (both `get_workspace_host` and `get_all_workspace_hosts`, the latter
  feeding cross-workspace app discovery), and again immediately before each
  token POST (the three SP-mint sites in `gateway_service`,
  `agent_permissions_cache`, and `discovery_service`). Custom PrivateLink /
  vanity workspace domains are added via the `EXTRA_WORKSPACE_HOST_SUFFIXES` env
  var so they aren't silently dropped.

## [0.1.3] - 2026-08-26

This release grows the **Unity Gateway** (v3) story and moves the app's read
layer onto cached Lakebase tables where it was still doing live per-load calls.
Two threads drove it: give native platform primitives (budgets, endpoints, UC
model services) fleet-wide read-only visibility the per-object UIs don't, and
stop the remaining Observability drill-downs from querying live on every click.

### Added
- **Budget status + consumption** (F5). Fleet-wide inventory of native account
  budgets — cap thresholds, whether each *enforces* (BLOCK_USAGE) vs only *alerts*,
  its filter, and AI-relevance — plus month-to-date spend vs cap (%-used), sortable
  and paginated. Read-only: enforcement stays platform-side. New discovery task
  `workflows/13_discover_budgets.py` → `uag_budget_status`; backend
  `get_uag_budget_status()` and `GET /gateway/uag-budget-status`, degrading to empty
  without account credentials.
- **Account-wide endpoint inventory.** Read-only served-entity fleet view across
  every workspace in the metastore from `system.serving.served_entities` — the view
  the per-workspace serving API can't give. New `workflows/14_discover_endpoint_inventory.py`
  → `serving_endpoints_inventory`, surfaced on the Unity Gateway tab.
- **v3 Unity Gateway UC model services** (read-only). Metastore-wide list via the UC
  REST API (workflow run-as a metastore admin — the list endpoint the app's OBO/SP
  identities can't reach) plus live per-service grant reads. New
  `workflows/15_discover_model_services.py` → `model_services_inventory`.
- **Model Registry version cache.** Every version per registered model is cached to
  Lakebase (`mlflow_model_versions`, from `04_discover_observability`) so the model
  drill-down reads cache-first instead of a live REST search on each expand;
  `GET /mlflow/models/{name}/versions` falls back to live only on a cold cache.
- **MLflow trace-detail write-through.** SP-fetched trace details are persisted to
  `observability_trace_details` on a cache miss, so repeat opens read from Lakebase.

### Changed
- **AI Gateway page reorganized and rebranded "Unity Gateway"**; Beta and version
  labels removed (GA). v1 per-endpoint views consolidated into a **"Legacy AI
  Gateway"** tab; Budgets moved next to Unity Gateway; Requests/Tokens-per-day charts
  moved directly under the KPI cards.
- **Tools → MCP Usage** is now sortable and paginated.
- **Budget list is uncapped.** `GET /gateway/uag-budget-status` returns the full
  budget list (totals already aggregate the whole table; the frontend paginates),
  replacing the prior 500-row cap.

### Removed
- Pruned dead tabs: Observability **Gateway Requests** and **Quality & Evals**, and
  Governance **Guardrails** (plus their now-unused panels and imports).

### Fixed
- `10_smoke_check_lakebase` `authenticate()` bug that crashed every run.
- Budget month-to-date total now includes NULL-workspace (account-level) usage
  instead of under-counting it.
- Model-versions discovery orders by `last_updated_timestamp DESC` so the per-model
  cap keeps the newest versions (with a retry-without-order_by fallback so an
  unsupported order_by never silently zeroes a model); single quotes in the name
  filter are escaped; and a transient full-enumeration failure no longer overwrites
  the good `mlflow_model_versions` table with empty.

### Security
- **Trace-detail write-through is scoped to SP-authority fetches only.**
  `observability_trace_details` is a shared cache served to every app user with no
  per-user authorization recheck. Persisting a user-scoped (OBO) fetch could expose a
  trace to users who lack access to it, so write-through now fires only when the fetch
  used the app service principal — keeping the shared cache ⊆ SP-visible data, the
  invariant the discovery workflow already maintains. Cross-workspace trace detail
  (always OBO) stays live-per-request.

## [0.1.2] - 2026-06-02

This release builds the Unity AI Gateway **v2** story and steps the app back from
enforcement it shouldn't own. Two design decisions drove it (detail below): keep
v2 on its own tab rather than replacing the existing gateway view, and remove
in-app budgeting in favor of the platform's native control.

### Added
- **Unity AI Gateway v2 (Beta) tab.** A dedicated tab surfacing data that exists
  *only* in `system.ai_gateway.usage` (v2-routed traffic, ~20-min fresh): cached
  tokens, p50/p95 latency, p95 time-to-first-byte, and a per-endpoint table with a
  freshness ("as of") badge and a scope tooltip. The `(Beta)` marker is a label
  pill, not plain text. New discovery task `workflows/11_discover_ai_gateway_usage.py`
  → Delta → Lakebase (`uag_usage_summary`); backend `get_uag_v2_usage()` and
  `GET /gateway/uag-v2-usage`, both degrading gracefully to empty when the
  (account-scoped) system table is unreadable or unsynced.
- **v2 usage breakdowns** on that tab — three additive cuts of
  `system.ai_gateway.usage`: **Agent vs. Human** (`requester_type`), **Top Models**
  (`destination_model`), and **By API Type** (`api_type`), each rendered as a
  proportion-bar card. New `uag_usage_breakdown` Delta table + Lakebase mirror; the
  backend response gains a `breakdowns` object keyed by dimension.
- **Actual per-user cost** via Unity AI Gateway v2 attribution, from
  `system.billing.usage` joined to v2 usage (replaces estimated splits where v2
  data exists).
- **Rate-limit (429) visibility** per endpoint and per user, sourced from
  `system.serving.endpoint_usage`.

### Changed
- The AI Gateway top KPI row (Total Endpoints / Ready / Gateway Enabled /
  Requests 24h / Unique Users 24h / Error Rate 24h) now renders **only on the
  Overview tab**, so the Metrics, Permissions, Rate Limits, and v2 tabs aren't
  fronted by Overview-scoped numbers.

### Removed
- **In-app per-user / per-group token budgeting** (`FEATURE_BUDGETS_ENABLED`, the
  Budgets tab, `/gateway/budgets*` routes, `budgets_service.py`, and the related
  config). Unity AI Gateway v2 ships native budgets / spend controls; the app
  should not run a competing enforcement path. The Lakebase `gateway_budgets`
  table is left intact (orphaned, non-destructive). We will integrate the native
  budgets once a public v2 management API is available.

### Security
- Frontend dependency advisories cleared: axios, postcss, follow-redirects,
  picomatch bumps; Vite 5 → 6 (esbuild dev-server advisory); lodash override
  → 4.18.1.

### Design decisions

- **Why v2 is a separate tab, not a replacement.** `system.ai_gateway.usage` only
  covers traffic routed through v2-enabled endpoints — a subset of all serving
  requests — and carries **no dollar cost** and almost no 429s. The
  broad/authoritative sources remain
  `system.serving.endpoint_usage` (all serving + rate-limit hits) and
  `system.billing.usage` (billed cost). Folding v2 into — or replacing — the main
  view would contaminate broad metrics with a partial-coverage subset and drop
  cost/429 coverage. So v2 is **additive**: its own clearly-Beta tab for the things
  only it has (cached-token %, TTFB, requester/model/API breakdowns, ~20-min
  freshness). When v2 eventually supersedes the legacy gateway, we expand this tab
  rather than re-plumb the others.
- **Why in-app budgeting was removed.** Enforcement belongs in the request path,
  which is the gateway — not in an app reading mirrored tables after the fact.
  Running our own budgets alongside v2's native budgets would create two sources of
  truth and a split-brain control. The v2 policy/budget management APIs are not yet
  public, so anything built now would target unstable internals and need rebuilding.
  The app stays in its lane — **observability**, not enforcement — and will surface
  native budgets once their API lands.

## [0.1.1] - 2026-05-29

### Added
- **Ask Genie** chat overlay (behind `FEATURE_GENIE_ENABLED`, defaults off; requires `GENIE_SPACE_ID`). Floating bottom-right FAB on every page; ⌘/Ctrl+K to toggle. Sends questions to the Databricks Genie REST API on behalf of the signed-in user, polls until completion, and renders Genie's prose answer alongside a chart or table derived from the SQL it ran. The bootstrap script `setup_genie_space.py` provisions an ACP Analytics space with 11 Delta tables and 30 sample questions.
- **Auto-detected result charts** in the overlay: line (date × numeric), bar with top-15 + "Other" bucket (string × numeric), multi-series line (date × category × numeric), stacked bar with top-8 series + "Other" bucket (string × category × numeric), and donut for ≤6 categories. Y-axis uses compact formatting (1.38B, $12K); hover shows full precision; column-name hints route currency/percent formatting automatically. Date cells render as "May 16" with full ISO on hover.
- **Per-route starter chips** in the empty state. Routes covered: governance, agents, agent detail, ai-gateway, observability, workspaces, tools, knowledge bases, admin.
- **In-chat retry** on errors (re-asks the previous question), **cancel button** while Genie is thinking (AbortController-aware poll loop), and **conversation persistence** across hard refresh via sessionStorage.
- Per-user / per-group **token budgets** (behind `FEATURE_BUDGETS_ENABLED`, defaults off). Admins set a token cap per principal scoped optionally to an endpoint and a period (day / month / quarter / year). The new "Budgets" sub-tab on AI Gateway shows real-time spent vs cap with `ok` / `warning` / `breached` status pills, a breached-count header banner, and a token-amount input that accepts K / M / B suffixes. Spend is computed on read from `gateway_usage_daily` (input + output tokens) — no separate cache, no dollar conversion. For authoritative billed dollars, the Governance tab remains the source of truth.
- New Lakebase table `gateway_budgets` (created by `setup_lakebase_tables.py`); new REST surface `GET/POST/PATCH/DELETE /api/v1/gateway/budgets` plus `GET /api/v1/gateway/budgets/alerts`; admin gating via the existing `require_admin` dependency.

### Changed
- **Billing data refresh moved from app startup to the discovery workflow.** New task `workflows/09_discover_billing.py` pulls `system.billing.usage`, `system.billing.list_prices`, and `system.serving.endpoint_usage` every 30 min into four Delta tables (`billing_serving_daily`, `billing_token_daily`, `billing_product_daily`, `billing_user_endpoint_daily`). `02_sync_to_lakebase.py` (Phase 7) mirrors them to Lakebase and stamps `billing_cache_meta.last_refreshed`. The app's `billing_service.py` is now a read-only layer over the Lakebase cache — `maybe_refresh_async()`/`force_refresh_async()` are kept as no-op stubs for backward compatibility. Brings the billing pipeline in line with the project's discovery → Delta → Lakebase pattern and exposes per-endpoint cost data to Genie/analytics consumers via Delta.

## [0.1.0] - 2026-04-09

### Added
- Agent discovery from serving endpoints, Databricks Apps, Genie Spaces, and Agent Bricks
- Cross-workspace agent discovery via system tables (`system.serving.served_entities`)
- Governance dashboard with billing/cost attribution from `system.billing.usage`
- MLflow observability with cross-workspace experiments and runs via `system.mlflow.*`
- AI Gateway management with permissions, rate limits, and request logs
- Agent dependency topology graph
- Interactive agent playground (chat)
- MCP server and UC function registry
- User analytics with activity heatmap and RBAC matrix
- Multi-workspace federation overview
- Scheduled discovery workflows (Databricks Asset Bundles)
- Lakebase (PostgreSQL) caching for fast dashboard reads
- OBO (On-Behalf-Of) authentication via Databricks Apps
- Parameterized deployment script (`deploy.sh`)

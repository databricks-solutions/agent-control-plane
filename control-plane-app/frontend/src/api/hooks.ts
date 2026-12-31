import { useQuery, useMutation, useQueryClient } from '@tanstack/react-query'
import { apiClient } from './client'

// Config
export interface AppConfig {
  databricks_host: string
  features?: { genie_enabled?: boolean }
}

export function useAppConfig() {
  return useQuery({
    queryKey: ['app-config'],
    queryFn: async () => {
      const { data } = await apiClient.get('/config')
      return data as AppConfig
    },
    staleTime: 300_000, // 5 min — host won't change often
  })
}

// Current user (OBO identity)
export interface CurrentUser {
  username: string
  display_name: string
  user_id: string
  is_admin: boolean
  is_account_admin: boolean
  groups: string[]
  // Mirrors the server-side access scope (backend/utils/access_scope.py):
  // true for account admins and workspace admins, false for everyone else.
  // The API enforces this on every data endpoint regardless — this flag is
  // only used to render a "no access" state instead of empty charts/tables.
  has_workspace_access: boolean
  allowed_workspace_count: number | null
  // True when the caller may see live APIs that only exist on the app's
  // home (deploy) workspace. Account admin is always true; workspace admin
  // only when that home workspace is one they administer.
  sees_deploy_workspace: boolean
  current_workspace_id: string | null
}

/** True when the server serves this user account-wide data (allowed scope = all).
 *  Account-wide views (system.ai_gateway.*, budgets, serving usage) are suppressed
 *  server-side for everyone else, so an empty view for a scoped user means
 *  "restricted", not "no traffic". Mirrors backend/utils/access_scope.py. */
export function useSeesAccountWide(): boolean | undefined {
  const { data } = useCurrentUser()
  return data ? data.allowed_workspace_count === null : undefined
}

export function useCurrentUser() {
  return useQuery({
    queryKey: ['current-user'],
    queryFn: async () => {
      const { data } = await apiClient.get('/me')
      return data as CurrentUser
    },
    staleTime: 300_000, // 5 min — user identity rarely changes
    retry: false,
  })
}

// App settings (admin-toggleable access mode)
export type AccessMode = 'open' | 'strict'

export interface AppSettings {
  access_mode: AccessMode
  valid_access_modes: AccessMode[]
  can_edit: boolean
}

export function useAppSettings() {
  return useQuery({
    queryKey: ['settings'],
    queryFn: async () => {
      const { data } = await apiClient.get('/settings')
      return data as AppSettings
    },
    staleTime: 60_000,
  })
}

export function useSetAccessMode() {
  const queryClient = useQueryClient()
  return useMutation({
    mutationFn: async (accessMode: AccessMode) => {
      const { data } = await apiClient.put('/settings', { access_mode: accessMode })
      return data as AppSettings
    },
    onSuccess: () => {
      // Access mode changes what every scoped query returns, so refresh
      // the settings, the caller's identity/scope, and all cached data.
      queryClient.invalidateQueries({ queryKey: ['settings'] })
      queryClient.invalidateQueries({ queryKey: ['current-user'] })
      queryClient.invalidateQueries()
    },
  })
}

// Agents
export function useAgents(activeOnly = false) {
  return useQuery({
    queryKey: ['agents', activeOnly],
    queryFn: async () => {
      const { data } = await apiClient.get('/agents', { params: { active_only: activeOnly } })
      return data
    },
  })
}

export function useAgentsFull(activeOnly = false) {
  return useQuery({
    queryKey: ['agents-full', activeOnly],
    queryFn: async () => {
      const { data } = await apiClient.get('/agents/full', { params: { active_only: activeOnly } })
      return data
    },
  })
}

export function useAgent(agentId: string) {
  return useQuery({
    queryKey: ['agent', agentId],
    queryFn: async () => {
      const { data } = await apiClient.get(`/agents/${agentId}`)
      return data
    },
    enabled: !!agentId,
  })
}

export function useAgentMetrics(agentId: string, hours = 24) {
  return useQuery({
    queryKey: ['agent-metrics', agentId, hours],
    queryFn: async () => {
      const { data } = await apiClient.get(`/agents/${agentId}/metrics`, { params: { hours } })
      return data
    },
    enabled: !!agentId,
  })
}

export type AgentWithPermissions = {
        agent_id: string
        name: string
        type: string
        endpoint_name: string
        endpoint_status: string
        created_by: string
        is_active: boolean
        has_endpoint: boolean
        resource_type: string
        workspace_id: string
        is_cross_workspace: boolean
        workspace_active: boolean
        acl: Array<{
          principal: string
          principal_type: string
          permissions: Array<{
            permission_level: string
            inherited: boolean
            inherited_from_object?: string
          }>
        }>
      }

export interface AgentPermissionsPage {
  agents: AgentWithPermissions[]
  matched: number
  total: number
  types: string[]
  page: number
  page_size: number
}

export interface AgentPermissionsQuery {
  page: number
  pageSize: number
  search: string
  type: string
  ws: string
  sort: string
  dir: 'asc' | 'desc'
}

/** One page of Admin › Agent Permissions, searched / filtered / sorted server-side
 *  (the full list is ~14k agents on a large account). */
export function useAgentsWithPermissions(q: AgentPermissionsQuery) {
  const params = { page: q.page, page_size: q.pageSize, search: q.search, type: q.type, ws: q.ws, sort: q.sort, dir: q.dir }
  return useQuery({
    queryKey: ['agents', 'with-permissions', params],
    placeholderData: (prev) => prev,
    queryFn: async () => {
      const { data } = await apiClient.get('/agents/with-permissions', { params })
      return data as AgentPermissionsPage
    },
  })
}

// Health
export function useHealthStatus() {
  return useQuery({
    queryKey: ['health', 'status'],
    queryFn: async () => {
      const { data } = await apiClient.get('/health/status')
      return data
    },
    refetchInterval: 30000,
  })
}

// ── MLflow / Observability ──────────────────────────────────────

export function useMlflowExperiments(workspaceId?: string | null) {
  return useQuery({
    queryKey: ['mlflow', 'experiments', workspaceId],
    queryFn: async () => {
      // Default to account-wide cache when no specific workspace is selected,
      // otherwise the local-MLflow REST path returns 0 rows even though the
      // Lakebase cache is populated by the discovery workflow. A workspaceId of
      // one id or a comma-joined multi-selection is sent as workspace_ids.
      const params: Record<string, string> =
        workspaceId && workspaceId !== 'all' ? { workspace_ids: workspaceId } : { workspace_id: 'all' }
      const { data } = await apiClient.get('/mlflow/experiments', { params })
      return data as any[]
    },
  })
}

export function useMlflowRuns(experimentIds?: string, workspaceId?: string | null) {
  return useQuery({
    queryKey: ['mlflow', 'runs', experimentIds, workspaceId],
    queryFn: async () => {
      const params: Record<string, string> =
        workspaceId && workspaceId !== 'all' ? { workspace_ids: workspaceId } : { workspace_id: 'all' }
      if (experimentIds) params.experiment_ids = experimentIds
      const { data } = await apiClient.get('/mlflow/runs', { params })
      return data as any[]
    },
  })
}

export interface TracesSummary { total: number; ok: number; errors: number; avg_duration_ms: number | null; by_source: Record<string, number> }

/** Exact trace totals for the same scope / window as useMlflowTraces (which returns only the newest rows). */
export function useMlflowTracesSummary(workspaceId?: string | null, windowDays?: number | null) {
  return useQuery({
    queryKey: ['mlflow', 'traces-summary', workspaceId, windowDays],
    queryFn: async () => {
      const params: Record<string, string | number> =
        workspaceId && workspaceId !== 'all' ? { workspace_ids: workspaceId } : { workspace_id: 'all' }
      if (windowDays) params.window_days = windowDays
      return (await apiClient.get('/mlflow/traces-summary', { params })).data as TracesSummary
    },
  })
}

export function useMlflowTraces(workspaceId?: string | null, windowDays?: number | null) {
  return useQuery({
    queryKey: ['mlflow', 'traces', workspaceId, windowDays],
    queryFn: async () => {
      const params: Record<string, string> = {}
      // One id or a comma-joined multi-selection → workspace_ids (backend IN-filter).
      if (workspaceId && workspaceId !== 'all') params.workspace_ids = workspaceId
      if (windowDays) params.window_days = String(windowDays)
      const { data } = await apiClient.get('/mlflow/traces', { params })
      return data as any[]
    },
  })
}

export interface AgentToolUsage {
  totals: Partial<{ experiments: number; tools: number; retrievers: number; calls: number }>
  rows: Array<{
    experiment_id: string
    experiment_name: string
    asset: string
    span_type: string
    call_count: number
    trace_count: number
    last_seen: string
  }>
}

/** TOOL/RETRIEVER span usage per experiment — what UC functions / vector indexes agents touch. */
export function useAgentToolUsage() {
  return useQuery({
    queryKey: ['mlflow', 'agent-tool-usage'],
    queryFn: async () => {
      const { data } = await apiClient.get('/mlflow/agent-tool-usage')
      return data as AgentToolUsage
    },
  })
}

export interface AgentEvalScores {
  totals: Partial<{ experiments: number; scorers: number; assessments: number; pass_rate: number | null }>
  rows: Array<{
    experiment_id: string
    experiment_name: string
    scorer_name: string
    source_type: string
    assessment_count: number
    pass_count: number
    fail_count: number
    pass_rate: number | null
    last_seen: string
  }>
}

/** MLflow-3 eval / assessment scores per experiment — LLM-judge & human quality signals. */
export function useAgentEvalScores() {
  return useQuery({
    queryKey: ['mlflow', 'agent-eval-scores'],
    queryFn: async () => {
      const { data } = await apiClient.get('/mlflow/agent-eval-scores')
      return data as AgentEvalScores
    },
  })
}

export interface AiAudit {
  totals: Partial<{ services: number; actions: number; events: number; errors: number }>
  summary: Array<{
    service_name: string
    action_name: string
    event_count: number
    actor_count: number
    error_count: number
    workspace_count: number
    last_seen: string
  }>
  recent: Array<{
    event_time: string
    service_name: string
    action_name: string
    actor: string | null
    status_code: number | null
    workspace_id: string | null
  }>
}

/** Governed AI audit trail from system.access.audit (AI services only). */
export function useAiAudit() {
  return useQuery({
    queryKey: ['mlflow', 'ai-audit'],
    queryFn: async () => {
      const { data } = await apiClient.get('/mlflow/ai-audit')
      return data as AiAudit
    },
  })
}

export function useMlflowTraceDetail(requestId: string | null, workspaceId?: string | null) {
  return useQuery({
    queryKey: ['mlflow', 'trace-detail', requestId, workspaceId],
    queryFn: async () => {
      const params: Record<string, string> = {}
      if (workspaceId) params.workspace_id = workspaceId
      const { data } = await apiClient.get(`/mlflow/traces/${requestId}`, { params })
      return data
    },
    enabled: !!requestId,
  })
}

// ── Gateway inference logs (Tier 2a) ──────────────────────────────

export function useMlflowModels(workspaceId?: string | null) {
  return useQuery({
    queryKey: ['mlflow', 'models', workspaceId],
    queryFn: async () => {
      const params: Record<string, string> = { workspace_id: workspaceId || 'all' }
      const { data } = await apiClient.get('/mlflow/models', { params })
      return data as any[]
    },
  })
}

export function useMlflowModelVersions(name: string) {
  return useQuery({
    queryKey: ['mlflow', 'model-versions', name],
    queryFn: async () => {
      const { data } = await apiClient.get(`/mlflow/models/${name}/versions`)
      return data as any[]
    },
    enabled: !!name,
  })
}

export function useMlflowObservabilityWorkspaces() {
  return useQuery({
    queryKey: ['mlflow', 'workspaces'],
    queryFn: async () => {
      const { data } = await apiClient.get('/mlflow/workspaces')
      return data as Array<{ workspace_id: string; trace_count: number; last_synced: string }>
    },
    staleTime: 60_000,
  })
}

/** Map of workspace_id → host URL (e.g., 'https://my-ws.cloud.databricks.com').
 *  Used to build "Open in MLflow" links that route to each record's owning
 *  workspace rather than the deploy workspace. */
export function useWorkspaceHosts() {
  return useQuery({
    queryKey: ['mlflow', 'workspace-hosts'],
    queryFn: async () => {
      const { data } = await apiClient.get('/mlflow/workspace-hosts')
      return (data || {}) as Record<string, string>
    },
    staleTime: 5 * 60_000,
  })
}

export interface WorkspaceMeta { host: string; name: string; deployment_name: string }

/** workspace_id → {host, name, deployment_name} from the Lakebase-cached registry.
 * Used to label the workspace picker with human-readable names instead of numeric
 * ids. Small and static-ish, so cache generously. */
export function useWorkspaceDirectory() {
  return useQuery({
    queryKey: ['mlflow', 'workspace-directory'],
    queryFn: async () => {
      const { data } = await apiClient.get('/mlflow/workspace-directory')
      return (data || {}) as Record<string, WorkspaceMeta>
    },
    staleTime: 10 * 60_000,
  })
}

// ── Unity Gateway (real Databricks data) ───────────────────────────
// Backend caches for 10 min; match that on the client so React Query
// never refetches while the server-side cache is still fresh.
const GW_STALE = 10 * 60 * 1000 // 10 minutes

/** Composite hook: overview + endpoints in a single request (avoids waterfall). */
export function useGatewayPageData(options?: { enabled?: boolean }) {
  return useQuery({
    queryKey: ['gateway', 'page-data'],
    queryFn: async () => {
      const { data } = await apiClient.get('/gateway/page-data')
      return {
        overview: {},
        endpoints: [],
        last_refreshed: null,
        ...data,
      } as { overview: any; endpoints: any[]; last_refreshed: string | null }
    },
    staleTime: GW_STALE,
    enabled: options?.enabled ?? true,
  })
}

export function useGatewayPermissions(endpointName?: string) {
  return useQuery({
    queryKey: ['gateway', 'permissions', endpointName],
    queryFn: async () => {
      const { data } = await apiClient.get('/gateway/permissions', {
        params: endpointName ? { endpoint_name: endpointName } : {},
      })
      return data
    },
    staleTime: GW_STALE,
  })
}

export function useEndpointsWithPermissions() {
  return useQuery({
    queryKey: ['gateway', 'endpoints-permissions'],
    queryFn: async () => {
      const { data } = await apiClient.get('/gateway/endpoints-permissions')
      return data as Array<{
        endpoint_id: string
        endpoint_name: string
        state: string
        task: string
        endpoint_type: string
        served_models: string
        is_foundation_model?: boolean
        uc_model_name?: string | null
        acl: Array<{
          principal: string
          principal_type: string
          permissions: Array<{
            permission_level: string
            inherited: boolean
            inherited_from_object?: string
          }>
        }>
      }>
    },
    staleTime: GW_STALE,
  })
}

export function useUpdateEndpointPermission() {
  const qc = useQueryClient()
  return useMutation({
    mutationFn: async (body: {
      endpoint_name: string
      principal: string
      principal_type: string
      permission_level: string
      resource_type?: string
      workspace_id?: string
    }) => {
      const { data } = await apiClient.post('/gateway/permissions/update', body)
      return data
    },
    onSuccess: () => {
      qc.invalidateQueries({ queryKey: ['gateway', 'endpoints-permissions'] })
      qc.invalidateQueries({ queryKey: ['gateway', 'permissions'] })
      qc.invalidateQueries({ queryKey: ['agents', 'with-permissions'] })
    },
  })
}

export function useRemoveEndpointPermission() {
  const qc = useQueryClient()
  return useMutation({
    mutationFn: async (body: {
      endpoint_name: string
      principal: string
      principal_type: string
      resource_type?: string
      workspace_id?: string
    }) => {
      const { data } = await apiClient.post('/gateway/permissions/remove', body)
      return data
    },
    onSuccess: () => {
      qc.invalidateQueries({ queryKey: ['gateway', 'endpoints-permissions'] })
      qc.invalidateQueries({ queryKey: ['gateway', 'permissions'] })
      qc.invalidateQueries({ queryKey: ['agents', 'with-permissions'] })
    },
  })
}

export function useGatewayRateLimits(endpointName?: string) {
  return useQuery({
    queryKey: ['gateway', 'rate-limits', endpointName],
    queryFn: async () => {
      const { data } = await apiClient.get('/gateway/rate-limits', {
        params: endpointName ? { endpoint_name: endpointName } : {},
      })
      return data
    },
    staleTime: GW_STALE,
  })
}

export function useGatewayGuardrails(endpointName?: string) {
  return useQuery({
    queryKey: ['gateway', 'guardrails', endpointName],
    queryFn: async () => {
      const { data } = await apiClient.get('/gateway/guardrails', {
        params: endpointName ? { endpoint_name: endpointName } : {},
      })
      return data
    },
    staleTime: GW_STALE,
  })
}

export function useGatewayUsageSummary(days = 7) {
  return useQuery({
    queryKey: ['gateway', 'usage-summary', days],
    queryFn: async () => {
      const { data } = await apiClient.get('/gateway/usage/summary', { params: { days } })
      return Array.isArray(data) ? data : []
    },
    staleTime: GW_STALE,
  })
}

export function useGatewayUsageTimeseries(days = 7, endpointName?: string) {
  return useQuery({
    queryKey: ['gateway', 'usage-ts', days, endpointName],
    queryFn: async () => {
      const { data } = await apiClient.get('/gateway/usage/timeseries', {
        params: { days, ...(endpointName ? { endpoint_name: endpointName } : {}) },
      })
      return Array.isArray(data) ? data : []
    },
    staleTime: GW_STALE,
  })
}

export function useGatewayUsageByUser(days = 7) {
  return useQuery({
    queryKey: ['gateway', 'usage-by-user', days],
    queryFn: async () => {
      const { data } = await apiClient.get('/gateway/usage/by-user', { params: { days } })
      return Array.isArray(data) ? data : []
    },
    staleTime: GW_STALE,
  })
}

export interface UnityUsage {
  as_of: string | null
  totals: {
    request_count?: number
    input_tokens?: number
    output_tokens?: number
    cached_tokens?: number
    cache_read_pct?: number
    endpoints?: number
  }
  endpoints: Array<{
    endpoint_name: string
    request_count: number
    input_tokens: number
    output_tokens: number
    cache_read_tokens: number
    cache_creation_tokens: number
    p50_latency_ms: number
    p90_latency_ms: number
    p95_latency_ms: number
    p99_latency_ms: number
    p95_ttfb_ms: number
    error_count: number
    unique_users: number
  }>
  breakdowns?: {
    requester_type?: UagBreakdownRow[]
    destination_model?: UagBreakdownRow[]
    api_type?: UagBreakdownRow[]
    source?: UagBreakdownRow[]
    service_type?: UagBreakdownRow[]
    route_action?: UagBreakdownRow[]
    status_code?: UagBreakdownRow[]
    workspace_id?: UagBreakdownRow[]
    auth_mode?: UagBreakdownRow[]
    mcp_method?: UagBreakdownRow[]
    coding_agent?: UagBreakdownRow[]
    reasoning_effort?: UagBreakdownRow[]
  }
}

export interface UnityTimeseries {
  series: Array<{
    usage_date: string
    request_count: number
    input_tokens: number
    output_tokens: number
  }>
}

export interface UagMcpTools {
  as_of: string | null
  totals: Partial<{
    request_count: number
    error_count: number
    services: number
    tools: number
  }>
  tools: Array<{
    service_name: string
    tool_name: string
    server_type: string
    request_count: number
    error_count: number
    unique_users: number
  }>
}

export interface UagBreakdownRow {
  key: string
  request_count: number
  input_tokens: number
  output_tokens: number
  cached_tokens: number
}

/** Unity Gateway usage — gateway-routed traffic only, ~20-min fresh. */
export function useUnityUsage() {
  return useQuery({
    queryKey: ['gateway', 'unity-usage'],
    queryFn: async () => {
      const { data } = await apiClient.get('/gateway/unity-usage')
      return data as UnityUsage
    },
    staleTime: GW_STALE,
  })
}

/** Read-only budget config inventory from the account Budgets API. */
export interface UagBudgetStatus {
  as_of: string | null
  totals: {
    budget_count?: number
    enforcing_count?: number
    alerting_count?: number
    ai_budget_count?: number
    over_cap_count?: number
    near_cap_count?: number
  }
  budgets: Array<{
    budget_id: string
    display_name: string
    enforce: boolean
    alerting: boolean
    min_threshold_usd: number
    max_threshold_usd: number
    time_period: string
    filter_summary: string
    is_ai: boolean
    spent_usd: number | null
    pct_used: number | null
  }>
}

export function useUagBudgetStatus() {
  return useQuery({
    queryKey: ['gateway', 'uag-budget-status'],
    queryFn: async () => {
      const { data } = await apiClient.get('/gateway/uag-budget-status')
      return data as UagBudgetStatus
    },
    staleTime: GW_STALE,
  })
}

/** Budget create/update payload — passed through to the account Budgets API. */
export interface BudgetWritePayload {
  display_name: string
  alert_configurations: Array<Record<string, unknown>>
  filter: Record<string, unknown>
}

/** Fetch one budget's full (unflattened) object for the edit form (account admin). */
export async function fetchBudgetRaw(budgetId: string): Promise<any> {
  const { data } = await apiClient.get(`/gateway/uag-budgets/${budgetId}`)
  return data
}

export function useCreateBudget() {
  const qc = useQueryClient()
  return useMutation({
    mutationFn: async (body: BudgetWritePayload) => {
      const { data } = await apiClient.post('/gateway/uag-budgets', body)
      return data
    },
    onSuccess: () => qc.invalidateQueries({ queryKey: ['gateway', 'uag-budget-status'] }),
  })
}

export function useUpdateBudget() {
  const qc = useQueryClient()
  return useMutation({
    mutationFn: async ({ budgetId, body }: { budgetId: string; body: BudgetWritePayload }) => {
      const { data } = await apiClient.put(`/gateway/uag-budgets/${budgetId}`, body)
      return data
    },
    onSuccess: () => qc.invalidateQueries({ queryKey: ['gateway', 'uag-budget-status'] }),
  })
}

export function useDeleteBudget() {
  const qc = useQueryClient()
  return useMutation({
    mutationFn: async (budgetId: string) => {
      const { data } = await apiClient.delete(`/gateway/uag-budgets/${budgetId}`)
      return data
    },
    onSuccess: () => qc.invalidateQueries({ queryKey: ['gateway', 'uag-budget-status'] }),
  })
}

/** Account-wide served-entity inventory (read-only) from system.serving.served_entities. */
export interface EndpointInventory {
  as_of: string | null
  totals: {
    served_entity_count?: number
    endpoint_count?: number
    workspace_count?: number
    foundation_count?: number
    custom_count?: number
    external_count?: number
  }
  endpoints: Array<{
    endpoint_name: string
    workspace_id: string
    entity_type: string
    entity_name: string
    entity_version: string
    provider: string
    task: string
    created_by: string
    change_time: string | null
  }>
}

export function useEndpointInventory() {
  return useQuery({
    queryKey: ['gateway', 'endpoint-inventory'],
    queryFn: async () => {
      const { data } = await apiClient.get('/gateway/endpoint-inventory')
      return data as EndpointInventory
    },
    staleTime: GW_STALE,
  })
}

/** v3 Unity Gateway UC model services + their UC grants (OBO, UC-enforced). */
export interface ModelService {
  full_name: string
  owner: string
  supported_api_types: string[]
  create_time: string | null
}
export interface ModelServiceGrantRow {
  principal: string
  privileges: string[]
}

export function useModelServices() {
  return useQuery({
    queryKey: ['gateway', 'model-services'],
    queryFn: async () => {
      const { data } = await apiClient.get('/gateway/model-services')
      return data as { services: ModelService[] }
    },
    staleTime: GW_STALE,
  })
}

export type GatewayServiceType = 'MODEL_SERVICE' | 'MCP_SERVICE' | 'MODEL_PROVIDER_SERVICE' | 'AGENT_SERVICE'

export interface GatewayRateLimit {
  key?: string            // RATE_LIMIT_KEY_SERVICE | RATE_LIMIT_KEY_USER_DEFAULT | …
  principal?: string
  renewal_period?: string // RATE_LIMIT_RENEWAL_PERIOD_MINUTE
  requests?: string | number
  tokens?: string | number
}

/** One Unity Gateway UC service, merged with its 7-day traffic. Traffic fields are
 *  null when there's no usage (or the caller can't see account-wide traffic). */
export interface GatewayService {
  full_name: string
  service_type: GatewayServiceType | null
  owner: string
  comment: string
  supported_api_types: string[]
  provider_type: string
  source_connection: string
  destinations: string[]
  rate_limits: GatewayRateLimit[]
  inference_table: string
  inference_table_enabled: boolean | null
  update_time: string | null
  suspended?: boolean
  /** Guardrail (UC SERVICE) policies covering this service; null = coverage unknown. */
  guardrail_policies?: Array<{ policy_id: string; policy_name: string | null; mode: string | null; scope_type: string }> | null
  in_inventory: boolean
  request_count: number | null
  error_count: number | null
  throttled_count: number | null
  unique_users: number | null
  input_tokens: number | null
  output_tokens: number | null
  p50_latency_ms: number | null
  p95_latency_ms: number | null
  error_rate: number | null
  last_seen: string | null
}

export interface GatewayServicesResponse {
  as_of: string | null
  window?: RangeWindow
  traffic_visible: boolean
  totals: {
    services?: number
    by_type?: Record<string, number>
    with_rate_limits?: number
    with_inference_table?: number
    with_traffic?: number
    throttled?: number
    suspended?: number
    with_guardrail_policy?: number | null
  }
  services: GatewayService[]
  /** null = the policies table isn't synced or couldn't be read. */
  guardrail_policies?: GuardrailPolicy[] | null
}

export interface GuardrailPolicy {
  policy_id: string
  policy_name: string | null
  scope_type: string | null
  scope_name: string | null
  for_securable_type: string | null
  mode: string | null
  phases: string | null
  rank: number | null
  guardrail: string | null
  managed_by: string | null
  comment: string | null
  updated_at: string | null
  services: number
}

/** Unity Gateway services hub (all UC service kinds + config + traffic). */
export function useGatewayServices(range?: RangeParams | null) {
  const params = optRange(range)
  return useQuery({
    queryKey: ['gateway', 'services', params],
    queryFn: async () => {
      const { data } = await apiClient.get('/gateway/services', { params })
      return data as GatewayServicesResponse
    },
    staleTime: GW_STALE,
    placeholderData: (prev) => prev,
  })
}

/** UC grants on any Unity Gateway service (model / MCP / provider / agent). */
export function useServiceGrants(fullName: string | null, serviceType: GatewayServiceType | null) {
  return useQuery({
    queryKey: ['gateway', 'service-grants', serviceType, fullName],
    enabled: !!fullName,
    queryFn: async () => {
      const { data } = await apiClient.get('/gateway/services/grants', {
        params: { full_name: fullName, service_type: serviceType || 'MODEL_SERVICE' },
      })
      return data as { grants: ModelServiceGrantRow[]; error?: string }
    },
  })
}

// ── Usage-dashboard parity (gateway_insights_service) ───────────────────────

export interface UsageExplorerFilters {
  start_date?: string
  end_date?: string
  workspace_ids?: string[]
  tag_key?: string
  tag_value?: string
}

export interface ExplorerBreakdownRow { key: string; requests: number; tokens: number; errors: number }

export interface UsageExplorer {
  filters: { start_date: string; end_date: string; window_days: number }
  scoped: boolean
  spend_source?: SpendSource
  totals: {
    requests?: number; errors?: number; throttled?: number; error_rate?: number | null
    input_tokens?: number; output_tokens?: number; cached_tokens?: number; cache_share?: number | null; services?: number
  }
  trend: Array<{ usage_date: string; requests: number; errors: number; input_tokens: number; output_tokens: number }>
  breakdowns: Record<string, ExplorerBreakdownRow[]>
  top_services: Array<{ service_name: string; service_type: string | null; requests: number; errors: number; tokens: number }>
  /** Model creator (Anthropic / OpenAI / Google / xAI / Open source / Other) with estimated spend. */
  by_creator?: {
    totals: ModelCreatorRow[]
    trend: Array<ModelCreatorRow & { usage_date: string }>
  }
  options: { workspaces: string[]; tag_keys: Record<string, string[]> }
  /** status_code / mcp_method / route_action (attempt grain), same filters */
  extra_breakdowns?: Record<string, Array<{ key: string; requests: number }>>
  mcp_tools?: {
    totals: { tools?: number; services?: number; requests?: number; errors?: number }
    tools: Array<{ service_name: string; tool_name: string | null; server_type: string | null; requests: number
                   errors: number; peak_daily_users: number; avg_latency_ms: number | null }>
  }
  guardrails?: Array<{ service_name: string; judge_models: string | null; checked_requests: number }>
}

export interface ModelCreatorRow { creator: string; requests: number; tokens: number; est_spend_usd: number }

/** Filterable Unity Gateway usage (date range / workspace / service tag). */
export function useUsageExplorer(f: UsageExplorerFilters) {
  const params: Record<string, string> = {}
  if (f.start_date) params.start_date = f.start_date
  if (f.end_date) params.end_date = f.end_date
  if (f.workspace_ids?.length) params.workspace_ids = f.workspace_ids.join(',')
  if (f.tag_key) params.tag_key = f.tag_key
  if (f.tag_key && f.tag_value) params.tag_value = f.tag_value
  return useQuery({
    queryKey: ['gateway', 'usage-explorer', params],
    queryFn: async () => {
      const { data } = await apiClient.get('/gateway/usage-explorer', { params })
      return data as UsageExplorer
    },
    staleTime: GW_STALE,
    placeholderData: (prev) => prev,  // keep the last result visible while a filter change loads
  })
}

export interface DailyActivityRow {
  usage_date: string; active_users: number; mcp_requests: number; mcp_users: number
  coding_sessions: number; coding_users: number
}

/** Optional date range (YYYY-MM-DD) for gateway reads backed by the 30-day caches. */
export type DateRangeParams = { start?: string; end?: string }
const rangeQuery = (r?: DateRangeParams) => ({
  ...(r?.start ? { start_date: r.start } : {}), ...(r?.end ? { end_date: r.end } : {}),
})

export function useDailyActivity(range?: DateRangeParams) {
  return useQuery({
    queryKey: ['gateway', 'daily-activity', range?.start ?? '', range?.end ?? ''],
    queryFn: async () => (await apiClient.get('/gateway/daily-activity', { params: rangeQuery(range) })).data as { restricted: boolean; days: DailyActivityRow[] },
    staleTime: GW_STALE,
  })
}

export interface CodingSessionRow {
  session_id: string; requester: string; coding_agent: string | null; surface: string | null
  agent_version: string | null; reasoning_effort: string | null; models: string
  first_seen: string; last_seen: string; requests: number; subagents: number
  input_tokens: number; output_tokens: number; reasoning_tokens: number; est_cost_usd: number
}

export interface CodingSessions {
  restricted: boolean
  totals: { session_days?: number; requests?: number; est_cost_usd?: number; reasoning_tokens?: number; harnesses?: number }
  trend: Array<{ usage_date: string; sessions: number; requests: number; est_cost_usd: number }>
  by_harness: Array<{
    coding_agent: string; surface: string; session_days: number; requests: number; input_tokens: number
    output_tokens: number; reasoning_tokens: number; est_cost_usd: number; peak_daily_users: number
  }>
  top_sessions: CodingSessionRow[]
  /** Harness × model per day (sessions = distinct sessions that day using the model). */
  mix?: Array<{ usage_date: string; coding_agent: string; model: string; model_creator: string
    sessions: number; requests: number; tokens: number; est_cost_usd: number }>
  /** Coding-agent requests by requested reasoning effort, for the range. */
  reasoning_effort?: Array<{ key: string; request_count: number; share: number | null }>
  spend_source?: SpendSource
}

export function useCodingSessions(range?: DateRangeParams) {
  return useQuery({
    queryKey: ['gateway', 'coding-sessions', range?.start ?? '', range?.end ?? ''],
    queryFn: async () => (await apiClient.get('/gateway/coding-sessions', { params: rangeQuery(range) })).data as CodingSessions,
    staleTime: GW_STALE,
  })
}

export interface UnitEconomicsRow {
  service_name: string; service_type: string | null; cost_usd: number; requests: number
  input_tokens: number; output_tokens: number; usd_per_1m_tokens: number | null; usd_per_1k_requests: number | null
}

/** Date range sent by every view with a time picker. */
export interface RangeParams { start: string; end: string; grain?: 'day' | 'week' | 'month' }

/** The window a range-aware gateway endpoint actually served: `clamped` when the requested
 *  start was earlier than the history it keeps (`max_days`). */
export interface RangeWindow {
  start: string; end: string; days: number; max_days: number; clamped: boolean
  /** True when the daily table isn't synced yet and the figures are the old fixed-window snapshot. */
  fallback?: boolean
}

/** start_date / end_date params for an optional range (none = the endpoint's default window). */
const optRange = (r?: RangeParams | null): Record<string, string> =>
  r ? { start_date: r.start, end_date: r.end } : {}

const rangeParams = (r: RangeParams, workspaceIds?: string[] | null): Record<string, string> => {
  const p: Record<string, string> = { start_date: r.start, end_date: r.end }
  if (r.grain) p.grain = r.grain
  if (workspaceIds && workspaceIds.length) p.workspace_ids = workspaceIds.join(',')
  return p
}

export interface WindowInfo { start_date: string; end_date: string; grain: string; days: number }

export interface UnitEconomics {
  restricted: boolean; window: WindowInfo; services: UnitEconomicsRow[]
  coverage: { start_date: string; end_date: string; partial: boolean } | null
}

export function useUnitEconomics(range: RangeParams, workspaceIds?: string[] | null) {
  const params = rangeParams({ start: range.start, end: range.end }, workspaceIds)
  return useQuery({
    queryKey: ['gateway', 'unit-economics', params],
    queryFn: async () => (await apiClient.get('/gateway/unit-economics', { params })).data as UnitEconomics,
    staleTime: GW_STALE,
    placeholderData: (prev) => prev,
  })
}

export interface TagOption { tag_key: string; tag_value: string | null; services: number; cost_usd: number }
export interface TagSpend {
  restricted: boolean; window: WindowInfo; tag_key: string | null; tag_value: string | null
  options: TagOption[]
  values: Array<{ tag_value: string | null; services: number; cost_usd: number }>
  detail: null | {
    total_cost_usd: number; services: number; users: number
    trend: Array<{ period: string; cost_usd: number }>
    by_service: Array<{ service_name: string; cost_usd: number }>
    by_workspace: Array<{ workspace_id: string; cost_usd: number }>
    by_user: Array<{ user: string; cost_usd: number }>
  }
}

export function useTagSpend(range: RangeParams, workspaceIds: string[] | null, tagKey?: string, tagValue?: string) {
  const params = rangeParams(range, workspaceIds)
  if (tagKey) params.tag_key = tagKey
  if (tagKey && tagValue) params.tag_value = tagValue
  return useQuery({
    queryKey: ['gateway', 'tag-spend', params],
    queryFn: async () => (await apiClient.get('/gateway/tag-spend', { params })).data as TagSpend,
    staleTime: GW_STALE,
    placeholderData: (prev) => prev,
  })
}

export interface ModelPerformanceRow {
  destination_model: string; requests: number; error_count: number; throttled_count: number
  streaming_requests: number; p50_latency_ms: number | null; p95_latency_ms: number | null
  p50_ttfb_ms: number | null; p95_ttfb_ms: number | null; p50_output_tps: number | null
  input_tokens: number; cache_read_tokens: number; reasoning_tokens: number
  error_rate: number | null; throttle_rate: number | null; cache_read_share: number | null
}

export function useModelPerformance(range?: RangeParams | null) {
  const params = optRange(range)
  return useQuery({
    queryKey: ['gateway', 'model-performance', params],
    queryFn: async () => (await apiClient.get('/gateway/model-performance', { params })).data as {
      restricted: boolean; models: ModelPerformanceRow[]; window?: RangeWindow; percentile_method?: string },
    staleTime: GW_STALE,
    placeholderData: (prev) => prev,
  })
}

/* ── Performance & MCP health (P3) ─────────────────────────────── */

/** Shared envelope of the P3 endpoints: scoped callers get `restricted`; before the daily
 *  tables are synced `available` is false with a `note`. */
interface GwRangeEnvelope {
  restricted?: boolean; available?: boolean; note?: string | null
  window?: RangeWindow; grain?: string; percentile_method?: string
}

export interface PerfTrendPoint {
  period: string; requests: number; error_rate: number | null; throttle_rate: number | null
  p50_latency_ms: number | null; p95_latency_ms: number | null; p50_ttfb_ms: number | null; p95_ttfb_ms: number | null
}
export interface PerformanceTrend extends GwRangeEnvelope {
  models?: { model: string; requests: number }[]
  trend?: PerfTrendPoint[]
}

export type StatusClassKey = 'ok' | 'bad_request' | 'auth' | 'not_found' | 'rate_limited' | 'client_other' | 'server' | 'other'
export interface StatusBreakdownRow { requests: number; error_rate: number | null; by_class: Partial<Record<StatusClassKey, number>> }
export interface StatusCodes extends GwRangeEnvelope {
  classes?: { key: StatusClassKey; label: string }[]
  totals?: { requests: number; by_class: Partial<Record<StatusClassKey, number>> }
  trend?: Array<{ period: string } & Partial<Record<StatusClassKey, number>>>
  by_service_type?: Array<StatusBreakdownRow & { service_type: string }>
  by_model?: Array<StatusBreakdownRow & { model: string }>
  by_service?: Array<StatusBreakdownRow & { service_name: string; service_type: string }>
  top_codes?: { status_code: string | number; requests: number; share: number | null }[]
}

export interface McpServiceHealth {
  service_name: string; requests: number; error_count: number; error_rate: number | null
  throttled_count: number; p50_latency_ms: number | null; p95_latency_ms: number | null
  /** null when the status-code breakdown isn't available (not synced / failed), [] when there were no errors. */
  last_seen: string | null; top_errors?: { status_code: string | number; requests: number }[] | null
}
export interface McpHealth extends GwRangeEnvelope {
  kpis?: { services: number; requests: number; error_rate: number | null; throttle_rate: number | null
           p50_latency_ms: number | null; p95_latency_ms: number | null }
  services?: McpServiceHealth[]
  trend?: { period: string; requests: number; error_rate: number | null; p95_latency_ms: number | null }[]
  service_trend?: { period: string; service_name: string; requests: number; error_rate: number | null; p95_latency_ms: number | null }[]
}

const p3Params = (range: RangeParams, extra: Record<string, string | undefined>) => {
  const p: Record<string, string> = { start_date: range.start, end_date: range.end }
  if (range.grain) p.grain = range.grain
  Object.entries(extra).forEach(([k, v]) => { if (v) p[k] = v })
  return p
}

export function usePerformanceTrend(range: RangeParams, model?: string) {
  const params = p3Params(range, { model })
  return useQuery({
    queryKey: ['gateway', 'performance-trend', params],
    queryFn: async () => (await apiClient.get('/gateway/performance-trend', { params })).data as PerformanceTrend,
    staleTime: GW_STALE,
    placeholderData: (prev) => prev,
  })
}

export function useStatusCodes(range: RangeParams, serviceType?: string) {
  const params = p3Params(range, { service_type: serviceType })
  return useQuery({
    queryKey: ['gateway', 'status-codes', params],
    queryFn: async () => (await apiClient.get('/gateway/status-codes', { params })).data as StatusCodes,
    staleTime: GW_STALE,
    placeholderData: (prev) => prev,
  })
}

export function useMcpHealth(range: RangeParams) {
  const params = p3Params(range, {})
  return useQuery({
    queryKey: ['gateway', 'mcp-health', params],
    queryFn: async () => (await apiClient.get('/gateway/mcp-health', { params })).data as McpHealth,
    staleTime: GW_STALE,
    placeholderData: (prev) => prev,
  })
}

/* ── Coding Agents › depth (P4) ─────────────────────────────────── */

export interface CodingDepthHarness {
  harness: string
  /** Raw coding_agent values folded into this family (e.g. copilot, copilot-cli). */
  variants: string[]
  /** False when the harness sends no session id: per-session figures don't exist (not 0). */
  has_sessions: boolean
  users: number; avg_daily_users: number | null; peak_daily_users: number | null
  sessions: number | null; sessions_per_user: number | null; requests: number; tokens: number
  tokens_per_session_median: number | null; cost_usd: number | null
  cost_per_session_median: number | null; cost_per_session_p90: number | null
  subagent_session_pct: number | null; models: number | null; top_model: string | null
}

export interface CodingDepth {
  available?: boolean; restricted?: boolean; note?: string | null
  window?: RangeWindow; grain?: string; spend_source?: SpendSource; harness?: string | null
  kpis?: {
    users: number; sessions: number; sessions_per_user: number | null; requests: number
    tokens_per_session_median: number | null; tokens_per_session_p90: number | null
    cost_per_session_median: number | null; cost_per_session_p90: number | null; cost_usd: number | null
    subagent_session_pct: number | null; subagents_per_session: number | null
  }
  harnesses?: CodingDepthHarness[]
  /** Distinct users per bucket (DAU / WAU / MAU by grain): `total` plus one key per harness (top 8 + "Other"). */
  active_users_trend?: Array<{ period: string; total: number } & Record<string, number | string>>
  sessions_by_model?: Array<{ model: string; model_creator: string; sessions: number; users: number;
                              requests: number; tokens: number; cost_usd: number | null }>
  distribution?: { tokens_per_session: Array<{ bucket: string; sessions: number }>;
                   cost_per_session: Array<{ bucket: string; sessions: number }> }
  top_users?: Array<{ requester: string; requester_name?: string | null; sessions: number; active_days: number;
                      requests: number; tokens: number; cost_usd: number | null; top_harness: string | null }>
}

export function useCodingDepth(range: RangeParams, harness?: string) {
  const params = p3Params(range, { harness })
  return useQuery({
    queryKey: ['gateway', 'coding-depth', params],
    queryFn: async () => (await apiClient.get('/gateway/coding-depth', { params })).data as CodingDepth,
    staleTime: GW_STALE,
    placeholderData: (prev) => prev,
  })
}

export interface SkillUsageRow {
  skill_name: string; loads: number; bundle_fetches: number; users: number; last_used: string | null
  bundle_name?: string; description?: string; owner?: string; create_time?: string | null
  finalized?: boolean | null; delta_shared?: boolean
  /** true = registered in UC; false = loaded but not visible to discovery; null = inventory not synced */
  registered?: boolean | null
}
export interface SkillUserRow { user_name: string; skills: number; loads: number; last_used: string | null }

export function useGatewaySkills() {
  return useQuery({
    queryKey: ['gateway', 'skills'],
    queryFn: async () => (await apiClient.get('/gateway/skills')).data as { restricted: boolean; inventory_available?: boolean; registered?: number | null;
                                                                     unused?: number | null; skills: SkillUsageRow[]; users: SkillUserRow[] },
    staleTime: GW_STALE,
  })
}

export function useModelServiceGrants(fullName: string | null) {
  return useQuery({
    queryKey: ['gateway', 'model-service-grants', fullName],
    enabled: !!fullName,
    queryFn: async () => {
      const { data } = await apiClient.get('/gateway/model-services/grants', { params: { full_name: fullName } })
      return data as { grants: ModelServiceGrantRow[]; error?: string }
    },
  })
}

export function useSetModelServiceGrant() {
  const qc = useQueryClient()
  return useMutation({
    mutationFn: async (body: { full_name: string; principal: string; add?: string[]; remove?: string[] }) => {
      const { data } = await apiClient.post('/gateway/model-services/grant', body)
      return data as { ok: boolean; error?: string }
    },
    onSuccess: (_d, vars) => {
      qc.invalidateQueries({ queryKey: ['gateway', 'model-service-grants', vars.full_name] })
    },
  })
}

// ── Access management (/grants) — read and changed as the signed-in user ──────

/** Object kinds the Access panel manages. UC kinds go through SQL GRANT/REVOKE;
 *  workspace kinds through the Permissions API (app's own workspace only). */
export type GrantKind =
  | 'model_service' | 'mcp_service' | 'model_provider_service' | 'agent_service' | 'skill'
  | 'catalog' | 'schema' | 'table' | 'volume' | 'function' | 'connection'
  | 'app' | 'genie_space' | 'vector_search_endpoint' | 'lakebase'

export interface ObjectGrant {
  principal: string
  privileges: string[]                                   // direct — revocable here
  inherited: Array<{ privilege: string; from: string }>  // from a parent object
}

export interface ObjectGrants {
  kind: GrantKind
  name: string
  writable?: boolean
  privileges?: string[]   // suggested privileges / permission levels for this kind
  via?: 'user' | 'app'
  grants: ObjectGrant[]
  error?: string
  notice?: string  // e.g. read-only because the SQL warehouse can't be used
}

export function useGrants(kind: GrantKind, name: string | null) {
  return useQuery({
    queryKey: ['grants', kind, name],
    enabled: !!name,
    queryFn: async () => (await apiClient.get('/grants', { params: { kind, name } })).data as ObjectGrants,
    staleTime: 30_000,
  })
}

export function useUpdateGrants() {
  const qc = useQueryClient()
  return useMutation({
    mutationFn: async (body: { kind: GrantKind; name: string; principal: string; add?: string[]; remove?: string[] }) =>
      (await apiClient.post('/grants', body)).data as { ok: boolean; via: 'user' | 'app'; error?: string },
    onSuccess: (_d, vars) => {
      qc.invalidateQueries({ queryKey: ['grants', vars.kind, vars.name] })
    },
  })
}

/** Per-tool MCP activity from system.ai_gateway.usage (service_type = MCP_SERVICE). */
export function useUagMcpTools() {
  return useQuery({
    queryKey: ['gateway', 'uag-mcp-tools'],
    queryFn: async () => {
      const { data } = await apiClient.get('/gateway/uag-mcp-tools')
      return data as UagMcpTools
    },
    staleTime: GW_STALE,
  })
}

export interface GuardrailCoverage {
  as_of: string | null
  totals: Partial<{ guarded_endpoints: number; checked_requests: number }>
  endpoints: Array<{
    endpoint_name: string
    checked_requests: number
    unique_users: number
    judge_models: string
  }>
}

/** Guardrail coverage/activity per endpoint from Unity Gateway v2 (not outcomes). */
export function useGuardrailCoverage() {
  return useQuery({
    queryKey: ['gateway', 'guardrail-coverage'],
    queryFn: async () => {
      const { data } = await apiClient.get('/gateway/guardrail-coverage')
      return data as GuardrailCoverage
    },
    staleTime: GW_STALE,
  })
}

export interface Throttling {
  as_of: string | null
  window?: RangeWindow
  totals: Partial<{ endpoints: number; total_requests: number; throttled_count: number; server_error_count: number }>
  endpoints: Array<{
    endpoint_name: string
    total_requests: number
    throttled_count: number
    server_error_count: number
    throttle_rate: number | null
  }>
}

/** Per-endpoint throttling (HTTP 429) + server errors (5xx) from Unity Gateway usage. */
export function useThrottling(range?: RangeParams | null) {
  const params = optRange(range)
  return useQuery({
    queryKey: ['gateway', 'throttling', params],
    queryFn: async () => {
      const { data } = await apiClient.get('/gateway/throttling', { params })
      return data as Throttling
    },
    staleTime: GW_STALE,
    placeholderData: (prev) => prev,
  })
}

export interface FallbackRouting {
  as_of: string | null
  window?: RangeWindow
  totals: Partial<{ endpoints: number; fallback_requests: number; fallback_recovered: number }>
  endpoints: Array<{
    endpoint_name: string
    total_requests: number
    fallback_requests: number
    fallback_recovered: number
    fallback_destinations: string
    recovery_rate: number | null
  }>
}

/** Per-endpoint smart-routing fallback (backup-model routing) from Unity Gateway usage. */
export function useFallbackRouting(range?: RangeParams | null) {
  const params = optRange(range)
  return useQuery({
    queryKey: ['gateway', 'fallback-routing', params],
    queryFn: async () => {
      const { data } = await apiClient.get('/gateway/fallback-routing', { params })
      return data as FallbackRouting
    },
    staleTime: GW_STALE,
    placeholderData: (prev) => prev,
  })
}

export interface UagCodingAgents {
  as_of: string | null
  agents: Array<{
    coding_agent: string
    request_count: number
    unique_users: number
    active_days: number
    total_tokens: number
  }>
}

/** Coding-agent activity (Claude Code / Codex / Cursor / Gemini CLI) from UAG usage. */
export function useUagCodingAgents() {
  return useQuery({
    queryKey: ['gateway', 'uag-coding-agents'],
    queryFn: async () => {
      const { data } = await apiClient.get('/gateway/uag-coding-agents')
      return data as UagCodingAgents
    },
    staleTime: GW_STALE,
  })
}

/** Daily Unity Gateway usage series (requests + tokens) for trend charts. */
export function useUnityTimeseries() {
  return useQuery({
    queryKey: ['gateway', 'unity-timeseries'],
    queryFn: async () => {
      const { data } = await apiClient.get('/gateway/unity-timeseries')
      return data as UnityTimeseries
    },
    staleTime: GW_STALE,
  })
}



// ── Discovered Agents (cross-workspace) ─────────────────────────

export function useAllAgentsMerged(workspaceId?: string | null) {
  return useQuery({
    queryKey: ['agents', 'all-merged', workspaceId],
    queryFn: async () => {
      const params: any = {}
      if (workspaceId) params.workspace_id = workspaceId
      const { data } = await apiClient.get('/agents/all', { params })
      return Array.isArray(data) ? data : []
    },
  })
}

export function useDiscoveryStatus() {
  return useQuery({
    queryKey: ['agents', 'discovery-status'],
    queryFn: async () => {
      const { data } = await apiClient.get('/agents/discovery/status')
      return data as { total_discovered: number; last_synced: string | null; is_refreshing: boolean; obo_enabled: boolean }
    },
  })
}

export function useSyncAgents() {
  const queryClient = useQueryClient()
  return useMutation({
    mutationFn: async () => {
      const { data } = await apiClient.post('/agents/sync')
      return data
    },
    onSuccess: () => {
      queryClient.invalidateQueries({ queryKey: ['agents'] })
    },
  })
}

// ── Tools ────────────────────────────────────────────────────────

export function useToolsOverview(options?: { enabled?: boolean }) {
  return useQuery({
    queryKey: ['tools', 'overview'],
    queryFn: async () => {
      const { data } = await apiClient.get('/tools/overview')
      return data as {
        total_tools: number
        mcp_servers: number
        uc_functions: number
        managed_count: number
        custom_app_count: number
        is_refreshing: boolean
        last_refreshed: string | null
      }
    },
    enabled: options?.enabled ?? true,
  })
}

export function useMcpServers() {
  return useQuery({
    queryKey: ['tools', 'mcp-servers'],
    queryFn: async () => {
      const { data } = await apiClient.get('/tools/mcp-servers')
      return data as any[]
    },
  })
}

export interface McpActivity {
  as_of: string | null
  totals: Partial<{ services: number; managed: number; request_count: number }>
  servers: Array<{
    service_name: string
    managed: boolean
    request_count: number
    error_count: number
    tool_count: number
    tools: Array<{ tool_name: string; request_count: number; error_count: number; unique_users: number }>
  }>
}

/** Server-grouped MCP tool activity from Unity Gateway v2. */
export function useMcpActivity() {
  return useQuery({
    queryKey: ['tools', 'mcp-activity'],
    queryFn: async () => {
      const { data } = await apiClient.get('/tools/mcp-activity')
      return data as McpActivity
    },
  })
}

export function useUcFunctions() {
  return useQuery({
    queryKey: ['tools', 'uc-functions'],
    queryFn: async () => {
      const { data } = await apiClient.get('/tools/functions')
      return data as any[]
    },
  })
}

export function useToolUsage(days = 7) {
  return useQuery({
    queryKey: ['tools', 'usage', days],
    queryFn: async () => {
      const { data } = await apiClient.get('/tools/usage', { params: { days } })
      return data as any[]
    },
  })
}

export function useSyncTools() {
  const queryClient = useQueryClient()
  return useMutation({
    mutationFn: async () => {
      const { data } = await apiClient.post('/tools/sync')
      return data
    },
    onSuccess: () => {
      queryClient.invalidateQueries({ queryKey: ['tools'] })
    },
  })
}

// ── Admin / Access Management ───────────────────────────────────

export function useResourcePermissions(resourceType: string, resourceName: string) {
  return useQuery({
    queryKey: ['admin', 'permissions', resourceType, resourceName],
    queryFn: async () => {
      const { data } = await apiClient.get('/admin/permissions', {
        params: { resource_type: resourceType, resource_name: resourceName },
      })
      return data as Array<{
        principal: string
        principal_type: string
        permission: string
        inherited: boolean
      }>
    },
    enabled: !!resourceType && !!resourceName,
  })
}

export function useGrantPermission() {
  const queryClient = useQueryClient()
  return useMutation({
    mutationFn: async (body: {
      resource_type: string
      resource_name: string
      principal: string
      privileges: string[]
      principal_type?: string
    }) => {
      const { data } = await apiClient.post('/admin/permissions/grant', body)
      return data
    },
    onSuccess: () => {
      queryClient.invalidateQueries({ queryKey: ['admin'] })
    },
  })
}

export function useRevokePermission() {
  const queryClient = useQueryClient()
  return useMutation({
    mutationFn: async (body: {
      resource_type: string
      resource_name: string
      principal: string
      privileges: string[]
    }) => {
      const { data } = await apiClient.post('/admin/permissions/revoke', body)
      return data
    },
    onSuccess: () => {
      queryClient.invalidateQueries({ queryKey: ['admin'] })
    },
  })
}

export function useAllPrincipals(days = 30) {
  return useQuery({
    queryKey: ['admin', 'principals', days],
    queryFn: async () => {
      const { data } = await apiClient.get('/admin/principals', { params: { days } })
      return data as Array<{
        principal: string
        principal_type: string
        last_active?: string
        request_count?: number
        resources: Array<{
          resource_type: string
          resource_name: string
          permission: string
        }>
      }>
    },
  })
}

export function useSearchPrincipals(query: string, type?: string) {
  return useQuery({
    queryKey: ['admin', 'search-principals', query, type],
    queryFn: async () => {
      const params: any = { q: query }
      if (type) params.type = type
      const { data } = await apiClient.get('/admin/search-principals', { params })
      return data as Array<{
        display_name: string
        id: string
        type: 'user' | 'group' | 'service_principal'
        email?: string
        application_id?: string
      }>
    },
    enabled: query.length >= 2,
    staleTime: 60_000, // match backend 60s cache
  })
}

// ── Billing / Cost (cached in Lakebase) ─────────────────────────

/** Shape returned by /billing/page-data composite endpoint.
 *  Cost is Unity Gateway-attributed only (billing_gateway_cost_daily); tokens come
 *  from uag_usage_daily_fact (30-day window). Non-gateway serving spend is not here. */
export interface BillingPageData {
  current_workspace_id: string | null
  /** the date range the server applied (clamped to the data kept) */
  window?: WindowInfo | null
  cache_status: { is_refreshing: boolean; caches: Record<string, { last_refreshed: string | null; rows_loaded?: number }> }
  /** Workspaces with gateway cost in the window (picker source) */
  workspaces: Array<{ workspace_id: string; total_dbus: string; endpoint_count: string }>
  /** Gateway totals: total_cost_usd, total_dbus, endpoint_count (distinct gateway endpoints) */
  summary: { total_cost_usd?: number; total_dbus?: number; endpoint_count?: number }
  /** Model spend via Unity Gateway by SKU: sku_name, total_dbus, total_cost_usd */
  by_sku: any[]
  /** Spend per AI product in the window (Model Serving, Vector Search, Lakebase, Genie, …) */
  ai_products: Array<{ product: string; total_dbus: number; total_cost_usd: number; workspaces: number }>
  /** Daily spend per AI product */
  ai_daily: Array<{ day: string; product: string; total_cost_usd: number }>
  /** AI spend per user, stacked by product (rolled up to a 7 / 30 / 90-day window) */
  ai_users: AiUsersSummary
  /** External LLM spend routed through the Unity Gateway (account-wide; suppressed when scoped) */
  external_model_spend: ExternalModelSpendRow[]
  /** Gateway-attributed cost per UC service (endpoint_id → uag_endpoint_service_map) */
  cost_by_service: ServiceCostRow[]
  /** Gateway-attributed cost per user × service (top 100) */
  cost_by_user_service: UserServiceCostRow[]
}

export interface AiUserRow {
  principal: string
  total_cost_usd: number
  /** How billing names this person: invoked (called it), run_as (ran it), owner (owns the resource) */
  basis: string | null
  products: Record<string, number>
}

export interface AiUsersSummary {
  window_days: number
  attributed_usd: number
  unattributed_usd: number
  user_count: number
  users: AiUserRow[]
}

export interface ServiceCostRow {
  service_name: string
  service_type: string | null
  total_dbus: number | string
  total_cost_usd: number | string
  users: number
}

export interface UserServiceCostRow {
  user_identity: string
  service_name: string
  total_cost_usd: number | string
}

/** One row of billing_cost_by_tag: a (tag_key, tag_value) pair and its total cost. */
export interface CostByTagRow {
  tag_key: string
  tag_value: string
  total_cost_usd: number
}

/** One row of billing_external_model_spend: external LLM cost per provider·model·endpoint. */
export interface ExternalModelSpendRow {
  provider: string
  model: string
  endpoint_name: string
  call_count: number
  total_cost_usd: number
  last_seen: string
}

/**
 * Fetch ALL billing data the Governance page needs in a SINGLE request.
 * Runs ~12 small queries on 1 DB connection (~1 s) instead of that many
 * parallel requests each opening a new connection (~14 s from local dev).
 */
export function useBillingPageData(range: RangeParams, workspaceIds?: string[] | null) {
  const params = rangeParams(range, workspaceIds)
  return useQuery({
    queryKey: ['billing', 'page-data', params],
    placeholderData: (prev) => prev,
    queryFn: async () => {
      const { data } = await apiClient.get('/billing/page-data', { params })
      // Ensure all array fields have defaults to prevent .map() crashes
      return {
        current_workspace_id: null,
        cache_status: { is_refreshing: false, caches: {} },
        workspaces: [],
        summary: {},
        by_sku: [],
        ai_products: [],
        ai_daily: [],
        ai_users: { window_days: 30, attributed_usd: 0, unattributed_usd: 0, user_count: 0, users: [] },
        external_model_spend: [],
        cost_by_service: [],
        cost_by_user_service: [],
        ...data,
      } as BillingPageData
    },
  })
}

export function useBillingCacheStatus() {
  return useQuery({
    queryKey: ['billing', 'cache-status'],
    queryFn: async () => {
      const { data } = await apiClient.get('/billing/cache/status')
      return data as { is_refreshing: boolean; caches: Record<string, { last_refreshed: string | null; rows_loaded?: number }> }
    },
  })
}

// ── Serving inventory ───────────────────────────────────────────

export interface QueryableEndpoint {
  endpoint_name: string
  agent_name: string
  type: string
  kind: string            // "serving_endpoint" | "app"
  status: string
  model_name: string
  task: string
  creator: string
  app_url?: string        // set for Databricks App agents
}

export function useQueryableEndpoints(options?: { enabled?: boolean }) {
  return useQuery({
    queryKey: ['serving', 'queryable-endpoints'],
    queryFn: async () => {
      const { data } = await apiClient.get('/serving/queryable-endpoints')
      return data as QueryableEndpoint[]
    },
    staleTime: 120_000, // matches backend 2-min cache
    enabled: options?.enabled ?? true,
  })
}

// ── User Analytics & RBAC Dashboard ─────────────────────────────

export interface UserAnalyticsPageData {
  kpis: {
    active_users_24h: number
    active_users_7d: number
    active_users_period: number
    total_requests: number
    unique_agents: number
    total_tokens: number
    total_cost: number
  }
  top_users: Array<{
    user_id: string
    request_count: number
    agents_used: number
    total_tokens: number
    total_cost: number
    avg_latency_ms: number
    last_active: string
    agent_list: string[]
  }>
  heatmap: Array<{ dow: number; hour: number; count: number }>
  daily_active_users: Array<{ day: string; active_users: number; requests: number }>
  user_agent_matrix: Array<{ user_id: string; agent_id: string; request_count: number }>
  distribution: Array<{ bucket: string; user_count: number }>
}

export function useUserAnalyticsPageData(days = 30, range?: DateRangeParams) {
  return useQuery({
    queryKey: ['user-analytics', 'page-data', days, range?.start ?? '', range?.end ?? ''],
    queryFn: async () => {
      const { data } = await apiClient.get('/user-analytics/page-data', { params: { days, ...rangeQuery(range) } })
      return data as UserAnalyticsPageData
    },
  })
}

// ── Workspaces (Multi-Workspace Federation) ─────────────────────

export interface WorkspaceKpis {
  total_workspaces: number
  /** Unity Gateway-attributed cost (billing_gateway_cost_daily) */
  total_gateway_cost: number
  total_all_product_cost: number
  total_agents: number
  total_requests: number
  /** Distinct gateway endpoints summed across workspaces */
  total_gateway_endpoints: number
  cost_change_pct: number
}

export interface WorkspaceSummary {
  workspace_id: string
  gateway_cost: number
  gateway_dbus: number
  gateway_endpoint_count: number
  total_requests: number
  total_input_tokens: number
  total_output_tokens: number
  agent_count: number
  agent_type_count: number
  total_all_product_cost: number
  prev_gateway_cost: number
}

export interface WorkspacePageData {
  cost_trend_totals?: Array<{ day: string; cost: number }>
  window?: WindowInfo
  current_workspace_id: string | null
  kpis: WorkspaceKpis
  workspace_summaries: WorkspaceSummary[]
  cost_trend: Array<{ day: string; workspace_id: string; cost: number }>
  /** Unity Gateway services per workspace: cost (endpoint map) + requests (gateway fact) */
  top_services: Array<{
    workspace_id: string
    service_name: string
    service_type: string | null
    total_cost: number
    total_dbus: number
    requests: number
  }>
  /** All-product cost per product across the workspaces in scope (the drill-down's
   *  per-workspace split comes from useWorkspaceDetail). */
  product_totals: Array<{ billing_origin_product: string; total_cost: number }>
}

export interface WorkspaceAgent {
  workspace_id: string
  name: string
  type: string
  endpoint_name: string
  endpoint_status: string
  model_name: string
  creator: string
  source: string
}

/** One workspace's drill-down, fetched when it is opened. */
export interface WorkspaceDetailData {
  workspace_id: string
  agents: WorkspaceAgent[]
  agent_types: Array<{ workspace_id: string; agent_type: string; count: number }>
  products: Array<{ workspace_id: string; billing_origin_product: string; total_cost: number }>
}

export function useWorkspaceDetail(workspaceId: string | null, range: RangeParams) {
  const params = rangeParams(range)
  return useQuery({
    queryKey: ['workspaces', 'detail', workspaceId, params],
    enabled: !!workspaceId,
    queryFn: async () => {
      const { data } = await apiClient.get(`/workspaces/${encodeURIComponent(workspaceId!)}/detail`, { params })
      return data as WorkspaceDetailData
    },
  })
}

export function useWorkspacesPageData(range: RangeParams) {
  const params = rangeParams(range)
  return useQuery({
    queryKey: ['workspaces', 'page-data', params],
    placeholderData: (prev) => prev,
    queryFn: async () => {
      const { data } = await apiClient.get('/workspaces/page-data', { params })
      return data as WorkspacePageData
    },
  })
}

// Topology
// refreshKey increments on every manual Refresh — a new key always triggers a fresh fetch.
// force=true is sent to the backend whenever refreshKey > 0 (any user-triggered rebuild).
// ── Real-time Operations ─────────────────────────────────────────


// Gateway cache refresh
export function useRefreshGateway() {
  const queryClient = useQueryClient()
  return useMutation({
    mutationFn: async () => {
      const { data } = await apiClient.post('/gateway/cache/refresh')
      return data
    },
    onSuccess: () => {
      queryClient.invalidateQueries({ queryKey: ['gateway'] })
    },
  })
}

export function useRefreshVectorSearch() {
  const queryClient = useQueryClient()
  return useMutation({
    mutationFn: async () => {
      const { data } = await apiClient.post('/vector-search/refresh')
      return data
    },
    onSuccess: () => {
      queryClient.invalidateQueries({ queryKey: ['vector-search'] })
    },
  })
}

export function useRefreshMlflowCache() {
  const queryClient = useQueryClient()
  return useMutation({
    mutationFn: async () => {
      const { data } = await apiClient.post('/mlflow/refresh-cache')
      return data
    },
    onSuccess: () => {
      queryClient.invalidateQueries({ queryKey: ['mlflow'] })
    },
  })
}

// ── Vector Search ──────────────────────────────────────────────
/** Retrieval & Memory hooks take a day count or the page's date range. */
export type VsRange = number | { days: number; start?: string; end?: string }
export const vsDays = (r: VsRange) => (typeof r === 'number' ? r : r.days)
const vsParams = (r: VsRange): Record<string, string | number> =>
  typeof r === 'number' ? { days: r }
    : { days: r.days, ...(r.start ? { start_date: r.start } : {}), ...(r.end ? { end_date: r.end } : {}) }
export function useVectorSearchOverview() {
  return useQuery({
    queryKey: ['vector-search', 'overview'],
    queryFn: async () => {
      const { data } = await apiClient.get('/vector-search/overview')
      return data as { total_endpoints: number; online_endpoints: number; offline_endpoints: number; total_indexes: number; by_status: Record<string, number>; by_index_type: Record<string, number> }
    },
  })
}

export function useVectorSearchEndpoints() {
  return useQuery({
    queryKey: ['vector-search', 'endpoints'],
    queryFn: async () => {
      const { data } = await apiClient.get('/vector-search/endpoints')
      return Array.isArray(data) ? data : []
    },
  })
}

export function useVectorSearchIndexes(endpointName?: string) {
  return useQuery({
    queryKey: ['vector-search', 'indexes', endpointName],
    queryFn: async () => {
      const params: any = {}
      if (endpointName) params.endpoint_name = endpointName
      const { data } = await apiClient.get('/vector-search/indexes', { params })
      return Array.isArray(data) ? data : []
    },
  })
}

export function useVectorSearchPageData(days: VsRange = 30) {
  return useQuery({
    queryKey: ['vector-search', 'page-data', days],
    queryFn: async () => {
      const { data } = await apiClient.get('/vector-search/page-data', { params: vsParams(days) })
      return {
        cost_summary: { total_dbus: 0, total_cost_usd: 0, endpoint_count: 0, workspace_count: 0, days: vsDays(days) },
        cost_trend_by_workload: [],
        cost_by_workspace: [],
        cost_by_endpoint: [],
        cost_by_workload: [],
        overview: { total_endpoints: 0, online_endpoints: 0, offline_endpoints: 0, total_indexes: 0, by_status: {}, by_index_type: {} },
        ...data,
      }
    },
  })
}

export function useVectorSearchIndexDetails() {
  return useQuery({
    queryKey: ['vector-search', 'index-details'],
    queryFn: async () => {
      const { data } = await apiClient.get('/vector-search/indexes/details')
      return Array.isArray(data) ? data : []
    },
  })
}

export function useVectorSearchHealthHistory(days: VsRange = 7) {
  return useQuery({
    queryKey: ['vector-search', 'health-history', days],
    queryFn: async () => {
      const { data } = await apiClient.get('/vector-search/health/history', { params: vsParams(days) })
      return Array.isArray(data) ? data : []
    },
  })
}

export function useKnowledgeBasesOverview(days: VsRange = 30) {
  return useQuery({
    queryKey: ['vector-search', 'combined-overview', days],
    queryFn: async () => {
      const { data } = await apiClient.get('/vector-search/combined/overview', { params: vsParams(days) })
      return { vector_search: { total_dbus: 0, total_cost_usd: 0, endpoint_count: 0, workspace_count: 0 },
               lakebase: { total_dbus: 0, total_cost_usd: 0, workspace_count: 0 }, ...data }
    },
  })
}

export function useKnowledgeBasesCostTrend(days: VsRange = 30) {
  return useQuery({
    queryKey: ['vector-search', 'combined-cost-trend', days],
    queryFn: async () => {
      const { data } = await apiClient.get('/vector-search/combined/cost-trend', { params: vsParams(days) })
      return Array.isArray(data) ? data : []
    },
  })
}

export function useLakebaseInstances() {
  return useQuery({
    queryKey: ['vector-search', 'lakebase-instances'],
    queryFn: async () => {
      const { data } = await apiClient.get('/vector-search/lakebase/instances')
      return Array.isArray(data) ? data : []
    },
  })
}

export function useLakebaseCostSummary(days: VsRange = 30) {
  return useQuery({
    queryKey: ['vector-search', 'lakebase-cost-summary', days],
    queryFn: async () => {
      const { data } = await apiClient.get('/vector-search/lakebase/cost/summary', { params: vsParams(days) })
      return { total_dbus: 0, total_cost_usd: 0, workspace_count: 0, days, ...data }
    },
  })
}

export function useLakebaseCostTrend(days: VsRange = 30) {
  return useQuery({
    queryKey: ['vector-search', 'lakebase-cost-trend', days],
    queryFn: async () => {
      const { data } = await apiClient.get('/vector-search/lakebase/cost/trend', { params: vsParams(days) })
      return Array.isArray(data) ? data : []
    },
  })
}

export function useLakebaseCostByWorkspace(days: VsRange = 30) {
  return useQuery({
    queryKey: ['vector-search', 'lakebase-cost-by-workspace', days],
    queryFn: async () => {
      const { data } = await apiClient.get('/vector-search/lakebase/cost/by-workspace', { params: vsParams(days) })
      return Array.isArray(data) ? data : []
    },
  })
}

export function useLakebaseCostByType(days: VsRange = 30) {
  return useQuery({
    queryKey: ['vector-search', 'lakebase-cost-by-type', days],
    queryFn: async () => {
      const { data } = await apiClient.get('/vector-search/lakebase/cost/by-type', { params: vsParams(days) })
      return Array.isArray(data) ? data : []
    },
  })
}

/** Daily cost per workspace for the chosen workspaces ([] = top 5 by cost). */
export function useKBTopWorkspacesDaily(days: VsRange = 30, workspaceIds: string[] = []) {
  return useQuery({
    queryKey: ['vector-search', 'combined-top-ws-daily', days, workspaceIds.join(',')],
    queryFn: async () => {
      const params: Record<string, string | number> = { ...vsParams(days) }
      if (workspaceIds.length) params.workspace_ids = workspaceIds.slice(0, MAX_PLOTTED_WORKSPACES).join(',')
      const { data } = await apiClient.get('/vector-search/combined/top-workspaces-daily', { params })
      return Array.isArray(data) ? data : []
    },
  })
}

/** Daily cost per workspace for the chosen workspaces ([] = top 5 by cost). */
export function useVSTopWorkspacesDaily(days: VsRange = 30, workspaceIds: string[] = []) {
  return useQuery({
    queryKey: ['vector-search', 'vs-top-ws-daily', days, workspaceIds.join(',')],
    queryFn: async () => {
      const params: Record<string, string | number> = { ...vsParams(days) }
      if (workspaceIds.length) params.workspace_ids = workspaceIds.slice(0, MAX_PLOTTED_WORKSPACES).join(',')
      const { data } = await apiClient.get('/vector-search/cost/top-workspaces-daily', { params })
      return Array.isArray(data) ? data : []
    },
  })
}

/** Daily cost per workspace for the chosen workspaces ([] = top 5 by cost). */
export function useLBTopWorkspacesDaily(days: VsRange = 30, workspaceIds: string[] = []) {
  return useQuery({
    queryKey: ['vector-search', 'lb-top-ws-daily', days, workspaceIds.join(',')],
    queryFn: async () => {
      const params: Record<string, string | number> = { ...vsParams(days) }
      if (workspaceIds.length) params.workspace_ids = workspaceIds.slice(0, MAX_PLOTTED_WORKSPACES).join(',')
      const { data } = await apiClient.get('/vector-search/lakebase/cost/top-workspaces-daily', { params })
      return Array.isArray(data) ? data : []
    },
  })
}

// ── Retrieval & Memory: Vector Search index usage + Lakebase health ──
// Cached in Lakebase by workflows 03/02 (system.access.audit, system.lakebase.*,
// system.billing.usage). Every endpoint fails open to [] when a table isn't synced.

export interface VsUsageTrendRow {
  usage_date: string
  action: string
  request_count: number
  error_count: number
}

export interface VsIndexUsageRow {
  workspace_id: string
  index_name: string
  endpoint_name: string
  managed_by: 'knowledge_assistant' | 'supervisor' | null
  query_count: number
  scan_count: number
  write_count: number
  error_count: number
  peak_daily_callers: number
  last_active_date: string | null
}

export interface VsIndexCallerRow {
  caller: string
  request_count: number
  error_count: number
  last_seen: string | null
}

export interface LakebaseHealthRow {
  usage_date: string
  project_id: string
  project_name: string
  branch_id: string
  branch_name: string
  avg_connections: number
  max_connections: number
  max_db_size_bytes: number
}

export interface LakebaseWaitEventRow {
  wait_class_name: string
  wait_event_name: string
  project_name: string
  branch_name: string
  wait_event_count: number
  wait_event_time: number
}

export interface LakebaseProjectCostRow {
  project_id: string
  branch_id: string
  project_name: string
  branch_name: string
  total_dbus: number
  total_cost_usd: number
}

/** Optional workspace narrowing for the Retrieval & Memory endpoints. The server
 *  intersects it with the caller's access scope, so it can only narrow. */
function wsParam(ids: string[]): { workspace_ids?: string } {
  return ids.length ? { workspace_ids: ids.join(',') } : {}
}

export function useVectorSearchUsageTrend(days: VsRange = 30, workspaceIds: string[] = []) {
  return useQuery({
    queryKey: ['vector-search', 'usage-trend', days, workspaceIds.join(',')],
    queryFn: async () => {
      const { data } = await apiClient.get('/vector-search/usage/trend', { params: { ...vsParams(days), ...wsParam(workspaceIds) } })
      return (Array.isArray(data) ? data : []) as VsUsageTrendRow[]
    },
  })
}

export interface VsReliability {
  daily: Array<{ usage_date: string; requests: number; queries: number; throttled: number; other_errors: number }>
  by_workspace: Array<{ workspace_id: string; requests: number; throttled: number; errors: number }>
  by_status: Array<{ status_code: number; action: string; error_count: number }>
  totals: { requests: number; queries: number; throttled: number; errors: number }
}

/** Throttling (429) vs other Vector Search errors — daily, by workspace, by status. */
export function useVsReliability(days: VsRange = 30, workspaceIds: string[] = []) {
  return useQuery({
    queryKey: ['vector-search', 'usage-reliability', days, workspaceIds.join(',')],
    queryFn: async () => {
      const { data } = await apiClient.get('/vector-search/usage/reliability', { params: { ...vsParams(days), ...wsParam(workspaceIds) } })
      return data as VsReliability
    },
  })
}

export interface VsSpendVsUsage {
  daily: Array<{ usage_date: string; cost: number; queries: number }>
  totals: {
    cost?: number; queries?: number; usage_days?: number
    usage_from?: string | null; cost_per_1k_queries?: number | null
    idle_cost?: number; idle_workspaces?: number; serving_cost?: number
    audited_cost?: number; audited_workspaces?: number; unaudited_cost?: number; unaudited_workspaces?: number
  }
}

/** Vector Search spend next to query volume, cost per 1k queries and spend without traffic. */
export function useVsSpendVsUsage(days: VsRange = 30, workspaceIds: string[] = []) {
  return useQuery({
    queryKey: ['vector-search', 'spend-vs-usage', days, workspaceIds.join(',')],
    queryFn: async () => {
      const { data } = await apiClient.get('/vector-search/usage/spend-vs-usage', { params: { ...vsParams(days), ...wsParam(workspaceIds) } })
      return data as VsSpendVsUsage
    },
  })
}

export interface VsCallerMix {
  classes: Array<{ caller_class: string; requests: number; errors: number; throttled: number; workspaces: number }>
  daily: Array<{ usage_date: string; caller_class: string; requests: number }>
}

/** Vector Search requests by caller class (User / App / Genie / Service principal). */
export function useVsCallerMix(days: VsRange = 30, workspaceIds: string[] = []) {
  return useQuery({
    queryKey: ['vector-search', 'caller-mix', days, workspaceIds.join(',')],
    queryFn: async () => {
      const { data } = await apiClient.get('/vector-search/usage/caller-mix', { params: { ...vsParams(days), ...wsParam(workspaceIds) } })
      return data as VsCallerMix
    },
  })
}

export function useVectorSearchIndexUsage(days: VsRange = 30, workspaceIds: string[] = []) {
  return useQuery({
    queryKey: ['vector-search', 'usage-indexes', days, workspaceIds.join(',')],
    queryFn: async () => {
      const { data } = await apiClient.get('/vector-search/usage/indexes', { params: { ...vsParams(days), ...wsParam(workspaceIds) } })
      return (Array.isArray(data) ? data : []) as VsIndexUsageRow[]
    },
  })
}

/** Top callers for one index. Disabled until an index is selected in the table. */
export function useVectorSearchIndexCallers(indexName: string | null, workspaceId?: string | null) {
  return useQuery({
    queryKey: ['vector-search', 'usage-callers', indexName, workspaceId ?? null],
    enabled: !!indexName,
    queryFn: async () => {
      const params: Record<string, string> = { index_name: indexName as string }
      if (workspaceId) params.workspace_id = workspaceId
      const { data } = await apiClient.get('/vector-search/usage/callers', { params })
      return (Array.isArray(data) ? data : []) as VsIndexCallerRow[]
    },
  })
}

export function useLakebaseHealth(days: VsRange = 14, workspaceIds: string[] = []) {
  return useQuery({
    queryKey: ['vector-search', 'lakebase-health', days, workspaceIds.join(',')],
    queryFn: async () => {
      const { data } = await apiClient.get('/vector-search/lakebase/health', { params: { ...vsParams(days), ...wsParam(workspaceIds) } })
      return (Array.isArray(data) ? data : []) as LakebaseHealthRow[]
    },
  })
}

export function useLakebaseWaitEvents(limit = 25, workspaceIds: string[] = []) {
  return useQuery({
    queryKey: ['vector-search', 'lakebase-wait-events', limit, workspaceIds.join(',')],
    queryFn: async () => {
      const { data } = await apiClient.get('/vector-search/lakebase/wait-events', { params: { limit, ...wsParam(workspaceIds) } })
      return (Array.isArray(data) ? data : []) as LakebaseWaitEventRow[]
    },
  })
}

export interface LakebaseCoverage {
  billed_projects: number; telemetry_projects: number; covered_projects: number
  lifecycle: Array<{ state: 'active' | 'idle_7d' | 'idle_30d'; projects: number; cost_7d: number; cost_30d: number; cost_90d: number }>
}

/** Billed Lakebase projects vs projects with health telemetry, and project lifecycle. */
export function useLakebaseCoverage(workspaceIds: string[] = []) {
  return useQuery({
    queryKey: ['vector-search', 'lakebase-coverage', workspaceIds.join(',')],
    queryFn: async () => (await apiClient.get('/vector-search/lakebase/coverage', { params: wsParam(workspaceIds) })).data as LakebaseCoverage,
  })
}

export interface LakebaseSessions {
  daily: Array<{ usage_date: string; commits: number; rollbacks: number; deadlocks: number; sessions: number
    fatal: number; killed: number; abandoned: number; cpu_seconds: number; backpressure_seconds: number }>
  projects: Array<{ workspace_id: string; project_id: string; project_name: string; commits: number; rollbacks: number
    deadlocks: number; sessions: number; failed_sessions: number; cpu_seconds: number; backpressure_seconds: number }>
}

/** Lakebase sessions / transactions / deadlocks / CPU backpressure per day + problem projects. */
export function useLakebaseSessions(days: VsRange = 14, workspaceIds: string[] = []) {
  return useQuery({
    queryKey: ['vector-search', 'lakebase-sessions', days, workspaceIds.join(',')],
    queryFn: async () => (await apiClient.get('/vector-search/lakebase/sessions', { params: { ...vsParams(days), ...wsParam(workspaceIds) } })).data as LakebaseSessions,
  })
}

export interface LakebaseErrors {
  classes: Array<{ sqlstate_class: string; label: string; severity: string; errors: number; projects: number; sample_message: string }>
  projects: Array<{ workspace_id: string; project_id: string; project_name: string; errors: number; fatal: number; top_class: string }>
  daily: Array<{ usage_date: string; severity: string; errors: number }>
}

/** Postgres errors by SQLSTATE class (last 7 days). */
export function useLakebaseErrors(workspaceIds: string[] = []) {
  return useQuery({
    queryKey: ['vector-search', 'lakebase-errors', workspaceIds.join(',')],
    queryFn: async () => (await apiClient.get('/vector-search/lakebase/errors', { params: wsParam(workspaceIds) })).data as LakebaseErrors,
  })
}

export interface LakebaseTopQuery {
  workspace_id: string; project_id: string; project_name: string; branch_name: string; queryid: string
  query: string; calls: number; total_exec_ms: number; mean_ms: number | null; rows: number
}

/** Heaviest Lakebase statements by total execution time (last 7 days). */
export function useLakebaseTopQueries(workspaceIds: string[] = []) {
  return useQuery({
    queryKey: ['vector-search', 'lakebase-top-queries', workspaceIds.join(',')],
    queryFn: async () => {
      const { data } = await apiClient.get('/vector-search/lakebase/top-queries', { params: wsParam(workspaceIds) })
      return (Array.isArray(data) ? data : []) as LakebaseTopQuery[]
    },
  })
}

export function useLakebaseCostByProject(days: VsRange = 30, workspaceIds: string[] = []) {
  return useQuery({
    queryKey: ['vector-search', 'lakebase-cost-by-project', days, workspaceIds.join(',')],
    queryFn: async () => {
      const { data } = await apiClient.get('/vector-search/lakebase/cost/by-project', { params: { ...vsParams(days), ...wsParam(workspaceIds) } })
      return (Array.isArray(data) ? data : []) as LakebaseProjectCostRow[]
    },
  })
}

// ── Genie Ask tab (feature-flagged via FEATURE_GENIE_ENABLED) ──

export interface GenieSpaceInfo {
  available: boolean
  space_id: string | null
  space_url: string | null
}

export function useGenieSpaceInfo(enabled = true) {
  return useQuery({
    queryKey: ['genie', 'space-info'],
    queryFn: async () => {
      const { data } = await apiClient.get('/genie/space-info')
      return data as GenieSpaceInfo
    },
    staleTime: 600_000, // 10 min — the space URL doesn't change between deploys
    enabled,
  })
}

// Conversation API — typed loosely on purpose. Genie's response shape is
// {status, attachments[{query?, text?, suggested_questions?, attachment_id?}]}
// and we want the frontend to render whatever attachments come back.

export interface GenieMessage {
  status: 'SUBMITTED' | 'IN_PROGRESS' | 'COMPLETED' | 'FAILED' | 'CANCELLED' | string
  id?: string
  message_id?: string
  conversation_id?: string
  content?: string
  attachments?: Array<{
    attachment_id?: string
    query?: { query?: string; description?: string }
    text?: { content?: string } | string
    suggested_questions?: { questions?: string[] } | string[]
  }>
}

export interface StartConversationResp {
  conversation: { id: string }
  conversation_id: string
  message: GenieMessage
  message_id: string
}

export async function genieStartConversation(content: string, signal?: AbortSignal): Promise<StartConversationResp> {
  const { data } = await apiClient.post('/genie/conversations', { content }, { signal })
  return data as StartConversationResp
}

export async function genieGetMessage(
  conversationId: string,
  messageId: string,
  signal?: AbortSignal,
): Promise<GenieMessage> {
  const { data } = await apiClient.get(
    `/genie/conversations/${conversationId}/messages/${messageId}`,
    { signal },
  )
  return data as GenieMessage
}

export async function genieFollowUp(
  conversationId: string,
  content: string,
  signal?: AbortSignal,
): Promise<GenieMessage> {
  const { data } = await apiClient.post(
    `/genie/conversations/${conversationId}/messages`,
    { content },
    { signal },
  )
  return data as GenieMessage
}

export interface GenieQueryResult {
  columns: Array<{ name: string; type_text?: string }>
  rows: any[][]
  total_row_count?: number
  truncated: boolean
}

/** Normalise the Databricks statement_response shape into something simple
 *  for the chat bubble to render. Genie returns PROTOBUF_ARRAY format with
 *  `data_typed_array` (rows of `{values: [{str|int|double|bool: ...}]}`), but
 *  some statements come back as JSON_ARRAY with `data_array` (plain arrays). */
function normalizeStatementRows(result: any): any[][] {
  if (Array.isArray(result?.data_array)) return result.data_array
  const typed = result?.data_typed_array
  if (!Array.isArray(typed)) return []
  return typed.map((row: any) =>
    (row?.values ?? []).map((v: any) => {
      if (v == null) return null
      if (typeof v !== 'object') return v
      // PROTOBUF_ARRAY scalar wrapper — first non-undefined value wins.
      if ('str' in v) return v.str
      if ('long' in v) return v.long
      if ('int' in v) return v.int
      if ('double' in v) return v.double
      if ('float' in v) return v.float
      if ('bool' in v) return v.bool
      if ('null' in v) return null
      const k = Object.keys(v)[0]
      return k ? v[k] : null
    })
  )
}

export async function genieGetQueryResult(
  conversationId: string,
  messageId: string,
  signal?: AbortSignal,
): Promise<GenieQueryResult | null> {
  try {
    const { data } = await apiClient.get(
      `/genie/conversations/${conversationId}/messages/${messageId}/query-result`,
      { signal },
    )
    const sr = data?.statement_response
    if (!sr) return null
    const columns = sr.manifest?.schema?.columns ?? []
    const rows = normalizeStatementRows(sr.result)
    const total = sr.manifest?.total_row_count ?? rows.length
    const truncated = sr.result?.next_chunk_index != null || (total != null && rows.length < total)
    return { columns, rows, total_row_count: total, truncated }
  } catch {
    return null
  }
}

// ── v3 cost views (Governance / Workspaces) ──

/** v1 cost for ALL model-serving endpoints (gateway or not) — Legacy AI Gateway surface only. */
export interface ServingEndpointCostSummary {
  total_cost_usd: number
  total_dbus: number
  endpoint_count: number
  cost_by_endpoint: Record<string, number>
  dbus_by_endpoint: Record<string, number>
}

/** Per-endpoint serving cost from billing_serving_daily (v1). Scoped server-side by the caller's access. */
export function useServingEndpointCost(days = 30, workspaceIds?: string[] | null) {
  return useQuery({
    queryKey: ['billing', 'serving-endpoint-cost', days, (workspaceIds || []).join(',')],
    queryFn: async () => {
      const params: Record<string, string | number> = { days }
      if (workspaceIds && workspaceIds.length) params.workspace_ids = workspaceIds.join(',')
      const { data } = await apiClient.get('/billing/serving/summary', { params })
      return data as ServingEndpointCostSummary
    },
  })
}

// ── v3 agents / admin / gateway additions ──────────────────────

// Serving traffic that bypasses Unity Gateway (legacy_endpoint_traffic, 30d).
export interface LegacyTrafficRequester {
  requester: string
  request_count: number
  last_seen: string | null
}

export interface LegacyTrafficEndpoint {
  workspace_id: string
  endpoint_name: string
  is_pay_per_token: boolean
  requesters: number
  request_count: number
  input_tokens: number
  output_tokens: number
  last_seen: string | null
  top_requesters: LegacyTrafficRequester[]
}

export interface LegacyTrafficResponse {
  available: boolean
  scoped: boolean
  window_days: number
  window?: RangeWindow
  note: string | null
  docs_url: string
  totals: {
    endpoints: number
    requesters: number
    requests: number
    input_tokens: number
    output_tokens: number
    pay_per_token_endpoints: number
    custom_endpoints: number
  }
  endpoints: LegacyTrafficEndpoint[]
}

export function useLegacyTraffic(range?: RangeParams | null) {
  const params = optRange(range)
  return useQuery({
    queryKey: ['gateway', 'legacy-traffic', params],
    queryFn: async () => (await apiClient.get('/gateway/legacy-traffic', { params })).data as LegacyTrafficResponse,
    staleTime: GW_STALE,
    placeholderData: (prev) => prev,
  })
}

export type MigrationStatus = 'switch' | 'no_service' | 'provider_service' | 'not_supported'

export interface MigrationPlanEndpoint extends LegacyTrafficEndpoint {
  entity_type: string | null; served_model: string | null; provider: string | null; task: string | null
  replacement: string | null; status: MigrationStatus
}

export interface MigrationPlan extends LegacyTrafficResponse {
  plan: MigrationPlanEndpoint[]
  status_summary: Array<{ status: MigrationStatus; label: string; endpoints: number; requests: number }>
  status_labels: Record<MigrationStatus, string>
  callers: Array<{ requester: string; requests: number; endpoints: number; pay_per_token_requests: number; last_seen: string | null }>
  trend: Array<{ period: string; legacy_requests: number; legacy_pay_per_token: number; gateway_requests: number | null; legacy_share: number | null }>
  legacy_share: number | null
  grain?: string
}

export function useMigrationPlan(grain: 'day' | 'week' | 'month', range?: RangeParams | null) {
  const params = { grain, ...optRange(range) }
  return useQuery({
    queryKey: ['gateway', 'migration-plan', params],
    queryFn: async () => (await apiClient.get('/gateway/migration-plan', { params })).data as MigrationPlan,
    staleTime: GW_STALE,
    placeholderData: (prev) => prev,
  })
}

// Per-model token mix (uag_token_efficiency, 30d, non-MCP).
export interface TokenEfficiencyRow {
  destination_model: string
  requests: number
  input_tokens: number
  output_tokens: number
  reasoning_tokens: number
  cache_read_tokens: number
  cache_write_tokens: number
  reasoning_share: number | null
  cache_read_share: number | null
  tokens_per_request: number | null
}

export interface TokenEfficiencyResponse {
  window?: RangeWindow
  restricted: boolean
  available: boolean
  coding_agent: string | null
  coding_agents: string[]
  totals: Partial<TokenEfficiencyRow>
  models: TokenEfficiencyRow[]
}

export function useTokenEfficiency(codingAgent = '', range?: RangeParams | null) {
  const params: Record<string, string> = { ...optRange(range) }
  if (codingAgent) params.coding_agent = codingAgent
  return useQuery({
    queryKey: ['gateway', 'token-efficiency', params],
    queryFn: async () => (await apiClient.get('/gateway/token-efficiency', { params })).data as TokenEfficiencyResponse,
    staleTime: GW_STALE,
    placeholderData: (prev) => prev,
  })
}

// Request-tag coverage per service and by tag key (daily, summed over the requested range).
export interface RequestTagServiceRow {
  service_name: string
  service_type: string | null
  requests: number
  tagged_requests: number
  coverage_pct: number
}

export interface RequestTagCoverageResponse {
  restricted: boolean
  available: boolean
  totals: {
    requests?: number
    tagged_requests?: number
    coverage_pct?: number | null
    services?: number
    untagged_services?: number
  }
  services: RequestTagServiceRow[]
  tag_keys: Array<{ tag_key: string; requests: number; services: number }>
  window?: RangeWindow
}

export function useRequestTagCoverage(range?: RangeParams | null) {
  const params = optRange(range)
  return useQuery({
    queryKey: ['gateway', 'request-tag-coverage', params],
    queryFn: async () => (await apiClient.get('/gateway/request-tag-coverage', { params })).data as RequestTagCoverageResponse,
    staleTime: GW_STALE,
    placeholderData: (prev) => prev,
  })
}

/** Daily model spend via Unity Gateway for workspaces the user picked (Workspaces page). */
/** Charts that stack workspaces plot at most this many (the backend caps them too); the
 *  rest go into "All other workspaces". Also keeps "Select all" from building huge URLs. */
export const MAX_PLOTTED_WORKSPACES = 20

export function useWorkspaceCostTrend(range: RangeParams, workspaceIds: string[] = []) {
  const params = rangeParams(range, workspaceIds.slice(0, MAX_PLOTTED_WORKSPACES))
  return useQuery({
    queryKey: ['workspaces', 'cost-trend', params],
    enabled: workspaceIds.length > 0,
    placeholderData: (prev) => prev,
    queryFn: async () => {
      const { data } = await apiClient.get('/workspaces/cost-trend', { params })
      return (Array.isArray(data) ? data : []) as Array<{ day: string; workspace_id: string; cost: number }>
    },
  })
}

/* ── Smart routing (coding agents) ── */
export interface SmartRoutingAgent {
  coding_agent: string; baseline_model: string | null; requests: number; routed_requests: number
  routed_share: number | null; routed_spend_usd: number; baseline_spend_usd: number
  est_savings_usd: number | null; pct_saved: number | null; unpriced_routed_tokens: number
}
export interface SmartRoutingKpis {
  est_savings_usd: number | null; pct_saved: number | null; routed_spend_usd: number; baseline_spend_usd: number
  requests: number; routed_requests: number; routed_request_share: number | null
  sessions: number; routed_sessions: number; routed_session_share: number | null
  users: number; routed_users: number; routed_user_share: number | null
  unpriced_routed_tokens: number; approx_distinct: boolean
}
export interface SmartRouting {
  window_days: number; coding_agent: string | null; scoped: boolean; available: boolean
  window?: RangeWindow
  kpis: Partial<SmartRoutingKpis>
  agents: SmartRoutingAgent[]
  weekly: Array<{ week: string; routed_spend_usd: number; baseline_spend_usd: number; est_savings_usd: number }>
  /** the same spend per day (rolled up by grain on the page) */
  cost_daily?: Array<{ usage_date: string; routed_spend_usd: number; baseline_spend_usd: number }>
  daily: Array<{ usage_date: string; sessions: number; routed_sessions: number; users: number; routed_users: number }>
  model_mix: { routed: Array<{ creator: string; requests: number; tokens: number }>; not_routed: Array<{ creator: string; requests: number; tokens: number }> }
  top_routed_models: Array<{ destination_model: string; creator: string; requests: number; tokens: number; est_spend_usd: number }>
  routers: Array<{ router_name: string; requests: number; tokens: number; est_savings_usd: number; first_seen: string | null; last_seen: string | null }>
  options: { workspaces: string[]; agents: string[] }
  opt_out_reported: boolean
  spend_source?: SpendSource
}

/** `days` is kept for older backends that only know the 7 / 30 / 90-day windows. */
export function useSmartRouting(f: { days: number; start?: string; end?: string; workspace_ids?: string[]; coding_agent?: string }) {
  const params: Record<string, string> = { days: String(Math.min(Math.max(f.days, 1), 90)) }
  if (f.start && f.end) { params.start_date = f.start; params.end_date = f.end }
  if (f.workspace_ids?.length) params.workspace_ids = f.workspace_ids.join(',')
  if (f.coding_agent) params.coding_agent = f.coding_agent
  return useQuery({
    queryKey: ['gateway', 'smart-routing', params],
    queryFn: async () => (await apiClient.get('/gateway/smart-routing', { params })).data as SmartRouting,
    staleTime: GW_STALE,
    placeholderData: (prev) => prev,
  })
}

/* ── Spend per user (Overview › By Gateway Service) ── */
export interface UserSpendRow {
  requester: string; est_spend_usd: number; billed_usd: number | null; share: number | null
  active_days: number; avg_daily_usd: number | null; requests: number; mcp_requests: number; tokens: number
  cache_hit_rate: number | null; long_ctx_requests: number; long_ctx_spend_usd: number; unpriced_tokens: number
  top_model: string | null; top_service: string | null; last_seen: string | null
}
export interface UserSpend {
  window_days: number; scoped: boolean; available: boolean; approx_active_days: boolean; truncated?: boolean
  totals: { users?: number; est_spend_usd?: number; billed_usd?: number; long_ctx_spend_usd?: number
            long_ctx_share?: number | null; cache_hit_rate?: number | null; top10_share?: number | null }
  users: UserSpendRow[]
  spend_source?: SpendSource
}
export interface UserSpendMixRow { name: string; requests: number; tokens: number; est_spend_usd: number; creator?: string; service_type?: string }
export interface UserSpendDetail { requester: string; models: UserSpendMixRow[]; services: UserSpendMixRow[]; workspaces: UserSpendMixRow[] }

export function useUserSpend(workspaceIds: string[]) {
  const params: Record<string, string> = {}
  if (workspaceIds.length) params.workspace_ids = workspaceIds.join(',')
  return useQuery({
    queryKey: ['gateway', 'user-spend', params],
    queryFn: async () => (await apiClient.get('/gateway/user-spend', { params })).data as UserSpend,
    staleTime: GW_STALE,
    placeholderData: (prev) => prev,
  })
}

export function useUserSpendDetail(requester: string | null, workspaceIds: string[]) {
  const params: Record<string, string> = { requester: requester || '' }
  if (workspaceIds.length) params.workspace_ids = workspaceIds.join(',')
  return useQuery({
    queryKey: ['gateway', 'user-spend-detail', params],
    queryFn: async () => (await apiClient.get('/gateway/user-spend/detail', { params })).data as UserSpendDetail,
    enabled: !!requester,
    staleTime: GW_STALE,
  })
}

export interface ProductTrend {
  window: WindowInfo; products: string[]; total_cost: number
  rows: Array<{ day: string; product: string; cost: number }>
}

/** All-product cost per period stacked by product; [] workspaces = every workspace in scope. */
export function useWorkspaceProductTrend(range: RangeParams, workspaceIds: string[]) {
  const params = rangeParams(range, workspaceIds)
  return useQuery({
    queryKey: ['workspaces', 'product-trend', params],
    placeholderData: (prev) => prev,
    // The Workspaces page starts this with page-data; the card mounting a moment later
    // must reuse that result, not refetch it (billing data changes every 30 min at most).
    staleTime: 60_000,
    queryFn: async () => (await apiClient.get('/workspaces/product-trend', { params })).data as ProductTrend,
  })
}

export interface ToolUsageOverview {
  window: WindowInfo; scoped: boolean
  kpis: { mcp_calls: number; mcp_errors: number; mcp_tools: number; mcp_services: number; index_queries: number
          index_errors: number; indexes: number; genie_messages: number; genie_errors: number; genie_spaces: number }
  trend: Array<{ period: string; mcp_calls: number; index_queries: number; genie_messages: number }>
  mcp_tools: Array<{ service_name: string; tool_name: string | null; server_type: string | null; calls: number; errors: number
                     avg_latency_ms: number | null; peak_daily_users: number; workspaces: number }>
  indexes: Array<{ index_name: string; queries: number; errors: number; peak_daily_callers: number; workspaces: number }>
  genie_spaces: Array<{ space_id: string; name: string | null; messages: number; new_conversations: number; errors: number
                        peak_daily_users: number; workspace_id: string | null }>
  traced_tools: Array<Record<string, any>>
}

/** MCP tool calls, Vector Search index queries and Genie messages per period (30 days kept). */
export function useToolUsageOverview(range: RangeParams, workspaceIds: string[]) {
  const params = rangeParams(range, workspaceIds)
  return useQuery({
    queryKey: ['mlflow', 'tool-usage', params],
    placeholderData: (prev) => prev,
    queryFn: async () => (await apiClient.get('/mlflow/tool-usage', { params })).data as ToolUsageOverview,
  })
}

export interface AiAuditActivity {
  window: WindowInfo; actions_by_workspace: boolean
  services: string[]
  trend: Array<{ period: string } & Record<string, number | string>>
  kpis: { events?: number; errors?: number; services?: number; actions?: number; error_rate?: number | null }
  actions: Array<{ service_name: string; action_name: string | null; events: number; errors: number
                   peak_daily_actors: number; peak_daily_workspaces: number }>
}

/** AI audit events per period stacked by service, plus service × action totals (90 days kept). */
export function useAiAuditActivity(range: RangeParams, workspaceIds: string[]) {
  const params = rangeParams(range, workspaceIds)
  return useQuery({
    queryKey: ['mlflow', 'ai-audit-activity', params],
    placeholderData: (prev) => prev,
    queryFn: async () => (await apiClient.get('/mlflow/ai-audit/activity', { params })).data as AiAuditActivity,
  })
}


/* ── Actual request cost (system.ai_gateway.cost, workflow 11) ── */
/** Gateway spend is the actual request cost from `cost_start`, a tokens × $/token estimate before. */
export interface SpendSource { cost_start: string | null; actual: boolean }

export interface GatewayCost {
  window: WindowInfo; spend_source: SpendSource; scoped: boolean; available: boolean
  totals: { spend_usd?: number; external_usd?: number; long_ctx_spend_usd?: number; long_ctx_share?: number | null }
  trend: Array<{ period: string; spend_usd: number; by_type: Record<string, number> }>
  by_token_type: Array<{ token_type: string; spend_usd: number; tokens: number; share: number | null; usd_per_1m_tokens: number | null }>
  by_model: Array<{ model: string; creator: string; spend_usd: number; long_ctx_spend_usd: number; share: number | null }>
  by_creator: Array<{ creator: string; spend_usd: number; share: number | null }>
  coverage: { attributed_usd?: number; billed_usd?: number; billed_gateway_usd?: number; bypassed_usd?: number; attributed_share?: number | null }
}

export function useGatewayCost(range: RangeParams, workspaceIds?: string[] | null) {
  const params = rangeParams(range, workspaceIds)
  return useQuery({
    queryKey: ['gateway', 'cost', params],
    queryFn: async () => (await apiClient.get('/gateway/cost', { params })).data as GatewayCost,
    staleTime: GW_STALE,
    placeholderData: (prev) => prev,
  })
}

export interface RequestTagSpend {
  window: WindowInfo; window_days: number; spend_source: SpendSource; tag_key: string | null; truncated: boolean
  keys: Array<{ tag_key: string; values: number; requests: number; tokens: number; spend_usd: number }>
  values: Array<{ tag_value: string; requests: number; tokens: number; spend_usd: number; share: number | null }>
}

export function useRequestTagSpend(range: RangeParams, workspaceIds: string[] | null, tagKey?: string) {
  const params = rangeParams({ start: range.start, end: range.end }, workspaceIds)
  if (tagKey) params.tag_key = tagKey
  return useQuery({
    queryKey: ['gateway', 'request-tag-spend', params],
    queryFn: async () => (await apiClient.get('/gateway/request-tag-spend', { params })).data as RequestTagSpend,
    staleTime: GW_STALE,
    placeholderData: (prev) => prev,
  })
}

export interface BudgetSpendRow {
  budget_id: string; display_name: string | null; limit_usd: number | null; time_period: string | null
  enforce: boolean; spend_usd: number; requests: number; first_day: string | null; last_day: string | null
}
export interface BudgetSpend {
  window: WindowInfo; scoped: boolean; budgets: BudgetSpendRow[]
  daily: Array<{ usage_date: string; budget_id: string; spend_usd: number }>
}

export function useBudgetSpend(range: RangeParams) {
  const params = rangeParams({ start: range.start, end: range.end })
  return useQuery({
    queryKey: ['gateway', 'budget-spend', params],
    queryFn: async () => (await apiClient.get('/gateway/budget-spend', { params })).data as BudgetSpend,
    staleTime: GW_STALE,
    placeholderData: (prev) => prev,
  })
}

/* ── December 2026 usage fields: budget denials, delegation, AI Functions, users by source ── */
export interface BudgetDenials {
  window: WindowInfo; scoped: boolean; retention_days: number
  totals: { denied: number; allowed: number; no_match: number; denied_share_of_matched: number | null; requesters: number }
  daily: Array<{ usage_date: string; allowed: number; denied: number }>
  by_requester: Array<{ requester: string; requester_name?: string | null; requests: number; last_denied: string | null; services: number }>
  by_service: Array<{ service_name: string; requests: number; last_denied: string | null }>
  by_source: Array<{ source: string; requests: number; last_denied: string | null }>
}
export interface IdentityDelegation {
  window: WindowInfo; scoped: boolean; retention_days: number
  totals: { requests: number; run_by: number; run_as: number }
  by_run_by: Array<{ run_by: string; run_by_name: string | null; requests: number; users: number; sources: string[]; last_seen: string | null }>
  pairs: Array<{ run_by: string; run_by_name: string | null; run_as: string; run_as_name?: string | null; source: string | null; service_type: string | null; requests: number; last_seen: string | null }>
}
export interface AiFunctionRow {
  function_name: string; requests: number; errors: number; error_rate_pct: number | null; users: number
  avg_latency_ms: number | null; p95_latency_ms: number | null; pages_ok: number; pages_failed: number
  tokens: number; billed_usd: number
}
export interface AiFunctions {
  window: WindowInfo; scoped: boolean; retention_days: number
  totals: { requests: number; errors: number; error_rate_pct: number | null; pages_ok: number; pages_failed: number
    billed_usd: number; users: number; functions: number }
  by_function: AiFunctionRow[]
  by_context: Array<{ context_type: string; requests: number; errors: number }>
  daily: Array<{ usage_date: string; function_name: string; requests: number; errors: number }>
  callers: Array<{ requester: string; requester_name?: string | null; function_name: string; context_type: string; context_id: string | null
    requests: number; errors: number; pages_ok: number; last_seen: string | null }>
}
export interface UsersBySource {
  window: WindowInfo; scoped: boolean; retention_days: number; total_users: number
  sources: Array<{ source: string; users: number; requests: number }>
  daily: Array<{ usage_date: string; source: string; users: number }>
}

function useRangeQuery<T>(key: string, path: string, range: RangeParams) {
  const params = rangeParams({ start: range.start, end: range.end })
  return useQuery({
    queryKey: ['gateway', key, params],
    queryFn: async () => (await apiClient.get(path, { params })).data as T,
    staleTime: GW_STALE,
    placeholderData: (prev) => prev,
  })
}
export const useBudgetDenials = (range: RangeParams) =>
  useRangeQuery<BudgetDenials>('budget-denials', '/gateway/budget-denials', range)
export const useIdentityDelegation = (range: RangeParams) =>
  useRangeQuery<IdentityDelegation>('identity-delegation', '/gateway/identity-delegation', range)
export const useAiFunctions = (range: RangeParams) =>
  useRangeQuery<AiFunctions>('ai-functions', '/gateway/ai-functions', range)
export const useUsersBySource = (range: RangeParams) =>
  useRangeQuery<UsersBySource>('users-by-source', '/gateway/users-by-source', range)

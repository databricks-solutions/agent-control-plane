import { useState, useMemo, useCallback, useEffect, Fragment, type ReactNode } from 'react'
import { useIsFetching } from '@tanstack/react-query'
import {
  useGatewayPageData,
  useGatewayPermissions,
  useEndpointsWithPermissions,
  useUpdateEndpointPermission,
  useRemoveEndpointPermission,
  useGatewayRateLimits,
  useGatewayGuardrails,
  useGatewayUsageSummary,
  useGatewayUsageTimeseries,
  useGatewayUsageByUser,
  useUnityUsage,
  useUnityTimeseries,
  useUagMcpTools,
  useGuardrailCoverage,
  useThrottling,
  useFallbackRouting,
  type UagBreakdownRow,
  useGatewayInferenceLogs,
  useGatewayMetrics,
  useEndpointInventory,
  useUagBudgetStatus,
  type UagBudgetStatus,
  useCreateBudget,
  useUpdateBudget,
  useDeleteBudget,
  fetchBudgetRaw,
  type BudgetWritePayload,
  useGatewayServices,
  type GatewayService,
  type GrantKind,
  useAppConfig,
  useRefreshGateway,
  useCurrentUser,
  useSeesAccountWide,
  useUsageExplorer,
  useDailyActivity,
  useCodingSessions,
  useModelPerformance,
  useWorkspaceDirectory,
  type ExplorerBreakdownRow,
  type CodingSessionRow,
  type ModelPerformanceRow,
  useLegacyTraffic,
  type LegacyTrafficEndpoint,
  useTokenEfficiency,
  type TokenEfficiencyRow,
  useRequestTagCoverage,
  type RequestTagServiceRow,
} from '@/api/hooks'
import { OperationsTab } from './Agents'
import OperationsRTPage from './OperationsRT'
import { useSearchParams } from 'react-router-dom'
import { WorkspaceSelect, workspaceOption } from '@/components/WorkspaceSelect'
import { ModelCreatorCard } from '@/components/ModelCreatorCard'
import { SmartRoutingTab } from '@/components/SmartRoutingTab'
import { RefreshButton } from '@/components/RefreshButton'
import { formatAsOf } from '@/lib/formatters'
import { SortableHeader, useSort, sortRows } from '@/components/SortableTable'
import { Card, CardContent, CardHeader, CardTitle } from '@/components/ui/card'
import { Badge } from '@/components/ui/badge'
import { Button } from '@/components/ui/button'
import { KpiCard } from '@/components/KpiCard'
import { TablePagination } from '@/components/TablePagination'
import { LineChart } from '@/components/charts/LineChart'
import { BarChart } from '@/components/charts/BarChart'
import { PrincipalAutocomplete } from '@/components/PrincipalAutocomplete'
import { AccessPanel } from '@/components/AccessPanel'
import { DB_CHART } from '@/lib/brand'
import { ServingEndpointCostSection } from '@/components/legacy/ServingEndpointCostSection'
import { format } from 'date-fns'
import {
  Shield,
  BarChart3,
  ScrollText,
  LayoutDashboard,
  ShieldAlert,
  ExternalLink,
  Cpu,
  Users,
  ShieldCheck,
  Search,
  Plus,
  Trash2,
  X,
  ChevronDown,
  ChevronRight,
  CheckCircle,
  AlertCircle,
  Pencil,
  Info,
  Sparkles,
  Archive,
  Server,
  Wallet,
  Layers,
  Activity,
  Terminal,
  Gauge,
  Tag,
  Shuffle,
} from 'lucide-react'

/* ── tab definitions ─────────────────────────────────────────── */
const baseTabs = [
  { id: 'services', label: 'Services', icon: Layers },
  { id: 'unity', label: 'Usage', icon: Activity },
  { id: 'coding', label: 'Coding Agents', icon: Terminal },
  { id: 'routing', label: 'Smart Routing', icon: Shuffle },
  { id: 'performance', label: 'Performance', icon: Gauge },
  { id: 'budgets', label: 'Budgets', icon: Wallet },
  { id: 'legacy', label: 'Legacy AI Gateway', icon: Archive },
] as const

/** Compact USD formatter for budget caps/spend (matches the Governance style). */
/** Empty-state copy for account-wide views the server suppresses for scoped users —
 *  so "no data" isn't misread as "no traffic". */
function RestrictedNotice() {
  return (
    <div className="py-12 text-center text-gray-400 dark:text-gray-500">
      This view is account-wide, so it's only shown to account admins (or when the app's access mode is <em>open</em>).
    </div>
  )
}

function fmtCost(v: number): string {
  if (v >= 1000) return `$${(v / 1000).toFixed(1)}k`
  if (v >= 1) return `$${v.toFixed(2)}`
  return `$${v.toFixed(4)}`
}

// Secondary nav inside the Legacy AI Gateway tab — the per-serving-endpoint views
// (endpoint ACLs, endpoint-level rate limits/guardrails, system.serving.* usage).
// Model Usage and Operations were Agents tabs; they're per-serving-endpoint views,
// so they live here now.
const legacyTabs = [
  { id: 'overview', label: 'Overview', icon: LayoutDashboard },
  { id: 'usage', label: 'Model Usage', icon: Activity },
  { id: 'operations', label: 'Operations', icon: Server },
  { id: 'inventory', label: 'Endpoint Inventory', icon: Server },
  { id: 'metrics', label: 'Metrics', icon: Cpu },
  { id: 'permissions', label: 'Permissions', icon: Shield },
  { id: 'rate-limits', label: 'Rate Limits & Guardrails', icon: ShieldAlert },
] as const

type TabId = 'services' | 'unity' | 'coding' | 'routing' | 'performance' | 'budgets' | 'legacy'
type LegacyTabId = 'overview' | 'usage' | 'operations' | 'inventory' | 'metrics' | 'permissions' | 'rate-limits'

export default function AIGatewayPage() {
  // Deep links such as /ai-gateway?tab=unity (used by the Tools and AgentDetail pages).
  const [searchParams] = useSearchParams()
  const [activeTab, setActiveTab] = useState<TabId>(() => {
    const requested = searchParams.get('tab')
    return baseTabs.some((t) => t.id === requested) ? (requested as TabId) : 'services'
  })
  const [legacyTab, setLegacyTab] = useState<LegacyTabId>('overview')
  const [days, setDays] = useState(7)
  const [searchQuery, setSearchQuery] = useState('')

  const { data: pageData, isLoading: pageLoading } = useGatewayPageData({ enabled: activeTab === 'legacy' })
  const overview = pageData?.overview
  const endpoints = pageData?.endpoints
  const { data: config } = useAppConfig()
  const rawHost = (config?.databricks_host || '').replace(/\/$/, '')
  const workspaceUrl = rawHost && !rawHost.startsWith('http') ? `https://${rawHost}` : rawHost
  const refreshGateway = useRefreshGateway()
  const isFetchingGateway = useIsFetching({ queryKey: ['gateway'] }) > 0

  const tabs = baseTabs

  return (
    <div className="space-y-6">
      {/* Header */}
      <div className="flex items-center justify-between flex-wrap gap-4">
        <div>
          <h2 className="text-2xl font-bold text-gray-900 dark:text-gray-100">Unity Gateway</h2>
          <p className="mt-1 text-sm text-gray-500 dark:text-gray-400">
            Govern and monitor AI services in Unity Catalog — models, MCP servers, providers and agents&nbsp;
            <a
              href="https://docs.databricks.com/aws/en/ai-gateway/"
              target="_blank"
              rel="noopener noreferrer"
              className="text-blue-600 hover:underline inline-flex items-center gap-0.5"
            >
              (docs <ExternalLink className="w-3 h-3" />)
            </a>
          </p>
        </div>
        <div className="flex items-center gap-3">
          <RefreshButton
            onRefresh={() => refreshGateway.mutate()}
            isPending={refreshGateway.isPending || isFetchingGateway}
            lastSynced={pageData?.last_refreshed ?? null}
            title="Reload the latest synced data (discovery runs every 30 min)"
          />
          {/* Search + window only drive the Legacy Overview views */}
          {activeTab === 'legacy' && legacyTab === 'overview' && (<>
          <div className="relative">
            <Search className="absolute left-2.5 top-1/2 -translate-y-1/2 w-4 h-4 text-gray-400 pointer-events-none" />
            <input
              type="text"
              placeholder="Search endpoints…"
              value={searchQuery}
              onChange={(e) => setSearchQuery(e.target.value)}
              className="pl-8 pr-3 py-1.5 border border-gray-300 dark:border-gray-600 rounded-lg text-sm bg-white dark:bg-gray-800 dark:text-gray-200 focus:ring-2 focus:ring-db-red/30 focus:border-db-red w-56"
            />
          </div>
          <select
            value={days}
            onChange={(e) => setDays(Number(e.target.value))}
            className="border dark:border-gray-600 rounded-lg px-3 py-2 text-sm dark:bg-gray-800 dark:text-gray-200"
          >
            <option value={1}>Last 24h</option>
            <option value={7}>Last 7 days</option>
            <option value={30}>Last 30 days</option>
          </select>
          </>)}
        </div>
      </div>

      <div className="flex items-center gap-2 px-3 py-2 bg-amber-50 dark:bg-amber-900/20 border border-amber-200 dark:border-amber-800 rounded-lg text-xs text-amber-700 dark:text-amber-400">
        <Info className="w-3.5 h-3.5 flex-shrink-0" />
        Shared workspace — live data from the app home workspace.
      </div>

      {/* Product direction */}
      <div className="flex items-start gap-2.5 rounded-lg border border-indigo-200 bg-indigo-50 px-3.5 py-2.5 text-[13px] text-indigo-900 dark:border-indigo-900/50 dark:bg-indigo-950/30 dark:text-indigo-200">
        <Sparkles className="w-4 h-4 mt-0.5 flex-shrink-0 text-indigo-500 dark:text-indigo-400" />
        <p className="leading-snug">
          <span className="font-semibold">Unity Gateway first.</span>{' '}
          Services, usage and budgets come from Unity Gateway (UC services,{' '}
          <code className="text-[12px]">system.ai_gateway.*</code>, account budgets).
          Per-serving-endpoint configuration and usage live under{' '}
          <span className="font-medium">Legacy AI Gateway</span> — still the only source for
          custom CPU/GPU endpoints and agents on Model Serving, which Unity Gateway doesn't cover yet.
        </p>
      </div>

      {/* Tab bar */}
      <div className="flex gap-1 border-b border-gray-200 dark:border-gray-700 overflow-x-auto">
        {tabs.map(({ id, label, icon: Icon }) => (
          <button
            key={id}
            onClick={() => setActiveTab(id)}
            className={`flex items-center gap-1.5 px-4 py-2.5 text-sm font-medium border-b-2 transition-colors whitespace-nowrap ${
              activeTab === id
                ? 'border-red-500 text-red-600 dark:text-red-400'
                : 'border-transparent text-gray-500 hover:text-gray-700 dark:text-gray-400 dark:hover:text-gray-300'
            }`}
          >
            <Icon className="w-4 h-4" />
            {label}
          </button>
        ))}
      </div>

      {/* Services — every Unity Gateway UC service, its config and traffic */}
      {activeTab === 'services' && <ServicesSection />}

      {/* Usage — system.ai_gateway.usage: filterable explorer, then window-level detail */}
      {activeTab === 'unity' && (
        <div className="space-y-6">
          <UsageExplorerSection />
          <UnityUsageSection />
          <RequestTagCoverageCard />
        </div>
      )}

      {/* Coding agents — session_metadata */}
      {activeTab === 'coding' && <CodingAgentsTab />}

      {/* Smart routing — savings vs baseline, routed share, model mix */}
      {activeTab === 'routing' && <SmartRoutingTab />}

      {/* Performance — per-model latency / TTFB / throughput, token mix, throttling, fallbacks */}
      {activeTab === 'performance' && (
        <div className="space-y-6">
          <TokenEfficiencyCard />
          <ModelPerformanceCard />
          <ThrottlingCard />
          <FallbackRoutingCard />
        </div>
      )}

      {/* Budgets — native account budgets (read-only), config + MTD spend vs cap */}
      {activeTab === 'budgets' && <BudgetsTab />}

      {/* Legacy AI Gateway — the per-endpoint serving-gateway views, consolidated */}
      {activeTab === 'legacy' && (
        <div className="space-y-4">
          {/* Migration readiness — serving traffic still bypassing Unity Gateway */}
          <MigrationReadinessPanel />

          {/* Serving endpoint cost (moved from Governance) */}
          <ServingEndpointCostSection />

          {/* Secondary sub-nav */}
          <div className="flex flex-wrap gap-1">
            {legacyTabs.map(({ id, label, icon: Icon }) => (
              <button
                key={id}
                onClick={() => setLegacyTab(id)}
                className={`flex items-center gap-1.5 px-3 py-1.5 rounded-md text-xs font-medium transition-colors ${
                  legacyTab === id
                    ? 'bg-gray-100 text-gray-900 dark:bg-gray-800 dark:text-gray-100'
                    : 'text-gray-500 hover:text-gray-700 dark:text-gray-400 dark:hover:text-gray-300'
                }`}
              >
                <Icon className="w-3.5 h-3.5" />
                {label}
              </button>
            ))}
          </div>

          {/* KPI Row — Legacy Overview only */}
          {legacyTab === 'overview' && (
            <div className="grid grid-cols-2 sm:grid-cols-4 lg:grid-cols-6 gap-3">
              <KpiCard title="Total Endpoints" value={overview?.total_endpoints ?? 0} format="number" />
              <KpiCard title="Ready" value={overview?.ready_endpoints ?? 0} format="number" />
              <KpiCard title="Gateway Enabled" value={overview?.gateway_enabled ?? 0} format="number" />
              <KpiCard title="Requests (24h)" value={overview?.total_requests_24h ?? 0} format="number" />
              <KpiCard title="Unique Users (24h)" value={overview?.unique_users_24h ?? 0} format="number" />
              <KpiCard title="Error Rate (24h)" value={overview?.error_rate_24h ?? 0} format="percentage" />
            </div>
          )}

          {legacyTab === 'usage' && <OperationsTab />}
          {legacyTab === 'operations' && <OperationsRTPage />}
          {legacyTab === 'inventory' && <EndpointInventorySection />}
          {legacyTab === 'overview' && <OverviewSection endpoints={endpoints} overview={overview} workspaceUrl={workspaceUrl} loading={pageLoading} searchQuery={searchQuery} days={days} />}
          {legacyTab === 'metrics' && <MetricsSection />}
          {legacyTab === 'permissions' && <PermissionsSection />}
          {legacyTab === 'rate-limits' && <RateLimitsAndGuardrailsSection />}
        </div>
      )}
    </div>
  )
}

/* ── Budgets (native account budgets, read-only) ───────────────── */

type BudgetRow = UagBudgetStatus['budgets'][number]

function BudgetsTab() {
  const { data, isLoading } = useUagBudgetStatus()
  const { data: user } = useCurrentUser()
  const seesAccountWide = useSeesAccountWide()
  const canManage = !!user?.is_account_admin
  const budgets = data?.budgets ?? []
  const totals = data?.totals ?? {}
  const hasData = budgets.length > 0
  const isLive = (data as any)?.source === 'live'

  const [page, setPage] = useState(0)
  const [pageSize, setPageSize] = useState(10)
  const { sort, toggle } = useSort<string>('max_threshold_usd')

  // Management state: which modal is open (create/edit) and the delete target.
  const [editing, setEditing] = useState<{ mode: 'create' } | { mode: 'edit'; row: BudgetRow } | null>(null)
  const [deleting, setDeleting] = useState<BudgetRow | null>(null)
  const [banner, setBanner] = useState<{ kind: 'ok' | 'err'; msg: string } | null>(null)

  const sorted = useMemo(
    () =>
      sortRows(budgets, sort, (b: BudgetRow, k) => {
        if (k === 'enforce') return b.enforce ? 2 : b.alerting ? 1 : 0
        if (k === 'is_ai') return b.is_ai ? 1 : 0
        return (b as any)[k]
      }),
    [budgets, sort],
  )
  const paged = sorted.slice(page * pageSize, (page + 1) * pageSize)

  return (
    <div className="space-y-6">
      <Card>
        <CardHeader>
          <CardTitle className="text-base flex items-center gap-2">
            Budget Status
            <span className="group relative inline-flex">
              <Info className="w-3.5 h-3.5 text-gray-400 cursor-help" tabIndex={0} />
              <span
                role="tooltip"
                className="pointer-events-none absolute left-0 top-full z-50 mt-1.5 hidden w-80 rounded-lg border border-gray-200 bg-white p-3 text-left text-[11px] font-normal leading-relaxed text-gray-600 shadow-lg group-hover:block group-focus-within:block dark:border-gray-700 dark:bg-gray-800 dark:text-gray-300"
              >
                Native Databricks budgets from the account Budgets API. Shows each budget's
                cap, whether it <strong>enforces</strong> a hard cap (BLOCK_USAGE) or only
                <strong> alerts</strong>, its filter, and whether it scopes AI spend.
                {' '}Config is fetched <strong>live</strong>{isLive ? '' : ' (currently from cache)'}.{' '}
                <strong>Spent (MTD)</strong>/<strong>% Used</strong> are month-to-date list-price spend matched to
                the budget's filter, computed by the discovery workflow (billing lags ~24h); <em>n/a</em> for
                complex filters it can't attribute.{' '}
                Account admins can create, edit, and delete budgets here.
              </span>
            </span>
            <div className="ml-auto flex items-center gap-3">
              {data?.as_of && (
                <span className="text-[10px] font-normal text-gray-400 dark:text-gray-500">
                  {isLive ? 'live' : `as of ${formatAsOf(data.as_of)}`}
                </span>
              )}
              {canManage && (
                <Button size="sm" onClick={() => { setBanner(null); setEditing({ mode: 'create' }) }}>
                  <Plus className="w-4 h-4 mr-1" /> New budget
                </Button>
              )}
            </div>
          </CardTitle>
        </CardHeader>
        <CardContent>
          {banner && (
            <div
              className={`mb-4 flex items-start gap-2 rounded-md px-3 py-2 text-sm ${
                banner.kind === 'ok'
                  ? 'bg-green-50 text-green-700 dark:bg-green-900/30 dark:text-green-300'
                  : 'bg-red-50 text-red-700 dark:bg-red-900/30 dark:text-red-300'
              }`}
            >
              {banner.kind === 'ok' ? <CheckCircle className="w-4 h-4 mt-0.5" /> : <AlertCircle className="w-4 h-4 mt-0.5" />}
              <span className="flex-1">{banner.msg}</span>
              <button onClick={() => setBanner(null)} aria-label="Dismiss"><X className="w-4 h-4" /></button>
            </div>
          )}
          {isLoading ? (
            <div className="py-12 text-center text-gray-400 dark:text-gray-500">Loading…</div>
          ) : !hasData && seesAccountWide === false ? (
            <RestrictedNotice />
          ) : !hasData ? (
            <div className="py-12 text-center text-gray-400 dark:text-gray-500">
              No budgets found — either none are configured in this account, or the app has no
              account-level credentials to read the (account-scoped) Budgets API.
              {canManage && <> Use <strong>New budget</strong> above to create one.</>}
            </div>
          ) : (
            <>
              <div className="grid grid-cols-2 md:grid-cols-5 gap-3 mb-5">
                <KpiCard title="Budgets" value={totals.budget_count ?? 0} />
                <KpiCard title="Enforcing (hard cap)" value={totals.enforcing_count ?? 0} />
                <KpiCard title="AI-scoped" value={totals.ai_budget_count ?? 0} />
                <KpiCard title="≥80% of cap" value={(totals.near_cap_count ?? 0) + (totals.over_cap_count ?? 0)} />
                <KpiCard title="Over cap" value={totals.over_cap_count ?? 0} />
              </div>
              <div className="overflow-x-auto">
                <table className="w-full text-sm">
                  <thead className="border-b border-gray-200 dark:border-gray-700">
                    <tr>
                      <SortableHeader label="Budget" sortKey="display_name" current={sort} onToggle={toggle} />
                      <SortableHeader label="Period" sortKey="time_period" current={sort} onToggle={toggle} />
                      <SortableHeader label="Cap" sortKey="max_threshold_usd" current={sort} onToggle={toggle} align="right" />
                      <SortableHeader label="Spent (MTD)" sortKey="spent_usd" current={sort} onToggle={toggle} align="right" />
                      <SortableHeader label="% Used" sortKey="pct_used" current={sort} onToggle={toggle} align="right" />
                      <SortableHeader label="Action" sortKey="enforce" current={sort} onToggle={toggle} />
                      <SortableHeader label="Scope" sortKey="is_ai" current={sort} onToggle={toggle} />
                      <th className="py-2 px-2 text-left text-xs text-gray-500 dark:text-gray-400">Filter</th>
                      {canManage && <th className="py-2 px-2 text-right text-xs text-gray-500 dark:text-gray-400">Actions</th>}
                    </tr>
                  </thead>
                  <tbody>
                    {paged.map((b) => (
                      <tr
                        key={b.budget_id}
                        className="border-b border-gray-100 dark:border-gray-700/50 last:border-0 hover:bg-gray-50 dark:hover:bg-gray-800/50"
                      >
                        <td className="py-2 px-2 font-medium">{b.display_name || b.budget_id}</td>
                        <td className="py-2 px-2 text-gray-500 dark:text-gray-400">{b.time_period || '—'}</td>
                        <td className="text-right py-2 px-2 tabular-nums">
                          {b.max_threshold_usd ? fmtCost(b.max_threshold_usd) : '—'}
                        </td>
                        <td className="text-right py-2 px-2 tabular-nums">
                          {fmtCost(b.spent_usd ?? 0)}
                        </td>
                        <td className="py-2 px-2">
                          {(() => {
                            const pct = b.pct_used ?? 0
                            return (
                              <div className="flex items-center gap-2">
                                <div className="h-1.5 w-16 rounded bg-gray-200 dark:bg-gray-700 overflow-hidden">
                                  <div
                                    className={`h-full ${pct >= 100 ? 'bg-red-500' : pct >= 80 ? 'bg-amber-500' : 'bg-green-500'}`}
                                    style={{ width: `${Math.min(pct, 100)}%` }}
                                  />
                                </div>
                                <span className="tabular-nums text-xs">{pct.toFixed(0)}%</span>
                              </div>
                            )
                          })()}
                        </td>
                        <td className="py-2 px-2">
                          {b.enforce ? (
                            <Badge variant="error" className="text-xs">Enforces</Badge>
                          ) : b.alerting ? (
                            <Badge variant="warning" className="text-xs">Alerts</Badge>
                          ) : (
                            <Badge variant="default" className="text-xs">None</Badge>
                          )}
                        </td>
                        <td className="py-2 px-2">
                          {b.is_ai && <Badge variant="info" className="text-xs">AI</Badge>}
                        </td>
                        <td className="py-2 px-2 text-xs text-gray-500 dark:text-gray-400 max-w-xs truncate" title={b.filter_summary}>
                          {b.filter_summary}
                        </td>
                        {canManage && (
                          <td className="py-2 px-2">
                            <div className="flex items-center justify-end gap-1">
                              <button
                                onClick={() => { setBanner(null); setEditing({ mode: 'edit', row: b }) }}
                                title="Edit budget"
                                className="p-1.5 rounded hover:bg-gray-100 dark:hover:bg-gray-700 text-gray-500 dark:text-gray-400"
                              >
                                <Pencil className="w-3.5 h-3.5" />
                              </button>
                              <button
                                onClick={() => { setBanner(null); setDeleting(b) }}
                                title="Delete budget"
                                className="p-1.5 rounded hover:bg-red-50 dark:hover:bg-red-900/30 text-gray-500 hover:text-red-600 dark:text-gray-400 dark:hover:text-red-400"
                              >
                                <Trash2 className="w-3.5 h-3.5" />
                              </button>
                            </div>
                          </td>
                        )}
                      </tr>
                    ))}
                  </tbody>
                </table>
              </div>
              <TablePagination
                page={page}
                totalItems={sorted.length}
                pageSize={pageSize}
                onPageChange={setPage}
                onPageSizeChange={setPageSize}
              />
            </>
          )}
        </CardContent>
      </Card>

      {editing && (
        <BudgetFormModal
          mode={editing.mode}
          row={editing.mode === 'edit' ? editing.row : undefined}
          onClose={() => setEditing(null)}
          onDone={(msg) => { setEditing(null); setBanner({ kind: 'ok', msg }) }}
          onError={(msg) => setBanner({ kind: 'err', msg })}
        />
      )}
      {deleting && (
        <BudgetDeleteConfirm
          row={deleting}
          onClose={() => setDeleting(null)}
          onDone={(msg) => { setDeleting(null); setBanner({ kind: 'ok', msg }) }}
          onError={(msg) => { setDeleting(null); setBanner({ kind: 'err', msg }) }}
        />
      )}
    </div>
  )
}

/* ── Budget management modals (account admin only) ─────────────── */

function errText(e: any): string {
  return e?.response?.data?.detail || e?.message || 'Operation failed'
}

/** Strip the account API's server-managed fields so a config can be re-submitted. */
function sanitizeAlert(a: any) {
  return {
    time_period: a.time_period || 'MONTH',
    trigger_type: a.trigger_type || 'CUMULATIVE_SPENDING_EXCEEDED',
    quantity_type: a.quantity_type || 'LIST_PRICE_DOLLARS_USD',
    quantity_threshold: String(a.quantity_threshold ?? ''),
    ...(a.scope_type ? { scope_type: a.scope_type } : {}),
    action_configurations: (a.action_configurations || []).map((ac: any) => ({
      action_type: ac.action_type,
      ...(ac.target ? { target: ac.target } : {}),
    })),
  }
}

function Modal({ title, onClose, children }: { title: string; onClose: () => void; children: ReactNode }) {
  return (
    <div className="fixed inset-0 z-50 flex items-center justify-center bg-black/40 p-4" onClick={onClose}>
      <div
        className="w-full max-w-md rounded-lg bg-white dark:bg-gray-800 shadow-xl border border-gray-200 dark:border-gray-700"
        onClick={(e) => e.stopPropagation()}
      >
        <div className="flex items-center justify-between border-b border-gray-200 dark:border-gray-700 px-4 py-3">
          <h3 className="text-sm font-semibold text-db-navy-900 dark:text-gray-100">{title}</h3>
          <button onClick={onClose} aria-label="Close"><X className="w-4 h-4 text-gray-500" /></button>
        </div>
        <div className="p-4">{children}</div>
      </div>
    </div>
  )
}

function BudgetFormModal({
  mode, row, onClose, onDone, onError,
}: {
  mode: 'create' | 'edit'
  row?: BudgetRow
  onClose: () => void
  onDone: (msg: string) => void
  onError: (msg: string) => void
}) {
  const create = useCreateBudget()
  const update = useUpdateBudget()
  const [name, setName] = useState(row?.display_name ?? '')
  const [amount, setAmount] = useState(row?.max_threshold_usd ? String(row.max_threshold_usd) : '')
  const [action, setAction] = useState<'alert' | 'block'>(row?.enforce ? 'block' : 'alert')
  const [email, setEmail] = useState('')
  const [filterMode, setFilterMode] = useState<'account' | 'tag'>('account')
  const [tagKey, setTagKey] = useState('')
  const [tagValues, setTagValues] = useState('')
  // Edit preserves the budget's existing filter + any extra alert configs.
  const [rawLoading, setRawLoading] = useState(mode === 'edit')
  const [raw, setRaw] = useState<any>(null)
  const [busy, setBusy] = useState(false)

  useEffect(() => {
    if (mode !== 'edit' || !row) return
    let alive = true
    fetchBudgetRaw(row.budget_id)
      .then((r) => { if (alive) { setRaw(r); const a0 = (r?.alert_configurations || [])[0]; const ac = (a0?.action_configurations || [])[0]; if (ac?.target) setEmail(ac.target) } })
      .catch(() => { if (alive) onError('Could not load the budget for editing.') })
      .finally(() => { if (alive) setRawLoading(false) })
    return () => { alive = false }
  }, [mode, row]) // eslint-disable-line react-hooks/exhaustive-deps

  const submit = async () => {
    const amt = parseFloat(amount)
    if (!name.trim()) return onError('Name is required.')
    if (!(amt > 0)) return onError('Cap must be a positive number.')
    if (action === 'alert' && !email.trim()) return onError('An alert email is required for alert-only budgets.')

    const primary = {
      time_period: 'MONTH',
      trigger_type: 'CUMULATIVE_SPENDING_EXCEEDED',
      quantity_type: 'LIST_PRICE_DOLLARS_USD',
      quantity_threshold: String(amt),
      action_configurations: [
        action === 'block'
          ? { action_type: 'BLOCK_USAGE' }
          : { action_type: 'EMAIL_NOTIFICATION', target: email.trim() },
      ],
    }

    let payload: BudgetWritePayload
    if (mode === 'edit' && raw) {
      // Rebuild the first alert from the form; keep the rest + the original filter.
      const rest = (raw.alert_configurations || []).slice(1).map(sanitizeAlert)
      payload = {
        display_name: name.trim(),
        alert_configurations: [primary, ...rest],
        filter: raw.filter || {},
      }
    } else {
      const filter =
        filterMode === 'tag' && tagKey.trim()
          ? { tags: [{ key: tagKey.trim(), value: { operator: 'IN', values: tagValues.split(',').map((s) => s.trim()).filter(Boolean) } }] }
          : {}
      payload = { display_name: name.trim(), alert_configurations: [primary], filter }
    }

    setBusy(true)
    try {
      if (mode === 'edit' && row) {
        await update.mutateAsync({ budgetId: row.budget_id, body: payload })
        onDone(`Budget "${payload.display_name}" updated.`)
      } else {
        await create.mutateAsync(payload)
        onDone(`Budget "${payload.display_name}" created.`)
      }
    } catch (e) {
      onError(errText(e))
    } finally {
      setBusy(false)
    }
  }

  const multiAlert = (raw?.alert_configurations?.length ?? 0) > 1
  const inputCls =
    'w-full rounded-md border border-gray-300 dark:border-gray-600 bg-white dark:bg-gray-900 px-3 py-2 text-sm focus:outline-none focus:ring-1 focus:ring-blue-500'

  return (
    <Modal title={mode === 'edit' ? 'Edit budget' : 'New budget'} onClose={onClose}>
      {rawLoading ? (
        <div className="py-8 text-center text-sm text-gray-400">Loading budget…</div>
      ) : (
        <div className="space-y-4">
          <div>
            <label className="block text-xs font-medium text-gray-600 dark:text-gray-400 mb-1">Name</label>
            <input className={inputCls} value={name} onChange={(e) => setName(e.target.value)} placeholder="e.g. team-ai-monthly" />
          </div>
          <div>
            <label className="block text-xs font-medium text-gray-600 dark:text-gray-400 mb-1">Monthly cap (USD)</label>
            <input className={inputCls} type="number" min="0" step="1" value={amount} onChange={(e) => setAmount(e.target.value)} placeholder="1000" />
          </div>
          <div>
            <label className="block text-xs font-medium text-gray-600 dark:text-gray-400 mb-1">On reaching cap</label>
            <div className="flex gap-4 text-sm">
              <label className="inline-flex items-center gap-1.5">
                <input type="radio" checked={action === 'alert'} onChange={() => setAction('alert')} /> Alert (email)
              </label>
              <label className="inline-flex items-center gap-1.5">
                <input type="radio" checked={action === 'block'} onChange={() => setAction('block')} /> Block usage (hard cap)
              </label>
            </div>
          </div>
          {action === 'alert' && (
            <div>
              <label className="block text-xs font-medium text-gray-600 dark:text-gray-400 mb-1">Alert email</label>
              <input className={inputCls} value={email} onChange={(e) => setEmail(e.target.value)} placeholder="team@company.com" />
            </div>
          )}
          {mode === 'create' && (
            <div>
              <label className="block text-xs font-medium text-gray-600 dark:text-gray-400 mb-1">Scope</label>
              <div className="flex gap-4 text-sm mb-2">
                <label className="inline-flex items-center gap-1.5">
                  <input type="radio" checked={filterMode === 'account'} onChange={() => setFilterMode('account')} /> Account-wide
                </label>
                <label className="inline-flex items-center gap-1.5">
                  <input type="radio" checked={filterMode === 'tag'} onChange={() => setFilterMode('tag')} /> By tag
                </label>
              </div>
              {filterMode === 'tag' && (
                <div className="grid grid-cols-2 gap-2">
                  <input className={inputCls} value={tagKey} onChange={(e) => setTagKey(e.target.value)} placeholder="tag key (e.g. team)" />
                  <input className={inputCls} value={tagValues} onChange={(e) => setTagValues(e.target.value)} placeholder="values, comma-sep" />
                </div>
              )}
            </div>
          )}
          {mode === 'edit' && (
            <p className="text-[11px] text-gray-400 dark:text-gray-500">
              The budget's existing filter{multiAlert ? ' and additional alert thresholds are' : ' is'} preserved.
              Manage advanced filters in the account console.
            </p>
          )}
          <div className="flex justify-end gap-2 pt-1">
            <Button variant="outline" size="sm" onClick={onClose} disabled={busy}>Cancel</Button>
            <Button size="sm" onClick={submit} disabled={busy}>
              {busy ? 'Saving…' : mode === 'edit' ? 'Save changes' : 'Create budget'}
            </Button>
          </div>
        </div>
      )}
    </Modal>
  )
}

function BudgetDeleteConfirm({
  row, onClose, onDone, onError,
}: {
  row: BudgetRow
  onClose: () => void
  onDone: (msg: string) => void
  onError: (msg: string) => void
}) {
  const del = useDeleteBudget()
  const [busy, setBusy] = useState(false)
  const label = row.display_name || row.budget_id
  const submit = async () => {
    setBusy(true)
    try {
      await del.mutateAsync(row.budget_id)
      onDone(`Budget "${label}" deleted.`)
    } catch (e) {
      onError(errText(e))
    } finally {
      setBusy(false)
    }
  }
  return (
    <Modal title="Delete budget" onClose={onClose}>
      <div className="space-y-4">
        <div className="flex items-start gap-2 text-sm text-gray-700 dark:text-gray-300">
          <ShieldAlert className="w-5 h-5 text-red-500 mt-0.5 flex-shrink-0" />
          <p>
            Delete <strong>{label}</strong>? This removes the budget from the Databricks account
            and cannot be undone. Any hard-cap enforcement it applies will stop.
          </p>
        </div>
        <div className="flex justify-end gap-2">
          <Button variant="outline" size="sm" onClick={onClose} disabled={busy}>Cancel</Button>
          <Button size="sm" className="bg-red-600 hover:bg-red-700" onClick={submit} disabled={busy}>
            {busy ? 'Deleting…' : 'Delete budget'}
          </Button>
        </div>
      </div>
    </Modal>
  )
}

/* ── Model Services (v3 UC securables + UC grants, OBO/UC-enforced) ── */

const SERVICE_TYPE_LABEL: Record<string, string> = {
  MODEL_SERVICE: 'Model',
  MCP_SERVICE: 'MCP',
  MODEL_PROVIDER_SERVICE: 'Provider',
  AGENT_SERVICE: 'Agent',
}

/** "300 req/min" · "user default: 8 req/min, 10k tok/min" — readable rate-limit summary. */
function fmtRateLimit(rl: { key?: string; principal?: string; renewal_period?: string; requests?: string | number; tokens?: string | number }): string {
  const scope = rl.principal
    ? rl.principal
    : (rl.key || '').includes('USER_DEFAULT') ? 'per user' : (rl.key || '').includes('SERVICE') ? 'service' : (rl.key || '').replace('RATE_LIMIT_KEY_', '').toLowerCase()
  const per = (rl.renewal_period || '').replace('RATE_LIMIT_RENEWAL_PERIOD_', '').toLowerCase() || 'minute'
  const parts: string[] = []
  if (rl.requests !== undefined && rl.requests !== null && rl.requests !== '') parts.push(`${Number(rl.requests).toLocaleString()} req`)
  if (rl.tokens !== undefined && rl.tokens !== null && rl.tokens !== '') parts.push(`${Number(rl.tokens).toLocaleString()} tok`)
  const blocked = parts.length > 0 && [rl.requests, rl.tokens].every((v) => v === undefined || v === null || v === '' || Number(v) === 0)
  return `${scope}: ${blocked ? 'blocked (0)' : `${parts.join(', ')}/${per}`}`
}

function ServiceDetail({ s }: { s: GatewayService }) {
  return (
    <div className="grid grid-cols-1 md:grid-cols-3 gap-4 px-4 py-3 text-xs">
      <div className="space-y-1.5">
        <div className="font-medium text-gray-700 dark:text-gray-300">Configuration</div>
        {s.comment && <div className="text-gray-500 dark:text-gray-400 line-clamp-3" title={s.comment}>{s.comment}</div>}
        {s.destinations.length > 0 && <div><span className="text-gray-400">Routes to:</span> {s.destinations.join(', ')}</div>}
        {s.provider_type && <div><span className="text-gray-400">Provider:</span> {s.provider_type}</div>}
        {s.source_connection && <div><span className="text-gray-400">Connection:</span> {s.source_connection}</div>}
        {s.supported_api_types.length > 0 && <div><span className="text-gray-400">APIs:</span> {s.supported_api_types.join(', ')}</div>}
        <div>
          <span className="text-gray-400">Inference table:</span>{' '}
          {s.inference_table ? <span className="font-mono">{s.inference_table}{s.inference_table_enabled === false ? ' (disabled)' : ''}</span> : 'not configured'}
        </div>
        {!s.in_inventory && <div className="text-amber-600 dark:text-amber-400">Seen in traffic only — the discovery identity can't list this service, so its config isn't visible.</div>}
      </div>
      <div className="space-y-1.5">
        <div className="font-medium text-gray-700 dark:text-gray-300">Rate limits</div>
        {s.rate_limits.length === 0
          ? <div className="text-gray-400 dark:text-gray-500">None configured</div>
          : s.rate_limits.map((rl, i) => <div key={i}>{fmtRateLimit(rl)}</div>)}
      </div>
      <div className="space-y-1.5">
        <div className="font-medium text-gray-700 dark:text-gray-300">Access</div>
        {s.in_inventory && s.service_type
          ? <AccessPanel kind={s.service_type.toLowerCase() as GrantKind} name={s.full_name} />
          : <div className="text-gray-400 dark:text-gray-500">—</div>}
      </div>
    </div>
  )
}

function ServicesSection() {
  const { data, isLoading } = useGatewayServices()
  const services = data?.services ?? []
  const totals = data?.totals ?? {}
  const trafficVisible = data?.traffic_visible !== false
  const [expanded, setExpanded] = useState<string | null>(null)
  const [page, setPage] = useState(0)
  const [pageSize, setPageSize] = useState(15)
  const [q, setQ] = useState('')
  const [type, setType] = useState<string>('all')
  const { sort, toggle } = useSort<string>('request_count', 'desc')

  const filtered = useMemo(() => {
    const n = q.trim().toLowerCase()
    return services.filter((s) =>
      (type === 'all' || s.service_type === type) &&
      (!n || s.full_name.toLowerCase().includes(n) || (s.owner || '').toLowerCase().includes(n)))
  }, [services, q, type])
  const sorted = useMemo(() => sortRows(filtered, sort, (s: GatewayService, k) => {
    if (k === 'full_name' || k === 'owner' || k === 'service_type') return String((s as any)[k] || '').toLowerCase()
    if (k === 'rate_limits') return s.rate_limits.length
    return Number((s as any)[k] ?? -1)
  }), [filtered, sort])
  const paged = sorted.slice(page * pageSize, (page + 1) * pageSize)
  const byType = totals.by_type || {}

  return (
    <div className="space-y-6">
      <div className="grid grid-cols-2 md:grid-cols-3 lg:grid-cols-6 gap-3">
        <KpiCard title="Services" value={totals.services ?? 0} format="number" />
        <KpiCard title="Model / MCP" value={`${byType.MODEL_SERVICE ?? 0} / ${byType.MCP_SERVICE ?? 0}`} />
        <KpiCard title="Provider / Agent" value={`${byType.MODEL_PROVIDER_SERVICE ?? 0} / ${byType.AGENT_SERVICE ?? 0}`} />
        <KpiCard title="With Traffic (7d)" value={trafficVisible ? (totals.with_traffic ?? 0) : '—'} format={trafficVisible ? 'number' : undefined} />
        <KpiCard title="Rate-Limited" value={totals.with_rate_limits ?? 0} format="number" />
        <KpiCard title="Throttled (7d)" value={trafficVisible ? (totals.throttled ?? 0) : '—'} format={trafficVisible ? 'number' : undefined} />
      </div>
      <Card>
        <CardHeader>
          <CardTitle className="text-base flex items-center gap-2">
            <Layers className="w-4 h-4 text-db-red" />
            Unity Gateway Services
            <span className="group relative inline-flex">
              <Info className="w-3.5 h-3.5 text-gray-400 cursor-help" tabIndex={0} />
              <span role="tooltip" className="pointer-events-none absolute left-0 top-full z-50 mt-1.5 hidden w-80 rounded-lg border border-gray-200 bg-white p-3 text-left text-[11px] font-normal leading-relaxed text-gray-600 shadow-lg group-hover:block group-focus-within:block dark:border-gray-700 dark:bg-gray-800 dark:text-gray-300">
                Every Unity Gateway service in Unity Catalog — model, MCP, model-provider and agent services —
                with its owner, rate limits, inference table and routing (discovered by the workflow), plus
                7-day traffic from <code>system.ai_gateway.usage</code>. Expand a service to see and change who can use it (as you).
              </span>
            </span>
            {data?.as_of && <span className="ml-auto text-[10px] font-normal text-gray-400 dark:text-gray-500">as of {formatAsOf(data.as_of)}</span>}
          </CardTitle>
          {!trafficVisible && <p className="text-[11px] text-amber-600 dark:text-amber-400">Traffic columns are account-wide, so they're only shown to account admins.</p>}
        </CardHeader>
        <CardContent>
          {isLoading ? (
            <div className="py-12 text-center text-gray-400 dark:text-gray-500">Loading…</div>
          ) : services.length === 0 ? (
            <div className="py-12 text-center text-gray-400 dark:text-gray-500">
              No Unity Gateway services discovered yet — the discovery workflow hasn't synced the services inventory, or its identity can't list UC services.
            </div>
          ) : (
            <>
              <div className="flex flex-wrap items-center gap-2 mb-3">
                <div className="relative max-w-xs flex-1">
                  <Search className="absolute left-2.5 top-1/2 -translate-y-1/2 w-4 h-4 text-gray-400 pointer-events-none" />
                  <input type="text" placeholder="Search services or owners…" value={q} onChange={(e) => { setQ(e.target.value); setPage(0) }} className="pl-8 pr-3 py-1.5 border border-gray-300 dark:border-gray-600 rounded-lg text-sm bg-white dark:bg-gray-800 dark:text-gray-200 w-full" />
                </div>
                <div className="flex gap-1">
                  {['all', 'MODEL_SERVICE', 'MCP_SERVICE', 'MODEL_PROVIDER_SERVICE', 'AGENT_SERVICE'].map((t) => (
                    <button key={t} onClick={() => { setType(t); setPage(0) }}
                      className={`px-2.5 py-1 rounded-md text-xs font-medium ${type === t ? 'bg-gray-900 text-white dark:bg-gray-100 dark:text-gray-900' : 'text-gray-500 hover:bg-gray-100 dark:text-gray-400 dark:hover:bg-gray-800'}`}>
                      {t === 'all' ? 'All' : SERVICE_TYPE_LABEL[t]}{t !== 'all' ? ` ${byType[t] ?? 0}` : ''}
                    </button>
                  ))}
                </div>
              </div>
              <div className="overflow-x-auto">
                <table className="w-full text-sm">
                  <thead className="border-b dark:border-gray-700">
                    <tr>
                      <SortableHeader label="Service" sortKey="full_name" current={sort} onToggle={toggle} />
                      <SortableHeader label="Type" sortKey="service_type" current={sort} onToggle={toggle} />
                      <SortableHeader label="Owner" sortKey="owner" current={sort} onToggle={toggle} />
                      <SortableHeader label="Requests (7d)" sortKey="request_count" current={sort} onToggle={toggle} align="right" />
                      <SortableHeader label="Users" sortKey="unique_users" current={sort} onToggle={toggle} align="right" />
                      <SortableHeader label="Error %" sortKey="error_rate" current={sort} onToggle={toggle} align="right" />
                      <SortableHeader label="429s" sortKey="throttled_count" current={sort} onToggle={toggle} align="right" />
                      <SortableHeader label="p95" sortKey="p95_latency_ms" current={sort} onToggle={toggle} align="right" />
                      <SortableHeader label="Limits" sortKey="rate_limits" current={sort} onToggle={toggle} align="right" />
                    </tr>
                  </thead>
                  <tbody>
                    {paged.map((s) => {
                      const key = `${s.service_type}:${s.full_name}`
                      const open = expanded === key
                      const num = (v: number | null, f: (x: number) => string = (x) => x.toLocaleString()) => (v === null || v === undefined ? '—' : f(v))
                      return (
                        <Fragment key={key}>
                          <tr className="border-b border-gray-100 dark:border-gray-700/50 hover:bg-gray-50 dark:hover:bg-gray-800/50 cursor-pointer" onClick={() => setExpanded(open ? null : key)}>
                            <td className="py-2 px-2 font-mono text-xs truncate max-w-[300px]" title={s.full_name}>
                              <span className="inline-flex items-center gap-1">
                                {open ? <ChevronDown className="w-3 h-3" /> : <ChevronRight className="w-3 h-3" />}
                                {s.full_name}
                              </span>
                            </td>
                            <td className="py-2 px-2"><Badge variant="default" className="text-[10px]">{SERVICE_TYPE_LABEL[s.service_type || ''] || s.service_type || '—'}</Badge></td>
                            <td className="py-2 px-2 text-gray-500 dark:text-gray-400 truncate max-w-[180px]" title={s.owner}>{s.owner || '—'}</td>
                            <td className="py-2 px-2 text-right tabular-nums">{num(s.request_count)}</td>
                            <td className="py-2 px-2 text-right tabular-nums">{num(s.unique_users)}</td>
                            <td className={`py-2 px-2 text-right tabular-nums ${(s.error_rate ?? 0) >= 5 ? 'text-red-600 dark:text-red-400' : ''}`}>{num(s.error_rate, (x) => `${x.toFixed(1)}%`)}</td>
                            <td className={`py-2 px-2 text-right tabular-nums ${(s.throttled_count ?? 0) > 0 ? 'text-amber-600 dark:text-amber-400' : ''}`}>{num(s.throttled_count)}</td>
                            <td className="py-2 px-2 text-right tabular-nums">{num(s.p95_latency_ms, (x) => `${x.toLocaleString()} ms`)}</td>
                            <td className="py-2 px-2 text-right tabular-nums">{s.rate_limits.length || '—'}</td>
                          </tr>
                          {open && (
                            <tr className="bg-gray-50/60 dark:bg-gray-800/30">
                              <td colSpan={9}><ServiceDetail s={s} /></td>
                            </tr>
                          )}
                        </Fragment>
                      )
                    })}
                  </tbody>
                </table>
              </div>
              <TablePagination page={page} totalItems={sorted.length} pageSize={pageSize} onPageChange={setPage} onPageSizeChange={setPageSize} />
            </>
          )}
        </CardContent>
      </Card>
    </div>
  )
}

/* ── Endpoints Inventory (account-wide, read-only) ─────────────── */

function EndpointInventorySection() {
  const { data, isLoading } = useEndpointInventory()
  const endpoints = data?.endpoints ?? []
  const totals = data?.totals ?? {}
  const hasData = endpoints.length > 0

  const [page, setPage] = useState(0)
  const [pageSize, setPageSize] = useState(20)
  const [q, setQ] = useState('')
  const { sort, toggle } = useSort<string>('change_time')

  const filtered = useMemo(() => {
    const needle = q.trim().toLowerCase()
    if (!needle) return endpoints
    return endpoints.filter((e) =>
      [e.endpoint_name, e.entity_name, e.workspace_id, e.created_by, e.entity_type, e.provider]
        .some((v) => (v || '').toLowerCase().includes(needle)),
    )
  }, [endpoints, q])

  const sorted = useMemo(
    () => sortRows(filtered, sort, (e: (typeof endpoints)[number], k) => (e as any)[k]),
    [filtered, sort],
  )
  const paged = sorted.slice(page * pageSize, (page + 1) * pageSize)

  const typeVariant = (t: string): 'info' | 'warning' | 'success' | 'default' =>
    t === 'FOUNDATION_MODEL' ? 'info' : t === 'EXTERNAL_MODEL' ? 'warning' : t === 'CUSTOM_MODEL' ? 'success' : 'default'

  return (
    <div className="space-y-4">
      <Card>
        <CardHeader>
          <CardTitle className="text-base flex items-center gap-2">
            <Server className="w-4 h-4 text-db-red" />
            Account-wide Endpoints
            <span className="group relative inline-flex">
              <Info className="w-3.5 h-3.5 text-gray-400 cursor-help" tabIndex={0} />
              <span
                role="tooltip"
                className="pointer-events-none absolute left-0 top-full z-50 mt-1.5 hidden w-80 rounded-lg border border-gray-200 bg-white p-3 text-left text-[11px] font-normal leading-relaxed text-gray-600 shadow-lg group-hover:block group-focus-within:block dark:border-gray-700 dark:bg-gray-800 dark:text-gray-300"
              >
                Every served entity across all workspaces in the metastore, from{' '}
                <code>system.serving.served_entities</code>. <strong>Read-only</strong> — live
                management (permissions, gateway config) is per-workspace via the Serving API; the
                other tabs act on this workspace only.
              </span>
            </span>
            {data?.as_of && (
              <span className="ml-auto text-[10px] font-normal text-gray-400 dark:text-gray-500">as of {formatAsOf(data.as_of)}</span>
            )}
          </CardTitle>
        </CardHeader>
        <CardContent>
          {isLoading ? (
            <div className="py-12 text-center text-gray-400 dark:text-gray-500">Loading…</div>
          ) : !hasData ? (
            <div className="py-12 text-center text-gray-400 dark:text-gray-500">
              No endpoint inventory yet — the discovery workflow hasn't synced{' '}
              <code>system.serving.served_entities</code>, or it isn't readable at the discovery scope.
            </div>
          ) : (
            <>
              <div className="grid grid-cols-2 md:grid-cols-5 gap-3 mb-5">
                <KpiCard title="Served Entities" value={totals.served_entity_count ?? 0} />
                <KpiCard title="Endpoints" value={totals.endpoint_count ?? 0} />
                <KpiCard title="Workspaces" value={totals.workspace_count ?? 0} />
                <KpiCard title="Foundation" value={totals.foundation_count ?? 0} />
                <KpiCard title="Custom / External" value={`${totals.custom_count ?? 0} / ${totals.external_count ?? 0}`} />
              </div>
              <div className="relative mb-3 max-w-xs">
                <Search className="absolute left-2.5 top-1/2 -translate-y-1/2 w-4 h-4 text-gray-400 pointer-events-none" />
                <input
                  type="text"
                  placeholder="Search endpoints…"
                  value={q}
                  onChange={(e) => { setQ(e.target.value); setPage(0) }}
                  className="pl-8 pr-3 py-1.5 border border-gray-300 dark:border-gray-600 rounded-lg text-sm bg-white dark:bg-gray-800 dark:text-gray-200 w-full"
                />
              </div>
              <div className="overflow-x-auto">
                <table className="w-full text-sm">
                  <thead className="border-b border-gray-200 dark:border-gray-700">
                    <tr>
                      <SortableHeader label="Endpoint" sortKey="endpoint_name" current={sort} onToggle={toggle} />
                      <SortableHeader label="Workspace" sortKey="workspace_id" current={sort} onToggle={toggle} />
                      <SortableHeader label="Type" sortKey="entity_type" current={sort} onToggle={toggle} />
                      <SortableHeader label="Model" sortKey="entity_name" current={sort} onToggle={toggle} />
                      <SortableHeader label="Creator" sortKey="created_by" current={sort} onToggle={toggle} />
                      <SortableHeader label="Changed" sortKey="change_time" current={sort} onToggle={toggle} align="right" />
                    </tr>
                  </thead>
                  <tbody>
                    {paged.map((e, i) => (
                      <tr
                        key={`${e.endpoint_name}-${e.entity_name}-${i}`}
                        className="border-b border-gray-100 dark:border-gray-700/50 last:border-0 hover:bg-gray-50 dark:hover:bg-gray-800/50"
                      >
                        <td className="py-2 px-2 font-medium">{e.endpoint_name}</td>
                        <td className="py-2 px-2 text-gray-500 dark:text-gray-400 tabular-nums">{e.workspace_id}</td>
                        <td className="py-2 px-2"><Badge variant={typeVariant(e.entity_type)} className="text-xs">{e.entity_type || '—'}</Badge></td>
                        <td className="py-2 px-2 text-gray-600 dark:text-gray-300">{e.provider ? `${e.provider}: ${e.entity_name}` : e.entity_name || '—'}</td>
                        <td className="py-2 px-2 text-gray-500 dark:text-gray-400 max-w-[12rem] truncate" title={e.created_by}>{e.created_by || '—'}</td>
                        <td className="text-right py-2 px-2 text-gray-500 dark:text-gray-400 whitespace-nowrap">{e.change_time ? formatAsOf(e.change_time) : '—'}</td>
                      </tr>
                    ))}
                  </tbody>
                </table>
              </div>
              <TablePagination page={page} totalItems={sorted.length} pageSize={pageSize} onPageChange={setPage} onPageSizeChange={setPageSize} />
            </>
          )}
        </CardContent>
      </Card>
    </div>
  )
}

/* ── Usage explorer (filterable: date range / workspace / service tag) ── */

const isoDay = (d: Date) => d.toISOString().slice(0, 10)
const fmtInt = (v: number | null | undefined) => (v === null || v === undefined ? '—' : Math.round(v).toLocaleString())
const fmtCompact = (v: number | null | undefined) => {
  if (v === null || v === undefined) return '—'
  const a = Math.abs(v)
  if (a >= 1e9) return `${(v / 1e9).toFixed(1)}B`
  if (a >= 1e6) return `${(v / 1e6).toFixed(1)}M`
  if (a >= 1e3) return `${(v / 1e3).toFixed(1)}K`
  return String(Math.round(v))
}
const fmtUsd = (v: number | null | undefined) =>
  v === null || v === undefined ? '—' : v >= 1000 ? `$${(v / 1000).toFixed(1)}k` : `$${v.toFixed(2)}`

const EXPLORER_DIM_LABELS: Record<string, { title: string; labels?: Record<string, string> }> = {
  service_type: { title: 'Service Type', labels: { MODEL_SERVICE: 'Model', MCP_SERVICE: 'MCP', MODEL_PROVIDER_SERVICE: 'Provider', '': 'Untyped' } },
  destination_model: { title: 'Model' },
  model_creator: { title: 'Model Creator', labels: { unknown: 'No model (MCP)' } },
  source: { title: 'Traffic Source', labels: { AI_QUERY: 'ai_query (SQL)', EXTERNAL_CLIENT: 'External client', DATABRICKS_APPS: 'Databricks Apps', GENIE_CODE: 'Genie Code', GENIE_ONE: 'Genie One', GUARDRAIL: 'Guardrail check', MANAGED_AGENT: 'Managed agent', AI_PLAYGROUND: 'Playground' } },
  requester_type: { title: 'Requester Type' },
  auth_mode: { title: 'Auth Method', labels: { PAT: 'Personal access token', OAUTH: 'OAuth', '': 'Not reported' } },
  api_type: { title: 'API Type' },
  workspace_id: { title: 'Workspace' },
}

function ExplorerBreakdown({ dim, rows }: { dim: string; rows: ExplorerBreakdownRow[] }) {
  const meta = EXPLORER_DIM_LABELS[dim] || { title: dim }
  const total = rows.reduce((t, r) => t + r.requests, 0)
  return (
    <Card>
      <CardHeader><CardTitle className="text-sm">{meta.title}</CardTitle></CardHeader>
      <CardContent className="space-y-1.5">
        {rows.length === 0 && <div className="text-xs text-gray-400 dark:text-gray-500">No data</div>}
        {rows.slice(0, 8).map((r) => {
          const pct = total ? (r.requests / total) * 100 : 0
          const label = meta.labels?.[r.key] ?? (r.key === '' ? 'Unknown' : r.key)
          return (
            <div key={r.key} className="text-xs">
              <div className="flex justify-between gap-2">
                <span className="truncate" title={r.key}>{label}</span>
                <span className="tabular-nums text-gray-500 dark:text-gray-400">{fmtCompact(r.requests)} · {pct.toFixed(1)}%</span>
              </div>
              <div className="h-1.5 rounded bg-gray-100 dark:bg-gray-800 mt-0.5">
                <div className="h-1.5 rounded bg-db-red/70" style={{ width: `${Math.max(pct, 1)}%` }} />
              </div>
            </div>
          )
        })}
      </CardContent>
    </Card>
  )
}

function UsageExplorerSection() {
  const today = new Date()
  const [start, setStart] = useState(isoDay(new Date(today.getTime() - 7 * 864e5)))
  const [end, setEnd] = useState(isoDay(today))
  const [wsIds, setWsIds] = useState<string[]>([])
  const [tagKey, setTagKey] = useState('')
  const [tagValue, setTagValue] = useState('')
  const { data, isLoading, isFetching } = useUsageExplorer({ start_date: start, end_date: end, workspace_ids: wsIds, tag_key: tagKey, tag_value: tagValue })
  const { data: wsDir } = useWorkspaceDirectory()
  const minDay = isoDay(new Date(today.getTime() - 30 * 864e5))
  const t = data?.totals ?? {}
  const tagKeys = data?.options.tag_keys ?? {}
  const trend = (data?.trend ?? []).map((r) => ({ timestamp: r.usage_date, value: r.requests, errors: r.errors }))
  const inputCls = 'text-xs border border-gray-300 dark:border-gray-600 rounded-md px-2.5 py-1.5 bg-white dark:bg-gray-800 dark:text-gray-200'

  return (
    <div className="space-y-4">
      <Card>
        <CardHeader>
          <CardTitle className="text-base flex items-center gap-2">
            Usage Explorer
            <span className="group relative inline-flex">
              <Info className="w-3.5 h-3.5 text-gray-400 cursor-help" tabIndex={0} />
              <span role="tooltip" className="pointer-events-none absolute left-0 top-full z-50 mt-1.5 hidden w-80 rounded-lg border border-gray-200 bg-white p-3 text-left text-[11px] font-normal leading-relaxed text-gray-600 shadow-lg group-hover:block group-focus-within:block dark:border-gray-700 dark:bg-gray-800 dark:text-gray-300">
                Daily Unity Gateway usage from <code>system.ai_gateway.usage</code> (last 30 days), filterable by date,
                workspace and service tag. Workspace admins see only their own workspaces.
              </span>
            </span>
            {isFetching && !isLoading && <span className="text-[10px] font-normal text-gray-400">updating…</span>}
          </CardTitle>
          <div className="flex flex-wrap items-center gap-2 pt-2">
            <label className="text-xs text-gray-500 dark:text-gray-400">From</label>
            <input type="date" className={inputCls} value={start} min={minDay} max={end} onChange={(e) => setStart(e.target.value)} />
            <label className="text-xs text-gray-500 dark:text-gray-400">to</label>
            <input type="date" className={inputCls} value={end} min={start} max={isoDay(today)} onChange={(e) => setEnd(e.target.value)} />
            <WorkspaceSelect
              multiple values={wsIds} onChangeMulti={setWsIds} allValue="" allLabel="All workspaces"
              options={(data?.options.workspaces ?? []).map((id) => workspaceOption(id, wsDir))}
              className={inputCls}
            />
            <select className={inputCls} value={tagKey} onChange={(e) => { setTagKey(e.target.value); setTagValue('') }}>
              <option value="">Any service tag</option>
              {Object.keys(tagKeys).sort().map((k) => <option key={k} value={k}>{k}</option>)}
            </select>
            {tagKey && (
              <select className={inputCls} value={tagValue} onChange={(e) => setTagValue(e.target.value)}>
                <option value="">Any value</option>
                {(tagKeys[tagKey] || []).map((v) => <option key={v} value={v}>{v}</option>)}
              </select>
            )}
          </div>
        </CardHeader>
        <CardContent>
          {isLoading ? (
            <div className="py-10 text-center text-gray-400 dark:text-gray-500">Loading…</div>
          ) : !t.requests ? (
            <div className="py-10 text-center text-gray-400 dark:text-gray-500">
              No Unity Gateway traffic for these filters{data?.scoped ? ' in the workspaces you administer' : ''}.
            </div>
          ) : (
            <div className="space-y-4">
              <div className="grid grid-cols-2 md:grid-cols-3 lg:grid-cols-6 gap-3">
                <KpiCard title="Requests" value={fmtCompact(t.requests)} />
                <KpiCard title="Error Rate" value={t.error_rate == null ? '—' : `${t.error_rate.toFixed(2)}%`} />
                <KpiCard title="Rate-Limited (429)" value={fmtCompact(t.throttled)} />
                <KpiCard title="Input Tokens" value={fmtCompact(t.input_tokens)} />
                <KpiCard title="Output Tokens" value={fmtCompact(t.output_tokens)} />
                <KpiCard title="Cached Share" value={t.cache_share == null ? '—' : `${t.cache_share}%`} />
              </div>
              <LineChart data={trend} name="Requests" series={{ errors: 'Errors' }} color={DB_CHART.primary} height={220} />
            </div>
          )}
        </CardContent>
      </Card>
      {!!t.requests && (
        <>
          <div className="grid grid-cols-1 md:grid-cols-2 lg:grid-cols-4 gap-4">
            {Object.keys(EXPLORER_DIM_LABELS).map((dim) => (
              <ExplorerBreakdown key={dim} dim={dim} rows={data?.breakdowns[dim] ?? []} />
            ))}
          </div>
          {data?.by_creator && (
            <ModelCreatorCard totals={data.by_creator.totals} trend={data.by_creator.trend} />
          )}
          <Card>
            <CardHeader><CardTitle className="text-sm">Top Services</CardTitle></CardHeader>
            <CardContent>
              <table className="w-full text-sm">
                <thead className="border-b dark:border-gray-700 text-left text-xs text-gray-500 dark:text-gray-400">
                  <tr><th className="py-2 px-2">Service</th><th className="py-2 px-2">Type</th><th className="py-2 px-2 text-right">Requests</th><th className="py-2 px-2 text-right">Tokens</th><th className="py-2 px-2 text-right">Error %</th></tr>
                </thead>
                <tbody>
                  {(data?.top_services ?? []).map((r) => (
                    <tr key={r.service_name} className="border-b border-gray-100 dark:border-gray-700/50">
                      <td className="py-1.5 px-2 font-mono text-xs truncate max-w-[340px]" title={r.service_name}>{r.service_name}</td>
                      <td className="py-1.5 px-2 text-xs">{SERVICE_TYPE_LABEL[r.service_type || ''] || r.service_type || '—'}</td>
                      <td className="py-1.5 px-2 text-right tabular-nums">{fmtInt(r.requests)}</td>
                      <td className="py-1.5 px-2 text-right tabular-nums">{fmtCompact(r.tokens)}</td>
                      <td className="py-1.5 px-2 text-right tabular-nums">{r.requests ? `${(r.errors * 100 / r.requests).toFixed(1)}%` : '—'}</td>
                    </tr>
                  ))}
                </tbody>
              </table>
            </CardContent>
          </Card>
        </>
      )}
      <DailyActivityCard />
      <div className="text-[11px] text-gray-400 dark:text-gray-500 px-1">
        Below: all gateway traffic over the last 7 days (not affected by the filters above) — latency percentiles, routing and guardrail coverage.
      </div>
    </div>
  )
}

function DailyActivityCard() {
  const { data } = useDailyActivity()
  if (!data || data.restricted || data.days.length === 0) return null
  const series = data.days.map((d) => ({ timestamp: d.usage_date, value: d.active_users, mcp: d.mcp_users, coding: d.coding_users }))
  return (
    <Card>
      <CardHeader>
        <CardTitle className="text-sm">Active Users (daily)</CardTitle>
        <p className="text-[11px] text-gray-400 dark:text-gray-500">Distinct gateway users per day, and those using MCP services or coding agents (last 30 days, all workspaces).</p>
      </CardHeader>
      <CardContent>
        <LineChart data={series} name="All users" series={{ mcp: 'MCP users', coding: 'Coding-agent users' }} color={DB_CHART.primary} height={220} />
      </CardContent>
    </Card>
  )
}

/* ── Coding agents (session_metadata) ──────────────────────────── */

function CodingAgentsTab() {
  const { data, isLoading } = useCodingSessions()
  const { data: uag } = useUnityUsage()
  const [page, setPage] = useState(0)
  const [pageSize, setPageSize] = useState(10)
  const { sort, toggle } = useSort<string>('est_cost_usd', 'desc')
  const sessions = data?.top_sessions ?? []
  const sorted = useMemo(() => sortRows(sessions, sort, (r: CodingSessionRow, k) =>
    typeof (r as any)[k] === 'number' ? (r as any)[k] : String((r as any)[k] || '').toLowerCase()), [sessions, sort])
  if (isLoading) return <div className="py-12 text-center text-gray-400 dark:text-gray-500">Loading…</div>
  if (data?.restricted) return <RestrictedNotice />
  if (!data || data.by_harness.length === 0) {
    return <Card><CardContent className="py-12 text-center text-gray-400 dark:text-gray-500">
      No coding-agent sessions in the last 30 days. Sessions appear when coding agents (Claude Code, Codex, …) run through Unity Gateway, e.g. via the <code>ug</code> CLI.
    </CardContent></Card>
  }
  const t = data.totals
  const trendSessions = data.trend.map((r) => ({ timestamp: r.usage_date, value: r.sessions }))
  const trendCost = data.trend.map((r) => ({ timestamp: r.usage_date, value: Math.round(r.est_cost_usd * 100) / 100 }))
  return (
    <div className="space-y-6">
      <div className="grid grid-cols-2 md:grid-cols-5 gap-3">
        <KpiCard title="Session-days (30d)" value={fmtCompact(t.session_days)} />
        <KpiCard title="Requests" value={fmtCompact(t.requests)} />
        <KpiCard title="Est. Spend" value={fmtUsd(t.est_cost_usd)} />
        <KpiCard title="Reasoning Tokens" value={fmtCompact(t.reasoning_tokens)} />
        <KpiCard title="Harnesses" value={t.harnesses ?? 0} format="number" />
      </div>
      <div className="grid grid-cols-1 lg:grid-cols-2 gap-6">
        <Card><CardHeader><CardTitle className="text-sm">Sessions per Day</CardTitle></CardHeader>
          <CardContent><LineChart data={trendSessions} name="Sessions" color={DB_CHART.primary} height={220} /></CardContent></Card>
        <Card><CardHeader><CardTitle className="text-sm">Estimated Spend per Day</CardTitle></CardHeader>
          <CardContent><LineChart data={trendCost} name="Est. $" color={DB_CHART.success} height={220} valueFormatter={(v) => `$${v}`} /></CardContent></Card>
      </div>
      <div className="grid grid-cols-1 lg:grid-cols-3 gap-6">
        <Card className="lg:col-span-2">
          <CardHeader><CardTitle className="text-sm">By Harness &amp; Surface</CardTitle></CardHeader>
          <CardContent>
            <table className="w-full text-sm">
              <thead className="border-b dark:border-gray-700 text-left text-xs text-gray-500 dark:text-gray-400">
                <tr><th className="py-2 px-2">Harness</th><th className="py-2 px-2">Surface</th><th className="py-2 px-2 text-right">Session-days</th><th className="py-2 px-2 text-right">Peak users/day</th><th className="py-2 px-2 text-right">Requests</th><th className="py-2 px-2 text-right">Est. $</th></tr>
              </thead>
              <tbody>
                {data.by_harness.slice(0, 15).map((h) => (
                  <tr key={`${h.coding_agent}|${h.surface}`} className="border-b border-gray-100 dark:border-gray-700/50">
                    <td className="py-1.5 px-2">{h.coding_agent}</td>
                    <td className="py-1.5 px-2 text-xs text-gray-500 dark:text-gray-400 truncate max-w-[220px]" title={h.surface}>{h.surface}</td>
                    <td className="py-1.5 px-2 text-right tabular-nums">{fmtInt(h.session_days)}</td>
                    <td className="py-1.5 px-2 text-right tabular-nums">{fmtInt(h.peak_daily_users)}</td>
                    <td className="py-1.5 px-2 text-right tabular-nums">{fmtCompact(h.requests)}</td>
                    <td className="py-1.5 px-2 text-right tabular-nums">{fmtUsd(h.est_cost_usd)}</td>
                  </tr>
                ))}
              </tbody>
            </table>
          </CardContent>
        </Card>
        <UagBreakdownCard title="Reasoning Effort" subtitle="Coding-agent requests by reasoning effort (7d)" rows={uag?.breakdowns?.reasoning_effort} />
      </div>
      <Card>
        <CardHeader>
          <CardTitle className="text-sm">Top Sessions by Estimated Spend</CardTitle>
          <p className="text-[11px] text-gray-400 dark:text-gray-500">
            Estimated = session tokens × a blended $/token per gateway endpoint from attributed billing (system.billing.usage). Top 200 sessions, last 30 days.
          </p>
        </CardHeader>
        <CardContent>
          <div className="overflow-x-auto">
            <table className="w-full text-sm">
              <thead className="border-b dark:border-gray-700">
                <tr>
                  <SortableHeader label="User" sortKey="requester" current={sort} onToggle={toggle} />
                  <SortableHeader label="Harness" sortKey="coding_agent" current={sort} onToggle={toggle} />
                  <th className="py-2 px-2 text-left text-xs text-gray-500 dark:text-gray-400">Models</th>
                  <SortableHeader label="Requests" sortKey="requests" current={sort} onToggle={toggle} align="right" />
                  <SortableHeader label="Subagents" sortKey="subagents" current={sort} onToggle={toggle} align="right" />
                  <SortableHeader label="Tokens" sortKey="input_tokens" current={sort} onToggle={toggle} align="right" />
                  <SortableHeader label="Est. $" sortKey="est_cost_usd" current={sort} onToggle={toggle} align="right" />
                  <SortableHeader label="Last Seen" sortKey="last_seen" current={sort} onToggle={toggle} />
                </tr>
              </thead>
              <tbody>
                {sorted.slice(page * pageSize, (page + 1) * pageSize).map((r) => (
                  <tr key={r.session_id} className="border-b border-gray-100 dark:border-gray-700/50" title={`session ${r.session_id}${r.agent_version ? ` · v${r.agent_version}` : ''}${r.reasoning_effort ? ` · effort ${r.reasoning_effort}` : ''}`}>
                    <td className="py-1.5 px-2 truncate max-w-[200px]" title={r.requester}>{r.requester}</td>
                    <td className="py-1.5 px-2 text-xs">{r.coding_agent || '—'}<span className="text-gray-400"> · {r.surface || '—'}</span></td>
                    <td className="py-1.5 px-2 text-xs text-gray-500 dark:text-gray-400 truncate max-w-[240px]" title={r.models}>{r.models || '—'}</td>
                    <td className="py-1.5 px-2 text-right tabular-nums">{fmtInt(r.requests)}</td>
                    <td className="py-1.5 px-2 text-right tabular-nums">{fmtInt(r.subagents)}</td>
                    <td className="py-1.5 px-2 text-right tabular-nums">{fmtCompact(r.input_tokens + r.output_tokens)}</td>
                    <td className="py-1.5 px-2 text-right tabular-nums">{fmtUsd(r.est_cost_usd)}</td>
                    <td className="py-1.5 px-2 text-xs text-gray-500 dark:text-gray-400">{r.last_seen ? formatAsOf(r.last_seen) : '—'}</td>
                  </tr>
                ))}
              </tbody>
            </table>
          </div>
          <TablePagination page={page} totalItems={sorted.length} pageSize={pageSize} onPageChange={setPage} onPageSizeChange={setPageSize} />
        </CardContent>
      </Card>
    </div>
  )
}

/* ── Performance per model ─────────────────────────────────────── */

function ModelPerformanceCard() {
  const { data, isLoading } = useModelPerformance()
  const { sort, toggle } = useSort<string>('requests', 'desc')
  const [page, setPage] = useState(0)
  const [pageSize, setPageSize] = useState(15)
  const models = data?.models ?? []
  const sorted = useMemo(() => sortRows(models, sort, (r: ModelPerformanceRow, k) =>
    k === 'destination_model' ? r.destination_model.toLowerCase() : Number((r as any)[k] ?? -1)), [models, sort])
  return (
    <Card>
      <CardHeader>
        <CardTitle className="text-base flex items-center gap-2"><Gauge className="w-4 h-4 text-db-red" /> Model Performance</CardTitle>
        <p className="text-[11px] text-gray-400 dark:text-gray-500">
          Per destination model, last 7 days. TTFB and output tokens/sec are measured on streaming responses only
          (non-streaming responses return everything at once, so throughput isn't meaningful there).
        </p>
      </CardHeader>
      <CardContent>
        {isLoading ? <div className="py-10 text-center text-gray-400 dark:text-gray-500">Loading…</div>
          : data?.restricted ? <RestrictedNotice />
          : models.length === 0 ? <div className="py-10 text-center text-gray-400 dark:text-gray-500">No model traffic in the last 7 days.</div>
          : (
            <>
              <div className="overflow-x-auto">
                <table className="w-full text-sm">
                  <thead className="border-b dark:border-gray-700">
                    <tr>
                      <SortableHeader label="Model" sortKey="destination_model" current={sort} onToggle={toggle} />
                      <SortableHeader label="Requests" sortKey="requests" current={sort} onToggle={toggle} align="right" />
                      <SortableHeader label="p50 / p95 latency" sortKey="p95_latency_ms" current={sort} onToggle={toggle} align="right" />
                      <SortableHeader label="p50 / p95 TTFB" sortKey="p95_ttfb_ms" current={sort} onToggle={toggle} align="right" />
                      <SortableHeader label="Output tok/s" sortKey="p50_output_tps" current={sort} onToggle={toggle} align="right" />
                      <SortableHeader label="Cache read" sortKey="cache_read_share" current={sort} onToggle={toggle} align="right" />
                      <SortableHeader label="Error %" sortKey="error_rate" current={sort} onToggle={toggle} align="right" />
                      <SortableHeader label="429 %" sortKey="throttle_rate" current={sort} onToggle={toggle} align="right" />
                    </tr>
                  </thead>
                  <tbody>
                    {sorted.slice(page * pageSize, (page + 1) * pageSize).map((m) => (
                      <tr key={m.destination_model} className="border-b border-gray-100 dark:border-gray-700/50">
                        <td className="py-1.5 px-2 font-mono text-xs truncate max-w-[260px]" title={m.destination_model}>{m.destination_model}</td>
                        <td className="py-1.5 px-2 text-right tabular-nums">{fmtCompact(m.requests)}</td>
                        <td className="py-1.5 px-2 text-right tabular-nums text-xs">{fmtInt(m.p50_latency_ms)} / {fmtInt(m.p95_latency_ms)} ms</td>
                        <td className="py-1.5 px-2 text-right tabular-nums text-xs">{m.streaming_requests ? `${fmtInt(m.p50_ttfb_ms)} / ${fmtInt(m.p95_ttfb_ms)} ms` : '—'}</td>
                        <td className="py-1.5 px-2 text-right tabular-nums">{m.p50_output_tps == null ? '—' : m.p50_output_tps.toFixed(0)}</td>
                        <td className="py-1.5 px-2 text-right tabular-nums">{m.cache_read_share == null ? '—' : `${m.cache_read_share}%`}</td>
                        <td className={`py-1.5 px-2 text-right tabular-nums ${(m.error_rate ?? 0) >= 5 ? 'text-red-600 dark:text-red-400' : ''}`}>{m.error_rate == null ? '—' : `${m.error_rate.toFixed(1)}%`}</td>
                        <td className={`py-1.5 px-2 text-right tabular-nums ${(m.throttle_rate ?? 0) > 0 ? 'text-amber-600 dark:text-amber-400' : ''}`}>{m.throttle_rate == null ? '—' : `${m.throttle_rate.toFixed(1)}%`}</td>
                      </tr>
                    ))}
                  </tbody>
                </table>
              </div>
              <TablePagination page={page} totalItems={sorted.length} pageSize={pageSize} onPageChange={setPage} onPageSizeChange={setPageSize} />
            </>
          )}
      </CardContent>
    </Card>
  )
}

/* ── Token efficiency (Performance) — uag_token_efficiency, 30d, non-MCP ── */

function TokenEfficiencyCard() {
  const [codingAgent, setCodingAgent] = useState('')
  const { data, isLoading } = useTokenEfficiency(codingAgent)
  const { sort, toggle } = useSort<string>('requests', 'desc')
  const [page, setPage] = useState(0)
  const [pageSize, setPageSize] = useState(10)
  const models = data?.models ?? []
  const sorted = useMemo(() => sortRows(models, sort, (r: TokenEfficiencyRow, k) =>
    k === 'destination_model' ? r.destination_model.toLowerCase() : Number((r as any)[k] ?? -1)), [models, sort])
  const totals = data?.totals
  const pct = (v: number | null | undefined) => (v == null ? '—' : `${v.toFixed(1)}%`)
  return (
    <Card>
      <CardHeader>
        <CardTitle className="text-base flex items-center gap-2"><Sparkles className="w-4 h-4 text-db-red" /> Token efficiency</CardTitle>
        <p className="text-[11px] text-gray-400 dark:text-gray-500">
          Per model, last 30 days, excluding MCP calls. Reasoning share is reasoning tokens over output tokens;
          cache-read share is cache-read tokens over the whole prompt (input + cache reads).
        </p>
        <div className="pt-2">
          <select
            value={codingAgent}
            onChange={(e) => { setCodingAgent(e.target.value); setPage(0) }}
            className="border dark:border-gray-600 rounded-lg px-3 py-1.5 text-xs dark:bg-gray-800 dark:text-gray-200"
          >
            <option value="">All traffic</option>
            {(data?.coding_agents ?? []).map((a) => <option key={a} value={a}>{a}</option>)}
          </select>
        </div>
      </CardHeader>
      <CardContent>
        {isLoading ? <div className="py-10 text-center text-gray-400 dark:text-gray-500">Loading…</div>
          : data?.restricted ? <RestrictedNotice />
          : !data?.available ? <div className="py-10 text-center text-gray-400 dark:text-gray-500">
              Token-efficiency data isn't synced yet. It appears after the next usage discovery run.
            </div>
          : models.length === 0 ? <div className="py-10 text-center text-gray-400 dark:text-gray-500">
              No model token usage in the last 30 days{codingAgent ? ` for ${codingAgent}` : ''}.
            </div>
          : (
            <>
              <div className="overflow-x-auto">
                <table className="w-full text-sm">
                  <thead className="border-b dark:border-gray-700">
                    <tr>
                      <SortableHeader label="Model" sortKey="destination_model" current={sort} onToggle={toggle} />
                      <SortableHeader label="Requests" sortKey="requests" current={sort} onToggle={toggle} align="right" />
                      <SortableHeader label="Tokens / request" sortKey="tokens_per_request" current={sort} onToggle={toggle} align="right" />
                      <SortableHeader label="Reasoning % of output" sortKey="reasoning_share" current={sort} onToggle={toggle} align="right" />
                      <SortableHeader label="Cache-read % of input" sortKey="cache_read_share" current={sort} onToggle={toggle} align="right" />
                      <SortableHeader label="Cache-write tokens" sortKey="cache_write_tokens" current={sort} onToggle={toggle} align="right" />
                    </tr>
                  </thead>
                  <tbody>
                    {sorted.slice(page * pageSize, (page + 1) * pageSize).map((m) => (
                      <tr key={m.destination_model} className="border-b border-gray-100 dark:border-gray-700/50">
                        <td className="py-1.5 px-2 font-mono text-xs truncate max-w-[260px]" title={m.destination_model}>{m.destination_model}</td>
                        <td className="py-1.5 px-2 text-right tabular-nums">{fmtCompact(m.requests)}</td>
                        <td className="py-1.5 px-2 text-right tabular-nums">{m.tokens_per_request == null ? '—' : fmtInt(m.tokens_per_request)}</td>
                        <td className="py-1.5 px-2 text-right tabular-nums">{pct(m.reasoning_share)}</td>
                        <td className="py-1.5 px-2 text-right tabular-nums">{pct(m.cache_read_share)}</td>
                        <td className="py-1.5 px-2 text-right tabular-nums">{fmtCompact(m.cache_write_tokens)}</td>
                      </tr>
                    ))}
                  </tbody>
                  {totals && (
                    <tfoot className="border-t dark:border-gray-700 font-medium">
                      <tr>
                        <td className="py-1.5 px-2 text-xs text-gray-500">All models</td>
                        <td className="py-1.5 px-2 text-right tabular-nums">{fmtCompact(totals.requests ?? 0)}</td>
                        <td className="py-1.5 px-2 text-right tabular-nums">{totals.tokens_per_request == null ? '—' : fmtInt(totals.tokens_per_request)}</td>
                        <td className="py-1.5 px-2 text-right tabular-nums">{pct(totals.reasoning_share)}</td>
                        <td className="py-1.5 px-2 text-right tabular-nums">{pct(totals.cache_read_share)}</td>
                        <td className="py-1.5 px-2 text-right tabular-nums">{fmtCompact(totals.cache_write_tokens ?? 0)}</td>
                      </tr>
                    </tfoot>
                  )}
                </table>
              </div>
              <TablePagination page={page} totalItems={sorted.length} pageSize={pageSize} onPageChange={setPage} onPageSizeChange={setPageSize} />
            </>
          )}
      </CardContent>
    </Card>
  )
}

/* ── Request-tag coverage (Usage) — uag_request_tag_coverage / _keys, 30d ── */

function RequestTagCoverageCard() {
  const { data, isLoading } = useRequestTagCoverage()
  const { sort, toggle } = useSort<string>('coverage_pct', 'asc')
  const services = data?.services ?? []
  const sorted = useMemo(() => sortRows(services, sort, (s: RequestTagServiceRow, k) =>
    k === 'service_name' ? (s.service_name || '').toLowerCase() : Number((s as any)[k] ?? 0)), [services, sort])
  const t = data?.totals ?? {}
  return (
    <Card>
      <CardHeader>
        <CardTitle className="text-base flex items-center gap-2"><Tag className="w-4 h-4 text-db-red" /> Request-tag coverage</CardTitle>
        <p className="text-[11px] text-gray-400 dark:text-gray-500">
          Share of requests carrying request tags, last 30 days, lowest coverage first. Service policies can
          require request tags (Beta), so check low-coverage services before turning that on.
        </p>
      </CardHeader>
      <CardContent>
        {isLoading ? <div className="py-10 text-center text-gray-400 dark:text-gray-500">Loading…</div>
          : data?.restricted ? <RestrictedNotice />
          : !data?.available ? <div className="py-10 text-center text-gray-400 dark:text-gray-500">
              Request-tag data isn't synced yet. It appears after the next usage discovery run.
            </div>
          : services.length === 0 ? <div className="py-10 text-center text-gray-400 dark:text-gray-500">No requests in the last 30 days.</div>
          : (
            <div className="grid grid-cols-1 lg:grid-cols-3 gap-6">
              <div className="space-y-3">
                <KpiCard title="Requests with tags" value={t.coverage_pct == null ? 0 : t.coverage_pct} format="percentage" />
                <p className="text-xs text-gray-500 dark:text-gray-400">
                  {fmtCompact(t.tagged_requests ?? 0)} of {fmtCompact(t.requests ?? 0)} requests ·{' '}
                  {t.untagged_services ?? 0} of {t.services ?? 0} services have no tagged requests
                </p>
              </div>
              <div className="lg:col-span-2 overflow-x-auto">
                <table className="w-full text-sm">
                  <thead className="border-b dark:border-gray-700">
                    <tr>
                      <SortableHeader label="Service" sortKey="service_name" current={sort} onToggle={toggle} />
                      <SortableHeader label="Requests" sortKey="requests" current={sort} onToggle={toggle} align="right" />
                      <SortableHeader label="Tagged" sortKey="coverage_pct" current={sort} onToggle={toggle} align="right" />
                    </tr>
                  </thead>
                  <tbody>
                    {sorted.slice(0, 15).map((s) => (
                      <tr key={s.service_name} className="border-b border-gray-100 dark:border-gray-700/50">
                        <td className="py-1.5 px-2 font-mono text-xs truncate max-w-[280px]" title={s.service_name}>{s.service_name}</td>
                        <td className="py-1.5 px-2 text-right tabular-nums">{fmtCompact(s.requests)}</td>
                        <td className={`py-1.5 px-2 text-right tabular-nums ${s.coverage_pct === 0 ? 'text-red-600 dark:text-red-400' : s.coverage_pct < 50 ? 'text-amber-600 dark:text-amber-400' : ''}`}>
                          {s.coverage_pct.toFixed(1)}%
                        </td>
                      </tr>
                    ))}
                  </tbody>
                </table>
                {(data?.tag_keys?.length ?? 0) > 0 && (
                  <div className="mt-4">
                    <div className="text-xs font-medium text-gray-500 dark:text-gray-400 mb-1.5">Top tag keys</div>
                    <div className="flex flex-wrap gap-1.5">
                      {(data?.tag_keys ?? []).slice(0, 12).map((k) => (
                        <Badge key={k.tag_key} variant="default" className="text-xs" title={`${k.requests} requests across ${k.services} services`}>
                          {k.tag_key} · {fmtCompact(k.requests)}
                        </Badge>
                      ))}
                    </div>
                  </div>
                )}
              </div>
            </div>
          )}
      </CardContent>
    </Card>
  )
}

/* ── Migration readiness (Legacy) — serving traffic still bypassing Unity Gateway ── */

function MigrationReadinessPanel() {
  const { data, isLoading } = useLegacyTraffic()
  const { data: wsDir } = useWorkspaceDirectory()
  const { sort, toggle } = useSort<string>('request_count', 'desc')
  const [page, setPage] = useState(0)
  const [pageSize, setPageSize] = useState(10)
  const endpoints = data?.endpoints ?? []
  const sorted = useMemo(() => sortRows(endpoints, sort, (e: LegacyTrafficEndpoint, k) => {
    if (k === 'endpoint_name') return e.endpoint_name.toLowerCase()
    if (k === 'last_seen') return e.last_seen ?? ''
    if (k === 'is_pay_per_token') return e.is_pay_per_token ? 1 : 0
    return Number((e as any)[k] ?? 0)
  }), [endpoints, sort])
  const t = data?.totals
  const pay = t?.pay_per_token_endpoints ?? 0
  return (
    <Card>
      <CardHeader>
        <CardTitle className="text-base flex items-center gap-2"><ShieldCheck className="w-4 h-4 text-db-red" /> Migration readiness</CardTitle>
        <p className="text-[11px] text-gray-400 dark:text-gray-500">
          Serving endpoints still receiving traffic that bypasses Unity Gateway, last {data?.window_days ?? 30} days.
          Enforce Unity Gateway disables legacy pay-per-token endpoints, so move these callers to Unity Gateway first.{' '}
          <a href={data?.docs_url ?? 'https://docs.databricks.com/aws/en/ai-gateway/'} target="_blank" rel="noopener noreferrer"
            className="text-blue-600 hover:underline inline-flex items-center gap-0.5">
            AI Gateway docs <ExternalLink className="w-3 h-3" />
          </a>
        </p>
      </CardHeader>
      <CardContent className="space-y-4">
        {isLoading ? <div className="py-10 text-center text-gray-400 dark:text-gray-500">Loading…</div>
          : !data?.available ? (
            <div className="flex items-start gap-2 rounded-lg border border-amber-200 bg-amber-50 px-3 py-2.5 text-xs text-amber-800 dark:border-amber-800 dark:bg-amber-900/20 dark:text-amber-300">
              <Info className="w-3.5 h-3.5 mt-0.5 flex-shrink-0" />
              {data?.note ?? "Legacy traffic data isn't available yet."}
            </div>
          ) : (
            <>
              {data.note && (
                <div className="text-xs text-gray-500 dark:text-gray-400">{data.note}</div>
              )}
              <div className="grid grid-cols-2 lg:grid-cols-4 gap-3">
                <KpiCard title="Endpoints still bypassing" value={t?.endpoints ?? 0} format="number" />
                <KpiCard title="Callers (requesters)" value={t?.requesters ?? 0} format="number" />
                <KpiCard title="Requests (30d)" value={t?.requests ?? 0} format="number" />
                <KpiCard title="Pay-per-token / custom" value={`${pay} / ${t?.custom_endpoints ?? 0}`} />
              </div>
              {endpoints.length === 0 ? (
                <div className="py-6 text-center text-sm text-gray-400 dark:text-gray-500">
                  No serving traffic bypasses Unity Gateway in the last 30 days, so nothing blocks Enforce Unity Gateway.
                </div>
              ) : (
                <>
                  <div className="overflow-x-auto">
                    <table className="w-full text-sm">
                      <thead className="border-b dark:border-gray-700">
                        <tr>
                          <SortableHeader label="Endpoint" sortKey="endpoint_name" current={sort} onToggle={toggle} />
                          <SortableHeader label="Kind" sortKey="is_pay_per_token" current={sort} onToggle={toggle} />
                          <SortableHeader label="Requests" sortKey="request_count" current={sort} onToggle={toggle} align="right" />
                          <SortableHeader label="Callers" sortKey="requesters" current={sort} onToggle={toggle} align="right" />
                          <SortableHeader label="Last seen" sortKey="last_seen" current={sort} onToggle={toggle} />
                          <th className="pb-2 font-medium text-xs text-gray-500 dark:text-gray-400 text-left">Top callers</th>
                        </tr>
                      </thead>
                      <tbody>
                        {sorted.slice(page * pageSize, (page + 1) * pageSize).map((e) => (
                          <tr key={`${e.workspace_id}/${e.endpoint_name}`} className="border-b border-gray-100 dark:border-gray-700/50 align-top">
                            <td className="py-1.5 px-2 font-mono text-xs">
                              <div className="truncate max-w-[240px]" title={e.endpoint_name}>{e.endpoint_name}</div>
                              <div className="text-[10px] text-gray-400" title={e.workspace_id}>{workspaceOption(String(e.workspace_id), wsDir).label}</div>
                            </td>
                            <td className="py-1.5 px-2">
                              <Badge variant={e.is_pay_per_token ? 'warning' : 'default'} className="text-[10px]">
                                {e.is_pay_per_token ? 'Pay-per-token' : 'Custom'}
                              </Badge>
                            </td>
                            <td className="py-1.5 px-2 text-right tabular-nums">{fmtCompact(e.request_count)}</td>
                            <td className="py-1.5 px-2 text-right tabular-nums">{e.requesters}</td>
                            <td className="py-1.5 px-2 text-xs text-gray-500 dark:text-gray-400 whitespace-nowrap">{e.last_seen ? e.last_seen.slice(0, 10) : '—'}</td>
                            <td className="py-1.5 px-2 text-xs">
                              {e.top_requesters.length === 0 ? <span className="text-gray-400">—</span> : (
                                <div className="space-y-0.5">
                                  {e.top_requesters.map((r) => (
                                    <div key={r.requester} className="truncate max-w-[260px]" title={r.requester}>
                                      {r.requester} <span className="text-gray-400 tabular-nums">({fmtCompact(r.request_count)})</span>
                                    </div>
                                  ))}
                                </div>
                              )}
                            </td>
                          </tr>
                        ))}
                      </tbody>
                    </table>
                  </div>
                  <TablePagination page={page} totalItems={sorted.length} pageSize={pageSize} onPageChange={setPage} onPageSizeChange={setPageSize} />
                </>
              )}
            </>
          )}
      </CardContent>
    </Card>
  )
}

/* ── Unity Gateway Section ───────────────────────── */

function UnityUsageSection() {
  const { data: uag, isLoading } = useUnityUsage()
  const seesAccountWide = useSeesAccountWide()
  const uagSort = useSort('request_count', 'desc')
  const [uagPage, setUagPage] = useState(0)
  const [uagPageSize, setUagPageSize] = useState(10)

  const uagEndpoints: any[] = uag?.endpoints || []
  const sortedUag = useMemo(() => sortRows(uagEndpoints, uagSort.sort, (e: any, key) => {
    if (key === 'endpoint_name') return (e.endpoint_name || '').toLowerCase()
    if (key === 'cached') return Number((e.cache_read_tokens || 0) + (e.cache_creation_tokens || 0))
    return Number(e[key] || 0)
  }), [uagEndpoints, uagSort.sort])
  const uagTotalPages = Math.max(1, Math.ceil(sortedUag.length / uagPageSize))
  const uagSafePage = Math.min(uagPage, uagTotalPages - 1)
  const pagedUag = sortedUag.slice(uagSafePage * uagPageSize, (uagSafePage + 1) * uagPageSize)
  const hasData = (uag?.totals?.request_count ?? 0) > 0

  return (
    <div className="space-y-6">
      <Card>
        <CardHeader>
          <CardTitle className="text-base flex items-center gap-2">
            Unity Gateway Usage
            <span className="group relative inline-flex">
              <Info className="w-3.5 h-3.5 text-gray-400 cursor-help" tabIndex={0} />
              <span role="tooltip" className="pointer-events-none absolute left-0 top-full z-50 mt-1.5 hidden w-72 rounded-lg border border-gray-200 bg-white p-3 text-left text-[11px] font-normal leading-relaxed text-gray-600 shadow-lg group-hover:block group-focus-within:block dark:border-gray-700 dark:bg-gray-800 dark:text-gray-300">
                Only requests routed through <strong>Unity Gateway</strong> endpoints (~20-min fresh) — a subset of all serving. Broader serving usage is under <strong>Metrics</strong>; dollar cost is under <strong>Governance</strong>. Cached-token % and TTFB come only from this source.
              </span>
            </span>
            {uag?.as_of && (
              <span className="ml-auto text-[10px] font-normal text-gray-400 dark:text-gray-500">
                as of {formatAsOf(uag.as_of)}
              </span>
            )}
          </CardTitle>
        </CardHeader>
        <CardContent>
          {isLoading ? (
            <div className="py-12 text-center text-gray-400 dark:text-gray-500">Loading…</div>
          ) : !hasData && seesAccountWide === false ? (
            <RestrictedNotice />
          ) : !hasData ? (
            <div className="py-12 text-center text-gray-400 dark:text-gray-500">
              No Unity Gateway usage yet — either no gateway-routed traffic in this account, or the discovery workflow hasn't synced <code>system.ai_gateway.usage</code> yet.
            </div>
          ) : (
            <>
              <div className="grid grid-cols-2 md:grid-cols-3 lg:grid-cols-6 gap-3 mb-4">
                <KpiCard title="Requests" value={uag!.totals.request_count ?? 0} format="number" />
                <KpiCard title="Input Tokens" value={uag!.totals.input_tokens ?? 0} format="number" />
                <KpiCard title="Output Tokens" value={uag!.totals.output_tokens ?? 0} format="number" />
                <KpiCard title="Cached Tokens" value={uag!.totals.cached_tokens ?? 0} format="number" />
                <KpiCard title="Cache Read %" value={uag!.totals.cache_read_pct ?? 0} format="percentage" />
                <KpiCard title="Endpoints" value={uag!.totals.endpoints ?? 0} format="number" />
              </div>
              <div className="mb-4">
                <UnityTrendCard />
              </div>
              <div className="overflow-x-auto">
                <table className="w-full text-sm">
                  <thead>
                    <tr className="border-b dark:border-gray-700 text-left text-gray-500 dark:text-gray-400">
                      <SortableHeader label="Endpoint" sortKey="endpoint_name" current={uagSort.sort} onToggle={uagSort.toggle} />
                      <SortableHeader label="Requests" sortKey="request_count" current={uagSort.sort} onToggle={uagSort.toggle} align="right" />
                      <SortableHeader label="Cached Tokens" sortKey="cached" current={uagSort.sort} onToggle={uagSort.toggle} align="right" />
                      <SortableHeader label="p50" sortKey="p50_latency_ms" current={uagSort.sort} onToggle={uagSort.toggle} align="right" />
                      <SortableHeader label="p90" sortKey="p90_latency_ms" current={uagSort.sort} onToggle={uagSort.toggle} align="right" />
                      <SortableHeader label="p95" sortKey="p95_latency_ms" current={uagSort.sort} onToggle={uagSort.toggle} align="right" />
                      <SortableHeader label="p99" sortKey="p99_latency_ms" current={uagSort.sort} onToggle={uagSort.toggle} align="right" />
                      <SortableHeader label="p95 TTFB" sortKey="p95_ttfb_ms" current={uagSort.sort} onToggle={uagSort.toggle} align="right" />
                      <SortableHeader label="Users" sortKey="unique_users" current={uagSort.sort} onToggle={uagSort.toggle} align="right" />
                    </tr>
                  </thead>
                  <tbody>
                    {pagedUag.map((e: any) => (
                      <tr key={e.endpoint_name} className="border-b border-gray-100 dark:border-gray-700">
                        <td className="py-2 font-medium truncate max-w-[260px]">{e.endpoint_name}</td>
                        <td className="py-2 text-right">{Number(e.request_count).toLocaleString()}</td>
                        <td className="py-2 text-right">{Number(e.cache_read_tokens + e.cache_creation_tokens).toLocaleString()}</td>
                        <td className="py-2 text-right">{Number(e.p50_latency_ms).toLocaleString()}ms</td>
                        <td className="py-2 text-right">{Number(e.p90_latency_ms).toLocaleString()}ms</td>
                        <td className="py-2 text-right">{Number(e.p95_latency_ms).toLocaleString()}ms</td>
                        <td className="py-2 text-right">{Number(e.p99_latency_ms).toLocaleString()}ms</td>
                        <td className="py-2 text-right">{Number(e.p95_ttfb_ms).toLocaleString()}ms</td>
                        <td className="py-2 text-right">{Number(e.unique_users).toLocaleString()}</td>
                      </tr>
                    ))}
                  </tbody>
                </table>
              </div>
              <TablePagination page={uagSafePage} totalItems={sortedUag.length} pageSize={uagPageSize} onPageChange={setUagPage} onPageSizeChange={setUagPageSize} />
            </>
          )}
        </CardContent>
      </Card>

      {hasData && uag?.breakdowns && (
        <div className="grid grid-cols-1 lg:grid-cols-3 gap-6">
          <UagBreakdownCard
            title="Agent vs. Human"
            subtitle="Requests by requester type"
            rows={uag.breakdowns.requester_type}
            labelMap={{ AGENT: 'Agent', USER: 'Human', HUMAN: 'Human', unknown: 'Unknown' }}
          />
          <UagBreakdownCard
            title="Top Models"
            subtitle="Requests by destination model"
            rows={uag.breakdowns.destination_model}
            limit={8}
          />
          <UagBreakdownCard
            title="Traffic Source"
            subtitle="Where requests originate"
            rows={uag.breakdowns.source}
            labelMap={{
              AI_QUERY: 'ai_query (SQL)',
              EXTERNAL_CLIENT: 'External client',
              GUARDRAIL: 'Guardrail check',
              unknown: 'Unknown',
            }}
          />
          <UagBreakdownCard
            title="By API Type"
            subtitle="Client API surface (ai_query carries none)"
            rows={uag.breakdowns.api_type}
          />
          <UagBreakdownCard
            title="Service Type"
            subtitle="Model vs. MCP vs. provider (typed traffic)"
            rows={uag.breakdowns.service_type}
            labelMap={{
              MODEL_SERVICE: 'Model',
              MCP_SERVICE: 'MCP',
              MODEL_PROVIDER_SERVICE: 'Provider',
              unknown: 'Unknown',
            }}
          />
          <UagBreakdownCard
            title="Routing Outcomes"
            subtitle="Attempts by outcome (initial vs. fallback)"
            rows={uag.breakdowns.route_action}
            labelMap={{ INITIAL_ATTEMPT: 'Initial', FALLBACK: 'Fallback', unknown: 'Unknown' }}
          />
          <UagBreakdownCard
            title="By Status Code"
            subtitle="Requests by HTTP status"
            rows={uag.breakdowns.status_code}
          />
          <UagBreakdownCard
            title="By Workspace"
            subtitle="Requests by workspace ID"
            rows={uag.breakdowns.workspace_id}
            limit={8}
          />
          <UagBreakdownCard
            title="Auth Method"
            subtitle="PAT vs OAuth — PATs are long-lived credentials"
            rows={uag.breakdowns.auth_mode}
            labelMap={{ PAT: 'Personal access token', OAUTH: 'OAuth', unknown: 'Not reported' }}
          />
          <UagBreakdownCard
            title="MCP Methods"
            subtitle="tools/call vs tools/list vs initialize"
            rows={uag.breakdowns.mcp_method}
          />
        </div>
      )}

      <UagMcpToolsCard />
      <GuardrailCoverageCard />
    </div>
  )
}

/* Daily Unity Gateway usage trend (uag_usage_timeseries_daily) — requests + tokens over
 * time. Hidden when there's no v2 traffic. */
function UnityTrendCard() {
  const { data, isLoading } = useUnityTimeseries()
  const series = data?.series || []
  if (isLoading || series.length === 0) return null
  // append a local-midnight time so the date-only string parses in local tz
  // (not UTC midnight → prior-day label west of UTC)
  const requestData = series.map((s) => ({ timestamp: `${s.usage_date}T00:00:00`, value: Number(s.request_count) }))
  const tokenData = series.map((s) => ({ timestamp: `${s.usage_date}T00:00:00`, value: Number(s.input_tokens) + Number(s.output_tokens) }))
  return (
    <div className="grid grid-cols-1 lg:grid-cols-2 gap-6">
      <Card>
        <CardHeader><CardTitle className="text-base">Requests / day</CardTitle></CardHeader>
        <CardContent><LineChart data={requestData} name="Requests" color={DB_CHART.primary} /></CardContent>
      </Card>
      <Card>
        <CardHeader><CardTitle className="text-base">Tokens / day</CardTitle></CardHeader>
        <CardContent><LineChart data={tokenData} name="Total Tokens" color={DB_CHART.success} /></CardContent>
      </Card>
    </div>
  )
}

/* Guardrail coverage/activity (uag_guardrail_daily). Which endpoints have Unity Gateway
 * guardrails running + by which judge model. Coverage only — NOT block/mask
 * outcomes (the verdict isn't in system.ai_gateway.usage; it needs the gated
 * feature-results surface). Hidden when no endpoint has guardrails active. */
function GuardrailCoverageCard() {
  const { data, isLoading } = useGuardrailCoverage()
  const sort = useSort('checked_requests', 'desc')
  const [page, setPage] = useState(0)
  const [pageSize, setPageSize] = useState(10)
  const endpoints = data?.endpoints || []
  const sorted = useMemo(() => sortRows(endpoints, sort.sort, (e: any, k) => {
    if (k === 'endpoint_name') return (e.endpoint_name || '').toLowerCase()
    if (k === 'judge_models') return (e.judge_models || '').toLowerCase()
    if (k === 'checked_requests') return Number(e.checked_requests || 0)
    if (k === 'unique_users') return Number(e.unique_users || 0)
    return 0
  }), [endpoints, sort.sort])
  if (isLoading || endpoints.length === 0) return null
  const guarded = data!.totals.guarded_endpoints ?? endpoints.length
  const totalPages = Math.max(1, Math.ceil(sorted.length / pageSize))
  const safePage = Math.min(page, totalPages - 1)
  const paged = sorted.slice(safePage * pageSize, (safePage + 1) * pageSize)
  return (
    <Card>
      <CardHeader>
        <CardTitle className="text-base flex items-center gap-2">
          Guardrail Coverage
          <span className="text-[10px] font-medium px-1.5 py-0.5 rounded-full bg-amber-100 text-amber-700 dark:bg-amber-900/40 dark:text-amber-300">
            {guarded} endpoint{guarded === 1 ? '' : 's'} guarded
          </span>
        </CardTitle>
        <p className="text-[11px] text-gray-400 dark:text-gray-500">
          Endpoints with Unity Gateway guardrails running + the judge model evaluating them.
          Coverage &amp; activity only — block/mask outcomes require UAG feature-results (enrollment-gated).
          {data?.as_of && <> · as of {formatAsOf(data.as_of)}</>}
        </p>
      </CardHeader>
      <CardContent>
        <div className="overflow-x-auto">
          <table className="w-full text-sm">
            <thead>
              <tr className="text-left text-gray-500 dark:text-gray-400 border-b border-gray-100 dark:border-gray-700">
                <SortableHeader label="Guarded Endpoint" sortKey="endpoint_name" current={sort.sort} onToggle={sort.toggle} />
                <SortableHeader label="Judge Model(s)" sortKey="judge_models" current={sort.sort} onToggle={sort.toggle} />
                <SortableHeader label="Checked Requests" sortKey="checked_requests" current={sort.sort} onToggle={sort.toggle} align="right" />
                <SortableHeader label="Users" sortKey="unique_users" current={sort.sort} onToggle={sort.toggle} align="right" />
              </tr>
            </thead>
            <tbody>
              {paged.map((e: any, i: number) => (
                <tr key={`${e.endpoint_name}-${i}`} className="border-b border-gray-50 dark:border-gray-800 last:border-0">
                  <td className="py-1.5 font-mono text-xs truncate max-w-[260px]" title={e.endpoint_name}>{e.endpoint_name}</td>
                  <td className="py-1.5 text-gray-600 dark:text-gray-400">{e.judge_models || '—'}</td>
                  <td className="py-1.5 text-right tabular-nums">{e.checked_requests.toLocaleString()}</td>
                  <td className="py-1.5 text-right tabular-nums">{e.unique_users.toLocaleString()}</td>
                </tr>
              ))}
            </tbody>
          </table>
        </div>
        <TablePagination page={safePage} totalItems={sorted.length} pageSize={pageSize} onPageChange={setPage} onPageSizeChange={setPageSize} />
      </CardContent>
    </Card>
  )
}

/* Throttling / reliability — HTTP 429 + 5xx per endpoint from system.ai_gateway.usage. */
function ThrottlingCard() {
  const { data, isLoading } = useThrottling()
  const sort = useSort('throttled_count', 'desc')
  const [page, setPage] = useState(0)
  const [pageSize, setPageSize] = useState(10)
  const endpoints = data?.endpoints || []
  const sorted = useMemo(() => sortRows(endpoints, sort.sort, (e: any, k) => {
    if (k === 'endpoint_name') return (e.endpoint_name || '').toLowerCase()
    // per-endpoint throttle_rate is always a number here (every row has ≥1
    // request); pass null through so sortRows' null convention applies if that
    // ever changes, rather than a sentinel that would misorder.
    if (k === 'throttle_rate') return e.throttle_rate == null ? null : Number(e.throttle_rate)
    return Number(e[k] || 0)
  }), [endpoints, sort.sort])
  if (isLoading || endpoints.length === 0) return null
  const t = data!.totals
  // NOTE: no blended fleet-wide throttle-rate badge — the underlying table is
  // pre-filtered to endpoints that saw ≥1 429/5xx, so a SUM-based blended rate
  // would divide by erroring-endpoint traffic only and overstate fleet health
  // (a 50/100 low-traffic endpoint would read "50% throttled"). We badge the
  // COUNT of affected endpoints instead, and keep the accurate PER-endpoint rate
  // in the table.
  const affected = t.endpoints ?? endpoints.length
  const totalPages = Math.max(1, Math.ceil(sorted.length / pageSize))
  const safePage = Math.min(page, totalPages - 1)
  const paged = sorted.slice(safePage * pageSize, (safePage + 1) * pageSize)
  const pct = (v: number | null) => (v == null ? '—' : `${(v * 100).toFixed(1)}%`)
  return (
    <Card>
      <CardHeader>
        <CardTitle className="text-base flex items-center gap-2">
          Throttling &amp; Reliability
          <span className="text-[10px] font-medium px-1.5 py-0.5 rounded-full bg-red-100 text-red-700 dark:bg-red-900/40 dark:text-red-300">
            {affected} endpoint{affected === 1 ? '' : 's'} affected
          </span>
        </CardTitle>
        <p className="text-[11px] text-gray-400 dark:text-gray-500">
          Endpoints returning HTTP 429 (rate-limited) or 5xx (server error) through Unity Gateway.
          Only endpoints with at least one 429/5xx are shown; rates are per-endpoint (share of that endpoint's own requests).
          {data?.as_of && <> · as of {formatAsOf(data.as_of)}</>}
        </p>
      </CardHeader>
      <CardContent>
        <div className="overflow-x-auto">
          <table className="w-full text-sm">
            <thead>
              <tr className="text-left text-gray-500 dark:text-gray-400 border-b border-gray-100 dark:border-gray-700">
                <SortableHeader label="Endpoint" sortKey="endpoint_name" current={sort.sort} onToggle={sort.toggle} />
                <SortableHeader label="Requests" sortKey="total_requests" current={sort.sort} onToggle={sort.toggle} align="right" />
                <SortableHeader label="429" sortKey="throttled_count" current={sort.sort} onToggle={sort.toggle} align="right" />
                <SortableHeader label="5xx" sortKey="server_error_count" current={sort.sort} onToggle={sort.toggle} align="right" />
                <SortableHeader label="Throttle Rate" sortKey="throttle_rate" current={sort.sort} onToggle={sort.toggle} align="right" />
              </tr>
            </thead>
            <tbody>
              {paged.map((e: any, i: number) => (
                <tr key={`${e.endpoint_name}-${i}`} className="border-b border-gray-50 dark:border-gray-800 last:border-0">
                  <td className="py-1.5 font-mono text-xs truncate max-w-[260px]" title={e.endpoint_name}>{e.endpoint_name}</td>
                  <td className="py-1.5 text-right tabular-nums">{e.total_requests.toLocaleString()}</td>
                  <td className="py-1.5 text-right tabular-nums text-red-600 dark:text-red-400">{e.throttled_count.toLocaleString()}</td>
                  <td className="py-1.5 text-right tabular-nums text-amber-600 dark:text-amber-400">{e.server_error_count.toLocaleString()}</td>
                  <td className="py-1.5 text-right tabular-nums font-medium">{pct(e.throttle_rate)}</td>
                </tr>
              ))}
            </tbody>
          </table>
        </div>
        <TablePagination page={safePage} totalItems={sorted.length} pageSize={pageSize} onPageChange={setPage} onPageSizeChange={setPageSize} />
      </CardContent>
    </Card>
  )
}

/* Fallback routing — smart-routing backup-model fallbacks from routing_information.attempts[]. */
function FallbackRoutingCard() {
  const { data, isLoading } = useFallbackRouting()
  const sort = useSort('fallback_requests', 'desc')
  const [page, setPage] = useState(0)
  const [pageSize, setPageSize] = useState(10)
  const endpoints = data?.endpoints || []
  const sorted = useMemo(() => sortRows(endpoints, sort.sort, (e: any, k) => {
    if (k === 'endpoint_name' || k === 'fallback_destinations') return (e[k] || '').toLowerCase()
    if (k === 'recovery_rate') return e.recovery_rate == null ? null : Number(e.recovery_rate)
    return Number(e[k] || 0)
  }), [endpoints, sort.sort])
  if (isLoading || endpoints.length === 0) return null
  const affected = data!.totals.endpoints ?? endpoints.length
  const totalPages = Math.max(1, Math.ceil(sorted.length / pageSize))
  const safePage = Math.min(page, totalPages - 1)
  const paged = sorted.slice(safePage * pageSize, (safePage + 1) * pageSize)
  const pct = (v: number | null) => (v == null ? '—' : `${(v * 100).toFixed(1)}%`)
  return (
    <Card>
      <CardHeader>
        <CardTitle className="text-base flex items-center gap-2">
          Fallback Routing
          <span className="text-[10px] font-medium px-1.5 py-0.5 rounded-full bg-blue-100 text-blue-700 dark:bg-blue-900/40 dark:text-blue-300">
            {affected} endpoint{affected === 1 ? '' : 's'} fell back
          </span>
        </CardTitle>
        <p className="text-[11px] text-gray-400 dark:text-gray-500">
          Requests where Unity Gateway smart-routing failed over to a backup model (a primary attempt failed, then a FALLBACK attempt ran).
          Recovery = share of an endpoint's fallbacks whose final attempt succeeded. Only endpoints that fell back are shown.
          {data?.as_of && <> · as of {formatAsOf(data.as_of)}</>}
        </p>
      </CardHeader>
      <CardContent>
        <div className="overflow-x-auto">
          <table className="w-full text-sm">
            <thead>
              <tr className="text-left text-gray-500 dark:text-gray-400 border-b border-gray-100 dark:border-gray-700">
                <SortableHeader label="Endpoint" sortKey="endpoint_name" current={sort.sort} onToggle={sort.toggle} />
                <SortableHeader label="Fallbacks" sortKey="fallback_requests" current={sort.sort} onToggle={sort.toggle} align="right" />
                <SortableHeader label="Recovered" sortKey="fallback_recovered" current={sort.sort} onToggle={sort.toggle} align="right" />
                <SortableHeader label="Recovery Rate" sortKey="recovery_rate" current={sort.sort} onToggle={sort.toggle} align="right" />
                <SortableHeader label="Backup Model(s)" sortKey="fallback_destinations" current={sort.sort} onToggle={sort.toggle} />
              </tr>
            </thead>
            <tbody>
              {paged.map((e: any, i: number) => (
                <tr key={`${e.endpoint_name}-${i}`} className="border-b border-gray-50 dark:border-gray-800 last:border-0">
                  <td className="py-1.5 font-mono text-xs truncate max-w-[220px]" title={e.endpoint_name}>{e.endpoint_name}</td>
                  <td className="py-1.5 text-right tabular-nums">{e.fallback_requests.toLocaleString()}</td>
                  <td className="py-1.5 text-right tabular-nums text-green-600 dark:text-green-400">{e.fallback_recovered.toLocaleString()}</td>
                  <td className="py-1.5 text-right tabular-nums font-medium">{pct(e.recovery_rate)}</td>
                  <td className="py-1.5 text-gray-600 dark:text-gray-400 text-xs truncate max-w-[240px]" title={e.fallback_destinations}>{e.fallback_destinations || '—'}</td>
                </tr>
              ))}
            </tbody>
          </table>
        </div>
        <TablePagination page={safePage} totalItems={sorted.length} pageSize={pageSize} onPageChange={setPage} onPageSizeChange={setPageSize} />
      </CardContent>
    </Card>
  )
}

/* Top MCP tools — service_type=MCP_SERVICE rows from system.ai_gateway.usage. */
function UagMcpToolsCard() {
  const { data: mcp, isLoading } = useUagMcpTools()
  const sort = useSort('request_count', 'desc')
  const [page, setPage] = useState(0)
  const [pageSize, setPageSize] = useState(10)
  const tools = mcp?.tools || []
  const sorted = useMemo(() => sortRows(tools, sort.sort, (t: any, k) => {
    if (k === 'service_name') return (t.service_name || '').toLowerCase()
    if (k === 'tool_name') return (t.tool_name || '').toLowerCase()
    if (k === 'server_type') return (t.server_type || '').toLowerCase()
    if (k === 'request_count') return Number(t.request_count || 0)
    if (k === 'error_count') return Number(t.error_count || 0)
    if (k === 'unique_users') return Number(t.unique_users || 0)
    return 0
  }), [tools, sort.sort])
  if (isLoading || tools.length === 0) return null
  const totalPages = Math.max(1, Math.ceil(sorted.length / pageSize))
  const safePage = Math.min(page, totalPages - 1)
  const paged = sorted.slice(safePage * pageSize, (safePage + 1) * pageSize)
  return (
    <Card>
      <CardHeader>
        <CardTitle className="text-base flex items-center gap-2">
          Top MCP Tools
          <span className="text-[10px] font-medium px-1.5 py-0.5 rounded-full bg-purple-100 text-purple-700 dark:bg-purple-900/40 dark:text-purple-300">
            {mcp!.totals.services ?? 0} services · {mcp!.totals.tools ?? 0} tools
          </span>
        </CardTitle>
        <p className="text-[11px] text-gray-400 dark:text-gray-500">
          MCP tool invocations governed through Unity Gateway
          {mcp?.as_of && <> · as of {formatAsOf(mcp.as_of)}</>}
        </p>
      </CardHeader>
      <CardContent>
        <div className="overflow-x-auto">
          <table className="w-full text-sm">
            <thead>
              <tr className="text-left text-gray-500 dark:text-gray-400 border-b border-gray-100 dark:border-gray-700">
                <SortableHeader label="MCP Service" sortKey="service_name" current={sort.sort} onToggle={sort.toggle} />
                <SortableHeader label="Tool" sortKey="tool_name" current={sort.sort} onToggle={sort.toggle} />
                <SortableHeader label="Type" sortKey="server_type" current={sort.sort} onToggle={sort.toggle} />
                <SortableHeader label="Requests" sortKey="request_count" current={sort.sort} onToggle={sort.toggle} align="right" />
                <SortableHeader label="Errors" sortKey="error_count" current={sort.sort} onToggle={sort.toggle} align="right" />
                <SortableHeader label="Users" sortKey="unique_users" current={sort.sort} onToggle={sort.toggle} align="right" />
              </tr>
            </thead>
            <tbody>
              {paged.map((t: any, i: number) => (
                <tr key={`${t.service_name}-${t.tool_name}-${i}`} className="border-b border-gray-50 dark:border-gray-800 last:border-0">
                  <td className="py-1.5 font-mono text-xs truncate max-w-[240px]" title={t.service_name}>{t.service_name}</td>
                  <td className="py-1.5">{t.tool_name || <span className="text-gray-400">(server)</span>}</td>
                  <td className="py-1.5 text-gray-500 dark:text-gray-400">{t.server_type || '—'}</td>
                  <td className="py-1.5 text-right tabular-nums">{t.request_count.toLocaleString()}</td>
                  <td className="py-1.5 text-right tabular-nums">{t.error_count.toLocaleString()}</td>
                  <td className="py-1.5 text-right tabular-nums">{t.unique_users.toLocaleString()}</td>
                </tr>
              ))}
            </tbody>
          </table>
        </div>
        <TablePagination page={safePage} totalItems={sorted.length} pageSize={pageSize} onPageChange={setPage} onPageSizeChange={setPageSize} />
      </CardContent>
    </Card>
  )
}

/* Compact breakdown card — one ai_gateway.usage dimension, sorted by request volume. */
function UagBreakdownCard({ title, subtitle, rows, limit, labelMap }: {
  title: string
  subtitle: string
  rows?: UagBreakdownRow[]
  limit?: number
  labelMap?: Record<string, string>
}) {
  const data = (rows || []).slice().sort((a, b) => b.request_count - a.request_count)
  const shown = limit ? data.slice(0, limit) : data
  const total = data.reduce((s, r) => s + r.request_count, 0)
  return (
    <Card>
      <CardHeader>
        <CardTitle className="text-base">{title}</CardTitle>
        <p className="text-[11px] text-gray-400 dark:text-gray-500">{subtitle}</p>
      </CardHeader>
      <CardContent>
        {shown.length === 0 ? (
          <div className="py-8 text-center text-gray-400 dark:text-gray-500 text-sm">No data</div>
        ) : (
          <div className="space-y-2">
            {shown.map((r) => {
              const pct = total ? Math.round((r.request_count / total) * 100) : 0
              const label = labelMap?.[r.key] || r.key || 'unknown'
              return (
                <div key={r.key}>
                  <div className="flex items-center justify-between text-sm mb-0.5">
                    <span className="font-medium truncate max-w-[200px]" title={label}>{label}</span>
                    <span className="text-gray-500 dark:text-gray-400 tabular-nums">{r.request_count.toLocaleString()} ({pct}%)</span>
                  </div>
                  <div className="h-1.5 w-full rounded-full bg-gray-100 dark:bg-gray-700 overflow-hidden">
                    <div className="h-full rounded-full" style={{ width: `${pct}%`, backgroundColor: DB_CHART.primary }} />
                  </div>
                </div>
              )
            })}
          </div>
        )}
      </CardContent>
    </Card>
  )
}

/* ── Overview Section ─────────────────────────────────────────── */

function OverviewSection({ endpoints, overview, workspaceUrl, loading, searchQuery, days }: { endpoints: any; overview: any; workspaceUrl: string; loading: boolean; searchQuery: string; days: number }) {
  const [page, setPage] = useState(0)
  const [pageSize, setPageSize] = useState(10)
  const { sort, toggle } = useSort('name', 'asc')
  const seesAccountWide = useSeesAccountWide()

  // Usage data
  const { data: summary, isLoading: usageLoading } = useGatewayUsageSummary(days)
  const { data: timeseries } = useGatewayUsageTimeseries(days)
  const { data: users, isLoading: usersLoading } = useGatewayUsageByUser(days)
  const [usagePage, setUsagePage] = useState(0)
  const [usagePageSize, setUsagePageSize] = useState(10)
  const usageSort = useSort('total_requests', 'desc')
  const [userPage, setUserPage] = useState(0)
  const [userPageSize, setUserPageSize] = useState(10)
  const userSort = useSort('total_requests', 'desc')

  const chartData = timeseries?.map((t: any) => ({ timestamp: t.hour, value: Number(t.request_count) })) || []
  const tokenData = timeseries?.map((t: any) => ({ timestamp: t.hour, value: Number(t.input_tokens) + Number(t.output_tokens) })) || []

  const allSummary = summary || []
  const sortedUsage = useMemo(() => sortRows(allSummary, usageSort.sort, (s: any, key) => {
    if (key === 'endpoint_name') return (s.endpoint_name || '').toLowerCase()
    if (key === 'total_requests') return Number(s.total_requests || 0)
    if (key === 'total_input_tokens') return Number(s.total_input_tokens || 0)
    if (key === 'total_output_tokens') return Number(s.total_output_tokens || 0)
    if (key === 'error_count') return Number(s.error_count || 0)
    if (key === 'rate_limited_count') return Number(s.rate_limited_count || 0)
    if (key === 'unique_users') return Number(s.unique_users || 0)
    return 0
  }), [allSummary, usageSort.sort])
  const usageTotalPages = Math.max(1, Math.ceil(sortedUsage.length / usagePageSize))
  const usageSafePage = Math.min(usagePage, usageTotalPages - 1)
  const pagedUsage = sortedUsage.slice(usageSafePage * usagePageSize, (usageSafePage + 1) * usagePageSize)

  const allUsers = users || []
  const sortedUsers = useMemo(() => sortRows(allUsers, userSort.sort, (u: any, key) => {
    if (key === 'requester') return (u.requester || '').toLowerCase()
    if (key === 'total_requests') return Number(u.total_requests || 0)
    if (key === 'total_input_tokens') return Number(u.total_input_tokens || 0)
    if (key === 'total_output_tokens') return Number(u.total_output_tokens || 0)
    if (key === 'error_count') return Number(u.error_count || 0)
    if (key === 'rate_limited_count') return Number(u.rate_limited_count || 0)
    return 0
  }), [allUsers, userSort.sort])
  const userTotalPages = Math.max(1, Math.ceil(sortedUsers.length / userPageSize))
  const userSafePage = Math.min(userPage, userTotalPages - 1)
  const pagedUsers = sortedUsers.slice(userSafePage * userPageSize, (userSafePage + 1) * userPageSize)

  const q = searchQuery.toLowerCase().trim()
  const allEndpoints: any[] = endpoints || []
  const filtered = q
    ? allEndpoints.filter((ep: any) => {
        const haystack = [ep.name, ep.task, ep.state, ep.creator]
          .filter(Boolean)
          .join(' ')
          .toLowerCase()
        return haystack.includes(q)
      })
    : allEndpoints

  const sorted = useMemo(
    () =>
      sortRows(filtered, sort, (ep: any, key: string) => {
        if (key === 'name') return (ep.name || '').toLowerCase()
        if (key === 'task') return (ep.task || '').toLowerCase()
        if (key === 'state') return (ep.state || '').toLowerCase()
        if (key === 'ai_gateway') return ep.ai_gateway ? 'enabled' : ''
        if (key === 'creator') return (ep.creator || '').toLowerCase()
        if (key === 'served_entities') return (ep.served_entities?.map((se: any) => se.entity_name || se.name).filter(Boolean).join(', ') || '').toLowerCase()
        return ''
      }),
    [filtered, sort],
  )

  const totalPages = Math.max(1, Math.ceil(sorted.length / pageSize))
  const safePage = Math.min(page, totalPages - 1)
  const paged = sorted.slice(safePage * pageSize, (safePage + 1) * pageSize)

  return (
    <div className="space-y-6">
      {/* Task distribution */}
      {overview?.tasks && Object.keys(overview.tasks).length > 0 && (
        <div className="grid grid-cols-1 lg:grid-cols-2 gap-6">
          <Card>
            <CardHeader><CardTitle className="text-base">Endpoints by Task</CardTitle></CardHeader>
            <CardContent>
              <BarChart
                data={Object.entries(overview.tasks).map(([name, value]) => ({ name, value: Number(value) }))}
                dataKey="value"
                nameKey="name"
                multiColor
              />
            </CardContent>
          </Card>
          <Card>
            <CardHeader><CardTitle className="text-base">Token Usage (24h)</CardTitle></CardHeader>
            <CardContent>
              <BarChart
                data={[
                  { name: 'Input Tokens', value: Number(overview?.total_input_tokens_24h || 0) },
                  { name: 'Output Tokens', value: Number(overview?.total_output_tokens_24h || 0) },
                ]}
                dataKey="value"
                nameKey="name"
                multiColor
              />
            </CardContent>
          </Card>
        </div>
      )}

      {/* Endpoint table */}
      <Card>
        <CardHeader><CardTitle className="text-base">Serving Endpoints ({filtered.length}{filtered.length !== allEndpoints.length ? ` of ${allEndpoints.length}` : ''})</CardTitle></CardHeader>
        <CardContent>
          <div className="overflow-x-auto">
            <table className="w-full text-sm">
              <thead>
                <tr className="border-b dark:border-gray-700 text-left text-gray-500 dark:text-gray-400">
                  <SortableHeader label="Name" sortKey="name" current={sort} onToggle={toggle} />
                  <SortableHeader label="Task" sortKey="task" current={sort} onToggle={toggle} />
                  <SortableHeader label="Status" sortKey="state" current={sort} onToggle={toggle} />
                  <SortableHeader label="Endpoint AI Gateway" sortKey="ai_gateway" current={sort} onToggle={toggle} />
                  <SortableHeader label="Creator" sortKey="creator" current={sort} onToggle={toggle} />
                  <SortableHeader label="Served Entities" sortKey="served_entities" current={sort} onToggle={toggle} />
                </tr>
              </thead>
              <tbody>
                {paged.map((ep: any) => (
                  <tr key={ep.endpoint_id || ep.name} className="border-b border-gray-100 dark:border-gray-700 hover:bg-gray-50 dark:hover:bg-gray-700/50">
                    <td className="py-2.5 font-medium">
                      {workspaceUrl ? (
                        <a
                          href={`${workspaceUrl}/ml/endpoints/${ep.name}`}
                          target="_blank"
                          rel="noopener noreferrer"
                          className="text-blue-600 hover:underline flex items-center gap-1"
                        >
                          {ep.name}
                          <ExternalLink className="w-3 h-3 opacity-50" />
                        </a>
                      ) : ep.name}
                    </td>
                    <td className="py-2.5">
                      <Badge variant="default" className="text-xs font-mono">{ep.task || '—'}</Badge>
                    </td>
                    <td className="py-2.5">
                      <Badge
                        variant={ep.state === 'READY' ? 'success' : 'warning'}
                        className="text-xs"
                      >
                        {ep.state}
                      </Badge>
                    </td>
                    <td className="py-2.5">
                      {ep.ai_gateway ? (
                        <div className="flex gap-1 flex-wrap">
                          {ep.ai_gateway.rate_limits?.length > 0 && (
                            <Badge variant="info" className="text-[10px]">Rate Limits</Badge>
                          )}
                          {ep.ai_gateway.guardrails && (
                            <Badge variant="warning" className="text-[10px]">Guardrails</Badge>
                          )}
                          {ep.ai_gateway.inference_table?.enabled && (
                            <Badge variant="default" className="text-[10px]">Inference Table</Badge>
                          )}
                          {ep.ai_gateway.usage_tracking?.enabled && (
                            <Badge variant="default" className="text-[10px]">Usage Tracking</Badge>
                          )}
                          {!ep.ai_gateway.rate_limits?.length && !ep.ai_gateway.guardrails && !ep.ai_gateway.inference_table?.enabled && !ep.ai_gateway.usage_tracking?.enabled && (
                            <Badge variant="default" className="text-[10px]">Enabled</Badge>
                          )}
                        </div>
                      ) : (
                        <span className="text-gray-400 text-xs">—</span>
                      )}
                    </td>
                    <td className="py-2.5 text-xs text-gray-500 dark:text-gray-400 max-w-[150px] truncate">{ep.creator || '—'}</td>
                    <td className="py-2.5 text-xs text-gray-500 dark:text-gray-400">
                      {ep.served_entities?.map((se: any) => se.entity_name || se.name).filter(Boolean).join(', ') || '—'}
                    </td>
                  </tr>
                ))}
                {sorted.length === 0 && (
                  <tr><td colSpan={6} className="py-8 text-center text-gray-400 dark:text-gray-500">
                    {loading ? 'Loading endpoints…' : searchQuery ? 'No endpoints match your search' : 'No serving endpoints found'}
                  </td></tr>
                )}
              </tbody>
            </table>
          </div>
          {/* Pagination */}
          <TablePagination
            page={safePage}
            totalItems={sorted.length}
            pageSize={pageSize}
            onPageChange={setPage}
            onPageSizeChange={setPageSize}
          />
        </CardContent>
      </Card>

      {/* ── Usage Charts ──────────────────────────────────────── */}
      <div className="grid grid-cols-1 lg:grid-cols-2 gap-6">
        <Card>
          <CardHeader><CardTitle className="text-base">Request Volume</CardTitle></CardHeader>
          <CardContent>
            {chartData.length ? <LineChart data={chartData} name="Requests" color={DB_CHART.primary} /> : <div className="text-gray-400 dark:text-gray-500 text-center py-12">{usageLoading ? 'Loading…' : 'No data'}</div>}
          </CardContent>
        </Card>
        <Card>
          <CardHeader><CardTitle className="text-base">Token Volume</CardTitle></CardHeader>
          <CardContent>
            {tokenData.length ? <LineChart data={tokenData} name="Total Tokens" color={DB_CHART.success} /> : <div className="text-gray-400 dark:text-gray-500 text-center py-12">{usageLoading ? 'Loading…' : 'No data'}</div>}
          </CardContent>
        </Card>
      </div>

      {/* ── Usage by Endpoint ─────────────────────────────────── */}
      <Card>
        <CardHeader><CardTitle className="text-base">Usage by Endpoint</CardTitle></CardHeader>
        <CardContent>
          <div className="overflow-x-auto">
            <table className="w-full text-sm">
              <thead>
                <tr className="border-b dark:border-gray-700 text-left text-gray-500 dark:text-gray-400">
                  <SortableHeader label="Endpoint" sortKey="endpoint_name" current={usageSort.sort} onToggle={usageSort.toggle} />
                  <SortableHeader label="Requests" sortKey="total_requests" current={usageSort.sort} onToggle={usageSort.toggle} align="right" />
                  <SortableHeader label="Input Tokens" sortKey="total_input_tokens" current={usageSort.sort} onToggle={usageSort.toggle} align="right" />
                  <SortableHeader label="Output Tokens" sortKey="total_output_tokens" current={usageSort.sort} onToggle={usageSort.toggle} align="right" />
                  <SortableHeader label="Errors" sortKey="error_count" current={usageSort.sort} onToggle={usageSort.toggle} align="right" />
                  <SortableHeader label="Rate-Limited" sortKey="rate_limited_count" current={usageSort.sort} onToggle={usageSort.toggle} align="right" />
                  <SortableHeader label="Users" sortKey="unique_users" current={usageSort.sort} onToggle={usageSort.toggle} align="right" />
                </tr>
              </thead>
              <tbody>
                {pagedUsage.map((s: any) => (
                  <tr key={s.endpoint_name} className="border-b border-gray-100 dark:border-gray-700">
                    <td className="py-2 font-medium">{s.endpoint_name}</td>
                    <td className="py-2 text-right">{Number(s.total_requests).toLocaleString()}</td>
                    <td className="py-2 text-right">{Number(s.total_input_tokens).toLocaleString()}</td>
                    <td className="py-2 text-right">{Number(s.total_output_tokens).toLocaleString()}</td>
                    <td className="py-2 text-right text-red-600">{Number(s.error_count).toLocaleString()}</td>
                    <td className="py-2 text-right text-amber-600 dark:text-amber-400">{Number(s.rate_limited_count || 0).toLocaleString()}</td>
                    <td className="py-2 text-right">{Number(s.unique_users).toLocaleString()}</td>
                  </tr>
                ))}
                {sortedUsage.length === 0 && (
                  <tr><td colSpan={7} className="py-8 text-center text-gray-400 dark:text-gray-500">{usageLoading ? 'Loading…' : seesAccountWide === false ? 'Account-wide usage is only shown to account admins' : 'No usage data'}</td></tr>
                )}
              </tbody>
            </table>
          </div>
          <TablePagination page={usageSafePage} totalItems={sortedUsage.length} pageSize={usagePageSize} onPageChange={setUsagePage} onPageSizeChange={setUsagePageSize} />
        </CardContent>
      </Card>

      {/* ── Usage by User ─────────────────────────────────────── */}
      <Card>
        <CardHeader>
          <CardTitle className="text-base flex items-center gap-2">
            <Users className="w-4 h-4 text-blue-600" /> Usage by User (last {days} days)
          </CardTitle>
        </CardHeader>
        <CardContent>
          <div className="overflow-x-auto">
            <table className="w-full text-sm">
              <thead>
                <tr className="border-b dark:border-gray-700 text-left text-gray-500 dark:text-gray-400">
                  <SortableHeader label="User" sortKey="requester" current={userSort.sort} onToggle={userSort.toggle} />
                  <SortableHeader label="Requests" sortKey="total_requests" current={userSort.sort} onToggle={userSort.toggle} align="right" />
                  <SortableHeader label="Input Tokens" sortKey="total_input_tokens" current={userSort.sort} onToggle={userSort.toggle} align="right" />
                  <SortableHeader label="Output Tokens" sortKey="total_output_tokens" current={userSort.sort} onToggle={userSort.toggle} align="right" />
                  <SortableHeader label="Errors" sortKey="error_count" current={userSort.sort} onToggle={userSort.toggle} align="right" />
                  <SortableHeader label="Rate-Limited" sortKey="rate_limited_count" current={userSort.sort} onToggle={userSort.toggle} align="right" />
                </tr>
              </thead>
              <tbody>
                {pagedUsers.map((u: any) => (
                  <tr key={u.requester} className="border-b border-gray-100 dark:border-gray-700">
                    <td className="py-2 font-medium text-sm">{u.requester || '—'}</td>
                    <td className="py-2 text-right">{Number(u.total_requests).toLocaleString()}</td>
                    <td className="py-2 text-right">{Number(u.total_input_tokens).toLocaleString()}</td>
                    <td className="py-2 text-right">{Number(u.total_output_tokens).toLocaleString()}</td>
                    <td className="py-2 text-right text-red-600">{Number(u.error_count).toLocaleString()}</td>
                    <td className="py-2 text-right text-amber-600 dark:text-amber-400">{Number(u.rate_limited_count || 0).toLocaleString()}</td>
                  </tr>
                ))}
                {sortedUsers.length === 0 && (
                  <tr><td colSpan={6} className="py-8 text-center text-gray-400 dark:text-gray-500">{usersLoading ? 'Loading…' : 'No user data'}</td></tr>
                )}
              </tbody>
            </table>
          </div>
          <TablePagination page={userSafePage} totalItems={sortedUsers.length} pageSize={userPageSize} onPageChange={setUserPage} onPageSizeChange={setUserPageSize} />
        </CardContent>
      </Card>
    </div>
  )
}

/* ── Permissions Section ──────────────────────────────────────── */

function PermissionsSection() {
  const { data: endpoints, isLoading } = useEndpointsWithPermissions()
  const updatePerm = useUpdateEndpointPermission()
  const removePerm = useRemoveEndpointPermission()

  const [page, setPage] = useState(0)
  const [pageSize, setPageSize] = useState(10)
  const { sort, toggle } = useSort('endpoint_name', 'asc')
  const [expanded, setExpanded] = useState<string | null>(null)
  const [showGrant, setShowGrant] = useState<string | null>(null)
  const [grantPrincipal, setGrantPrincipal] = useState('')
  const [grantType, setGrantType] = useState<'user' | 'group' | 'service_principal'>('group')
  const [grantLevel, setGrantLevel] = useState('CAN_QUERY')

  // Notification state
  const [notification, setNotification] = useState<{ type: 'success' | 'error'; message: string } | null>(null)

  // Per-endpoint ACL sort/pagination
  const [aclPage, setAclPage] = useState(0)
  const [aclPageSize] = useState(5)
  const aclSort = useSort('principal', 'asc')

  // Edit state
  const [editingAcl, setEditingAcl] = useState<{ principal: string; principal_type: string; level: string } | null>(null)

  // Auto-dismiss notification after 4s
  const showNotification = useCallback((type: 'success' | 'error', message: string) => {
    setNotification({ type, message })
    setTimeout(() => setNotification(null), 4000)
  }, [])

  const sorted = useMemo(() => {
    if (!endpoints) return []
    return sortRows(endpoints, sort, (row: any, key: string) => {
      if (key === 'endpoint_name') return (row.endpoint_name || '').toLowerCase()
      if (key === 'state') return (row.state || '').toLowerCase()
      if (key === 'served_models') return (row.served_models || '').toLowerCase()
      if (key === 'task') return (row.task || '').toLowerCase()
      if (key === 'acl_count') return (row.acl || []).length
      return ''
    })
  }, [endpoints, sort])

  const totalPages = Math.max(1, Math.ceil(sorted.length / pageSize))
  const safePage = Math.min(page, totalPages - 1)
  const pagedRows = sorted.slice(safePage * pageSize, (safePage + 1) * pageSize)

  const toggleExpanded = useCallback((name: string) => {
    setExpanded((prev) => (prev === name ? null : name))
    setShowGrant(null)
    setEditingAcl(null)
    setAclPage(0)
  }, [])

  const handleGrant = useCallback((endpointName: string) => {
    if (!grantPrincipal.trim()) return
    updatePerm.mutate({
      endpoint_name: endpointName,
      principal: grantPrincipal.trim(),
      principal_type: grantType,
      permission_level: grantLevel,
    }, {
      onSuccess: (data: any) => {
        setGrantPrincipal('')
        setShowGrant(null)
        if (data?.error) {
          showNotification('error', `Grant failed: ${data.error}`)
        } else {
          showNotification('success', `Granted ${grantLevel} to ${grantPrincipal.trim()} on ${endpointName}`)
        }
      },
      onError: () => {
        showNotification('error', `Failed to grant permission on ${endpointName}`)
      },
    })
  }, [grantPrincipal, grantType, grantLevel, updatePerm, showNotification])

  const handleEdit = useCallback((endpointName: string) => {
    if (!editingAcl) return
    updatePerm.mutate({
      endpoint_name: endpointName,
      principal: editingAcl.principal,
      principal_type: editingAcl.principal_type,
      permission_level: editingAcl.level,
    }, {
      onSuccess: (data: any) => {
        setEditingAcl(null)
        if (data?.error) {
          showNotification('error', `Update failed: ${data.error}`)
        } else {
          showNotification('success', `Updated ${editingAcl.principal} to ${editingAcl.level} on ${endpointName}`)
        }
      },
      onError: () => {
        showNotification('error', `Failed to update permission on ${endpointName}`)
      },
    })
  }, [editingAcl, updatePerm, showNotification])

  const handleRevoke = useCallback((endpointName: string, principal: string, principalType: string) => {
    if (!confirm(`Remove all permissions for "${principal}" on ${endpointName}?`)) return
    removePerm.mutate({ endpoint_name: endpointName, principal, principal_type: principalType }, {
      onSuccess: (data: any) => {
        if (data?.error) {
          showNotification('error', `Revoke failed: ${data.error}`)
        } else {
          showNotification('success', `Removed permissions for ${principal} on ${endpointName}`)
        }
      },
      onError: () => {
        showNotification('error', `Failed to remove permissions for ${principal} on ${endpointName}`)
      },
    })
  }, [removePerm, showNotification])

  if (isLoading) return <div className="text-sm text-gray-400 dark:text-gray-500">Loading endpoint permissions…</div>

  return (
    <Card>
      <CardHeader>
        <CardTitle className="text-base flex items-center gap-2">
          <Shield className="w-4 h-4 text-db-red" /> Endpoint Permissions
        </CardTitle>
      </CardHeader>
      <CardContent>
        {/* Toast notification — fixed top-right */}
        {notification && (
          <div className={`fixed top-4 right-4 z-[100] flex items-center gap-2 px-4 py-3 rounded-lg text-sm shadow-lg animate-in slide-in-from-top-2 fade-in duration-200 max-w-sm ${
            notification.type === 'success'
              ? 'bg-green-50 dark:bg-green-900/80 text-green-700 dark:text-green-300 border border-green-200 dark:border-green-700'
              : 'bg-red-50 dark:bg-red-900/80 text-red-700 dark:text-red-300 border border-red-200 dark:border-red-700'
          }`}>
            {notification.type === 'success'
              ? <CheckCircle className="w-4 h-4 flex-shrink-0" />
              : <AlertCircle className="w-4 h-4 flex-shrink-0" />}
            <span className="flex-1">{notification.message}</span>
            <button onClick={() => setNotification(null)} className="p-0.5 hover:opacity-70"><X className="w-3.5 h-3.5" /></button>
          </div>
        )}

        <p className="text-xs text-gray-500 dark:text-gray-400 mb-4">
          All serving endpoints and their access control lists. Click an endpoint to view and edit permissions.
        </p>
        <div className="overflow-x-auto">
          <table className="w-full text-sm">
            <thead>
              <tr className="border-b dark:border-gray-700 text-left text-gray-500 dark:text-gray-400">
                <th className="pb-2 w-6" />
                <SortableHeader label="Endpoint" sortKey="endpoint_name" current={sort} onToggle={toggle} />
                <SortableHeader label="Status" sortKey="state" current={sort} onToggle={toggle} />
                <SortableHeader label="Task" sortKey="task" current={sort} onToggle={toggle} />
                <SortableHeader label="Served Models" sortKey="served_models" current={sort} onToggle={toggle} />
                <SortableHeader label="Grants" sortKey="acl_count" current={sort} onToggle={toggle} align="right" />
              </tr>
            </thead>
            <tbody>
              {pagedRows.map((ep: any) => {
                const isExpanded = expanded === ep.endpoint_name
                const directAcl = (ep.acl || []).flatMap((a: any) =>
                  (a.permissions || []).map((p: any) => ({
                    ...p,
                    principal: a.principal,
                    principal_type: a.principal_type,
                  })),
                )
                // Sort and paginate ACL rows
                const sortedAcl = sortRows(directAcl, aclSort.sort, (row: any, key: string) => {
                  if (key === 'principal') return (row.principal || '').toLowerCase()
                  if (key === 'principal_type') return (row.principal_type || '').toLowerCase()
                  if (key === 'permission_level') return (row.permission_level || '').toLowerCase()
                  return ''
                })
                const aclTotalPages = Math.max(1, Math.ceil(sortedAcl.length / aclPageSize))
                const aclSafePage = Math.min(aclPage, aclTotalPages - 1)
                const pagedAcl = sortedAcl.slice(aclSafePage * aclPageSize, (aclSafePage + 1) * aclPageSize)

                return (
                  <Fragment key={ep.endpoint_name}>
                    <tr
                      className="border-b border-gray-100 dark:border-gray-700 hover:bg-gray-50 dark:hover:bg-gray-800/40 cursor-pointer"
                      onClick={() => toggleExpanded(ep.endpoint_name)}
                    >
                      <td className="py-2.5 pl-1">
                        {isExpanded
                          ? <ChevronDown className="w-4 h-4 text-gray-400" />
                          : <ChevronRight className="w-4 h-4 text-gray-400" />}
                      </td>
                      <td className="py-2.5 font-medium dark:text-gray-200">
                        <span className="flex items-center gap-1.5">
                          {ep.endpoint_name}
                          {ep.is_foundation_model && (
                            <Badge variant="warning" className="text-[10px]">Foundation Model</Badge>
                          )}
                        </span>
                      </td>
                      <td className="py-2.5">
                        <Badge variant={ep.state === 'READY' ? 'success' : ep.state === 'NOT_READY' ? 'error' : 'default'} className="text-xs">
                          {ep.state}
                        </Badge>
                      </td>
                      <td className="py-2.5 text-gray-500 dark:text-gray-400 text-xs">{ep.task || '—'}</td>
                      <td className="py-2.5 text-xs text-gray-500 dark:text-gray-400 max-w-xs truncate" title={ep.served_models}>
                        {ep.served_models}
                      </td>
                      <td className="py-2.5 text-right font-medium dark:text-gray-300">{directAcl.length}</td>
                    </tr>
                    {isExpanded && (
                      <tr>
                        <td colSpan={6} className="bg-gray-50 dark:bg-gray-800/60 px-4 py-3">
                          <div className="space-y-3">
                            {ep.is_foundation_model && ep.uc_model_name && (
                              <p className="text-xs text-amber-600 dark:text-amber-400">
                                UC Model: <code className="bg-gray-100 dark:bg-gray-700 px-1 rounded">{ep.uc_model_name}</code> — Permissions managed via Unity Catalog grants
                              </p>
                            )}

                            {/* Permissions table — sortable & paginated */}
                            {directAcl.length > 0 ? (
                              <>
                                <table className="w-full text-xs">
                                  <thead>
                                    <tr className="text-left text-gray-500 dark:text-gray-400 border-b dark:border-gray-600">
                                      <SortableHeader label="Principal" sortKey="principal" current={aclSort.sort} onToggle={aclSort.toggle} className="pb-1.5 font-medium text-xs" />
                                      <SortableHeader label="Type" sortKey="principal_type" current={aclSort.sort} onToggle={aclSort.toggle} className="pb-1.5 font-medium text-xs" />
                                      <SortableHeader label="Permission" sortKey="permission_level" current={aclSort.sort} onToggle={aclSort.toggle} className="pb-1.5 font-medium text-xs" />
                                      <th className="pb-1.5 font-medium">Source</th>
                                      <th className="pb-1.5 font-medium w-20 text-right">Actions</th>
                                    </tr>
                                  </thead>
                                  <tbody>
                                    {pagedAcl.map((acl: any, j: number) => {
                                      const isEditing = editingAcl?.principal === acl.principal && editingAcl?.principal_type === acl.principal_type
                                      return (
                                        <tr key={j} className="border-b border-gray-200 dark:border-gray-700/50">
                                          <td className="py-1.5 font-medium dark:text-gray-200">{acl.principal}</td>
                                          <td className="py-1.5">
                                            <Badge variant={acl.principal_type === 'group' ? 'info' : acl.principal_type === 'service_principal' ? 'warning' : 'default'} className="text-[10px]">
                                              {acl.principal_type}
                                            </Badge>
                                          </td>
                                          <td className="py-1.5">
                                            {isEditing ? (
                                              <select
                                                value={editingAcl!.level}
                                                onChange={(e) => setEditingAcl({ principal: editingAcl!.principal, principal_type: editingAcl!.principal_type, level: e.target.value })}
                                                onClick={(e) => e.stopPropagation()}
                                                className="px-1.5 py-0.5 text-[10px] border rounded dark:bg-gray-800 dark:border-gray-600 dark:text-gray-200"
                                              >
                                                {ep.is_foundation_model ? (
                                                  <option value="EXECUTE">EXECUTE</option>
                                                ) : (
                                                  <>
                                                    <option value="CAN_QUERY">CAN_QUERY</option>
                                                    <option value="CAN_MANAGE">CAN_MANAGE</option>
                                                    <option value="CAN_VIEW">CAN_VIEW</option>
                                                  </>
                                                )}
                                              </select>
                                            ) : (
                                              <Badge variant={acl.permission_level === 'CAN_MANAGE' ? 'error' : 'success'} className="text-[10px]">
                                                {acl.permission_level}
                                              </Badge>
                                            )}
                                          </td>
                                          <td className="py-1.5 text-gray-500 dark:text-gray-400">
                                            {acl.inherited ? `inherited from ${acl.inherited_from_object || '…'}` : 'direct'}
                                          </td>
                                          <td className="py-1.5 text-right">
                                            {!acl.inherited && (
                                              <div className="flex items-center justify-end gap-1.5">
                                                {isEditing ? (
                                                  <>
                                                    <button
                                                      onClick={(e) => { e.stopPropagation(); handleEdit(ep.endpoint_name) }}
                                                      disabled={updatePerm.isPending}
                                                      className="text-green-600 hover:text-green-700 dark:text-green-400 disabled:opacity-50"
                                                      title="Save"
                                                    >
                                                      <CheckCircle className="w-3.5 h-3.5" />
                                                    </button>
                                                    <button
                                                      onClick={(e) => { e.stopPropagation(); setEditingAcl(null) }}
                                                      className="text-gray-400 hover:text-gray-600"
                                                      title="Cancel"
                                                    >
                                                      <X className="w-3.5 h-3.5" />
                                                    </button>
                                                  </>
                                                ) : (
                                                  <>
                                                    {!ep.is_foundation_model && (
                                                      <button
                                                        onClick={(e) => { e.stopPropagation(); setEditingAcl({ principal: acl.principal, principal_type: acl.principal_type, level: acl.permission_level }) }}
                                                        className="text-blue-500 hover:text-blue-700 dark:text-blue-400 disabled:opacity-50"
                                                        title="Edit permission"
                                                      >
                                                        <Pencil className="w-3.5 h-3.5" />
                                                      </button>
                                                    )}
                                                    <button
                                                      onClick={(e) => { e.stopPropagation(); handleRevoke(ep.endpoint_name, acl.principal, acl.principal_type) }}
                                                      disabled={removePerm.isPending}
                                                      className="text-red-500 hover:text-red-700 dark:text-red-400 disabled:opacity-50"
                                                      title="Remove permission"
                                                    >
                                                      <Trash2 className="w-3.5 h-3.5" />
                                                    </button>
                                                  </>
                                                )}
                                              </div>
                                            )}
                                          </td>
                                        </tr>
                                      )
                                    })}
                                  </tbody>
                                </table>
                                {sortedAcl.length > aclPageSize && (
                                  <TablePagination page={aclSafePage} totalItems={sortedAcl.length} pageSize={aclPageSize} onPageChange={setAclPage} onPageSizeChange={() => {}} />
                                )}
                              </>
                            ) : (
                              <p className="text-xs text-gray-400 dark:text-gray-500 italic">
                                No explicit grants — using default workspace permissions.
                              </p>
                            )}

                            {/* Add grant */}
                            {showGrant === ep.endpoint_name ? (
                              <div className="flex items-end gap-2 bg-white dark:bg-gray-900 border dark:border-gray-700 rounded-lg p-3">
                                <div className="flex-1 min-w-0">
                                  <label className="block text-[10px] font-medium text-gray-500 dark:text-gray-400 mb-1">Principal</label>
                                  <PrincipalAutocomplete
                                    value={grantPrincipal}
                                    onChange={setGrantPrincipal}
                                    onSelect={(p) => {
                                      setGrantPrincipal(p.email || p.display_name)
                                      setGrantType(p.type as any)
                                    }}
                                    placeholder="Search users, groups, or service principals..."
                                  />
                                </div>
                                {!ep.is_foundation_model && (
                                  <div>
                                    <label className="block text-[10px] font-medium text-gray-500 dark:text-gray-400 mb-1">Type</label>
                                    <select
                                      value={grantType}
                                      onChange={(e) => setGrantType(e.target.value as any)}
                                      className="px-2 py-1 text-xs border rounded dark:bg-gray-800 dark:border-gray-600 dark:text-gray-200"
                                      onClick={(e) => e.stopPropagation()}
                                    >
                                      <option value="group">Group</option>
                                      <option value="user">User</option>
                                      <option value="service_principal">Service Principal</option>
                                    </select>
                                  </div>
                                )}
                                {!ep.is_foundation_model && (
                                  <div>
                                    <label className="block text-[10px] font-medium text-gray-500 dark:text-gray-400 mb-1">Permission</label>
                                    <select
                                      value={grantLevel}
                                      onChange={(e) => setGrantLevel(e.target.value)}
                                      className="px-2 py-1 text-xs border rounded dark:bg-gray-800 dark:border-gray-600 dark:text-gray-200"
                                      onClick={(e) => e.stopPropagation()}
                                    >
                                      <option value="CAN_QUERY">CAN_QUERY</option>
                                      <option value="CAN_MANAGE">CAN_MANAGE</option>
                                      <option value="CAN_VIEW">CAN_VIEW</option>
                                    </select>
                                  </div>
                                )}
                                <button
                                  onClick={(e) => { e.stopPropagation(); handleGrant(ep.endpoint_name) }}
                                  disabled={updatePerm.isPending || !grantPrincipal.trim()}
                                  className="px-3 py-1 text-xs font-medium bg-db-red text-white rounded hover:bg-db-red/90 disabled:opacity-50"
                                >
                                  {updatePerm.isPending ? '…' : 'Grant'}
                                </button>
                                <button
                                  onClick={(e) => { e.stopPropagation(); setShowGrant(null) }}
                                  className="p-1 text-gray-400 hover:text-gray-600"
                                >
                                  <X className="w-4 h-4" />
                                </button>
                              </div>
                            ) : (
                              <button
                                onClick={(e) => { e.stopPropagation(); setShowGrant(ep.endpoint_name); setGrantPrincipal(''); setGrantLevel(ep.is_foundation_model ? 'EXECUTE' : 'CAN_QUERY') }}
                                className="inline-flex items-center gap-1 text-xs text-blue-600 dark:text-blue-400 hover:underline"
                              >
                                <Plus className="w-3.5 h-3.5" /> Add permission
                              </button>
                            )}
                          </div>
                        </td>
                      </tr>
                    )}
                  </Fragment>
                )
              })}
              {sorted.length === 0 && (
                <tr><td colSpan={6} className="py-8 text-center text-gray-400 dark:text-gray-500">No serving endpoints found</td></tr>
              )}
            </tbody>
          </table>
        </div>
        <TablePagination page={safePage} totalItems={sorted.length} pageSize={pageSize} onPageChange={setPage} onPageSizeChange={setPageSize} />
      </CardContent>
    </Card>
  )
}

/* ── Metrics Section (metrics + request logs) ────────────────── */

function MetricsSection() {
  const { data: metrics, isLoading } = useGatewayMetrics(24)
  const { data: timeseries } = useGatewayUsageTimeseries(1) // last 24h
  const { data: logs, isLoading: logsLoading } = useGatewayInferenceLogs(100)
  const [logPage, setLogPage] = useState(0)
  const [logPageSize, setLogPageSize] = useState(10)
  const logSort = useSort('request_time', 'desc')

  const requestData = timeseries?.map((t: any) => ({
    timestamp: t.hour,
    value: Number(t.request_count || 0),
  })) || []

  const errorData = timeseries?.map((t: any) => ({
    timestamp: t.hour,
    value: t.request_count > 0 ? (Number(t.error_count) * 100 / Number(t.request_count)) : 0,
  })) || []

  const allLogs = logs || []
  const sortedLogs = useMemo(
    () =>
      sortRows(allLogs, logSort.sort, (l: any, key) => {
        if (key === 'request_time') return l.request_time ? new Date(l.request_time).getTime() : 0
        if (key === 'endpoint_name') return (l.endpoint_name || '').toLowerCase()
        if (key === 'requester') return (l.requester || '').toLowerCase()
        if (key === 'input_tokens') return Number(l.input_tokens || 0)
        if (key === 'output_tokens') return Number(l.output_tokens || 0)
        if (key === 'status_code') return Number(l.status_code || 0)
        if (key === 'streaming') return l.streaming ? 'yes' : 'no'
        return ''
      }),
    [allLogs, logSort.sort],
  )
  const logTotalPages = Math.max(1, Math.ceil(sortedLogs.length / logPageSize))
  const logSafePage = Math.min(logPage, logTotalPages - 1)
  const pagedLogs = sortedLogs.slice(logSafePage * logPageSize, (logSafePage + 1) * logPageSize)

  return (
    <div className="space-y-6">
      {/* KPIs */}
      <div className="grid grid-cols-2 sm:grid-cols-3 lg:grid-cols-6 gap-3">
        <KpiCard title="Total Requests" value={metrics?.total_requests ?? 0} format="number" />
        <KpiCard title="Total Errors" value={metrics?.total_errors ?? 0} format="number" />
        <KpiCard title="Error Rate" value={metrics?.error_rate ?? 0} format="percentage" />
        <KpiCard title="Input Tokens" value={metrics?.total_input_tokens ?? 0} format="number" />
        <KpiCard title="Output Tokens" value={metrics?.total_output_tokens ?? 0} format="number" />
        <KpiCard title="Unique Users" value={metrics?.unique_users ?? 0} format="number" />
      </div>

      {/* Charts */}
      <div className="grid grid-cols-1 lg:grid-cols-2 gap-6">
        <Card>
          <CardHeader><CardTitle className="text-base">Requests (24h)</CardTitle></CardHeader>
          <CardContent>
            {requestData.length ? <LineChart data={requestData} name="Requests/hr" color={DB_CHART.primary} /> : <div className="text-gray-400 dark:text-gray-500 text-center py-12">{isLoading ? 'Loading…' : 'No data'}</div>}
          </CardContent>
        </Card>
        <Card>
          <CardHeader><CardTitle className="text-base">Error Rate (24h)</CardTitle></CardHeader>
          <CardContent>
            {errorData.length ? <LineChart data={errorData} name="Error Rate (%)" color={DB_CHART.error} /> : <div className="text-gray-400 dark:text-gray-500 text-center py-12">{isLoading ? 'Loading…' : 'No data'}</div>}
          </CardContent>
        </Card>
      </div>

      {/* Per-task breakdown */}
      {metrics?.by_task && metrics.by_task.length > 0 && (
        <TaskMetricsTable tasks={metrics.by_task} />
      )}

      {/* Request Logs */}
      <Card>
        <CardHeader>
          <CardTitle className="text-base flex items-center gap-2">
            <ScrollText className="w-4 h-4 text-db-orange" /> Recent Request Logs
          </CardTitle>
        </CardHeader>
        <CardContent>
          <p className="text-xs text-gray-500 mb-4">
            Individual requests from <code className="text-xs bg-gray-100 dark:bg-gray-700 px-1 rounded">system.serving.endpoint_usage</code>.
          </p>
          <div className="overflow-x-auto">
            <table className="w-full text-sm">
              <thead>
                <tr className="border-b dark:border-gray-700 text-left text-gray-500 dark:text-gray-400">
                  <SortableHeader label="Time" sortKey="request_time" current={logSort.sort} onToggle={logSort.toggle} />
                  <SortableHeader label="Endpoint" sortKey="endpoint_name" current={logSort.sort} onToggle={logSort.toggle} />
                  <SortableHeader label="User" sortKey="requester" current={logSort.sort} onToggle={logSort.toggle} />
                  <SortableHeader label="Input Tokens" sortKey="input_tokens" current={logSort.sort} onToggle={logSort.toggle} align="right" />
                  <SortableHeader label="Output Tokens" sortKey="output_tokens" current={logSort.sort} onToggle={logSort.toggle} align="right" />
                  <SortableHeader label="Status" sortKey="status_code" current={logSort.sort} onToggle={logSort.toggle} />
                  <SortableHeader label="Streaming" sortKey="streaming" current={logSort.sort} onToggle={logSort.toggle} />
                </tr>
              </thead>
              <tbody>
                {pagedLogs.map((l: any, i: number) => (
                  <tr key={l.request_id || i} className="border-b border-gray-100 dark:border-gray-700">
                    <td className="py-2 text-xs text-gray-500">
                      {l.request_time ? format(new Date(l.request_time), 'MMM dd HH:mm:ss') : '—'}
                    </td>
                    <td className="py-2 font-medium text-sm">{l.endpoint_name || '—'}</td>
                    <td className="py-2 text-gray-500 text-xs max-w-[200px] truncate">{l.requester || '—'}</td>
                    <td className="py-2 text-right text-xs">{Number(l.input_tokens || 0).toLocaleString()}</td>
                    <td className="py-2 text-right text-xs">{Number(l.output_tokens || 0).toLocaleString()}</td>
                    <td className="py-2 text-center">
                      <span className={`inline-block w-2 h-2 rounded-full ${
                        (l.status_code || 0) >= 400 ? 'bg-red-500' : 'bg-green-500'
                      }`} />
                      <span className="ml-1 text-xs text-gray-500">{l.status_code}</span>
                    </td>
                    <td className="py-2 text-center text-xs text-gray-400">{l.streaming ? 'Yes' : 'No'}</td>
                  </tr>
                ))}
                {sortedLogs.length === 0 && (
                  <tr><td colSpan={7} className="py-8 text-center text-gray-400 dark:text-gray-500">{logsLoading ? 'Loading…' : 'No request logs'}</td></tr>
                )}
              </tbody>
            </table>
          </div>
          <TablePagination page={logSafePage} totalItems={sortedLogs.length} pageSize={logPageSize} onPageChange={setLogPage} onPageSizeChange={setLogPageSize} />
        </CardContent>
      </Card>
    </div>
  )
}

/* ── Task Metrics Table (paginated) ──────────────────────────── */

function TaskMetricsTable({ tasks }: { tasks: any[] }) {
  const [page, setPage] = useState(0)
  const [pageSize, setPageSize] = useState(10)
  const { sort, toggle } = useSort('requests', 'desc')

  const sorted = useMemo(
    () =>
      sortRows(tasks, sort, (t: any, key) => {
        if (key === 'task') return (t.task || '').toLowerCase()
        if (key === 'requests') return Number(t.requests || 0)
        if (key === 'input_tokens') return Number(t.input_tokens || 0)
        if (key === 'output_tokens') return Number(t.output_tokens || 0)
        if (key === 'errors') return Number(t.errors || 0)
        return 0
      }),
    [tasks, sort],
  )

  const totalPages = Math.max(1, Math.ceil(sorted.length / pageSize))
  const safePage = Math.min(page, totalPages - 1)
  const pagedTasks = sorted.slice(safePage * pageSize, (safePage + 1) * pageSize)

  return (
    <Card>
      <CardHeader><CardTitle className="text-base">Metrics by Task Type (24h)</CardTitle></CardHeader>
      <CardContent>
        <div className="overflow-x-auto">
          <table className="w-full text-sm">
            <thead>
              <tr className="border-b dark:border-gray-700 text-left text-gray-500 dark:text-gray-400">
                <SortableHeader label="Task" sortKey="task" current={sort} onToggle={toggle} />
                <SortableHeader label="Requests" sortKey="requests" current={sort} onToggle={toggle} align="right" />
                <SortableHeader label="Input Tokens" sortKey="input_tokens" current={sort} onToggle={toggle} align="right" />
                <SortableHeader label="Output Tokens" sortKey="output_tokens" current={sort} onToggle={toggle} align="right" />
                <SortableHeader label="Errors" sortKey="errors" current={sort} onToggle={toggle} align="right" />
              </tr>
            </thead>
            <tbody>
              {pagedTasks.map((t: any) => (
                <tr key={t.task} className="border-b border-gray-100 dark:border-gray-700">
                  <td className="py-2 font-mono text-sm">{t.task}</td>
                  <td className="py-2 text-right">{Number(t.requests).toLocaleString()}</td>
                  <td className="py-2 text-right">{Number(t.input_tokens).toLocaleString()}</td>
                  <td className="py-2 text-right">{Number(t.output_tokens).toLocaleString()}</td>
                  <td className="py-2 text-right text-red-600">{Number(t.errors).toLocaleString()}</td>
                </tr>
              ))}
            </tbody>
          </table>
        </div>
        <TablePagination page={safePage} totalItems={sorted.length} pageSize={pageSize} onPageChange={setPage} onPageSizeChange={setPageSize} />
      </CardContent>
    </Card>
  )
}

/* ── Rate Limits & Guardrails Section ────────────────────────── */

function RateLimitsAndGuardrailsSection() {
  const { data: limits, isLoading: limitsLoading } = useGatewayRateLimits()
  const { data: guardrails, isLoading: guardrailsLoading } = useGatewayGuardrails()
  const [page, setPage] = useState(0)
  const [pageSize, setPageSize] = useState(10)
  const { sort, toggle } = useSort('endpoint_name', 'asc')

  const allLimits = limits || []
  const sorted = useMemo(
    () =>
      sortRows(allLimits, sort, (l: any, key) => {
        if (key === 'endpoint_name') return (l.endpoint_name || '').toLowerCase()
        if (key === 'calls') return Number(l.calls || 0)
        if (key === 'renewal_period') return (l.renewal_period || '').toLowerCase()
        if (key === 'key') return (l.key || '').toLowerCase()
        return ''
      }),
    [allLimits, sort],
  )

  const totalPages = Math.max(1, Math.ceil(sorted.length / pageSize))
  const safePage = Math.min(page, totalPages - 1)
  const pagedLimits = sorted.slice(safePage * pageSize, (safePage + 1) * pageSize)

  if (limitsLoading && guardrailsLoading) return <div className="text-sm text-gray-400 dark:text-gray-500">Loading…</div>

  return (
    <div className="space-y-6">
      {/* Rate Limits */}
      <Card>
        <CardHeader>
          <CardTitle className="text-base flex items-center gap-2">
            <ShieldAlert className="w-4 h-4 text-yellow-600" /> Rate Limits
          </CardTitle>
        </CardHeader>
        <CardContent>
          <p className="text-xs text-gray-500 dark:text-gray-400 mb-4">
            Rate limits configured on serving endpoints via the legacy (per-endpoint) AI Gateway.
          </p>
          <div className="overflow-x-auto">
            <table className="w-full text-sm">
              <thead>
                <tr className="border-b dark:border-gray-700 text-left text-gray-500 dark:text-gray-400">
                  <SortableHeader label="Endpoint" sortKey="endpoint_name" current={sort} onToggle={toggle} />
                  <SortableHeader label="Calls" sortKey="calls" current={sort} onToggle={toggle} align="right" />
                  <SortableHeader label="Renewal Period" sortKey="renewal_period" current={sort} onToggle={toggle} />
                  <SortableHeader label="Key" sortKey="key" current={sort} onToggle={toggle} />
                </tr>
              </thead>
              <tbody>
                {pagedLimits.map((l: any, i: number) => (
                  <tr key={i} className="border-b border-gray-100 dark:border-gray-700">
                    <td className="py-2 font-medium">{l.endpoint_name}</td>
                    <td className="py-2 text-right">{l.calls?.toLocaleString() ?? '—'}</td>
                    <td className="py-2">
                      <Badge variant="info" className="text-xs">{l.renewal_period || '—'}</Badge>
                    </td>
                    <td className="py-2 text-gray-500">{l.key || '—'}</td>
                  </tr>
                ))}
                {sorted.length === 0 && (
                  <tr><td colSpan={4} className="py-8 text-center text-gray-400 dark:text-gray-500">No rate limits configured on any endpoint</td></tr>
                )}
              </tbody>
            </table>
          </div>
          <TablePagination page={safePage} totalItems={sorted.length} pageSize={pageSize} onPageChange={setPage} onPageSizeChange={setPageSize} />
        </CardContent>
      </Card>

      {/* Guardrails */}
      <Card>
        <CardHeader>
          <CardTitle className="text-base flex items-center gap-2">
            <ShieldCheck className="w-4 h-4 text-green-600" /> Guardrails
          </CardTitle>
        </CardHeader>
        <CardContent>
          <p className="text-xs text-gray-500 dark:text-gray-400 mb-4">
            Safety guardrails configured on serving endpoints via the legacy (per-endpoint) AI Gateway.
          </p>
          {guardrails && guardrails.length > 0 ? (
            <div className="space-y-4">
              {guardrails.map((g: any, i: number) => (
                <div key={i} className="border dark:border-gray-700 rounded-lg p-4">
                  <div className="font-medium dark:text-gray-200 mb-2">{g.endpoint_name}</div>
                  {g.guardrails?.input && (
                    <div className="mb-2">
                      <span className="text-xs font-semibold text-gray-500 dark:text-gray-400 uppercase">Input Guardrails</span>
                      <div className="mt-1 flex gap-2 flex-wrap">
                        {g.guardrails.input.pii && (
                          <Badge variant="warning" className="text-xs">PII: {g.guardrails.input.pii.behavior}</Badge>
                        )}
                        {g.guardrails.input.safety && (
                          <Badge variant="error" className="text-xs">Safety: ON</Badge>
                        )}
                      </div>
                    </div>
                  )}
                  {g.guardrails?.output && (
                    <div>
                      <span className="text-xs font-semibold text-gray-500 dark:text-gray-400 uppercase">Output Guardrails</span>
                      <div className="mt-1 flex gap-2 flex-wrap">
                        {g.guardrails.output.pii && (
                          <Badge variant="warning" className="text-xs">PII: {g.guardrails.output.pii.behavior}</Badge>
                        )}
                        {g.guardrails.output.safety && (
                          <Badge variant="error" className="text-xs">Safety: ON</Badge>
                        )}
                      </div>
                    </div>
                  )}
                </div>
              ))}
            </div>
          ) : (
            <div className="text-gray-400 dark:text-gray-500 text-center py-8">No guardrails configured on any endpoint</div>
          )}
        </CardContent>
      </Card>
    </div>
  )
}

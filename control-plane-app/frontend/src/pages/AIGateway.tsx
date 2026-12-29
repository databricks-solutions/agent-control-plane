import { useState, useMemo, useEffect, Fragment, type ReactNode } from 'react'
import { useIsFetching } from '@tanstack/react-query'
import {
  useUnityUsage,
  useThrottling,
  useFallbackRouting,
  type UagBreakdownRow,
  useUagBudgetStatus,
  useBudgetSpend,
  type UagBudgetStatus,
  useCreateBudget,
  useUpdateBudget,
  useDeleteBudget,
  fetchBudgetRaw,
  type BudgetWritePayload,
  useGatewayServices,
  type GatewayService,
  type GrantKind,
  useRefreshGateway,
  useCurrentUser,
  useSeesAccountWide,
  useUsageExplorer,
  type UsageExplorer,
  useDailyActivity,
  useCodingSessions,
  useModelPerformance,
  useWorkspaceDirectory,
  type CodingSessionRow,
  type ModelPerformanceRow,
  useTokenEfficiency,
  type TokenEfficiencyRow,
  useRequestTagCoverage,
  type RequestTagServiceRow,
} from '@/api/hooks'
import { useSearchParams } from 'react-router-dom'
import { WorkspaceSelect, workspaceOption } from '@/components/WorkspaceSelect'
import { ModelCreatorCard } from '@/components/ModelCreatorCard'
import { spendLabel, spendSourceNote } from '@/lib/spendSource'
import { TimeRangePicker } from '@/components/TimeRangePicker'
import { GRAINS, useTimeRange, rollupTimestamps, rollupByGrain, bucketLabel, type Grain } from '@/lib/timeRange'
import { StackedBarChart } from '@/components/charts/StackedBarChart'
import { useChartColor } from '@/lib/useChartColor'
import { SmartRoutingTab } from '@/components/SmartRoutingTab'
import { GatewaySpendTab } from '@/components/GatewaySpendTab'
import { CodingMixCard } from '@/components/CodingMixCard'
import { AiFunctionsTab, BudgetDenialsCard, DelegationCard, UsersBySourceCard } from '@/components/GatewayUsageFields'
import { MigrationHelper } from '@/components/MigrationHelper'
import { RefreshButton } from '@/components/RefreshButton'
import { formatAsOf } from '@/lib/formatters'
import { SortableHeader, useSort, sortRows } from '@/components/SortableTable'
import { Card, CardContent, CardHeader, CardTitle } from '@/components/ui/card'
import { Badge } from '@/components/ui/badge'
import { Button } from '@/components/ui/button'
import { KpiCard } from '@/components/KpiCard'
import { TablePagination } from '@/components/TablePagination'
import { LineChart } from '@/components/charts/LineChart'
import { AccessPanel } from '@/components/AccessPanel'
import { DB_CHART, DB_COLORS } from '@/lib/brand'
import {
  ShieldAlert,
  ExternalLink,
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
  Wallet,
  Layers,
  Activity,
  Terminal,
  SquareFunction,
  Gauge,
  Tag,
  Shuffle,
  ArrowRightLeft,
  Receipt,
} from 'lucide-react'

/* ── tab definitions ─────────────────────────────────────────── */
const baseTabs = [
  { id: 'services', label: 'Services', icon: Layers },
  { id: 'unity', label: 'Usage', icon: Activity },
  { id: 'spend', label: 'Spend', icon: Receipt },
  { id: 'coding', label: 'Coding Agents', icon: Terminal },
  { id: 'aifunctions', label: 'AI Functions', icon: SquareFunction },
  { id: 'routing', label: 'Smart Routing', icon: Shuffle },
  { id: 'performance', label: 'Performance', icon: Gauge },
  { id: 'budgets', label: 'Budgets', icon: Wallet },
  { id: 'migration', label: 'Migration Helper', icon: ArrowRightLeft },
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



type TabId = 'services' | 'unity' | 'spend' | 'coding' | 'aifunctions' | 'routing' | 'performance' | 'budgets' | 'migration'

export default function AIGatewayPage() {
  // Deep links such as /ai-gateway?tab=unity (used by the Tools and AgentDetail pages).
  const [searchParams] = useSearchParams()
  const [activeTab, setActiveTab] = useState<TabId>(() => {
    const requested = searchParams.get('tab')
    // ?tab=legacy is the old name of the Migration Helper tab
    const id = requested === 'legacy' ? 'migration' : requested
    return baseTabs.some((t) => t.id === id) ? (id as TabId) : 'services'
  })
  const refreshGateway = useRefreshGateway()
  const isFetchingGateway = useIsFetching({ queryKey: ['gateway'] }) > 0
  // Usage and Coding Agents read the 30-day gateway caches; Smart Routing keeps its
  // 7 / 30 / 90-day windows (pre-aggregated) and shares only the grain.
  const time = useTimeRange('gateway', { preset: 'last28', grain: 'day' }, 30)
  const range = { start: time.range.start, end: time.range.end, days: time.range.days }
  const grain = time.range.grain
  const setGrain = (g: Grain) => time.setState({ ...time.state, grain: g })
  // Spend reads the request-level cost cache (12 months), so it has its own range.
  const spendTime = useTimeRange('gateway-spend', { preset: 'last28', grain: 'day' }, 365)
  // Budgets: gateway spend per budget (cost cache, 12 months) and budget denials (usage, 30 days).
  const budgetTime = useTimeRange('gateway-budgets', { preset: 'last28', grain: 'day' }, 365)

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
          {(activeTab === 'unity' || activeTab === 'coding' || activeTab === 'aifunctions') && (
            <TimeRangePicker state={time.state} onChange={time.setState} range={time.range} maxDays={30}
              historyNote="Unity Gateway usage, coding sessions, AI Functions and daily activity are cached for 30 days." />
          )}
          {activeTab === 'spend' && (
            <TimeRangePicker state={spendTime.state} onChange={spendTime.setState} range={spendTime.range} maxDays={365}
              historyNote="Request-level cost is kept for 12 months, from the day the Unity Gateway cost table started." />
          )}
          {activeTab === 'budgets' && (
            <TimeRangePicker state={budgetTime.state} onChange={budgetTime.setState} range={budgetTime.range} maxDays={365}
              historyNote="Spend per budget is kept for 12 months; requests blocked by budgets for 30 days. Budget status above the charts is always the current budget period." />
          )}
          {activeTab === 'routing' && <GrainToggle grain={grain} onChange={setGrain} />}
          <RefreshButton
            onRefresh={() => refreshGateway.mutate()}
            isPending={refreshGateway.isPending || isFetchingGateway}
            lastSynced={null}
            title="Reload the latest synced data (discovery runs every 30 min)"
          />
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
          Serving endpoints that still take traffic outside Unity Gateway, and what each one moves to,
          are under <span className="font-medium">Migration Helper</span>.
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
          <UsageExplorerSection range={range} grain={grain} />
          <UsersBySourceCard range={range} grain={grain} />
          <DelegationCard range={range} />
          <RequestTagCoverageCard />
        </div>
      )}

      {/* Spend — actual request cost (system.ai_gateway.cost) */}
      {activeTab === 'spend' && (
        <GatewaySpendTab range={{ start: spendTime.range.start, end: spendTime.range.end }} grain={spendTime.range.grain} />
      )}

      {/* Coding agents — session_metadata */}
      {activeTab === 'coding' && <CodingAgentsTab range={range} grain={grain} />}

      {/* AI Functions — ai_classify, ai_parse_document, ai_query, ... */}
      {activeTab === 'aifunctions' && <AiFunctionsTab range={range} grain={grain} />}

      {/* Smart routing — savings vs baseline, routed share, model mix */}
      {activeTab === 'routing' && <SmartRoutingTab grain={grain} />}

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
      {activeTab === 'budgets' && <BudgetsTab range={{ start: budgetTime.range.start, end: budgetTime.range.end }} grain={budgetTime.range.grain} />}

      {/* Migration Helper — legacy serving endpoints still bypassing Unity Gateway */}
      {activeTab === 'migration' && <MigrationHelper />}
    </div>
  )
}

/** Day / Week / Month only, for tabs whose window is fixed (Smart Routing). */
function GrainToggle({ grain, onChange }: { grain: Grain; onChange: (g: Grain) => void }) {
  return (
    <div className="flex rounded-md border border-gray-200 dark:border-gray-700 overflow-hidden text-sm" role="group" aria-label="Granularity">
      {GRAINS.map((g) => (
        <button key={g.id} type="button" aria-pressed={grain === g.id} onClick={() => onChange(g.id)}
          className={`px-3 py-1.5 ${grain === g.id ? 'bg-db-red text-white' : 'text-gray-600 dark:text-gray-300 hover:bg-gray-50 dark:hover:bg-gray-800'}`}>
          {g.label}
        </button>
      ))}
    </div>
  )
}

const perGrain = (g: Grain) => (g === 'month' ? 'month' : g === 'week' ? 'week' : 'day')
type GwRange = { start: string; end: string; days: number }

/* ── Budgets (native account budgets, read-only) ───────────────── */

type BudgetRow = UagBudgetStatus['budgets'][number]

function BudgetsTab({ range, grain }: { range: { start: string; end: string }; grain: Grain }) {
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

      <BudgetGatewaySpendCard range={range} grain={grain} />
      <BudgetDenialsCard range={range} grain={grain} />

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

/** Spend the gateway itself attributed to each budget (system.ai_gateway.cost budget_ids) in
 *  the page's date range — minutes fresh, unlike billing-based "Spent (MTD)" above. */
function BudgetGatewaySpendCard({ range, grain }: { range: { start: string; end: string }; grain: Grain }) {
  const { data } = useBudgetSpend(range)
  const cc = useChartColor()
  const rows = data?.budgets ?? []
  const label = (id: string) => rows.find((r) => r.budget_id === id)?.display_name ?? `${id.slice(0, 8)}…`
  const { chartRows, series, colors } = useMemo(() => {
    const top = rows.slice(0, 8).map((r) => r.budget_id)
    const byDay: Record<string, Record<string, any>> = {}
    ;(data?.daily ?? []).forEach((d) => {
      if (!top.includes(d.budget_id)) return
      const r = (byDay[d.usage_date] ??= { date: d.usage_date })
      r[label(d.budget_id)] = (r[label(d.budget_id)] ?? 0) + d.spend_usd
    })
    const daily = Object.values(byDay).sort((x, y) => x.date.localeCompare(y.date)) as Array<{ date: string }>
    const s = top.map(label)
    return {
      chartRows: rollupByGrain(daily, grain).map((r: any) => ({ ...r, period: bucketLabel(r.date, grain) })),
      series: s,
      colors: Object.fromEntries(s.map((k, i) => [k, cc(DB_COLORS[i % DB_COLORS.length])])),
    }
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [data, grain, cc])
  if (!rows.length) return null
  return (
    <Card>
      <CardHeader>
        <CardTitle className="text-base">Gateway Spend by Budget</CardTitle>
        <p className="text-[11px] text-gray-400 dark:text-gray-500 max-w-3xl">
          Spend Unity Gateway attributed to each budget in this date range, from the request-level cost table (list price;
          estimated provider cost for external models). A request counts toward every budget whose scope matches it, so these
          don’t add up to total spend. Progress against each cap (current budget period) is in Budget Status above.
          {data?.scoped ? ' Only spend from the workspaces you administer.' : ''}
          {rows.some((r) => !r.display_name) && ' Budgets show their id when the discovery job can’t read the account budget list.'}
        </p>
      </CardHeader>
      <CardContent className="space-y-5">
        {chartRows.length > 0 && (
          <StackedBarChart data={chartRows} nameKey="period" series={series} colors={colors} height={240}
            valueFormatter={(v) => fmtUsd(Number(v))} showTotals={chartRows.length <= 31} />
        )}
        <div className="overflow-x-auto">
          <table className="w-full text-sm">
            <thead className="border-b dark:border-gray-700 text-left text-xs text-gray-500">
              <tr>
                <th className="py-2 px-2">Budget</th><th className="py-2 px-2 text-right">Spend</th>
                <th className="py-2 px-2 text-right">Cap</th><th className="py-2 px-2">Period</th>
                <th className="py-2 px-2 text-right">Requests</th><th className="py-2 px-2">Action</th>
              </tr>
            </thead>
            <tbody>
              {rows.map((r) => (
                <tr key={r.budget_id} className="border-b border-gray-100 dark:border-gray-700/50">
                  <td className="py-1.5 px-2">
                    {r.display_name ?? <span className="font-mono text-xs text-gray-500">{r.budget_id}</span>}
                  </td>
                  <td className="py-1.5 px-2 text-right tabular-nums">{fmtUsd(r.spend_usd)}</td>
                  <td className="py-1.5 px-2 text-right tabular-nums">{r.limit_usd ? fmtUsd(r.limit_usd) : '—'}</td>
                  <td className="py-1.5 px-2 text-xs text-gray-500">{r.time_period ? r.time_period.toLowerCase() : '—'}</td>
                  <td className="py-1.5 px-2 text-right tabular-nums">{fmtCompact(r.requests)}</td>
                  <td className="py-1.5 px-2 text-xs">{r.display_name ? (r.enforce ? 'Blocks at cap' : 'Alerts only') : '—'}</td>
                </tr>
              ))}
            </tbody>
          </table>
        </div>
      </CardContent>
    </Card>
  )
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

const EXPLORER_EXTRA_LABELS: Record<string, { title: string; labels?: Record<string, string> }> = {
  status_code: { title: 'Status Code' },
  route_action: { title: 'Routing Outcomes (attempts)', labels: { INITIAL_ATTEMPT: 'Initial', FALLBACK: 'Fallback' } },
  mcp_method: { title: 'MCP Methods' },
}

function ExplorerBreakdown({ dim, rows }: { dim: string; rows: Array<{ key: string; requests: number }> }) {
  const meta = EXPLORER_DIM_LABELS[dim] || EXPLORER_EXTRA_LABELS[dim] || { title: dim }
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

/** Per-tool MCP activity for the Explorer's filters (uag_mcp_tool_usage_daily). */
function ExplorerMcpToolsCard({ data }: { data?: UsageExplorer['mcp_tools'] }) {
  const { sort, toggle } = useSort<string>('requests', 'desc')
  const [page, setPage] = useState(0)
  const [pageSize, setPageSize] = useState(10)
  const rows = data?.tools ?? []
  const sorted = useMemo(() => sortRows(rows, sort, (r: any, k) =>
    typeof r[k] === 'number' ? r[k] : String(r[k] || '').toLowerCase()), [rows, sort])
  if (!rows.length) return null
  const tt = data!.totals
  return (
    <Card>
      <CardHeader>
        <CardTitle className="text-sm">MCP Tools</CardTitle>
        <p className="text-[11px] text-gray-400 dark:text-gray-500">
          {fmtInt(tt.requests ?? 0)} MCP calls across {fmtInt(tt.tools ?? 0)} tools on {fmtInt(tt.services ?? 0)} services
          {tt.requests ? ` · ${((tt.errors ?? 0) * 100 / tt.requests).toFixed(1)}% errors` : ''}. Users = the most on any one day.
        </p>
      </CardHeader>
      <CardContent>
        <div className="overflow-x-auto">
          <table className="w-full text-sm">
            <thead className="border-b dark:border-gray-700">
              <tr>
                <SortableHeader label="Service" sortKey="service_name" current={sort} onToggle={toggle} />
                <SortableHeader label="Tool" sortKey="tool_name" current={sort} onToggle={toggle} />
                <SortableHeader label="Requests" sortKey="requests" current={sort} onToggle={toggle} align="right" />
                <SortableHeader label="Errors" sortKey="errors" current={sort} onToggle={toggle} align="right" />
                <SortableHeader label="Avg latency" sortKey="avg_latency_ms" current={sort} onToggle={toggle} align="right" />
                <SortableHeader label="Users" sortKey="peak_daily_users" current={sort} onToggle={toggle} align="right" />
              </tr>
            </thead>
            <tbody>
              {sorted.slice(page * pageSize, (page + 1) * pageSize).map((r) => (
                <tr key={`${r.service_name}|${r.tool_name}`} className="border-b border-gray-100 dark:border-gray-700/50">
                  <td className="py-1.5 px-2 font-mono text-xs truncate max-w-[280px]" title={r.service_name}>{r.service_name}</td>
                  <td className="py-1.5 px-2 font-mono text-xs truncate max-w-[220px]" title={r.tool_name ?? ''}>{r.tool_name || <span className="text-gray-400">other methods (list, initialize…)</span>}</td>
                  <td className="py-1.5 px-2 text-right tabular-nums">{fmtInt(r.requests)}</td>
                  <td className="py-1.5 px-2 text-right tabular-nums">{r.errors ? `${fmtInt(r.errors)} (${(r.errors * 100 / r.requests).toFixed(1)}%)` : '0'}</td>
                  <td className="py-1.5 px-2 text-right tabular-nums">{r.avg_latency_ms == null ? '—' : `${fmtInt(r.avg_latency_ms)} ms`}</td>
                  <td className="py-1.5 px-2 text-right tabular-nums">{fmtInt(r.peak_daily_users)}</td>
                </tr>
              ))}
            </tbody>
          </table>
        </div>
        <TablePagination page={page} totalItems={sorted.length} pageSize={pageSize} onPageChange={setPage} onPageSizeChange={setPageSize} />
      </CardContent>
    </Card>
  )
}

/** Services with Unity Gateway guardrails running, for the Explorer's filters. Coverage
 *  only: the block / mask verdict isn't in system.ai_gateway.usage. */
function ExplorerGuardrailsCard({ rows }: { rows: NonNullable<UsageExplorer['guardrails']> }) {
  if (!rows.length) return null
  return (
    <Card>
      <CardHeader>
        <CardTitle className="text-sm">Guardrail Coverage</CardTitle>
        <p className="text-[11px] text-gray-400 dark:text-gray-500">Requests a guardrail checked, and the judge models used. Outcomes (blocked / masked) aren't logged in usage.</p>
      </CardHeader>
      <CardContent>
        <table className="w-full text-sm">
          <thead className="border-b dark:border-gray-700 text-left text-xs text-gray-500 dark:text-gray-400">
            <tr><th className="py-2 px-2">Service</th><th className="py-2 px-2">Judge models</th><th className="py-2 px-2 text-right">Checked requests</th></tr>
          </thead>
          <tbody>
            {rows.slice(0, 20).map((r: NonNullable<UsageExplorer['guardrails']>[number]) => (
              <tr key={r.service_name} className="border-b border-gray-100 dark:border-gray-700/50">
                <td className="py-1.5 px-2 font-mono text-xs truncate max-w-[320px]" title={r.service_name}>{r.service_name || '—'}</td>
                <td className="py-1.5 px-2 text-xs text-gray-500 dark:text-gray-400 truncate max-w-[320px]" title={r.judge_models ?? ''}>{r.judge_models || '—'}</td>
                <td className="py-1.5 px-2 text-right tabular-nums">{fmtInt(r.checked_requests)}</td>
              </tr>
            ))}
          </tbody>
        </table>
      </CardContent>
    </Card>
  )
}

function UsageExplorerSection({ range, grain }: { range: GwRange; grain: Grain }) {
  const { start, end } = range
  const [wsIds, setWsIds] = useState<string[]>([])
  const [tagKey, setTagKey] = useState('')
  const [tagValue, setTagValue] = useState('')
  const { data, isLoading, isFetching } = useUsageExplorer({ start_date: start, end_date: end, workspace_ids: wsIds, tag_key: tagKey, tag_value: tagValue })
  const { data: wsDir } = useWorkspaceDirectory()
  const t = data?.totals ?? {}
  const tagKeys = data?.options.tag_keys ?? {}
  const trend = rollupTimestamps((data?.trend ?? []).map((r) => ({ timestamp: r.usage_date, value: r.requests, errors: r.errors })), grain)
  const tokenTrend = rollupTimestamps((data?.trend ?? []).map((r) => ({ timestamp: r.usage_date, value: r.input_tokens, output: r.output_tokens })), grain)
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
                Unity Gateway usage from <code>system.ai_gateway.usage</code> for the page's date range (up to 30 days),
                filterable by workspace and service tag. Workspace admins see only their own workspaces.
              </span>
            </span>
            {isFetching && !isLoading && <span className="text-[10px] font-normal text-gray-400">updating…</span>}
          </CardTitle>
          <div className="flex flex-wrap items-center gap-2 pt-2">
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
              <div className="grid grid-cols-1 lg:grid-cols-2 gap-6">
                <div>
                  <div className="text-xs font-medium text-gray-500 dark:text-gray-400 mb-1">Requests and errors per {perGrain(grain)}</div>
                  <LineChart data={trend} name="Requests" series={{ errors: 'Errors' }} color={DB_CHART.primary} height={220} grain={grain} valueFormatter={(v) => fmtCompact(Number(v))} />
                </div>
                <div>
                  <div className="text-xs font-medium text-gray-500 dark:text-gray-400 mb-1">Tokens per {perGrain(grain)}</div>
                  <LineChart data={tokenTrend} name="Input tokens" series={{ output: 'Output tokens' }} color={DB_CHART.secondary}
                             height={220} valueFormatter={(v) => fmtCompact(Number(v))} grain={grain} />
                </div>
              </div>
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
            {Object.keys(EXPLORER_EXTRA_LABELS).map((dim) => (
              <ExplorerBreakdown key={dim} dim={dim} rows={data?.extra_breakdowns?.[dim] ?? []} />
            ))}
          </div>
          {data?.by_creator && (
            <ModelCreatorCard totals={data.by_creator.totals} trend={data.by_creator.trend} grain={grain}
              subtitle={`Anthropic, OpenAI, Google, xAI, open-source and other models, by the model the gateway routed to. ${spendSourceNote(data.spend_source, data.filters.start_date)}`} />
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
      {!!t.requests && <ExplorerMcpToolsCard data={data?.mcp_tools} />}
      {!!t.requests && <ExplorerGuardrailsCard rows={data?.guardrails ?? []} />}
      <DailyActivityCard range={range} grain={grain} />
    </div>
  )
}

function DailyActivityCard({ range, grain }: { range: GwRange; grain: Grain }) {
  const { data } = useDailyActivity(range)
  if (!data || data.restricted || data.days.length === 0) return null
  // Distinct users per day can't be added across days, so weeks / months show the peak day.
  const series = rollupTimestamps(
    data.days.map((d) => ({ timestamp: d.usage_date, value: d.active_users, mcp: d.mcp_users, coding: d.coding_users })), grain, 'max')
  return (
    <Card>
      <CardHeader>
        <CardTitle className="text-sm">{grain === 'day' ? 'Active Users (daily)' : `Active Users (peak day per ${perGrain(grain)})`}</CardTitle>
        <p className="text-[11px] text-gray-400 dark:text-gray-500">
          Distinct gateway users per day, and those using MCP services or coding agents (all workspaces).
          {grain !== 'day' && ' Distinct users can’t be added across days, so each bar is the busiest day in it.'}
        </p>
      </CardHeader>
      <CardContent>
        <LineChart data={series} name="All users" series={{ mcp: 'MCP users', coding: 'Coding-agent users' }} color={DB_CHART.primary} height={220} grain={grain} />
      </CardContent>
    </Card>
  )
}

/* ── Coding agents (session_metadata) ──────────────────────────── */

function CodingAgentsTab({ range, grain }: { range: GwRange; grain: Grain }) {
  const { data, isLoading } = useCodingSessions(range)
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
      No coding-agent sessions in this date range. Sessions appear when coding agents (Claude Code, Codex, …) run through Unity Gateway, e.g. via the <code>ug</code> CLI.
    </CardContent></Card>
  }
  const t = data.totals
  const spendCol = spendLabel(data.spend_source, range.start)
  return (
    <div className="space-y-6">
      <div className="grid grid-cols-2 md:grid-cols-5 gap-3">
        <KpiCard title={`Session-days (${range.days}d)`} value={fmtCompact(t.session_days)} />
        <KpiCard title="Requests" value={fmtCompact(t.requests)} />
        <KpiCard title={spendCol} value={fmtUsd(t.est_cost_usd)} />
        <KpiCard title="Reasoning Tokens" value={fmtCompact(t.reasoning_tokens)} />
        <KpiCard title="Harnesses" value={t.harnesses ?? 0} format="number" />
      </div>
      <CodingMixCard mix={data.mix ?? []} grain={grain} spendLabel={spendCol} />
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
        <UagBreakdownCard title="Reasoning Effort" subtitle="Coding-agent requests by the reasoning effort the client asked for, in this date range"
          rows={(data.reasoning_effort ?? []).map((r) => ({ key: r.key, request_count: r.request_count }) as UagBreakdownRow)} />
      </div>
      <Card>
        <CardHeader>
          <CardTitle className="text-sm">Top Sessions by Spend</CardTitle>
          <p className="text-[11px] text-gray-400 dark:text-gray-500">
            {spendSourceNote(data.spend_source, range.start)} Top 200 sessions active in this date range.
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
                  <SortableHeader label={spendCol} sortKey="est_cost_usd" current={sort} onToggle={toggle} align="right" />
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

/* Daily Unity Gateway usage trend (uag_usage_timeseries_daily) — requests + tokens over
 * time. Hidden when there's no v2 traffic. */
/* Guardrail coverage/activity (uag_guardrail_daily). Which endpoints have Unity Gateway
 * guardrails running + by which judge model. Coverage only — NOT block/mask
 * outcomes (the verdict isn't in system.ai_gateway.usage; it needs the gated
 * feature-results surface). Hidden when no endpoint has guardrails active. */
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

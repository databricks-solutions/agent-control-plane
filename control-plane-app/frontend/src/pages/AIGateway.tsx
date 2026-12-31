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
  type GuardrailPolicy,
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
  useTokenEfficiency,
  useRequestTagCoverage,
} from '@/api/hooks'
import { useSearchParams } from 'react-router-dom'
import { WorkspaceSelect, workspaceOption } from '@/components/WorkspaceSelect'
import { ModelCreatorCard } from '@/components/ModelCreatorCard'
import { spendLabel, spendSourceNote } from '@/lib/spendSource'
import { TimeRangePicker } from '@/components/TimeRangePicker'
import { useTimeRange, rollupTimestamps, rollupByGrain, bucketLabel, type Grain } from '@/lib/timeRange'
import { StackedBarChart } from '@/components/charts/StackedBarChart'
import { useChartColor } from '@/lib/useChartColor'
import { SmartRoutingTab } from '@/components/SmartRoutingTab'
import { GatewaySpendTab } from '@/components/GatewaySpendTab'
import { CodingMixCard } from '@/components/CodingMixCard'
import { CodingDepthSection } from '@/components/CodingDepthCards'
import { SortablePagedTable } from '@/components/SortablePagedTable'
import { AiFunctionsTab, BudgetDenialsCard, DelegationCard, UsersBySourceCard } from '@/components/GatewayUsageFields'
import { McpHealthCard, PerformanceHealthCard, StatusCodesCard } from '@/components/GatewayPerformanceCards'
import { MigrationHelper } from '@/components/MigrationHelper'
import { GW_HISTORY, RangeClampNote, SnapshotNote, clampRange, rangeText, servedRange } from '@/components/RangeClampNote'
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



type TabId = 'services' | 'unity'| 'spend' | 'coding' | 'aifunctions' | 'routing' | 'performance' | 'budgets' | 'migration'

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
  // One range and grain for every tab (like Overview). Each tab reads data kept for a
  // different time (GW_HISTORY) and clamps to it, with a RangeClampNote when it does.
  const time = useTimeRange('gateway',{ preset: 'last28', grain: 'day' }, GW_HISTORY.spend)
  const range = useMemo(() => ({ start: time.range.start, end: time.range.end, days: time.range.days }),
    [time.range.start, time.range.end, time.range.days])
  const grain = time.range.grain
  const usageRange = useMemo(() => clampRange(range, GW_HISTORY.usage), [range])
  const routingRange = useMemo(() => clampRange(range, GW_HISTORY.routing), [range])
  const legacyRange = useMemo(() => clampRange(range, GW_HISTORY.legacy), [range])
  const note = (maxDays: number, what: string) => <RangeClampNote range={range} maxDays={maxDays} what={what} />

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
          <TimeRangePicker state={time.state} onChange={time.setState} range={time.range} maxDays={GW_HISTORY.spend}
            historyNote="Applies to every tab. Usage detail, service traffic, coding sessions, AI Functions, performance and request-tag coverage are kept for 30 days; Smart Routing and legacy (Migration Helper) traffic for 90 days; spend and spend per budget for 12 months. Tabs show a note when they cover less than the range. Budget status is always the current budget period." />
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
      {activeTab === 'services' && (
        <div className="space-y-3">
          {note(GW_HISTORY.usage, 'Service traffic')}
          <ServicesSection range={usageRange} />
        </div>
      )}

      {/* Usage — system.ai_gateway.usage: filterable explorer, then window-level detail */}
      {activeTab === 'unity' && (
        <div className="space-y-6">
          {note(GW_HISTORY.usage, 'Usage detail')}
          <UsageExplorerSection range={usageRange} grain={grain} />
          <UsersBySourceCard range={usageRange} grain={grain} />
          <DelegationCard range={usageRange} />
          <RequestTagCoverageCard range={usageRange} />
        </div>
      )}

      {/* Spend — actual request cost (system.ai_gateway.cost) */}
      {activeTab === 'spend' && (
        <div className="space-y-3">
          {note(GW_HISTORY.spend, 'Request-level cost')}
          <GatewaySpendTab range={{ start: range.start, end: range.end }} grain={grain} />
        </div>
      )}

      {/* Coding agents — session_metadata */}
      {activeTab === 'coding' && (
        <div className="space-y-3">
          {note(GW_HISTORY.usage, 'Coding session detail')}
          <CodingAgentsTab range={usageRange} grain={grain} />
        </div>
      )}

      {/* AI Functions — ai_classify, ai_parse_document, ai_query, ... */}
      {activeTab === 'aifunctions' && (
        <div className="space-y-3">
          {note(GW_HISTORY.usage, 'AI Functions detail')}
          <AiFunctionsTab range={usageRange} grain={grain} />
        </div>
      )}

      {/* Smart routing — savings vs baseline, routed share, model mix */}
      {activeTab === 'routing' && (
        <div className="space-y-3">
          {note(GW_HISTORY.routing, 'Smart routing data')}
          <SmartRoutingTab range={routingRange} grain={grain} />
        </div>
      )}

      {/* Performance — per-model latency / TTFB / throughput, token mix, throttling, fallbacks */}
      {activeTab === 'performance' && (
        <div className="space-y-6">
          {note(GW_HISTORY.usage, 'Performance data')}
          <PerformanceHealthCard range={usageRange} grain={grain} />
          <StatusCodesCard range={usageRange} grain={grain} />
          <ModelPerformanceCard range={usageRange} />
          <TokenEfficiencyCard range={usageRange} />
          <ThrottlingCard range={usageRange} />
          <FallbackRoutingCard range={usageRange} />
          <McpHealthCard range={usageRange} grain={grain} />
        </div>
      )}

      {/* Budgets — native account budgets: status is the current budget period; spend per
          budget and blocked requests follow the range */}
      {activeTab === 'budgets' && <BudgetsTab range={{ start: range.start, end: range.end, days: range.days }} grain={grain} />}

      {/* Migration Helper — legacy serving endpoints still bypassing Unity Gateway */}
      {activeTab === 'migration' && (
        <div className="space-y-3">
          {note(GW_HISTORY.legacy, 'Legacy endpoint traffic')}
          <MigrationHelper range={legacyRange} grain={grain} />
        </div>
      )}
    </div>
  )
}

const perGrain = (g: Grain) => (g === 'month' ? 'month' : g === 'week' ? 'week' : 'day')
type GwRange = { start: string; end: string; days: number }

/* ── Budgets (native account budgets, read-only) ───────────────── */

type BudgetRow = UagBudgetStatus['budgets'][number]

function BudgetsTab({ range, grain }: { range: GwRange; grain: Grain }) {
  const { data, isLoading } = useUagBudgetStatus()
  // Blocked requests come from the usage table (30 days); spend per budget from the cost cache (12 months).
  const denialsRange = useMemo(() => clampRange(range, GW_HISTORY.usage), [range])
  const { data: user } = useCurrentUser()
  const seesAccountWide = useSeesAccountWide()
  const canManage = !!user?.is_account_admin
  const budgets = data?.budgets ?? []
  const totals = data?.totals ?? {}
  const hasData = budgets.length > 0
  const isLive = (data as any)?.source === 'live'

  // Management state: which modal is open (create/edit) and the delete target.
  const [editing, setEditing] = useState<{ mode: 'create' } | { mode: 'edit'; row: BudgetRow } | null>(null)
  const [deleting, setDeleting] = useState<BudgetRow | null>(null)
  const [banner, setBanner] = useState<{ kind: 'ok' | 'err'; msg: string } | null>(null)


  return (
    <div className="space-y-6">
      <Card>
        <CardHeader>
          <CardTitle className="text-base flex items-center gap-2">
            Budget Status
            <span className="text-[10px] font-medium px-1.5 py-0.5 rounded-full bg-gray-100 text-gray-600 dark:bg-gray-800 dark:text-gray-300"
              title="Budget status doesn't follow the page's date range: it's each budget's current period">
              Current budget period
            </span>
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
              <SortablePagedTable rows={budgets} rowKey={(b) => b.budget_id} defaultSort="max_threshold_usd"
                search={(b) => `${b.display_name ?? ''} ${b.budget_id} ${b.filter_summary ?? ''}`}
                searchPlaceholder="Search budgets or filters…"
                filter={{ value: (b) => (b.enforce ? 'enforce' : b.alerting ? 'alert' : 'none'),
                          labels: { enforce: 'Enforces', alert: 'Alerts', none: 'No action' } }}
                columns={[
                  { key: 'display_name', label: 'Budget', className: 'font-medium',
                    sortValue: (b) => b.display_name || b.budget_id, render: (b) => b.display_name || b.budget_id },
                  { key: 'time_period', label: 'Period', className: 'text-gray-500 dark:text-gray-400', render: (b) => b.time_period || '—' },
                  { key: 'max_threshold_usd', label: 'Cap', align: 'right', render: (b) => (b.max_threshold_usd ? fmtCost(b.max_threshold_usd) : '—') },
                  { key: 'spent_usd', label: 'Spent (MTD)', align: 'right', render: (b) => fmtCost(b.spent_usd ?? 0) },
                  { key: 'pct_used', label: '% Used', render: (b) => {
                    const pct = b.pct_used ?? 0
                    return (
                      <div className="flex items-center gap-2">
                        <div className="h-1.5 w-16 rounded bg-gray-200 dark:bg-gray-700 overflow-hidden">
                          <div className={`h-full ${pct >= 100 ? 'bg-red-500' : pct >= 80 ? 'bg-amber-500' : 'bg-green-500'}`}
                               style={{ width: `${Math.min(pct, 100)}%` }} />
                        </div>
                        <span className="tabular-nums text-xs">{pct.toFixed(0)}%</span>
                      </div>
                    )
                  } },
                  { key: 'enforce', label: 'Action', sortValue: (b) => (b.enforce ? 2 : b.alerting ? 1 : 0), render: (b) => (
                    b.enforce ? <Badge variant="error" className="text-xs">Enforces</Badge>
                      : b.alerting ? <Badge variant="warning" className="text-xs">Alerts</Badge>
                      : <Badge variant="default" className="text-xs">None</Badge>) },
                  { key: 'is_ai', label: 'Scope', sortValue: (b) => (b.is_ai ? 1 : 0),
                    render: (b) => (b.is_ai ? <Badge variant="info" className="text-xs">AI</Badge> : null) },
                  { key: 'filter_summary', label: 'Filter', unsortable: true,
                    className: 'text-xs text-gray-500 dark:text-gray-400 max-w-xs truncate',
                    render: (b) => <span title={b.filter_summary}>{b.filter_summary}</span> },
                  ...(canManage ? [{ key: 'actions', label: 'Actions', align: 'right' as const, unsortable: true, render: (b: BudgetRow) => (
                    <div className="flex items-center justify-end gap-1">
                      <button onClick={() => { setBanner(null); setEditing({ mode: 'edit', row: b }) }} title="Edit budget"
                              className="p-1.5 rounded hover:bg-gray-100 dark:hover:bg-gray-700 text-gray-500 dark:text-gray-400">
                        <Pencil className="w-3.5 h-3.5" />
                      </button>
                      <button onClick={() => { setBanner(null); setDeleting(b) }} title="Delete budget"
                              className="p-1.5 rounded hover:bg-red-50 dark:hover:bg-red-900/30 text-gray-500 hover:text-red-600 dark:text-gray-400 dark:hover:text-red-400">
                        <Trash2 className="w-3.5 h-3.5" />
                      </button>
                    </div>
                  ) }] : []),
                ]} />
            </>
          )}
        </CardContent>
      </Card>

      <BudgetGatewaySpendCard range={range} grain={grain} />
      <div className="space-y-3">
        <RangeClampNote range={range} maxDays={GW_HISTORY.usage} what="Budget-blocked request detail" />
        <BudgetDenialsCard range={denialsRange} grain={grain} />
      </div>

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
        <SortablePagedTable rows={rows} defaultSort="spend_usd" rowKey={(r) => r.budget_id}
          search={(r) => `${r.display_name ?? ''} ${r.budget_id}`} searchPlaceholder="Search budgets…"
          filter={{ value: (r) => (r.display_name ? (r.enforce ? 'Blocks at cap' : 'Alerts only') : 'Unknown') }}
          columns={[
            { key: 'display_name', label: 'Budget', sortValue: (r) => r.display_name ?? r.budget_id,
              render: (r) => r.display_name ?? <span className="font-mono text-xs text-gray-500">{r.budget_id}</span> },
            { key: 'spend_usd', label: 'Spend', align: 'right', render: (r) => fmtUsd(r.spend_usd) },
            { key: 'limit_usd', label: 'Cap', align: 'right', render: (r) => (r.limit_usd ? fmtUsd(r.limit_usd) : '—') },
            { key: 'time_period', label: 'Period', className: 'text-xs text-gray-500', render: (r) => (r.time_period ? r.time_period.toLowerCase() : '—') },
            { key: 'requests', label: 'Requests', align: 'right', render: (r) => fmtCompact(r.requests) },
            { key: 'enforce', label: 'Action', className: 'text-xs', sortValue: (r) => (r.display_name ? (r.enforce ? 2 : 1) : 0),
              render: (r) => (r.display_name ? (r.enforce ? 'Blocks at cap' : 'Alerts only') : '—') },
          ]} />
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
        {s.suspended && <div className="text-red-600 dark:text-red-400">Suspended: Unity Gateway rejects requests to this service until it's resumed.</div>}
        <div>
          <span className="text-gray-400">Guardrail policies:</span>{' '}
          {s.guardrail_policies == null ? 'unknown (not synced yet)'
            : s.guardrail_policies.length === 0 ? 'none'
            : s.guardrail_policies.map((p) => `${p.policy_name || p.policy_id} (${(p.scope_type || '').toLowerCase()}${p.mode ? `, ${p.mode.toLowerCase()}` : ''})`).join(', ')}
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

function ServicesSection({ range }: { range: GwRange }) {
  const { data, isLoading } = useGatewayServices(range)
  const services = data?.services ?? []
  const totals = data?.totals ?? {}
  const trafficVisible = data?.traffic_visible !== false
  const [expanded, setExpanded] = useState<string | null>(null)
  const [page, setPage] = useState(0)
  const [pageSize, setPageSize] = useState(15)
  const [q, setQ] = useState('')
  const [type, setType] = useState<string>('all')
  const [status, setStatus] = useState<'all' | 'suspended' | 'unguarded'>('all')
  const { sort, toggle } = useSort<string>('request_count', 'desc')
  const coverageKnown = data?.guardrail_policies != null

  const filtered = useMemo(() => {
    const n = q.trim().toLowerCase()
    return services.filter((s) =>
      (type === 'all' || s.service_type === type) &&
      (status === 'all' || (status === 'suspended' ? !!s.suspended : (s.guardrail_policies ?? null)?.length === 0)) &&
      (!n || s.full_name.toLowerCase().includes(n) || (s.owner || '').toLowerCase().includes(n)))
  }, [services, q, type, status])
  const sorted = useMemo(() => sortRows(filtered, sort, (s: GatewayService, k) => {
    if (k === 'full_name' || k === 'owner' || k === 'service_type') return String((s as any)[k] || '').toLowerCase()
    if (k === 'rate_limits') return s.rate_limits.length
    if (k === 'guardrails') return s.guardrail_policies == null ? -1 : s.guardrail_policies.length
    return Number((s as any)[k] ?? -1)
  }), [filtered, sort])
  const unguarded = coverageKnown ? (totals.services ?? 0) - (totals.with_guardrail_policy ?? 0) : null
  const paged = sorted.slice(page * pageSize, (page + 1) * pageSize)
  const byType = totals.by_type || {}

  return (
    <div className="space-y-6">
      <div className="grid grid-cols-2 md:grid-cols-4 gap-3">
        <KpiCard title="Services" value={totals.services ?? 0} format="number" />
        <KpiCard title="Model / MCP" value={`${byType.MODEL_SERVICE ?? 0} / ${byType.MCP_SERVICE ?? 0}`} />
        <KpiCard title="Provider / Agent" value={`${byType.MODEL_PROVIDER_SERVICE ?? 0} / ${byType.AGENT_SERVICE ?? 0}`} />
        <KpiCard title="With Traffic" value={trafficVisible ? (totals.with_traffic ?? 0) : '—'} format={trafficVisible ? 'number' : undefined} />
        <KpiCard title="Rate-Limited" value={totals.with_rate_limits ?? 0} format="number" />
        <KpiCard title="Throttled Services" value={trafficVisible ? (totals.throttled ?? 0) : '—'} format={trafficVisible ? 'number' : undefined} />
        <KpiCard title="Suspended" value={totals.suspended ?? 0} format="number" />
        <KpiCard title="Covered by a Guardrail Policy" value={coverageKnown ? (totals.with_guardrail_policy ?? 0) : '—'} format={coverageKnown ? 'number' : undefined} />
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
                traffic in the page's date range from <code>system.ai_gateway.usage</code> (kept for 30 days). Expand a service to see and change who can use it (as you).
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
                <div className="flex gap-1 ml-auto">
                  {([['all', 'Any status', null], ['suspended', 'Suspended', totals.suspended ?? 0],
                     ...(coverageKnown ? [['unguarded', 'No guardrail policy', unguarded]] : [])] as Array<[typeof status, string, number | null]>)
                    .map(([k, label, n]) => (
                      <button key={k} onClick={() => { setStatus(k); setPage(0) }}
                        className={`px-2.5 py-1 rounded-md text-xs font-medium ${status === k ? 'bg-gray-900 text-white dark:bg-gray-100 dark:text-gray-900' : 'text-gray-500 hover:bg-gray-100 dark:text-gray-400 dark:hover:bg-gray-800'}`}>
                        {label}{n != null ? ` ${n}` : ''}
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
                      <SortableHeader label="Requests" sortKey="request_count" current={sort} onToggle={toggle} align="right" />
                      <SortableHeader label="Users" sortKey="unique_users" current={sort} onToggle={toggle} align="right" />
                      <SortableHeader label="Error %" sortKey="error_rate" current={sort} onToggle={toggle} align="right" />
                      <SortableHeader label="429s" sortKey="throttled_count" current={sort} onToggle={toggle} align="right" />
                      <SortableHeader label="p95" sortKey="p95_latency_ms" current={sort} onToggle={toggle} align="right" />
                      <SortableHeader label="Limits" sortKey="rate_limits" current={sort} onToggle={toggle} align="right" />
                      <SortableHeader label="Guardrails" sortKey="guardrails" current={sort} onToggle={toggle} align="right" />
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
                                {s.suspended && <Badge variant="error" className="text-[10px] font-sans">Suspended</Badge>}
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
                            <td className="py-2 px-2 text-right tabular-nums">{s.guardrail_policies == null ? '—' : (s.guardrail_policies.length || '—')}</td>
                          </tr>
                          {open && (
                            <tr className="bg-gray-50/60 dark:bg-gray-800/30">
                              <td colSpan={10}><ServiceDetail s={s} /></td>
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
      <GuardrailPoliciesCard policies={data?.guardrail_policies} />
    </div>
  )
}

/** UC SERVICE (guardrail) policies and how many services each covers. */
function GuardrailPoliciesCard({ policies }: { policies: GuardrailPolicy[] | null | undefined }) {
  const scope = (p: GuardrailPolicy) => (p.scope_type === 'METASTORE' ? 'metastore' : `${(p.scope_type || '').toLowerCase()} ${p.scope_name || ''}`)
  return (
    <Card>
      <CardHeader>
        <CardTitle className="text-base flex items-center gap-2">
          <ShieldAlert className="w-4 h-4 text-db-red" />
          Guardrail Policies
        </CardTitle>
        <p className="text-xs text-gray-500 dark:text-gray-400">
          Unity Catalog service policies (guardrails) and where they're attached. A policy on a metastore, catalog or
          schema covers every service of its type inside it.
        </p>
      </CardHeader>
      <CardContent>
        {policies == null ? (
          <div className="py-8 text-center text-gray-400 dark:text-gray-500">Guardrail policies aren't synced yet. They fill in after the next discovery run.</div>
        ) : (
          <SortablePagedTable rows={policies} rowKey={(p) => p.policy_id} defaultSort="services"
            search={(p) => `${p.policy_name} ${p.scope_name} ${p.guardrail}`} searchPlaceholder="Search policies, scopes or guardrails…"
            empty="No guardrail policies are attached anywhere in this metastore."
            columns={[
              { key: 'policy_name', label: 'Policy', render: (p) => <span className="font-mono text-xs">{p.policy_name || p.policy_id}</span> },
              { key: 'scope', label: 'Attached to', sortValue: scope, render: (p) => <span className="text-xs">{scope(p)}</span> },
              { key: 'for_securable_type', label: 'Applies to', render: (p) => SERVICE_TYPE_LABEL[p.for_securable_type || ''] || p.for_securable_type || 'any service' },
              { key: 'guardrail', label: 'Guardrail', render: (p) => <span className="font-mono text-xs">{p.guardrail || '—'}</span> },
              { key: 'phases', label: 'Phases', className: 'whitespace-nowrap text-xs',
                render: (p) => (p.phases ? p.phases.split(',').map((x) => x.trim().replace(/_/g, '-').toLowerCase()).join(' · ') : '—') },
              { key: 'mode', label: 'Mode', render: (p) => (p.mode ? <Badge variant={p.mode === 'ENFORCE' ? 'warning' : 'default'} className="text-[10px]">{p.mode.toLowerCase()}</Badge> : '—') },
              { key: 'services', label: 'Services covered', align: 'right' },
            ]} />
        )}
      </CardContent>
    </Card>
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
  const rows = data?.tools ?? []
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
        <SortablePagedTable rows={rows} rowKey={(r) => `${r.service_name}|${r.tool_name}`} defaultSort="requests"
          search={(r) => `${r.service_name} ${r.tool_name ?? ''}`} searchPlaceholder="Search services or tools…"
          filter={{ value: (r) => r.service_name, max: 5 }}
          columns={[
            { key: 'service_name', label: 'Service', className: 'font-mono text-xs truncate max-w-[280px]',
              render: (r) => <span title={r.service_name}>{r.service_name}</span> },
            { key: 'tool_name', label: 'Tool', className: 'font-mono text-xs truncate max-w-[220px]',
              render: (r) => <span title={r.tool_name ?? ''}>{r.tool_name || <span className="text-gray-400">other methods (list, initialize…)</span>}</span> },
            { key: 'requests', label: 'Requests', align: 'right', render: (r) => fmtInt(r.requests) },
            { key: 'errors', label: 'Errors', align: 'right',
              render: (r) => (r.errors ? `${fmtInt(r.errors)} (${(r.errors * 100 / r.requests).toFixed(1)}%)` : '0') },
            { key: 'avg_latency_ms', label: 'Avg latency', align: 'right',
              render: (r) => (r.avg_latency_ms == null ? '—' : `${fmtInt(r.avg_latency_ms)} ms`) },
            { key: 'peak_daily_users', label: 'Users', align: 'right', render: (r) => fmtInt(r.peak_daily_users) },
          ]} />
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
        <SortablePagedTable rows={rows} rowKey={(r) => r.service_name} defaultSort="checked_requests"
          search={(r) => `${r.service_name} ${r.judge_models ?? ''}`} searchPlaceholder="Search services or judge models…"
          columns={[
            { key: 'service_name', label: 'Service', className: 'font-mono text-xs truncate max-w-[320px]',
              render: (r) => <span title={r.service_name}>{r.service_name || '—'}</span> },
            { key: 'judge_models', label: 'Judge models', className: 'text-xs text-gray-500 dark:text-gray-400 truncate max-w-[320px]',
              render: (r) => <span title={r.judge_models ?? ''}>{r.judge_models || '—'}</span> },
            { key: 'checked_requests', label: 'Checked requests', align: 'right', render: (r) => fmtInt(r.checked_requests) },
          ]} />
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
                Unity Gateway usage from <code>system.ai_gateway.usage</code> for the page's date range (kept for 30 days),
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
              <SortablePagedTable rows={data?.top_services ?? []} rowKey={(r) => r.service_name} defaultSort="requests"
                search={(r) => r.service_name} searchPlaceholder="Search services…"
                filter={{ value: (r) => r.service_type || '', labels: { ...SERVICE_TYPE_LABEL, '': 'Unknown' } }}
                columns={[
                  { key: 'service_name', label: 'Service', className: 'font-mono text-xs truncate max-w-[340px]',
                    render: (r) => <span title={r.service_name}>{r.service_name}</span> },
                  { key: 'service_type', label: 'Type', className: 'text-xs',
                    render: (r) => SERVICE_TYPE_LABEL[r.service_type || ''] || r.service_type || '—' },
                  { key: 'requests', label: 'Requests', align: 'right', render: (r) => fmtInt(r.requests) },
                  { key: 'tokens', label: 'Tokens', align: 'right', render: (r) => fmtCompact(r.tokens) },
                  { key: 'error_rate', label: 'Error %', align: 'right', sortValue: (r) => (r.requests ? r.errors / r.requests : 0),
                    render: (r) => (r.requests ? `${(r.errors * 100 / r.requests).toFixed(1)}%` : '—') },
                ]} />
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
  const sessions = data?.top_sessions ?? []
  if (isLoading) return <div className="py-12 text-center text-gray-400 dark:text-gray-500">Loading…</div>
  if (data?.restricted) return <RestrictedNotice />
  // The depth section also covers harnesses that send no session id (Cursor, Antigravity),
  // so it renders even when there are no session-tagged requests.
  if (!data || data.by_harness.length === 0) {
    return (
      <div className="space-y-6">
        <CodingDepthSection range={range} grain={grain} />
        <Card><CardContent className="py-8 text-center text-gray-400 dark:text-gray-500">
          No session-tagged coding-agent requests in this date range. Session detail appears when coding agents (Claude Code, Codex, …) send a session id through Unity Gateway, e.g. via the <code>ug</code> CLI.
        </CardContent></Card>
      </div>
    )
  }
  const t = data.totals
  const spendCol = spendLabel(data.spend_source, range.start)
  return (
    <div className="space-y-6">
      <CodingDepthSection range={range} grain={grain} />
      {/* Below: requests that carry a session id only, so these totals can be lower than
          the depth figures above (which include harnesses without session ids). */}
      <div className="grid grid-cols-1 md:grid-cols-3 gap-3">
        <KpiCard title="Session-tagged Requests" value={fmtCompact(t.requests)} />
        <KpiCard title={`Session-tagged ${spendCol}`} value={fmtUsd(t.est_cost_usd)} />
        <KpiCard title="Reasoning Tokens" value={fmtCompact(t.reasoning_tokens)} />
      </div>
      <CodingMixCard mix={data.mix ?? []} grain={grain} spendLabel={spendCol} />
      <div className="grid grid-cols-1 lg:grid-cols-3 gap-6">
        <Card className="lg:col-span-2">
          <CardHeader><CardTitle className="text-sm">By Harness &amp; Surface</CardTitle></CardHeader>
          <CardContent>
            <SortablePagedTable rows={data.by_harness} rowKey={(h) => `${h.coding_agent}|${h.surface}`} defaultSort="est_cost_usd"
              search={(h) => `${h.coding_agent} ${h.surface}`} searchPlaceholder="Search harnesses or surfaces…"
              filter={{ value: (h) => h.coding_agent || '' }}
              columns={[
                { key: 'coding_agent', label: 'Harness' },
                { key: 'surface', label: 'Surface', className: 'text-xs text-gray-500 dark:text-gray-400 truncate max-w-[220px]',
                  render: (h) => <span title={h.surface}>{h.surface}</span> },
                { key: 'session_days', label: 'Session-days', align: 'right', render: (h) => fmtInt(h.session_days) },
                { key: 'peak_daily_users', label: 'Peak users/day', align: 'right', render: (h) => fmtInt(h.peak_daily_users) },
                { key: 'requests', label: 'Requests', align: 'right', render: (h) => fmtCompact(h.requests) },
                { key: 'est_cost_usd', label: 'Est. $', align: 'right', render: (h) => fmtUsd(h.est_cost_usd) },
              ]} />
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
          <SortablePagedTable rows={sessions} rowKey={(r) => r.session_id} defaultSort="est_cost_usd"
            search={(r) => `${r.requester} ${r.coding_agent ?? ''} ${r.surface ?? ''} ${r.models ?? ''} ${r.session_id}`}
            searchPlaceholder="Search users, harnesses, models or session ids…"
            filter={{ value: (r) => r.coding_agent || '' }}
            columns={[
              { key: 'requester', label: 'User', className: 'truncate max-w-[200px]', render: (r) => (
                <span title={`${r.requester} · session ${r.session_id}${r.agent_version ? ` · v${r.agent_version}` : ''}${r.reasoning_effort ? ` · effort ${r.reasoning_effort}` : ''}`}>{r.requester}</span>) },
              { key: 'coding_agent', label: 'Harness', className: 'text-xs',
                render: (r) => <>{r.coding_agent || '—'}<span className="text-gray-400"> · {r.surface || '—'}</span></> },
              { key: 'models', label: 'Models', unsortable: true, className: 'text-xs text-gray-500 dark:text-gray-400 truncate max-w-[240px]',
                render: (r) => <span title={r.models}>{r.models || '—'}</span> },
              { key: 'requests', label: 'Requests', align: 'right', render: (r) => fmtInt(r.requests) },
              { key: 'subagents', label: 'Subagents', align: 'right', render: (r) => fmtInt(r.subagents) },
              { key: 'tokens', label: 'Tokens', align: 'right', sortValue: (r) => r.input_tokens + r.output_tokens,
                render: (r) => fmtCompact(r.input_tokens + r.output_tokens) },
              { key: 'est_cost_usd', label: spendCol, align: 'right', render: (r) => fmtUsd(r.est_cost_usd) },
              { key: 'last_seen', label: 'Last Seen', className: 'text-xs text-gray-500 dark:text-gray-400',
                render: (r) => (r.last_seen ? formatAsOf(r.last_seen) : '—') },
            ]} />
        </CardContent>
      </Card>
    </div>
  )
}

/* ── Performance per model ─────────────────────────────────────── */

function ModelPerformanceCard({ range }: { range: GwRange }) {
  const { data, isLoading } = useModelPerformance(range)
  const models = data?.models ?? []
  return (
    <Card>
      <CardHeader>
        <CardTitle className="text-base flex items-center gap-2"><Gauge className="w-4 h-4 text-db-red" /> Model Performance</CardTitle>
        <p className="text-[11px] text-gray-400 dark:text-gray-500">
          Per destination model, {rangeText(servedRange(range, (data as any)?.window))}.<SnapshotNote served={(data as any)?.window} /> TTFB and output tokens/sec are measured on streaming responses only
          (non-streaming responses return everything at once, so throughput isn't meaningful there).
          {data?.percentile_method === 'request-weighted daily' &&
            ' Percentiles over more than one day are the request-weighted average of each day\u2019s percentile.'}
        </p>
      </CardHeader>
      <CardContent>
        {isLoading ? <div className="py-10 text-center text-gray-400 dark:text-gray-500">Loading…</div>
          : data?.restricted ? <RestrictedNotice />
          : models.length === 0 ? <div className="py-10 text-center text-gray-400 dark:text-gray-500">No model traffic in this date range.</div>
          : (
            <SortablePagedTable rows={models} rowKey={(m) => m.destination_model} defaultSort="requests" pageSize={15}
              search={(m) => m.destination_model} searchPlaceholder="Search models…"
              columns={[
                { key: 'destination_model', label: 'Model', className: 'font-mono text-xs truncate max-w-[260px]',
                  render: (m) => <span title={m.destination_model}>{m.destination_model}</span> },
                { key: 'requests', label: 'Requests', align: 'right', render: (m) => fmtCompact(m.requests) },
                { key: 'p95_latency_ms', label: 'p50 / p95 latency', align: 'right', className: 'text-xs',
                  sortValue: (m) => m.p95_latency_ms ?? -1, render: (m) => `${fmtInt(m.p50_latency_ms)} / ${fmtInt(m.p95_latency_ms)} ms` },
                { key: 'p95_ttfb_ms', label: 'p50 / p95 TTFB', align: 'right', className: 'text-xs',
                  sortValue: (m) => m.p95_ttfb_ms ?? -1, render: (m) => (m.streaming_requests ? `${fmtInt(m.p50_ttfb_ms)} / ${fmtInt(m.p95_ttfb_ms)} ms` : '—') },
                { key: 'p50_output_tps', label: 'Output tok/s', align: 'right', sortValue: (m) => m.p50_output_tps ?? -1,
                  render: (m) => (m.p50_output_tps == null ? '—' : m.p50_output_tps.toFixed(0)) },
                { key: 'cache_read_share', label: 'Cache read', align: 'right', sortValue: (m) => m.cache_read_share ?? -1,
                  render: (m) => (m.cache_read_share == null ? '—' : `${m.cache_read_share}%`) },
                { key: 'error_rate', label: 'Error %', align: 'right', sortValue: (m) => m.error_rate ?? -1,
                  className: (m) => ((m.error_rate ?? 0) >= 5 ? 'text-red-600 dark:text-red-400' : ''),
                  render: (m) => (m.error_rate == null ? '—' : `${m.error_rate.toFixed(1)}%`) },
                { key: 'throttle_rate', label: '429 %', align: 'right', sortValue: (m) => m.throttle_rate ?? -1,
                  className: (m) => ((m.throttle_rate ?? 0) > 0 ? 'text-amber-600 dark:text-amber-400' : ''),
                  render: (m) => (m.throttle_rate == null ? '—' : `${m.throttle_rate.toFixed(1)}%`) },
              ]} />
          )}
      </CardContent>
    </Card>
  )
}

/* ── Token efficiency (Performance) — per model × coding agent, non-MCP, over the range ── */

function TokenEfficiencyCard({ range }: { range: GwRange }) {
  const [codingAgent, setCodingAgent] = useState('')
  const { data, isLoading } = useTokenEfficiency(codingAgent, range)
  const models = data?.models ?? []
  const totals = data?.totals
  const pct = (v: number | null | undefined) => (v == null ? '—' : `${v.toFixed(1)}%`)
  return (
    <Card>
      <CardHeader>
        <CardTitle className="text-base flex items-center gap-2"><Sparkles className="w-4 h-4 text-db-red" /> Token efficiency</CardTitle>
        <p className="text-[11px] text-gray-400 dark:text-gray-500">
          Per model, {rangeText(servedRange(range, (data as any)?.window))}, excluding MCP calls.<SnapshotNote served={(data as any)?.window} /> Reasoning share is reasoning tokens over output tokens;
          cache-read share is cache-read tokens over the whole prompt (input + cache reads).
        </p>
        <div className="pt-2">
          <select
            value={codingAgent}
            onChange={(e) => setCodingAgent(e.target.value)}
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
              No model token usage in this date range{codingAgent ? ` for ${codingAgent}` : ''}.
            </div>
          : (
            <SortablePagedTable rows={models} rowKey={(m) => m.destination_model} defaultSort="requests"
              search={(m) => m.destination_model} searchPlaceholder="Search models…"
              columns={[
                { key: 'destination_model', label: 'Model', className: 'font-mono text-xs truncate max-w-[260px]',
                  render: (m) => <span title={m.destination_model}>{m.destination_model}</span> },
                { key: 'requests', label: 'Requests', align: 'right', render: (m) => fmtCompact(m.requests) },
                { key: 'tokens_per_request', label: 'Tokens / request', align: 'right', sortValue: (m) => m.tokens_per_request ?? -1,
                  render: (m) => (m.tokens_per_request == null ? '—' : fmtInt(m.tokens_per_request)) },
                { key: 'reasoning_share', label: 'Reasoning % of output', align: 'right', sortValue: (m) => m.reasoning_share ?? -1, render: (m) => pct(m.reasoning_share) },
                { key: 'cache_read_share', label: 'Cache-read % of input', align: 'right', sortValue: (m) => m.cache_read_share ?? -1, render: (m) => pct(m.cache_read_share) },
                { key: 'cache_write_tokens', label: 'Cache-write tokens', align: 'right', render: (m) => fmtCompact(m.cache_write_tokens) },
              ]}
              footer={totals && (
                <tr className="border-t dark:border-gray-700 font-medium">
                  <td className="py-2 px-2 text-xs text-gray-500">All models</td>
                  <td className="py-2 px-2 text-right tabular-nums">{fmtCompact(totals.requests ?? 0)}</td>
                  <td className="py-2 px-2 text-right tabular-nums">{totals.tokens_per_request == null ? '—' : fmtInt(totals.tokens_per_request)}</td>
                  <td className="py-2 px-2 text-right tabular-nums">{pct(totals.reasoning_share)}</td>
                  <td className="py-2 px-2 text-right tabular-nums">{pct(totals.cache_read_share)}</td>
                  <td className="py-2 px-2 text-right tabular-nums">{fmtCompact(totals.cache_write_tokens ?? 0)}</td>
                </tr>
              )} />
          )}
      </CardContent>
    </Card>
  )
}

/* ── Request-tag coverage (Usage) — per service and tag key, over the range ── */

function RequestTagCoverageCard({ range }: { range: GwRange }) {
  const { data, isLoading } = useRequestTagCoverage(range)
  const services = data?.services ?? []
  const t = data?.totals ?? {}
  return (
    <Card>
      <CardHeader>
        <CardTitle className="text-base flex items-center gap-2"><Tag className="w-4 h-4 text-db-red" /> Request-tag coverage</CardTitle>
        <p className="text-[11px] text-gray-400 dark:text-gray-500">
          Share of requests carrying request tags, {rangeText(servedRange(range, (data as any)?.window))}, lowest coverage first.<SnapshotNote served={(data as any)?.window} /> Service policies can
          require request tags (Beta), so check low-coverage services before turning that on.
        </p>
      </CardHeader>
      <CardContent>
        {isLoading ? <div className="py-10 text-center text-gray-400 dark:text-gray-500">Loading…</div>
          : data?.restricted ? <RestrictedNotice />
          : !data?.available ? <div className="py-10 text-center text-gray-400 dark:text-gray-500">
              Request-tag data isn't synced yet. It appears after the next usage discovery run.
            </div>
          : services.length === 0 ? <div className="py-10 text-center text-gray-400 dark:text-gray-500">No requests in this date range.</div>
          : (
            <div className="grid grid-cols-1 lg:grid-cols-3 gap-6">
              <div className="space-y-3">
                <KpiCard title="Requests with tags" value={t.coverage_pct == null ? 0 : t.coverage_pct} format="percentage" />
                <p className="text-xs text-gray-500 dark:text-gray-400">
                  {fmtCompact(t.tagged_requests ?? 0)} of {fmtCompact(t.requests ?? 0)} requests ·{' '}
                  {t.untagged_services ?? 0} of {t.services ?? 0} services have no tagged requests
                </p>
              </div>
              <div className="lg:col-span-2">
                <SortablePagedTable rows={services} rowKey={(s) => s.service_name} defaultSort="coverage_pct" defaultDir="asc"
                  search={(s) => s.service_name} searchPlaceholder="Search services…"
                  filter={{ value: (s) => (s.coverage_pct === 0 ? 'none' : s.coverage_pct < 50 ? 'low' : 'ok'),
                            labels: { none: 'Untagged', low: 'Under 50%', ok: '50% or more' } }}
                  columns={[
                    { key: 'service_name', label: 'Service', className: 'font-mono text-xs truncate max-w-[280px]',
                      sortValue: (s) => s.service_name || '', render: (s) => <span title={s.service_name}>{s.service_name}</span> },
                    { key: 'requests', label: 'Requests', align: 'right', render: (s) => fmtCompact(s.requests) },
                    { key: 'coverage_pct', label: 'Tagged', align: 'right',
                      className: (s) => (s.coverage_pct === 0 ? 'text-red-600 dark:text-red-400' : s.coverage_pct < 50 ? 'text-amber-600 dark:text-amber-400' : ''),
                      render: (s) => `${s.coverage_pct.toFixed(1)}%` },
                  ]} />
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
function ThrottlingCard({ range }: { range: GwRange }) {
  const { data, isLoading } = useThrottling(range)
  const endpoints = data?.endpoints || []
  if (isLoading || endpoints.length === 0) return null
  const t = data!.totals
  // NOTE: no blended fleet-wide throttle-rate badge — the underlying table is
  // pre-filtered to endpoints that saw ≥1 429/5xx, so a SUM-based blended rate
  // would divide by erroring-endpoint traffic only and overstate fleet health
  // (a 50/100 low-traffic endpoint would read "50% throttled"). We badge the
  // COUNT of affected endpoints instead, and keep the accurate PER-endpoint rate
  // in the table.
  const affected = t.endpoints ?? endpoints.length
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
          Endpoints returning HTTP 429 (rate-limited) or 5xx (server error) through Unity Gateway, {rangeText(servedRange(range, (data as any)?.window))}.<SnapshotNote served={(data as any)?.window} />
          Only endpoints with at least one 429/5xx are shown; rates are per-endpoint (share of that endpoint's own requests).
          {data?.as_of && <> · as of {formatAsOf(data.as_of)}</>}
        </p>
      </CardHeader>
      <CardContent>
        <SortablePagedTable rows={endpoints as any[]} rowKey={(e, i) => `${e.endpoint_name}-${i}`} defaultSort="throttled_count"
          search={(e) => e.endpoint_name || ''} searchPlaceholder="Search endpoints…"
          columns={[
            { key: 'endpoint_name', label: 'Endpoint', className: 'font-mono text-xs truncate max-w-[260px]',
              sortValue: (e) => e.endpoint_name || '', render: (e) => <span title={e.endpoint_name}>{e.endpoint_name}</span> },
            { key: 'total_requests', label: 'Requests', align: 'right', sortValue: (e) => Number(e.total_requests || 0), render: (e) => e.total_requests.toLocaleString() },
            { key: 'throttled_count', label: '429', align: 'right', className: 'text-red-600 dark:text-red-400',
              sortValue: (e) => Number(e.throttled_count || 0), render: (e) => e.throttled_count.toLocaleString() },
            { key: 'server_error_count', label: '5xx', align: 'right', className: 'text-amber-600 dark:text-amber-400',
              sortValue: (e) => Number(e.server_error_count || 0), render: (e) => e.server_error_count.toLocaleString() },
            { key: 'throttle_rate', label: 'Throttle Rate', align: 'right', className: 'font-medium',
              sortValue: (e) => (e.throttle_rate == null ? null : Number(e.throttle_rate)), render: (e) => pct(e.throttle_rate) },
          ]} />
      </CardContent>
    </Card>
  )
}

/* Fallback routing — smart-routing backup-model fallbacks from routing_information.attempts[]. */
function FallbackRoutingCard({ range }: { range: GwRange }) {
  const { data, isLoading } = useFallbackRouting(range)
  const endpoints = data?.endpoints || []
  if (isLoading || endpoints.length === 0) return null
  const affected = data!.totals.endpoints ?? endpoints.length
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
          Requests where Unity Gateway smart-routing failed over to a backup model (a primary attempt failed, then a FALLBACK attempt ran), {rangeText(servedRange(range, (data as any)?.window))}.<SnapshotNote served={(data as any)?.window} />
          Recovery = share of an endpoint's fallbacks whose final attempt succeeded. Only endpoints that fell back are shown.
          {data?.as_of && <> · as of {formatAsOf(data.as_of)}</>}
        </p>
      </CardHeader>
      <CardContent>
        <SortablePagedTable rows={endpoints as any[]} rowKey={(e, i) => `${e.endpoint_name}-${i}`} defaultSort="fallback_requests"
          search={(e) => `${e.endpoint_name || ''} ${e.fallback_destinations || ''}`} searchPlaceholder="Search endpoints or backup models…"
          columns={[
            { key: 'endpoint_name', label: 'Endpoint', className: 'font-mono text-xs truncate max-w-[220px]',
              sortValue: (e) => e.endpoint_name || '', render: (e) => <span title={e.endpoint_name}>{e.endpoint_name}</span> },
            { key: 'fallback_requests', label: 'Fallbacks', align: 'right', sortValue: (e) => Number(e.fallback_requests || 0), render: (e) => e.fallback_requests.toLocaleString() },
            { key: 'fallback_recovered', label: 'Recovered', align: 'right', className: 'text-green-600 dark:text-green-400',
              sortValue: (e) => Number(e.fallback_recovered || 0), render: (e) => e.fallback_recovered.toLocaleString() },
            { key: 'recovery_rate', label: 'Recovery Rate', align: 'right', className: 'font-medium',
              sortValue: (e) => (e.recovery_rate == null ? null : Number(e.recovery_rate)), render: (e) => pct(e.recovery_rate) },
            { key: 'fallback_destinations', label: 'Backup Model(s)', className: 'text-gray-600 dark:text-gray-400 text-xs truncate max-w-[240px]',
              sortValue: (e) => e.fallback_destinations || '', render: (e) => <span title={e.fallback_destinations}>{e.fallback_destinations || '—'}</span> },
          ]} />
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

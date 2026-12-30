import { useState, useMemo } from 'react'
import { useQueryClient, useIsFetching } from '@tanstack/react-query'
import {
  useVectorSearchOverview,
  useVectorSearchEndpoints,
  useVectorSearchIndexes,
  useVectorSearchIndexDetails,
  useVectorSearchHealthHistory,
  useVectorSearchPageData,
  useVsReliability,
  useVectorSearchIndexUsage,
  useVectorSearchIndexCallers,
  useKnowledgeBasesOverview,
  useKnowledgeBasesCostTrend,
  useLakebaseInstances,
  useLakebaseCostSummary,
  useLakebaseCostTrend,
  useLakebaseCostByWorkspace,
  useLakebaseCostByType,
  useLakebaseHealth,
  useLakebaseWaitEvents,
  useLakebaseCostByProject,
  useKBTopWorkspacesDaily,
  useVSTopWorkspacesDaily,
  useLBTopWorkspacesDaily,
  useWorkspaceDirectory,
  useSeesAccountWide,
  type VsIndexUsageRow,
  type VsIndexCallerRow,
  type LakebaseHealthRow,
  type LakebaseWaitEventRow,
  type LakebaseProjectCostRow,
  type VsRange,
  vsDays,
} from '@/api/hooks'
import { TimeRangePicker } from '@/components/TimeRangePicker'
import { ScopeBadge, VsSpendVsUsageCard, VsReliabilityCards, VsCallerMixCard } from '@/components/RetrievalInsights'
import {
  LakebaseCoverageBanner, LakebaseLifecycleCard, LakebaseSessionsCard, LakebaseErrorsCard, LakebaseTopQueriesCard,
} from '@/components/LakebaseInsights'
import { useTimeRange, rollupByGrain, bucketStart, bucketLabel, grainAdjective, type Grain } from '@/lib/timeRange'
import { apiClient } from '@/api/client'
import { RefreshButton } from '@/components/RefreshButton'
import { AccessPanel } from '@/components/AccessPanel'
import { WorkspaceTrendChart } from '@/components/WorkspaceTrendChart'
import { WorkspaceCostTable } from '@/components/WorkspaceCostTable'
import { WorkspaceSelect, workspaceOption } from '@/components/WorkspaceSelect'
import { Card, CardContent, CardHeader, CardTitle } from '@/components/ui/card'
import { Badge } from '@/components/ui/badge'
import { KpiCard } from '@/components/KpiCard'
import { SortablePagedTable } from '@/components/SortablePagedTable'
import { LazyChart } from '@/components/charts/LazyChart'
import {
  BarChart,
  Bar,
  LineChart,
  Line,
  XAxis,
  YAxis,
  CartesianGrid,
  Tooltip,
  Legend,
  ResponsiveContainer,
} from 'recharts'
import {
  Search,
  Database,
  LayoutDashboard,
  Server,
  CheckCircle2,
  XCircle,
  Loader2,
  Layers,
  Activity,
  KeyRound,
} from 'lucide-react'
import { BRAND, DB_GRID, DB_AXIS_TEXT } from '@/lib/brand'
import { fmtCost, fmtCount } from '@/lib/formatters'

const WS_COLORS = ['#FF3621', '#2272B4', '#00A972', '#FFAB00', '#AB4057']

/* ── helpers ─────────────────────────────────────────────────── */

/** Vector Search spend by what it pays for (kb_billing_daily.workload_type). */
const VS_WORKLOADS = [
  { key: 'serving', label: 'Endpoint serving', color: BRAND.navy800 },
  { key: 'index_sync', label: 'Index sync pipelines', color: BRAND.blue500 },
  { key: 'storage', label: 'Storage', color: BRAND.yellow600 },
  { key: 'other', label: 'Other', color: BRAND.navy400 },
] as const
function vsWorkloadKey(t: string | null | undefined): 'serving' | 'index_sync' | 'storage' | 'other' {
  const v = (t || '').toLowerCase()
  if (v === 'serving') return 'serving'
  if (v === 'jobs' || v === 'ingest') return 'index_sync'
  if (v === 'storage') return 'storage'
  return 'other'
}

/* ── tabs ─────────────────────────────────────────────────────── */

const TABS = [
  { id: 'overview', label: 'Overview', icon: LayoutDashboard },
  { id: 'vector-search', label: 'Vector Search', icon: Search },
  { id: 'lakebase', label: 'Lakebase', icon: Database },
] as const

type TabId = (typeof TABS)[number]['id']

/* ── main component ──────────────────────────────────────────── */

export default function VectorSearchPage() {
  const [tab, setTab] = useState<TabId>('overview')
  // One date range + grain for every tab. Cost history is kept 90 days; usage/health tables less.
  const time = useTimeRange('retrieval', { preset: 'last28', grain: 'day' }, 90)
  const days: VsRange = useMemo(
    () => ({ days: time.range.days, start: time.range.start, end: time.range.end }),
    [time.range.days, time.range.start, time.range.end],
  )
  const grain = time.range.grain
  const [selectedWsIds, setSelectedWsIds] = useState<string[]>([])

  const queryClient = useQueryClient()
  const isFetching = useIsFetching({ queryKey: ['vector-search'] }) > 0
  const updatedAt = queryClient.getQueryState(['vector-search', 'overview'])?.dataUpdatedAt
  const lastSynced = updatedAt ? new Date(updatedAt).toISOString() : null

  // Fetch overview for workspace list in filter dropdown
  const { data: overviewForFilter } = useKnowledgeBasesOverview(days)
  const { data: wsDir } = useWorkspaceDirectory()

  const handleRefresh = async () => {
    try {
      await apiClient.post('/vector-search/refresh')
    } catch {
      // best-effort
    }
    queryClient.invalidateQueries({ queryKey: ['vector-search'] })
  }

  return (
    <div className="space-y-6">
      {/* Header */}
      <div className="flex items-center justify-between flex-wrap gap-4">
        <div>
          <h2 className="text-2xl font-bold text-gray-900 dark:text-gray-100">Retrieval &amp; Memory</h2>
          <p className="mt-1 text-sm text-gray-500 dark:text-gray-400">
            Vector Search usage, Lakebase health &amp; cost
          </p>
        </div>
        <div className="flex items-center gap-3">
          <TimeRangePicker state={time.state} onChange={time.setState} range={time.range} maxDays={90}
            historyNote="Cost is kept for 90 days, Vector Search usage for 30 and Lakebase health for 30." />
          <WorkspaceSelect
            multiple
            values={selectedWsIds}
            onChangeMulti={setSelectedWsIds}
            options={(overviewForFilter?.top_workspaces || []).map((ws: any) =>
              workspaceOption(String(ws.workspace_id), wsDir))}
            allValue=""
            className="text-xs border border-gray-300 dark:border-gray-600 rounded-md px-2.5 py-1.5 bg-white dark:bg-gray-800 dark:text-gray-200"
          />
          <RefreshButton
            onRefresh={handleRefresh}
            isRefreshing={isFetching}
            lastSynced={lastSynced}
            title="Updates the shared cache, not only the selected workspace"
          />
        </div>
      </div>

      {/* Tab bar */}
      <div className="flex gap-1 border-b border-gray-200 dark:border-gray-700">
        {TABS.map((t) => {
          const Icon = t.icon
          const active = tab === t.id
          return (
            <button
              key={t.id}
              onClick={() => setTab(t.id)}
              className={`flex items-center gap-1.5 px-4 py-2.5 text-sm font-medium border-b-2 transition-colors ${
                active
                  ? 'border-db-red text-db-red'
                  : 'border-transparent text-gray-500 dark:text-gray-400 hover:text-gray-700 dark:hover:text-gray-300 hover:border-gray-300 dark:hover:border-gray-600'
              }`}
            >
              <Icon className="w-4 h-4" />
              {t.label}
            </button>
          )
        })}
      </div>

      {/* Tab content */}
      {tab === 'overview' && <OverviewTab days={days} grain={grain} selectedWsIds={selectedWsIds} />}
      {tab === 'vector-search' && <VectorSearchTab days={days} grain={grain} selectedWsIds={selectedWsIds} />}
      {tab === 'lakebase' && <LakebaseTab days={days} grain={grain} selectedWsIds={selectedWsIds} />}
    </div>
  )
}

/* ── tooltip style helper ───────────────────────────────────── */

const TOOLTIP_STYLE = {
  borderRadius: 8,
  border: `1px solid ${DB_GRID}`,
  fontSize: 13,
  backgroundColor: 'var(--tooltip-bg, #fff)',
  color: 'var(--tooltip-text, #1B3139)',
}

/* ── Overview Tab ────────────────────────────────────────────── */

function OverviewTab({ days, grain, selectedWsIds }: { days: VsRange; grain: Grain; selectedWsIds: string[] }) {
  const { data: overview, isLoading: overviewLoading } = useKnowledgeBasesOverview(days)
  const { data: costTrend, isLoading: trendLoading } = useKnowledgeBasesCostTrend(days)
  const [kbPlotWs, setKbPlotWs] = useState<string[]>([])
  const { data: kbTopWsDaily } = useKBTopWorkspacesDaily(days, kbPlotWs)
  const { data: wsDir } = useWorkspaceDirectory()


  const isLoading = overviewLoading || trendLoading

  const vs = overview?.vector_search ?? { total_dbus: 0, total_cost_usd: 0, endpoint_count: 0, workspace_count: 0 }
  const lb = overview?.lakebase ?? { total_dbus: 0, total_cost_usd: 0, workspace_count: 0 }
  const totalCost = Number(vs.total_cost_usd || 0) + Number(lb.total_cost_usd || 0)

  // Collect unique workspaces from overview data
  const vsWsCount = Number(vs.workspace_count || 0)
  const lbWsCount = Number(lb.workspace_count || 0)
  const totalWorkspaces = Math.max(vsWsCount, lbWsCount, vsWsCount + lbWsCount > 0 ? vsWsCount + lbWsCount : 0)

  // Pivot combined cost trend by date with one key per product
  const pivotedTrend = useMemo(() => {
    const safeTrend = Array.isArray(costTrend) ? costTrend : []
    const map: Record<string, Record<string, number> & { date: string }> = {}
    for (const row of safeTrend) {
      const date = row.usage_date || row.date || ''
      if (!map[date]) map[date] = { date } as any
      const product = (row.product || row.billing_origin_product || 'UNKNOWN').toUpperCase()
      const cost = Number(row.total_cost_usd || row.cost || 0)
      if (product.includes('VECTOR_SEARCH') || product.includes('VECTOR SEARCH')) {
        map[date]['VECTOR_SEARCH'] = (map[date]['VECTOR_SEARCH'] || 0) + cost
      } else if (product.includes('LAKEBASE') || product.includes('DATABASE')) {
        // Keep DATABASE as separate if present
        const key = product.includes('DATABASE') ? 'DATABASE' : 'LAKEBASE'
        map[date][key] = (map[date][key] || 0) + cost
      } else {
        map[date][product] = (map[date][product] || 0) + cost
      }
    }
    return rollupByGrain(Object.values(map).sort((a, b) => a.date.localeCompare(b.date)), grain)
  }, [costTrend, grain])

  // Determine which product keys exist in the data
  const productKeys = useMemo(() => {
    const keys = new Set<string>()
    for (const row of pivotedTrend) {
      for (const k of Object.keys(row)) {
        if (k !== 'date') keys.add(k)
      }
    }
    return keys
  }, [pivotedTrend])

  // Top workspaces from overview
  const topWorkspaces = useMemo(() => {
    const ws = Array.isArray(overview?.top_workspaces) ? overview.top_workspaces : []
    return ws.map((w: any) => ({
      workspace_id: String(w.workspace_id || ''),
      vs_cost: Number(w.vs_cost || 0),
      lb_cost: Number(w.lb_cost || 0),
      total_cost: Number(w.total_cost || 0),
    }))
  }, [overview])

  // Filter workspaces by selected workspace
  const filteredWorkspaces = useMemo(() => {
    if (!selectedWsIds.length) return topWorkspaces
    return topWorkspaces.filter((w: any) => selectedWsIds.includes(String(w.workspace_id)))
  }, [topWorkspaces, selectedWsIds])



  if (isLoading) {
    return (
      <div className="flex items-center justify-center py-12 text-gray-400">
        <Loader2 className="w-5 h-5 animate-spin mr-2" /> Loading overview data...
      </div>
    )
  }

  return (
    <div className="space-y-4">
      {/* KPI row */}
      <div className="grid grid-cols-1 sm:grid-cols-4 gap-4">
        <KpiCard title="Total Cost (USD)" value={fmtCost(totalCost)} />
        <KpiCard title="Vector Search Cost" value={fmtCost(Number(vs.total_cost_usd || 0))} />
        <KpiCard title="Lakebase Cost" value={fmtCost(Number(lb.total_cost_usd || 0))} />
        <KpiCard title="Total Workspaces" value={fmtCount(totalWorkspaces)} />
      </div>

      {/* Combined Daily Cost Trend */}
      <Card>
        <CardHeader className="pb-3">
          <CardTitle className="text-base">Combined {grainAdjective(grain)} Cost Trend</CardTitle>
        </CardHeader>
        <CardContent>
          {pivotedTrend.length === 0 ? (
            <div className="text-center py-12 text-gray-400 dark:text-gray-500">
              No billing data for the selected period.
            </div>
          ) : (
            <LazyChart height={300}>
              <ResponsiveContainer width="100%" height={300}>
                <LineChart data={pivotedTrend}>
                  <CartesianGrid strokeDasharray="3 3" stroke={DB_GRID} />
                  <XAxis dataKey="date" tick={{ fontSize: 12, fill: DB_AXIS_TEXT }} tickFormatter={(v: string) => bucketLabel(String(v), grain)} />
                  <YAxis tick={{ fontSize: 12, fill: DB_AXIS_TEXT }} tickFormatter={(v: number) => fmtCost(v)} />
                  <Tooltip
                    formatter={(v: number, name: string) => [fmtCost(v), name]}
                    contentStyle={TOOLTIP_STYLE}
                  />
                  <Legend wrapperStyle={{ fontSize: 13 }} />
                  {productKeys.has('VECTOR_SEARCH') && (
                    <Line type="monotone" dataKey="VECTOR_SEARCH" stroke="#FF3621" strokeWidth={2} dot={false} name="Vector Search" />
                  )}
                  {productKeys.has('LAKEBASE') && (
                    <Line type="monotone" dataKey="LAKEBASE" stroke="#2272B4" strokeWidth={2} dot={false} name="Lakebase" />
                  )}
                  {productKeys.has('DATABASE') && (
                    <Line type="monotone" dataKey="DATABASE" stroke="#AB4057" strokeWidth={2} dot={false} name="Database" />
                  )}
                </LineChart>
              </ResponsiveContainer>
            </LazyChart>
          )}
        </CardContent>
      </Card>

      {/* Daily cost per workspace — pick which workspaces to plot (default: top 5) */}
      <WorkspaceTrendChart
        title={`${grainAdjective(grain)} Cost by Workspace`}
        grain={grain}
        points={((kbTopWsDaily) || []).map((r: any) => ({ date: bucketStart(String(r.usage_date || ''), grain), workspace_id: String(r.workspace_id || ''), cost: Number(r.total_cost_usd || 0) }))}
        candidates={topWorkspaces.map((w: any) => ({ workspace_id: w.workspace_id, total: w.total_cost }))}
        selected={kbPlotWs}
        onSelect={setKbPlotWs}
        wsDir={wsDir}
      />

      <WorkspaceCostTable
        title="Workspaces"
        subtitle="Vector Search and Lakebase spend per workspace in this range"
        rows={filteredWorkspaces}
        columns={[
          { key: 'vs_cost', label: 'Vector Search', kind: 'cost' },
          { key: 'lb_cost', label: 'Lakebase', kind: 'cost' },
          { key: 'total_cost', label: 'Total', kind: 'cost', strong: true },
        ]}
        wsDir={wsDir}
      />
    </div>
  )
}

/* ── Retrieval & Memory helpers ─────────────────────────────── */

function formatBytes(v: number): string {
  if (v >= 1e12) return `${(v / 1e12).toFixed(2)} TB`
  if (v >= 1e9) return `${(v / 1e9).toFixed(2)} GB`
  if (v >= 1e6) return `${(v / 1e6).toFixed(1)} MB`
  if (v >= 1e3) return `${(v / 1e3).toFixed(1)} KB`
  return `${Math.round(v)} B`
}

function shortIndexName(full: string): string {
  return full?.split('.').pop() || full || '—'
}

/** Service principals show up as bare UUIDs in audit identities. */
function callerLabel(caller: string): string {
  return /^[0-9a-f]{8}-[0-9a-f]{4}-/i.test(caller) ? `Service principal ${caller.slice(0, 8)}` : caller
}

/** Agent Bricks label — derived server-side from the endpoint / index name. */
function ManagedByBadge({ managedBy }: { managedBy: VsIndexUsageRow['managed_by'] }) {
  if (!managedBy) return <span className="text-xs text-gray-400">{'—'}</span>
  const label = managedBy === 'knowledge_assistant' ? 'Knowledge Assistant' : 'Supervisor'
  return (
    <Badge variant="info" className="text-[10px] whitespace-nowrap" title="Managed by Agent Bricks">
      Agent Bricks · {label}
    </Badge>
  )
}

/** Honest empty state: scoped callers only see their workspaces, account-wide needs admin. */
function UsageEmpty({ seesAccountWide, days: range, what }: { seesAccountWide: boolean | undefined; days: VsRange; what: string }) {
  const days = vsDays(range)
  return (
    <div className="text-center py-10 text-gray-400 dark:text-gray-500 text-sm">
      {seesAccountWide === false
        ? `No ${what} for your workspaces in the last ${days} days. Account-wide view requires account admin.`
        : `No ${what} in the last ${days} days. Usage refreshes with the discovery workflow.`}
    </div>
  )
}

/** Pivot "one series per label" rows by day; keep the topN series by peak value. */
function pivotByDay<T extends { usage_date: string }>(
  rows: T[],
  label: (r: T) => string,
  value: (r: T) => number,
  topN = 5,
) {
  const peaks: Record<string, number> = {}
  const byDate: Record<string, Record<string, number | string>> = {}
  for (const r of rows) {
    const s = label(r)
    const v = value(r)
    peaks[s] = Math.max(peaks[s] ?? 0, v)
    if (!byDate[r.usage_date]) byDate[r.usage_date] = { date: r.usage_date }
    byDate[r.usage_date][s] = ((byDate[r.usage_date][s] as number | undefined) ?? 0) + v
  }
  const series = Object.entries(peaks)
    .sort((a, b) => b[1] - a[1])
    .slice(0, topN)
    .map(([k]) => k)
  const data = Object.values(byDate).sort((a, b) => String(a.date).localeCompare(String(b.date)))
  return { data, series }
}

function projectSeriesLabel(r: { project_name: string; project_id: string; branch_name: string }): string {
  const base = r.project_name || r.project_id || 'unknown'
  return r.branch_name ? `${base} · ${r.branch_name}` : base
}

/* ── Vector Search: index usage (Retrieval & Memory) ───────── */

type IndexUsageRow = VsIndexUsageRow & { name: string; total: number; error_rate: number }

// Access cue for rows whose expand panel holds the grants (the row click opens it).
function AccessHint() {
  return (
    <span className="inline-flex items-center gap-1 px-2 py-0.5 text-xs font-medium rounded-md bg-db-red/10 text-db-red">
      <KeyRound className="w-3 h-3" /> Access
    </span>
  )
}

function VectorSearchUsageSection({ days, grain, wsIds }: { days: VsRange; grain: Grain; wsIds: string[] }) {
  const { data: reliability, isLoading: trendLoading } = useVsReliability(days, wsIds)
  const { data: wsDir } = useWorkspaceDirectory()
  const { data: indexesRaw, isLoading: indexesLoading } = useVectorSearchIndexUsage(days, wsIds)
  const seesAccountWide = useSeesAccountWide()

  const [selected, setSelected] = useState<{ index_name: string; workspace_id: string } | null>(null)
  const { data: callersRaw, isLoading: callersLoading } = useVectorSearchIndexCallers(
    selected?.index_name ?? null,
    selected?.workspace_id ?? null,
  )


  const indexRows: IndexUsageRow[] = useMemo(() => (indexesRaw ?? []).map((r) => {
    const total = Number(r.query_count || 0) + Number(r.scan_count || 0) + Number(r.write_count || 0)
    return {
      ...r,
      name: shortIndexName(r.index_name),
      total,
      error_rate: total > 0 ? Number(r.error_count || 0) / total : 0,
    }
  }), [indexesRaw])

  // Highlight the selected row (the shared table has no row className hook, so tint its cells).
  const selCls = (r: IndexUsageRow) =>
    selected?.index_name === r.index_name && selected?.workspace_id === r.workspace_id ? 'bg-gray-50 dark:bg-gray-800/70' : ''

  const rt = reliability?.totals ?? { requests: 0, queries: 0, throttled: 0, errors: 0 }
  const activeIndexes = indexRows.filter((r) => r.total > 0).length

  const callers: VsIndexCallerRow[] = Array.isArray(callersRaw) ? callersRaw : []
  const selectedName = selected ? shortIndexName(selected.index_name) : ''

  if (trendLoading || indexesLoading) {
    return (
      <div className="flex items-center justify-center py-12 text-gray-400">
        <Loader2 className="w-5 h-5 animate-spin mr-2" /> Loading index usage...
      </div>
    )
  }

  return (
    <div className="space-y-4">
      <div className="flex items-center gap-3 pt-1">
        <Activity className="w-5 h-5 text-gray-400" />
        <h3 className="text-lg font-semibold text-gray-900 dark:text-gray-100">Usage &amp; Reliability</h3>
        <ScopeBadge scope="account" />
        <div className="flex-1 border-t border-gray-200 dark:border-gray-700" />
      </div>

      <div className="grid grid-cols-2 sm:grid-cols-4 gap-4">
        {/* usage comes from audit, kept 30 days */}
        <KpiCard title={`Queries (${Math.min(vsDays(days), 30)}d)`} value={fmtCount(rt.queries)} />
        <KpiCard title="Throttled (429)" value={rt.requests > 0 ? (rt.throttled / rt.requests) * 100 : 0} format="percentage" />
        <KpiCard title="Other Error Rate" value={rt.requests > 0 ? ((rt.errors - rt.throttled) / rt.requests) * 100 : 0} format="percentage" />
        <KpiCard title="Indexes Queried" value={fmtCount(activeIndexes)} />
      </div>

      <VsReliabilityCards data={reliability} grain={grain} wsDir={wsDir} />

      <VsCallerMixCard days={days} grain={grain} wsIds={wsIds} />

      <Card>
        <CardHeader className="pb-3">
          <CardTitle className="text-base">Top Indexes by Queries</CardTitle>
        </CardHeader>
        <CardContent>
          {indexRows.length === 0 ? (
            <UsageEmpty seesAccountWide={seesAccountWide} days={days} what="Vector Search audit events" />
          ) : (
            <SortablePagedTable rows={indexRows} defaultSort="query_count" rowKey={(r) => `${r.workspace_id}-${r.index_name}`}
              search={(r) => `${r.index_name} ${r.endpoint_name ?? ''} ${r.workspace_id} ${r.managed_by ?? ''}`}
              searchPlaceholder="Search indexes…"
              filter={{ value: (r) => r.managed_by || 'Unmanaged' }}
              onRowClick={(r) => setSelected({ index_name: r.index_name, workspace_id: r.workspace_id })}
              columns={[
                { key: 'name', label: 'Index', className: selCls, render: (r) => (
                  <>
                    <div className="font-medium text-gray-900 dark:text-gray-100 text-xs truncate max-w-[220px]" title={r.index_name}>{r.name}</div>
                    <div className="text-[11px] text-gray-400 truncate max-w-[220px]">{r.endpoint_name || r.workspace_id}</div>
                  </>) },
                { key: 'managed', label: 'Managed by', className: selCls, sortValue: (r) => r.managed_by ?? '',
                  render: (r) => <ManagedByBadge managedBy={r.managed_by} /> },
                { key: 'query_count', label: 'Queries', align: 'right', className: selCls, sortValue: (r) => Number(r.query_count || 0),
                  render: (r) => fmtCount(Number(r.query_count || 0)) },
                { key: 'error_rate', label: 'Error Rate', align: 'right', className: selCls, render: (r) => (
                  <span className={r.error_rate > 0.05 ? 'text-red-600 dark:text-red-400' : 'text-gray-700 dark:text-gray-300'}>
                    {(r.error_rate * 100).toFixed(1)}%
                  </span>) },
                { key: 'last_active_date', label: 'Last Active', className: (r) => `text-xs text-gray-500 ${selCls(r)}`,
                  render: (r) => r.last_active_date || '—' },
              ]} />
          )}
        </CardContent>
      </Card>

      {selected && (
        <Card>
          <CardHeader className="pb-3">
            <CardTitle className="text-base flex items-center gap-2">
              Top Callers
              <span className="font-mono text-sm font-normal text-gray-500 dark:text-gray-400 truncate" title={selected.index_name}>{selectedName}</span>
              <button
                type="button"
                onClick={() => setSelected(null)}
                className="ml-auto text-xs font-normal text-gray-400 hover:text-gray-700 dark:hover:text-gray-200"
              >
                Clear
              </button>
            </CardTitle>
          </CardHeader>
          <CardContent>
            {callersLoading ? (
              <div className="flex items-center justify-center py-8 text-gray-400">
                <Loader2 className="w-4 h-4 animate-spin mr-2" /> Loading callers...
              </div>
            ) : callers.length === 0 ? (
              <UsageEmpty seesAccountWide={seesAccountWide} days={days} what="caller activity for this index" />
            ) : (
              <SortablePagedTable rows={callers} defaultSort="request_count" rowKey={(c, i) => `${c.caller}-${i}`}
                search={(c) => `${c.caller} ${callerLabel(c.caller)}`} searchPlaceholder="Search callers…"
                columns={[
                  { key: 'caller', label: 'Caller', className: 'text-gray-900 dark:text-gray-100 text-xs', sortValue: (c) => callerLabel(c.caller),
                    render: (c) => <span title={c.caller}>{callerLabel(c.caller)}</span> },
                  { key: 'request_count', label: 'Requests', align: 'right', sortValue: (c) => Number(c.request_count || 0),
                    render: (c) => fmtCount(Number(c.request_count || 0)) },
                  { key: 'error_count', label: 'Errors', align: 'right', sortValue: (c) => Number(c.error_count || 0),
                    render: (c) => Number(c.error_count || 0) },
                  { key: 'last_seen', label: 'Last Seen', className: 'text-xs text-gray-500',
                    render: (c) => (c.last_seen ? new Date(c.last_seen).toLocaleString() : '—') },
                ]} />
            )}
          </CardContent>
        </Card>
      )}
    </div>
  )
}

/* ── Lakebase: operational health + per-project cost (Retrieval & Memory) ── */

function LakebaseHealthSection({ days, grain, wsIds }: { days: VsRange; grain: Grain; wsIds: string[] }) {
  const { data: healthRaw, isLoading: healthLoading } = useLakebaseHealth(days, wsIds)
  const { data: waitsRaw, isLoading: waitsLoading } = useLakebaseWaitEvents(25, wsIds)
  const { data: wsDir } = useWorkspaceDirectory()
  const seesAccountWide = useSeesAccountWide()

  const health: LakebaseHealthRow[] = Array.isArray(healthRaw) ? healthRaw : []
  const waits: LakebaseWaitEventRow[] = Array.isArray(waitsRaw) ? waitsRaw : []

  const projectCount = new Set(health.map((r) => r.project_id)).size
  const peakConnections = health.reduce((m, r) => Math.max(m, Number(r.max_connections || 0)), 0)
  const largestDb = health.reduce((m, r) => Math.max(m, Number(r.max_db_size_bytes || 0)), 0)
  const topWait = waits[0]

  const connPivot = useMemo(
    () => {
      const p = pivotByDay(health, projectSeriesLabel, (r) => Number(r.max_connections || 0))
      return { ...p, data: rollupByGrain(p.data as Array<{ date: string }>, grain, 'max') }
    },
    [health, grain],
  )
  const sizePivot = useMemo(
    () => {
      const p = pivotByDay(health, projectSeriesLabel, (r) => Number(r.max_db_size_bytes || 0))
      return { ...p, data: rollupByGrain(p.data as Array<{ date: string }>, grain, 'max') }
    },
    [health, grain],
  )

  if (healthLoading || waitsLoading) {
    return (
      <div className="flex items-center justify-center py-12 text-gray-400">
        <Loader2 className="w-5 h-5 animate-spin mr-2" /> Loading Lakebase health...
      </div>
    )
  }

  return (
    <div className="space-y-4">
      <div className="flex items-center gap-3 pt-1">
        <Activity className="w-5 h-5 text-gray-400" />
        <h3 className="text-lg font-semibold text-gray-900 dark:text-gray-100">Operational Health</h3>
        <ScopeBadge scope="account" />
        <div className="flex-1 border-t border-gray-200 dark:border-gray-700" />
      </div>

      <LakebaseCoverageBanner wsIds={wsIds} />

      <div className="grid grid-cols-2 sm:grid-cols-4 gap-4">
        <KpiCard title="Projects Monitored" value={fmtCount(projectCount)} />
        <KpiCard title="Peak Connections" value={fmtCount(peakConnections)} />
        <KpiCard title="Largest Database" value={formatBytes(largestDb)} />
        <KpiCard title="Top Wait Event" value={topWait ? topWait.wait_event_name : '—'} />
      </div>

      <div className="grid grid-cols-1 lg:grid-cols-2 gap-4">
        <Card>
          <CardHeader className="pb-3">
            <CardTitle className="text-base">Peak Connections per {grain === 'day' ? 'Day' : grain === 'week' ? 'Week' : 'Month'}</CardTitle>
          </CardHeader>
          <CardContent>
            {connPivot.data.length === 0 ? (
              <UsageEmpty seesAccountWide={seesAccountWide} days={days} what="Lakebase gauge samples" />
            ) : (
              <LazyChart height={260}>
                <ResponsiveContainer width="100%" height={260}>
                  <LineChart data={connPivot.data}>
                    <CartesianGrid strokeDasharray="3 3" stroke={DB_GRID} />
                    <XAxis dataKey="date" tick={{ fontSize: 11, fill: DB_AXIS_TEXT }} tickFormatter={(v: string) => bucketLabel(String(v), grain)} />
                    <YAxis tick={{ fontSize: 11, fill: DB_AXIS_TEXT }} />
                    <Tooltip contentStyle={TOOLTIP_STYLE} />
                    <Legend wrapperStyle={{ fontSize: 12 }} />
                    {connPivot.series.map((s, i) => (
                      <Line key={s} type="monotone" dataKey={s} stroke={WS_COLORS[i % WS_COLORS.length]} strokeWidth={2} dot={false} name={s} />
                    ))}
                  </LineChart>
                </ResponsiveContainer>
              </LazyChart>
            )}
          </CardContent>
        </Card>

        <Card>
          <CardHeader className="pb-3">
            <CardTitle className="text-base">Peak Database Size per {grain === 'day' ? 'Day' : grain === 'week' ? 'Week' : 'Month'}</CardTitle>
          </CardHeader>
          <CardContent>
            {sizePivot.data.length === 0 ? (
              <UsageEmpty seesAccountWide={seesAccountWide} days={days} what="Lakebase gauge samples" />
            ) : (
              <LazyChart height={260}>
                <ResponsiveContainer width="100%" height={260}>
                  <LineChart data={sizePivot.data}>
                    <CartesianGrid strokeDasharray="3 3" stroke={DB_GRID} />
                    <XAxis dataKey="date" tick={{ fontSize: 11, fill: DB_AXIS_TEXT }} tickFormatter={(v: string) => bucketLabel(String(v), grain)} />
                    <YAxis tick={{ fontSize: 11, fill: DB_AXIS_TEXT }} tickFormatter={(v: number) => formatBytes(v)} width={80} />
                    <Tooltip formatter={(v: number, name: string) => [formatBytes(v), name]} contentStyle={TOOLTIP_STYLE} />
                    <Legend wrapperStyle={{ fontSize: 12 }} />
                    {sizePivot.series.map((s, i) => (
                      <Line key={s} type="monotone" dataKey={s} stroke={WS_COLORS[i % WS_COLORS.length]} strokeWidth={2} dot={false} name={s} />
                    ))}
                  </LineChart>
                </ResponsiveContainer>
              </LazyChart>
            )}
          </CardContent>
        </Card>
      </div>

      <Card>
        <CardHeader className="pb-3">
          <CardTitle className="text-base">Top Wait Events <span className="text-xs font-normal text-gray-400">· last 7 days</span></CardTitle>
        </CardHeader>
        <CardContent>
          {waits.length === 0 ? (
            <UsageEmpty seesAccountWide={seesAccountWide} days={7} what="Lakebase wait-event samples" />
          ) : (
            <SortablePagedTable rows={waits} defaultSort="wait_event_time" rowKey={(w, i) => `${w.wait_event_name}-${w.project_name}-${i}`}
              search={(w) => `${w.wait_event_name} ${w.wait_class_name} ${w.project_name ?? ''} ${w.branch_name ?? ''}`}
              searchPlaceholder="Search wait events or projects…"
              filter={{ value: (w) => w.wait_class_name || '—' }}
              columns={[
                { key: 'wait_event_name', label: 'Wait Event', className: 'text-xs font-medium text-gray-900 dark:text-gray-100' },
                { key: 'wait_class_name', label: 'Class', className: 'text-xs text-gray-500' },
                { key: 'project', label: 'Project · Branch', className: 'text-xs text-gray-600 dark:text-gray-300',
                  sortValue: (w) => `${w.project_name || ''} ${w.branch_name || ''}`,
                  render: (w) => projectSeriesLabel({ project_name: w.project_name, project_id: '', branch_name: w.branch_name }) },
                { key: 'wait_event_count', label: 'Count', align: 'right', sortValue: (w) => Number(w.wait_event_count || 0),
                  render: (w) => fmtCount(Number(w.wait_event_count || 0)) },
                { key: 'wait_event_time', label: 'Total Wait Time', align: 'right', sortValue: (w) => Number(w.wait_event_time || 0),
                  render: (w) => fmtCount(Number(w.wait_event_time || 0)) },
              ]} />
          )}
        </CardContent>
      </Card>

      <LakebaseSessionsCard days={days} grain={grain} wsIds={wsIds} wsDir={wsDir} />
      <LakebaseErrorsCard wsIds={wsIds} wsDir={wsDir} />
      <LakebaseTopQueriesCard wsIds={wsIds} wsDir={wsDir} />
    </div>
  )
}


function LakebaseProjectCostCard({ days: range, wsIds }: { days: VsRange; wsIds: string[] }) {
  const days = vsDays(range)
  const { data: raw, isLoading } = useLakebaseCostByProject(days, wsIds)
  const seesAccountWide = useSeesAccountWide()
  const rows: LakebaseProjectCostRow[] = Array.isArray(raw) ? raw : []

  return (
    <Card>
      <CardHeader className="pb-3">
        <CardTitle className="text-base">Cost by Project <span className="text-xs font-normal text-gray-400">· last {[7, 30, 90].find((w) => w >= days) ?? 90} days</span></CardTitle>
      </CardHeader>
      <CardContent>
        {isLoading ? (
          <div className="flex items-center justify-center py-8 text-gray-400">
            <Loader2 className="w-4 h-4 animate-spin mr-2" /> Loading...
          </div>
        ) : rows.length === 0 ? (
          <UsageEmpty seesAccountWide={seesAccountWide} days={days} what="project-tagged Lakebase usage" />
        ) : (
          <SortablePagedTable rows={rows} defaultSort="total_cost_usd" rowKey={(r, i) => `${r.project_id}-${r.branch_id}-${i}`}
            search={(r) => `${r.project_name ?? ''} ${r.project_id} ${r.branch_name ?? ''}`} searchPlaceholder="Search projects…"
            columns={[
              { key: 'name', label: 'Project · Branch', className: 'text-gray-900 dark:text-gray-100 text-xs',
                sortValue: (r) => projectSeriesLabel({ project_name: r.project_name, project_id: r.project_id, branch_name: r.branch_name }),
                render: (r) => projectSeriesLabel({ project_name: r.project_name, project_id: r.project_id, branch_name: r.branch_name }) },
              { key: 'total_dbus', label: 'DBUs', align: 'right', sortValue: (r) => Number(r.total_dbus || 0),
                render: (r) => fmtCount(Number(r.total_dbus || 0)) },
              { key: 'total_cost_usd', label: 'Cost (USD)', align: 'right', sortValue: (r) => Number(r.total_cost_usd || 0),
                render: (r) => fmtCost(Number(r.total_cost_usd || 0)) },
            ]} />
        )}
      </CardContent>
    </Card>
  )
}

/* ── Vector Search Tab ──────────────────────────────────────── */

function VectorSearchTab({ days, grain, selectedWsIds }: { days: VsRange; grain: Grain; selectedWsIds: string[] }) {
  const { data, isLoading: pageLoading } = useVectorSearchPageData(days)
  const { data: indexDetails, isLoading: idxLoading } = useVectorSearchIndexDetails()
  const { data: healthHistory } = useVectorSearchHealthHistory(days)
  const [vsPlotWs, setVsPlotWs] = useState<string[]>([])
  const { data: vsTopWsDaily } = useVSTopWorkspacesDaily(days, vsPlotWs)
  const { data: vsWsDir } = useWorkspaceDirectory()

  const costSummary = data?.cost_summary
  const costByWorkspace = Array.isArray(data?.cost_by_workspace) ? data.cost_by_workspace : []
  const costTrendByWorkload = Array.isArray(data?.cost_trend_by_workload) ? data.cost_trend_by_workload : []

  // Pivot cost_trend_by_workload by date into what the spend pays for.
  const trendByDate = useMemo(() => {
    const map: Record<string, { date: string; serving: number; index_sync: number; storage: number; other: number }> = {}
    for (const row of costTrendByWorkload) {
      const date = row.usage_date || ''
      if (!map[date]) map[date] = { date, serving: 0, index_sync: 0, storage: 0, other: 0 }
      map[date][vsWorkloadKey(row.workload_type)] += Number(row.total_cost_usd || 0)
    }
    return rollupByGrain(Object.values(map).sort((a, b) => a.date.localeCompare(b.date)), grain)
  }, [costTrendByWorkload, grain])

  // Sorted workspaces
  const sortedWorkspaces = useMemo(() => {
    const rows = costByWorkspace.map((r: any) => ({
      workspace_id: String(r.workspace_id || ''),
      total_dbus: Number(r.total_dbus || 0),
      total_cost_usd: Number(r.total_cost_usd || 0),
      endpoint_count: Number(r.endpoint_count || 0),
    }))
    return rows
  }, [costByWorkspace])


  // Health KPIs
  const safeIndexDetails = Array.isArray(indexDetails) ? indexDetails : []
  const safeHealthHistory = Array.isArray(healthHistory) ? healthHistory : []
  const totalRows = safeIndexDetails.reduce((s: number, i: any) => s + (Number(i.indexed_row_count) || 0), 0)
  const readyCount = safeIndexDetails.filter((i: any) => i.ready).length
  const totalSnapshots = safeHealthHistory.length
  const onlineSnapshots = safeHealthHistory.filter((h: any) => h.status === 'ONLINE').length
  // No snapshots → unknown, not a reassuring 100%.
  const uptimePct: number | null = totalSnapshots > 0 ? Math.round((onlineSnapshots / totalSnapshots) * 100) : null


  if (pageLoading) {
    return (
      <div className="flex items-center justify-center py-12 text-gray-400">
        <Loader2 className="w-5 h-5 animate-spin mr-2" /> Loading Vector Search data...
      </div>
    )
  }

  return (
    <div className="space-y-4">
      {/* Cost first, then usage & reliability, then index inventory & health */}
      <div className="flex items-center gap-3 pt-4">
        <Database className="w-5 h-5 text-gray-400" />
        <h3 className="text-lg font-semibold text-gray-900 dark:text-gray-100">Cost</h3>
        <ScopeBadge scope="account" />
        <div className="flex-1 border-t border-gray-200 dark:border-gray-700" />
      </div>

      {/* Cost KPIs */}
      <div className="grid grid-cols-1 sm:grid-cols-4 gap-4">
        <KpiCard title="Total VS Cost (USD)" value={fmtCost(costSummary?.total_cost_usd ?? 0)} />
        <KpiCard title="Total DBUs" value={fmtCount(costSummary?.total_dbus ?? 0)} />
        <KpiCard title="Endpoints" value={fmtCount(costSummary?.endpoint_count ?? 0)} />
        <KpiCard title="Workspaces" value={fmtCount(costSummary?.workspace_count ?? 0)} />
      </div>

      {/* Daily Cost by Workload Type */}
      <Card>
        <CardHeader className="pb-3">
          <CardTitle className="text-base">{grainAdjective(grain)} Cost by Workload Type</CardTitle>
          <p className="text-xs text-gray-500 dark:text-gray-400">
            Endpoint serving is billed for every hour an endpoint is up; index sync is the pipelines that embed and sync source tables into Delta Sync indexes.
          </p>
        </CardHeader>
        <CardContent>
          {trendByDate.length === 0 ? (
            <div className="text-center py-12 text-gray-400 dark:text-gray-500">
              No billing data for the selected period.
            </div>
          ) : (
            <LazyChart height={300}>
              <ResponsiveContainer width="100%" height={300}>
                <BarChart data={trendByDate}>
                  <CartesianGrid strokeDasharray="3 3" stroke={DB_GRID} />
                  <XAxis dataKey="date" tick={{ fontSize: 12, fill: DB_AXIS_TEXT }} tickFormatter={(v: string) => bucketLabel(String(v), grain)} />
                  <YAxis tick={{ fontSize: 12, fill: DB_AXIS_TEXT }} tickFormatter={(v: number) => fmtCost(v)} />
                  <Tooltip
                    formatter={(v: number, name: string) => [fmtCost(v), name]}
                    labelFormatter={(v: string) => bucketLabel(String(v), grain)}
                    contentStyle={TOOLTIP_STYLE}
                  />
                  <Legend wrapperStyle={{ fontSize: 13 }} />
                  {VS_WORKLOADS.map((w) => (
                    <Bar key={w.key} dataKey={w.key} stackId="wl" fill={w.color} name={w.label} />
                  ))}
                </BarChart>
              </ResponsiveContainer>
            </LazyChart>
          )}
        </CardContent>
      </Card>

      {/* Daily Vector Search cost per workspace — pick which to plot (default: top 5) */}
      <WorkspaceTrendChart
        title={`${grainAdjective(grain)} Vector Search Cost by Workspace`}
        grain={grain}
        points={((vsTopWsDaily) || []).map((r: any) => ({ date: bucketStart(String(r.usage_date || ''), grain), workspace_id: String(r.workspace_id || ''), cost: Number(r.total_cost_usd || 0) }))}
        candidates={costByWorkspace.map((w: any) => ({ workspace_id: String(w.workspace_id || ''), total: Number(w.total_cost_usd || 0) }))}
        selected={vsPlotWs}
        onSelect={setVsPlotWs}
        wsDir={vsWsDir}
      />

      <VsSpendVsUsageCard days={days} grain={grain} wsIds={selectedWsIds} />

      <WorkspaceCostTable
        title="Vector Search Cost by Workspace"
        rows={selectedWsIds.length ? sortedWorkspaces.filter((w: any) => selectedWsIds.includes(String(w.workspace_id))) : sortedWorkspaces}
        columns={[
          { key: 'total_dbus', label: 'DBUs', kind: 'count' },
          { key: 'endpoint_count', label: 'Endpoints', kind: 'count' },
          { key: 'total_cost_usd', label: 'Cost', kind: 'cost', strong: true },
        ]}
        wsDir={vsWsDir}
      />

      {/* Usage leads: query volume, errors, callers, Agent Bricks ownership */}
      <VectorSearchUsageSection days={days} grain={grain} wsIds={selectedWsIds} />


      {/* Section divider */}
      <div className="flex items-center gap-3 pt-4">
        <Layers className="w-5 h-5 text-gray-400" />
        <h3 className="text-lg font-semibold text-gray-900 dark:text-gray-100">Index Inventory &amp; Health</h3>
        <ScopeBadge scope="workspace" />
        <div className="flex-1 border-t border-gray-200 dark:border-gray-700" />
      </div>

      {/* Health KPIs */}
      <div className="grid grid-cols-2 sm:grid-cols-4 gap-4">
        <KpiCard title="Total Indexed Rows" value={fmtCount(totalRows)} />
        <KpiCard title="Ready Indexes" value={fmtCount(readyCount)} />
        <KpiCard title="Endpoint Uptime" value={uptimePct ?? "—"} format={uptimePct === null ? undefined : "percentage"} />
        <KpiCard title="Health Snapshots" value={fmtCount(totalSnapshots)} />
      </div>

      {/* Index Sync Status table */}
      <Card>
        <CardHeader className="pb-3">
          <CardTitle className="text-base">Index Sync Status</CardTitle>
        </CardHeader>
        <CardContent>
          {idxLoading ? (
            <div className="flex items-center justify-center py-12 text-gray-400">
              <Loader2 className="w-5 h-5 animate-spin mr-2" /> Loading...
            </div>
          ) : safeIndexDetails.length === 0 ? (
            <div className="text-center py-12 text-gray-400 dark:text-gray-500">
              No index data. Click refresh to discover indexes.
            </div>
          ) : (
            <SortablePagedTable<any> rows={safeIndexDetails} defaultSort="indexed_row_count"
              rowKey={(idx) => `${idx.endpoint_name}-${idx.index_name}`}
              search={(idx) => `${idx.index_name ?? ''} ${idx.endpoint_name ?? ''} ${idx.source_table ?? ''} ${idx.embedding_model ?? ''} ${idx.pipeline_type ?? ''}`}
              searchPlaceholder="Search indexes, endpoints, source tables…"
              filter={{ value: (idx) => idx.detailed_state || idx.index_type || '—' }}
              expand={(idx) => (
                <div className="px-4 py-3 grid grid-cols-1 md:grid-cols-2 gap-6">
                  <div className="space-y-1.5">
                    <div className="text-xs font-medium text-gray-700 dark:text-gray-300">Index <span className="font-normal text-gray-400">(query access, Unity Catalog)</span></div>
                    {idx.index_name ? <AccessPanel kind="table" name={idx.index_name} /> : <div className="text-xs text-gray-400">—</div>}
                  </div>
                  <div className="space-y-1.5">
                    <div className="text-xs font-medium text-gray-700 dark:text-gray-300">Endpoint <span className="font-normal text-gray-400">{idx.endpoint_name}</span></div>
                    {idx.endpoint_name ? <AccessPanel kind="vector_search_endpoint" name={idx.endpoint_name} /> : <div className="text-xs text-gray-400">—</div>}
                  </div>
                </div>
              )}
              columns={[
                { key: 'index_name', label: 'Index', sortValue: (idx) => idx.index_name?.split('.').pop() || idx.index_name, render: (idx) => (
                  <span className="inline-block align-top">
                    <div className="font-medium text-gray-900 dark:text-gray-100 text-xs truncate max-w-[200px]" title={idx.index_name}>
                      {idx.index_name?.split('.').pop() || idx.index_name}
                    </div>
                    <div className="text-[11px] text-gray-400 truncate max-w-[200px]">{idx.endpoint_name}</div>
                  </span>) },
                { key: 'state', label: 'State', sortValue: (idx) => idx.detailed_state || idx.index_type || '', render: (idx) => (
                  <Badge variant={idx.ready ? 'success' : 'default'} className="text-[10px]">
                    {idx.detailed_state || idx.index_type || '\u2014'}
                  </Badge>) },
                { key: 'indexed_row_count', label: 'Rows', align: 'right', sortValue: (idx) => Number(idx.indexed_row_count || 0),
                  render: (idx) => fmtCount(Number(idx.indexed_row_count || 0)) },
                { key: 'source_table', label: 'Source Table', className: 'text-xs text-gray-500 truncate max-w-[180px]',
                  sortValue: (idx) => idx.source_table?.split('.').pop() || '',
                  render: (idx) => <span title={idx.source_table}>{idx.source_table?.split('.').pop() || '\u2014'}</span> },
                { key: 'embedding_model', label: 'Embedding Model', className: 'text-xs text-gray-500', render: (idx) => idx.embedding_model || '\u2014' },
                { key: 'pipeline_type', label: 'Pipeline', className: 'text-xs text-gray-500', render: (idx) => idx.pipeline_type || '\u2014' },
                { key: 'access', label: 'Access', unsortable: true, render: () => <AccessHint /> },
              ]} />
          )}
        </CardContent>
      </Card>

      {/* Endpoint Health History table */}
      {safeHealthHistory.length > 0 && (
        <Card>
          <CardHeader className="pb-3">
            <CardTitle className="text-base">Endpoint Health History</CardTitle>
          </CardHeader>
          <CardContent>
            <SortablePagedTable<any> rows={safeHealthHistory} defaultSort="recorded_at" rowKey={(h, i) => `${h.endpoint_name}-${h.recorded_at}-${i}`}
              search={(h) => `${h.endpoint_name ?? ''} ${h.status ?? ''}`} searchPlaceholder="Search endpoints…"
              filter={{ value: (h) => h.status || '—' }}
              columns={[
                { key: 'endpoint_name', label: 'Endpoint', className: 'text-gray-900 dark:text-gray-100 text-xs' },
                { key: 'status', label: 'Status', render: (h) => (
                  <Badge variant={h.status === 'ONLINE' ? 'success' : 'error'} className="text-[10px]">{h.status}</Badge>) },
                { key: 'num_indexes', label: 'Indexes', align: 'right', sortValue: (h) => Number(h.num_indexes || 0) },
                { key: 'recorded_at', label: 'Recorded', className: 'text-xs text-gray-500',
                  sortValue: (h) => (h.recorded_at ? new Date(h.recorded_at).getTime() : null),
                  render: (h) => (h.recorded_at ? new Date(h.recorded_at).toLocaleString() : '\u2014') },
              ]} />
          </CardContent>
        </Card>
      )}
    </div>
  )
}

/* ── Lakebase Tab ────────────────────────────────────────────── */

function LakebaseTab({ days, grain, selectedWsIds }: { days: VsRange; grain: Grain; selectedWsIds: string[] }) {
  const { data: costSummary, isLoading: summaryLoading } = useLakebaseCostSummary(days)
  const { data: costTrend, isLoading: trendLoading } = useLakebaseCostTrend(days)
  const { data: instances, isLoading: instancesLoading } = useLakebaseInstances()
  const { data: costByWorkspace, isLoading: wsByWsLoading } = useLakebaseCostByWorkspace(days)
  const { data: costByType } = useLakebaseCostByType(days)
  const [lbPlotWs, setLbPlotWs] = useState<string[]>([])
  const { data: lbTopWsDaily } = useLBTopWorkspacesDaily(days, lbPlotWs)
  const { data: wsDir } = useWorkspaceDirectory()

  const isLoading = summaryLoading || trendLoading || instancesLoading

  const safeInstances = Array.isArray(instances) ? instances : []
  // Rows carry their workspace now, so the page's workspace filter applies.
  const visibleInstances = selectedWsIds.length
    ? safeInstances.filter((inst: any) => selectedWsIds.includes(String(inst.workspace_id ?? '')))
    : safeInstances
  // The synced lakebase_instances table names the column instance_name.
  const instName = (inst: any): string => inst.instance_name || inst.name || ''
  const instState = (inst: any): string =>
    String(inst.state || inst.status || (inst.in_workspace_inventory ? 'UNKNOWN' : '')).toUpperCase()
  const instWsLabel = (inst: any): string =>
    inst.workspace_id ? workspaceOption(String(inst.workspace_id), wsDir).label : '\u2014'
  const safeCostTrend = Array.isArray(costTrend) ? costTrend : []
  const safeCostByWorkspace = Array.isArray(costByWorkspace) ? costByWorkspace : []
  const safeCostByType = Array.isArray(costByType) ? costByType : []

  // Cost type breakdown
  const computeCost = useMemo(() => {
    return safeCostByType
      .filter((r: any) => (r.cost_type || r.sku_name || '').toLowerCase().includes('compute'))
      .reduce((s: number, r: any) => s + Number(r.total_cost_usd || 0), 0)
  }, [safeCostByType])

  const storageCost = useMemo(() => {
    return safeCostByType
      .filter((r: any) => (r.cost_type || r.sku_name || '').toLowerCase().includes('storage'))
      .reduce((s: number, r: any) => s + Number(r.total_cost_usd || 0), 0)
  }, [safeCostByType])

  // Synced tables: Delta -> Lakebase sync pipelines, billed on the serverless JOBS SKU.
  const syncedCost = useMemo(() => {
    return safeCostByType
      .filter((r: any) => (r.cost_type || '').toLowerCase() === 'jobs')
      .reduce((s: number, r: any) => s + Number(r.total_cost_usd || 0), 0)
  }, [safeCostByType])

  // Trend data for chart
  const trendData = useMemo(() => {
    const rows = safeCostTrend.map((r: any) => ({
      date: r.usage_date || r.date || '',
      compute: Number(r.compute_cost || 0),
      storage: Number(r.storage_cost || 0),
      synced: Number(r.synced_cost || 0),
    })).sort((a: any, b: any) => a.date.localeCompare(b.date))
    return rollupByGrain(rows, grain)
  }, [safeCostTrend, grain])

  // Sorted workspaces
  const sortedWorkspaces = useMemo(() => {
    const rows = safeCostByWorkspace.map((r: any) => ({
      workspace_id: String(r.workspace_id || ''),
      total_dbus: Number(r.total_dbus || 0),
      total_cost_usd: Number(r.total_cost_usd || 0),
    }))
    return rows
  }, [safeCostByWorkspace])


  // Filter by the page's workspace selection (the table sorts, searches and pages).
  const filteredLbWorkspaces = useMemo(() => (
    selectedWsIds.length
      ? sortedWorkspaces.filter((w: any) => selectedWsIds.includes(String(w.workspace_id)))
      : sortedWorkspaces
  ), [sortedWorkspaces, selectedWsIds])

  if (isLoading) {
    return (
      <div className="flex items-center justify-center py-12 text-gray-400">
        <Loader2 className="w-5 h-5 animate-spin mr-2" /> Loading Lakebase data...
      </div>
    )
  }

  return (
    <div className="space-y-4">
      <div className="flex items-center gap-3 pt-4">
        <Database className="w-5 h-5 text-gray-400" />
        <h3 className="text-lg font-semibold text-gray-900 dark:text-gray-100">Cost</h3>
        <ScopeBadge scope="account" />
        <div className="flex-1 border-t border-gray-200 dark:border-gray-700" />
      </div>

      {/* KPIs */}
      <div className="grid grid-cols-1 sm:grid-cols-4 gap-4">
        <KpiCard title="Total Lakebase Cost" value={fmtCost(costSummary?.total_cost_usd ?? 0)} />
        <KpiCard title="Total DBUs" value={fmtCount(costSummary?.total_dbus ?? 0)} />
        <KpiCard title="Instances" value={fmtCount(safeInstances.length)} />
        <KpiCard title="Workspaces" value={fmtCount(costSummary?.workspace_count ?? 0)} />
      </div>

      {/* What the spend pays for: compute + storage + synced-table pipelines = total */}
      {safeCostByType.length > 0 && (
        <div className="grid grid-cols-1 sm:grid-cols-3 gap-4">
          <KpiCard title="Database Compute" value={fmtCost(computeCost)} />
          <KpiCard title="Storage" value={fmtCost(storageCost)} />
          <KpiCard title="Synced Table Pipelines" value={fmtCost(syncedCost)} />
        </div>
      )}

      {/* Daily Cost Trend */}
      <Card>
        <CardHeader className="pb-3">
          <CardTitle className="text-base">{grainAdjective(grain)} Cost by Type</CardTitle>
          <p className="text-xs text-gray-500 dark:text-gray-400">
            Synced table pipelines are the serverless jobs that keep Delta tables synced into Lakebase; they bill separately from the database itself.
          </p>
        </CardHeader>
        <CardContent>
          {trendData.length === 0 ? (
            <div className="text-center py-12 text-gray-400 dark:text-gray-500">
              No billing data for the selected period.
            </div>
          ) : (
            <LazyChart height={300}>
              <ResponsiveContainer width="100%" height={300}>
                <BarChart data={trendData}>
                  <CartesianGrid strokeDasharray="3 3" stroke={DB_GRID} />
                  <XAxis dataKey="date" tick={{ fontSize: 12, fill: DB_AXIS_TEXT }} tickFormatter={(v: string) => bucketLabel(String(v), grain)} />
                  <YAxis tick={{ fontSize: 12, fill: DB_AXIS_TEXT }} tickFormatter={(v: number) => fmtCost(v)} />
                  <Tooltip
                    formatter={(v: number, name: string) => [fmtCost(v), name]}
                    labelFormatter={(v: string) => bucketLabel(String(v), grain)}
                    contentStyle={TOOLTIP_STYLE}
                  />
                  <Legend wrapperStyle={{ fontSize: 13 }} />
                  <Bar dataKey="compute" stackId="lb" fill={BRAND.navy800} name="Database compute" />
                  <Bar dataKey="storage" stackId="lb" fill={BRAND.yellow600} name="Storage" />
                  <Bar dataKey="synced" stackId="lb" fill={BRAND.blue500} name="Synced table pipelines" />
                </BarChart>
              </ResponsiveContainer>
            </LazyChart>
          )}
        </CardContent>
      </Card>

      {/* Daily Lakebase cost per workspace — pick which to plot (default: top 5) */}
      <WorkspaceTrendChart
        title={`${grainAdjective(grain)} Lakebase Cost by Workspace`}
        grain={grain}
        points={((lbTopWsDaily) || []).map((r: any) => ({ date: bucketStart(String(r.usage_date || ''), grain), workspace_id: String(r.workspace_id || ''), cost: Number(r.total_cost_usd || 0) }))}
        candidates={safeCostByWorkspace.map((w: any) => ({ workspace_id: String(w.workspace_id || ''), total: Number(w.total_cost_usd || 0) }))}
        selected={lbPlotWs}
        onSelect={setLbPlotWs}
        wsDir={wsDir}
      />

      {/* Per-project cost (LAKEBASE usage tagged with project_id) */}
      <LakebaseProjectCostCard days={days} wsIds={selectedWsIds} />

      <LakebaseLifecycleCard wsIds={selectedWsIds} />

      <WorkspaceCostTable
        title="Lakebase Cost by Workspace"
        rows={filteredLbWorkspaces}
        columns={[
          { key: 'total_dbus', label: 'DBUs', kind: 'count' },
          { key: 'total_cost_usd', label: 'Cost', kind: 'cost', strong: true },
        ]}
        wsDir={wsDir}
      />

      {/* Operational health: connections, DB size, wait events */}
      <LakebaseHealthSection days={days} grain={grain} wsIds={selectedWsIds} />

      <div className="flex items-center gap-3 pt-4">
        <Layers className="w-5 h-5 text-gray-400" />
        <h3 className="text-lg font-semibold text-gray-900 dark:text-gray-100">Inventory</h3>
        <div className="flex-1 border-t border-gray-200 dark:border-gray-700" />
      </div>

      {/* Instances table: this workspace's Lakebase + UC-registered databases elsewhere */}
      <Card>
        <CardHeader className="pb-3">
          <CardTitle className="text-base">Lakebase Instances</CardTitle>
          <p className="text-xs text-gray-500 dark:text-gray-400 mt-1">
            Lists every Lakebase instance and project in this workspace, plus databases in other
            workspaces <span className="font-medium text-gray-700 dark:text-gray-300">only if they're registered in Unity Catalog</span>.
            Unregistered databases elsewhere don't appear here; their cost is still shown above.
          </p>
        </CardHeader>
        <CardContent>
          {visibleInstances.length === 0 ? (
            <div className="text-center py-8 text-gray-400 dark:text-gray-500">No instances found.</div>
          ) : (
            <SortablePagedTable<any> rows={visibleInstances} defaultSort="workspace" defaultDir="asc"
              rowKey={(inst, i) => `${inst.workspace_id || ''}:${inst.instance_id || instName(inst) || i}`}
              search={(inst) => `${instName(inst)} ${inst.instance_id ?? ''} ${instWsLabel(inst)} ${instState(inst)} ${(inst.uc_catalogs || []).map((c: any) => c.catalog_name).join(' ')}`}
              searchPlaceholder="Search instances, workspaces, catalogs…"
              filter={{ value: (inst) => instState(inst) || '—' }}
              expand={(inst) => {
                const local = !!inst.in_workspace_inventory
                const catalogs: Array<{ catalog_name: string; database_name?: string }> = inst.uc_catalogs || []
                return (
                  <div className="px-4 py-3 grid grid-cols-1 md:grid-cols-2 gap-6 text-xs">
                    <div className="space-y-2">
                      <div className="font-medium text-gray-700 dark:text-gray-300">Unity Catalog access</div>
                      {catalogs.length > 0 ? catalogs.map((c) => (
                        <div key={c.catalog_name} className="space-y-1">
                          <div className="font-mono text-gray-500 dark:text-gray-400">{c.catalog_name}{c.database_name ? ` (database ${c.database_name})` : ''}</div>
                          <AccessPanel kind="catalog" name={c.catalog_name} />
                        </div>
                      )) : (
                        <div className="text-gray-400 dark:text-gray-500">Not registered in Unity Catalog. Register the database to govern query access with UC grants.</div>
                      )}
                      <div className="text-[10px] text-gray-400 dark:text-gray-500">UC grants cover queries through serverless compute; direct Postgres connections use Postgres roles.</div>
                    </div>
                    <div className="space-y-2">
                      <div className="font-medium text-gray-700 dark:text-gray-300">Project permissions</div>
                      {local
                        ? <AccessPanel kind="lakebase" name={instName(inst)} />
                        : <div className="text-gray-400 dark:text-gray-500">This database is in {instWsLabel(inst)}. Its project permissions can only be managed from that workspace.</div>}
                    </div>
                  </div>
                )
              }}
              columns={[
                { key: 'name', label: 'Name', sortValue: (inst) => instName(inst), render: (inst) => (
                  <span className="inline-block align-top">
                    <div className="font-medium text-gray-900 dark:text-gray-100">{instName(inst) || '\u2014'}</div>
                    {!inst.in_workspace_inventory && inst.instance_id && (
                      <div className="text-[11px] text-gray-400 font-mono truncate max-w-[220px]" title={inst.instance_id}>project {inst.instance_id}</div>
                    )}
                  </span>) },
                // This workspace's rows first, then by workspace name.
                { key: 'workspace', label: 'Workspace', className: 'text-xs text-gray-700 dark:text-gray-300',
                  sortValue: (inst) => `${inst.in_workspace_inventory ? '0' : '1'}${instWsLabel(inst)}`,
                  render: (inst) => <>{instWsLabel(inst)}{inst.in_workspace_inventory && <span className="text-gray-400"> · this workspace</span>}</> },
                { key: 'state', label: 'State', sortValue: (inst) => instState(inst), render: (inst) => {
                  const state = instState(inst)
                  const isAvailable = state === 'AVAILABLE' || state === 'RUNNING' || state === 'ACTIVE'
                  return state
                    ? <Badge variant={isAvailable ? 'success' : 'error'} className="text-[10px]">{state}</Badge>
                    : <span className="text-xs text-gray-400" title="Only the Unity Catalog registration is visible from this workspace">{'\u2014'}</span>
                } },
                { key: 'capacity', label: 'Capacity', className: 'text-gray-700 dark:text-gray-300',
                  sortValue: (inst) => String(inst.capacity || inst.size || ''), render: (inst) => inst.capacity || inst.size || '\u2014' },
                { key: 'pg_version', label: 'PG Version', className: 'text-gray-700 dark:text-gray-300',
                  sortValue: (inst) => String(inst.pg_version || inst.engine_version || ''), render: (inst) => inst.pg_version || inst.engine_version || '\u2014' },
                { key: 'uc', label: 'Unity Catalog', sortValue: (inst) => (inst.uc_catalogs || []).map((c: any) => c.catalog_name).join(','), render: (inst) => {
                  const catalogs: Array<{ catalog_name: string; database_name?: string }> = inst.uc_catalogs || []
                  return catalogs.length > 0
                    ? <div className="flex flex-wrap gap-1">{catalogs.map((c) => (
                        <Badge key={c.catalog_name} variant="info" className="text-[10px] font-mono" title={c.database_name ? `database ${c.database_name}` : undefined}>{c.catalog_name}</Badge>
                      ))}</div>
                    : <span className="text-xs text-gray-400">Not registered</span>
                } },
                { key: 'access', label: 'Access', unsortable: true, render: () => <AccessHint /> },
              ]} />
          )}
        </CardContent>
      </Card>


    </div>
  )
}

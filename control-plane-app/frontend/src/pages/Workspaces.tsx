import { useState, useMemo, useCallback } from 'react'
import { Link } from 'react-router-dom'
import { useQueryClient, useIsFetching } from '@tanstack/react-query'
import { SortableHeader, useSort, sortRows } from '@/components/SortableTable'
import {
  useWorkspacesPageData,
  useWorkspaceDirectory,
  useBillingCacheStatus,
  useCurrentUser,
  useToolsOverview,
  useGatewayServices,
  useDiscoveryStatus,
  useSyncAgents,
  useSyncTools,
  useRefreshGateway,
  useRefreshOperations,
  useRefreshVectorSearch,
  useRefreshMlflowCache,
  type WorkspaceSummary,
  type WorkspacePageData,
} from '@/api/hooks'
import { RefreshButton } from '@/components/RefreshButton'
import { Card, CardContent, CardHeader, CardTitle } from '@/components/ui/card'
import { Badge } from '@/components/ui/badge'
import { KpiCard } from '@/components/KpiCard'
import { TablePagination } from '@/components/TablePagination'
import { BarChart } from '@/components/charts/BarChart'
import { DB_COLORS } from '@/lib/brand'
import {
  Globe,
  LayoutDashboard,
  DollarSign,
  Bot,
  Zap,
  Server,
  ChevronRight,
  ArrowLeft,
  Building2,
  TrendingUp,
  TrendingDown,
  Minus,
  Search,
  Share2,
  Info,
  Wrench,
  RefreshCw,
} from 'lucide-react'
import {
  LineChart as RechartsLineChart,
  Line,
  XAxis,
  YAxis,
  CartesianGrid,
  Tooltip,
  Legend,
  ResponsiveContainer,
} from 'recharts'
import { LazyChart } from '@/components/charts/LazyChart'
import { DB_GRID, DB_AXIS_TEXT } from '@/lib/brand'

/* ── helpers ──────────────────────────────────────────────────── */

function fmtCost(v: number): string {
  if (v >= 1_000_000) return `$${(v / 1_000_000).toFixed(1)}M`
  if (v >= 1000) return `$${(v / 1000).toFixed(1)}k`
  if (v >= 1) return `$${v.toFixed(2)}`
  return `$${v.toFixed(4)}`
}

function fmtNumber(v: number): string {
  if (v >= 1_000_000_000) return `${(v / 1_000_000_000).toFixed(1)}B`
  if (v >= 1_000_000) return `${(v / 1_000_000).toFixed(1)}M`
  if (v >= 1_000) return `${(v / 1_000).toFixed(1)}K`
  return String(Math.round(v))
}

// Prefer the registry name (system.access.workspaces_latest) over the raw id.
function shortWs(id: string, dir?: Record<string, { name?: string }>): string {
  if (!id) return '—'
  if (dir?.[id]?.name) return dir[id].name as string
  return id.length > 10 ? `…${id.slice(-6)}` : id
}

function costDelta(current: number, prev: number): { pct: number; dir: 'up' | 'down' | 'stable' } {
  if (prev <= 0) return { pct: 0, dir: 'stable' }
  const pct = ((current - prev) / prev) * 100
  return { pct: Math.round(pct * 10) / 10, dir: pct > 1 ? 'up' : pct < -1 ? 'down' : 'stable' }
}

/* ── tabs ─────────────────────────────────────────────────────── */

const TABS = [
  { key: 'overview', label: 'Overview', icon: LayoutDashboard },
  { key: 'costs', label: 'Cost Breakdown', icon: DollarSign },
  { key: 'agents', label: 'Agent Inventory', icon: Bot },
  { key: 'services', label: 'Top Gateway Services', icon: Server },
  { key: 'shared', label: 'Shared workspace', icon: Share2 },
] as const

type TabKey = (typeof TABS)[number]['key']

/* ── main page ───────────────────────────────────────────────── */

export default function WorkspacesPage() {
  const [days, setDays] = useState(30)
  const [tab, setTab] = useState<TabKey>('overview')
  const [selectedWs, setSelectedWs] = useState<string | null>(null)
  const { data: wsDir } = useWorkspaceDirectory()
  const [search, setSearch] = useState('')

  // Pagination for Overview workspace table
  const [wsPage, setWsPage] = useState(0)
  const [wsPageSize, setWsPageSize] = useState(10)

  const { sort: wsSort, toggle: wsToggle } = useSort('gateway_cost', 'desc')

  const queryClient = useQueryClient()
  const { data: pageData, isLoading } = useWorkspacesPageData(days)
  const { data: billingCacheStatus } = useBillingCacheStatus()
  const isFetchingWorkspaces = useIsFetching({ queryKey: ['workspaces'] }) > 0

  // Use the most recent billing cache refresh time (server-reported, not client fetch time)
  const billingLastRefreshed = billingCacheStatus?.caches
    ? Object.values(billingCacheStatus.caches).reduce<string | null>((newest, c: any) => {
        if (!c.last_refreshed) return newest
        if (!newest) return c.last_refreshed
        return c.last_refreshed > newest ? c.last_refreshed : newest
      }, null)
    : null

  /* ── derived data ─────────────────────────────────────── */

  const filteredSummaries = useMemo(() => {
    if (!pageData?.workspace_summaries) return []
    let list = pageData.workspace_summaries
    if (search) {
      const q = search.toLowerCase()
      list = list.filter((ws) => `${ws.workspace_id} ${wsDir?.[ws.workspace_id]?.name ?? ''}`.toLowerCase().includes(q))
    }
    return list
  }, [pageData?.workspace_summaries, search])

  const wsAccessor = useCallback((row: WorkspaceSummary, key: string) => {
    switch (key) {
      case 'workspace_id': return (row.workspace_id || '').toLowerCase()
      case 'gateway_cost': return Number(row.gateway_cost || 0)
      case 'trend': return costDelta(Number(row.gateway_cost), Number(row.prev_gateway_cost)).pct
      case 'total_cost': return Number(row.total_all_product_cost || 0)
      case 'agents': return Number(row.agent_count || 0)
      case 'endpoints': return Number(row.gateway_endpoint_count || 0)
      case 'requests': return Number(row.total_requests || 0)
      case 'tokens': return Number(row.total_input_tokens || 0) + Number(row.total_output_tokens || 0)
      default: return null
    }
  }, [])

  const sortedSummaries = useMemo(
    () => sortRows(filteredSummaries, wsSort, wsAccessor),
    [filteredSummaries, wsSort, wsAccessor]
  )

  const pagedSummaries = sortedSummaries.slice(wsPage * wsPageSize, (wsPage + 1) * wsPageSize)

  const kpis = pageData?.kpis

  // For the detail view
  const detailWs = useMemo(() => {
    if (!selectedWs || !pageData) return null
    const summary = pageData.workspace_summaries.find((ws) => ws.workspace_id === selectedWs)
    if (!summary) return null
    const agents = pageData.all_agents.filter((a) => a.workspace_id === selectedWs)
    const products = pageData.products_by_workspace.filter((p) => p.workspace_id === selectedWs)
    const types = pageData.agent_type_breakdown.filter((t) => t.workspace_id === selectedWs)
    const services = pageData.top_services.filter((e) => e.workspace_id === selectedWs)
    return { summary, agents, products, types, services }
  }, [selectedWs, pageData])

  /* ── cost trend chart data ─────────────────────────── */

  const trendChartData = useMemo(() => {
    if (!pageData?.cost_trend?.length) return []
    const grouped: Record<string, Record<string, number>> = {}
    for (const r of pageData.cost_trend) {
      if (!grouped[r.day]) grouped[r.day] = { day: 0 as any }
      ;(grouped[r.day] as any).day = r.day
      grouped[r.day][r.workspace_id] = Number(r.cost || 0)
    }
    return Object.values(grouped)
  }, [pageData?.cost_trend])

  const trendWsIds = useMemo(() => {
    if (!pageData?.cost_trend?.length) return []
    return [...new Set(pageData.cost_trend.map((r) => r.workspace_id))]
  }, [pageData?.cost_trend])

  /* ── loading state ─────────────────────────────────── */

  if (isLoading) {
    return (
      <div className="flex items-center justify-center h-64 text-gray-400">
        <div className="animate-spin mr-3 h-5 w-5 border-2 border-gray-300 border-t-red-500 rounded-full" />
        Loading workspace data…
      </div>
    )
  }

  /* ── detail view ───────────────────────────────────── */

  if (selectedWs && detailWs) {
    return (
      <WorkspaceDetail
        ws={detailWs}
        wsId={selectedWs}
        currentWsId={pageData?.current_workspace_id ?? null}
        onBack={() => setSelectedWs(null)}
      />
    )
  }

  /* ── main (list) view ──────────────────────────────── */

  return (
    <div className="space-y-6">
      {/* Header */}
      <div className="flex flex-col md:flex-row md:items-center md:justify-between gap-4">
        <div>
          <h1 className="text-2xl font-bold dark:text-gray-100">Workspaces</h1>
          <p className="text-sm text-gray-500 dark:text-gray-400 mt-1">
            Multi-workspace federation — cost, agents, and usage across all workspaces
          </p>
        </div>

        <div className="flex items-center gap-3">
          <RefreshButton
            onRefresh={() => queryClient.invalidateQueries({ queryKey: ['workspaces'] })}
            isPending={isFetchingWorkspaces}
            lastSynced={billingLastRefreshed}
            title="Reloads workspace data (the billing cache is refreshed by the discovery workflow)"
          />
          <select
            value={days}
            onChange={(e) => setDays(Number(e.target.value))}
            className="border rounded-lg px-3 py-2 text-sm dark:bg-gray-700 dark:border-gray-600 dark:text-gray-200"
          >
            {[7, 14, 30, 60, 90].map((d) => (
              <option key={d} value={d}>
                Last {d} days
              </option>
            ))}
          </select>
        </div>
      </div>

      {/* Tabs */}
      <div className="border-b dark:border-gray-700 flex gap-1 overflow-x-auto">
        {TABS.map(({ key, label, icon: Icon }) => (
          <button
            key={key}
            onClick={() => setTab(key)}
            className={`flex items-center gap-2 px-4 py-2.5 text-sm font-medium border-b-2 transition-colors whitespace-nowrap ${
              tab === key
                ? 'border-red-500 text-red-600 dark:text-red-400'
                : 'border-transparent text-gray-500 hover:text-gray-700 dark:text-gray-400 dark:hover:text-gray-300'
            }`}
          >
            <Icon className="w-4 h-4" />
            {label}
          </button>
        ))}
      </div>

      {/* KPI cards — scoped federation totals; hide on the Shared tab */}
      {kpis && tab !== 'shared' && (
        <div className="grid grid-cols-2 md:grid-cols-3 lg:grid-cols-6 gap-4">
          <KpiCard title="Workspaces" value={kpis.total_workspaces} />
          <KpiCard
            title="Model Spend"
            value={kpis.total_gateway_cost}
            format="currency"
            trend={
              kpis.cost_change_pct !== 0
                ? {
                    value: kpis.cost_change_pct,
                    direction: kpis.cost_change_pct > 1 ? 'up' : kpis.cost_change_pct < -1 ? 'down' : 'stable',
                  }
                : undefined
            }
          />
          <KpiCard title="All Product Cost" value={kpis.total_all_product_cost} format="currency" />
          <KpiCard title="Agents" value={kpis.total_agents} />
          <KpiCard title="Gateway Endpoints" value={kpis.total_gateway_endpoints} />
          <KpiCard title="Requests" value={kpis.total_requests} />
        </div>
      )}

      {/* Tab content */}
      {tab === 'overview' && (
        <div className="space-y-6">
          {/* Cost Trend (multi-workspace line chart) */}
          {trendChartData.length > 0 && (
            <Card>
              <CardHeader>
                <CardTitle className="text-sm font-medium dark:text-gray-300">
                  Daily Model Spend via Unity Gateway — Top {trendWsIds.length} Workspaces
                </CardTitle>
              </CardHeader>
              <CardContent>
                <LazyChart height={300}>
                <ResponsiveContainer width="100%" height={300}>
                  <RechartsLineChart data={trendChartData}>
                    <CartesianGrid strokeDasharray="3 3" stroke={DB_GRID} />
                    <XAxis
                      dataKey="day"
                      tick={{ fontSize: 11, fill: DB_AXIS_TEXT }}
                      tickFormatter={(v: string) => v.slice(5)}
                    />
                    <YAxis tick={{ fontSize: 11, fill: DB_AXIS_TEXT }} tickFormatter={(v: number) => fmtCost(v)} />
                    <Tooltip
                      contentStyle={{
                        borderRadius: 8,
                        border: `1px solid ${DB_GRID}`,
                        fontSize: 13,
                        backgroundColor: 'var(--tooltip-bg, #fff)',
                        color: 'var(--tooltip-text, #1f2937)',
                      }}
                      formatter={(value: number) => fmtCost(value)}
                    />
                    <Legend wrapperStyle={{ fontSize: 12 }} />
                    {trendWsIds.map((wsId, i) => (
                      <Line
                        key={wsId}
                        type="monotone"
                        dataKey={wsId}
                        stroke={DB_COLORS[i % DB_COLORS.length]}
                        strokeWidth={2}
                        dot={false}
                        name={wsDir?.[wsId]?.name || `WS ${shortWs(wsId)}`}
                      />
                    ))}
                  </RechartsLineChart>
                </ResponsiveContainer>
                </LazyChart>
              </CardContent>
            </Card>
          )}

          {/* Workspace table */}
          <Card>
            <CardHeader className="flex flex-row items-center justify-between">
              <CardTitle className="text-sm font-medium dark:text-gray-300">All Workspaces</CardTitle>
              <div className="relative w-64">
                <Search className="absolute left-3 top-1/2 -translate-y-1/2 w-4 h-4 text-gray-400" />
                <input
                  type="text"
                  value={search}
                  onChange={(e) => { setSearch(e.target.value); setWsPage(0) }}
                  placeholder="Filter by workspace ID…"
                  className="w-full pl-9 pr-3 py-1.5 text-sm border rounded-lg dark:bg-gray-700 dark:border-gray-600 dark:text-gray-200"
                />
              </div>
            </CardHeader>
            <CardContent>
              <div className="overflow-x-auto">
                <table className="w-full text-sm">
                  <thead>
                    <tr className="border-b dark:border-gray-700 text-left">
                      <SortableHeader label="Workspace ID" sortKey="workspace_id" current={wsSort} onToggle={wsToggle} className="py-2 px-3 text-gray-500 dark:text-gray-400" />
                      <SortableHeader label="Model Spend" sortKey="gateway_cost" current={wsSort} onToggle={wsToggle} align="right" className="py-2 px-3 text-gray-500 dark:text-gray-400" />
                      <SortableHeader label="Trend" sortKey="trend" current={wsSort} onToggle={wsToggle} align="right" className="py-2 px-3 text-gray-500 dark:text-gray-400" />
                      <SortableHeader label="Total Cost" sortKey="total_cost" current={wsSort} onToggle={wsToggle} align="right" className="py-2 px-3 text-gray-500 dark:text-gray-400" />
                      <SortableHeader label="Agents" sortKey="agents" current={wsSort} onToggle={wsToggle} align="right" className="py-2 px-3 text-gray-500 dark:text-gray-400" />
                      <SortableHeader label="Gateway Endpoints" sortKey="endpoints" current={wsSort} onToggle={wsToggle} align="right" className="py-2 px-3 text-gray-500 dark:text-gray-400" />
                      <SortableHeader label="Requests" sortKey="requests" current={wsSort} onToggle={wsToggle} align="right" className="py-2 px-3 text-gray-500 dark:text-gray-400" />
                      <SortableHeader label="Tokens (In / Out)" sortKey="tokens" current={wsSort} onToggle={wsToggle} align="right" className="py-2 px-3 text-gray-500 dark:text-gray-400" />
                      <th className="py-2 px-3 font-medium" />
                    </tr>
                  </thead>
                  <tbody>
                    {pagedSummaries.map((ws) => {
                      const delta = costDelta(Number(ws.gateway_cost), Number(ws.prev_gateway_cost))
                      const isCurrent = ws.workspace_id === pageData?.current_workspace_id
                      const TrendIcon = delta.dir === 'up' ? TrendingUp : delta.dir === 'down' ? TrendingDown : Minus
                      return (
                        <tr
                          key={ws.workspace_id}
                          className="border-b border-gray-100 dark:border-gray-700/50 hover:bg-gray-50 dark:hover:bg-gray-800/40 cursor-pointer group"
                          onClick={() => setSelectedWs(ws.workspace_id)}
                        >
                          <td className="py-2.5 px-3">
                            <div className="flex items-center gap-2">
                              <span className="font-mono text-xs font-medium dark:text-gray-200" title={ws.workspace_id}>{wsDir?.[ws.workspace_id]?.name || ws.workspace_id}</span>
                              {isCurrent && <Badge variant="success" className="text-[10px] px-1.5">Current</Badge>}
                            </div>
                          </td>
                          <td className="py-2.5 px-3 text-right font-medium dark:text-gray-200">
                            {fmtCost(Number(ws.gateway_cost))}
                          </td>
                          <td className="py-2.5 px-3 text-right">
                            <span className={`inline-flex items-center gap-1 text-xs ${
                              delta.dir === 'up' ? 'text-red-500' : delta.dir === 'down' ? 'text-green-500' : 'text-gray-400'
                            }`}>
                              <TrendIcon className="w-3 h-3" />
                              {delta.pct !== 0 ? `${Math.abs(delta.pct)}%` : '—'}
                            </span>
                          </td>
                          <td className="py-2.5 px-3 text-right dark:text-gray-300">
                            {fmtCost(Number(ws.total_all_product_cost))}
                          </td>
                          <td className="py-2.5 px-3 text-right dark:text-gray-300">{Number(ws.agent_count)}</td>
                          <td className="py-2.5 px-3 text-right dark:text-gray-300">{Number(ws.gateway_endpoint_count)}</td>
                          <td className="py-2.5 px-3 text-right dark:text-gray-300">
                            {fmtNumber(Number(ws.total_requests))}
                          </td>
                          <td className="py-2.5 px-3 text-right text-xs text-gray-500 dark:text-gray-400">
                            {fmtNumber(Number(ws.total_input_tokens))} / {fmtNumber(Number(ws.total_output_tokens))}
                          </td>
                          <td className="py-2.5 px-3 text-right">
                            <ChevronRight className="w-4 h-4 text-gray-300 group-hover:text-red-400 transition-colors inline" />
                          </td>
                        </tr>
                      )
                    })}
                    {sortedSummaries.length === 0 && (
                      <tr>
                        <td colSpan={9} className="py-8 text-center text-gray-400 dark:text-gray-500">
                          {search ? 'No workspaces match your search' : 'No workspace data available'}
                        </td>
                      </tr>
                    )}
                  </tbody>
                </table>
              </div>
              <TablePagination
                page={wsPage}
                totalItems={sortedSummaries.length}
                pageSize={wsPageSize}
                onPageChange={setWsPage}
                onPageSizeChange={setWsPageSize}
              />
            </CardContent>
          </Card>
        </div>
      )}

      {tab === 'costs' && <CostBreakdownTab data={pageData} />}
      {tab === 'agents' && <AgentInventoryTab data={pageData} />}
      {tab === 'services' && <TopServicesTab data={pageData} />}
      {tab === 'shared' && (
        <SharedWorkspaceTab currentWsId={pageData?.current_workspace_id ?? null} />
      )}
    </div>
  )
}

/* ── Shared workspace tab ────────────────────────────────────── */

function SharedWorkspaceTab({ currentWsId }: { currentWsId: string | null }) {
  const { data: user } = useCurrentUser()
  const seesDeploy = user?.sees_deploy_workspace === true
  const queryClient = useQueryClient()

  const { data: toolsOverview } = useToolsOverview({ enabled: seesDeploy })
  const { data: gwServices } = useGatewayServices()
  const { data: discoveryStatus } = useDiscoveryStatus()

  const syncAgents = useSyncAgents()
  const refreshVs = useRefreshVectorSearch()
  const refreshMlflow = useRefreshMlflowCache()
  const syncTools = useSyncTools()
  const refreshGateway = useRefreshGateway()
  const refreshOps = useRefreshOperations()


  return (
    <div className="space-y-6">
      <div className="flex items-start gap-2 px-3 py-2.5 bg-amber-50 dark:bg-amber-900/20 border border-amber-200 dark:border-amber-800 rounded-lg text-sm text-amber-800 dark:text-amber-300">
        <Info className="w-4 h-4 flex-shrink-0 mt-0.5" />
        <div>
          <p>
            This is the workspace the control plane app runs in
            {currentWsId ? <> (<span className="font-mono text-xs">{currentWsId}</span>)</> : null}.
            Live tools and gateway status live here. Cache jobs refill the shared
            Lakebase tables; other pages still only show workspaces you administer.
          </p>
        </div>
      </div>

      <div>
        <h3 className="text-sm font-semibold text-gray-900 dark:text-gray-100 mb-3">Live resources</h3>
        {seesDeploy ? (
          <div className="grid grid-cols-1 md:grid-cols-2 gap-4">
            <Card>
              <CardHeader className="flex flex-row items-center justify-between space-y-0 pb-2">
                <CardTitle className="text-sm font-medium dark:text-gray-300">Tools</CardTitle>
                <Wrench className="w-4 h-4 text-gray-400" />
              </CardHeader>
              <CardContent className="space-y-2">
                <p className="text-2xl font-semibold dark:text-gray-100">{toolsOverview?.total_tools ?? 0}</p>
                <p className="text-xs text-gray-500 dark:text-gray-400">
                  {toolsOverview?.mcp_servers ?? 0} MCP · {toolsOverview?.uc_functions ?? 0} UC functions
                </p>
                <Link to="/tools" className="inline-flex items-center gap-1 text-xs text-db-red hover:underline">
                  Open Tools <ChevronRight className="w-3 h-3" />
                </Link>
              </CardContent>
            </Card>
            <Card>
              <CardHeader className="flex flex-row items-center justify-between space-y-0 pb-2">
                <CardTitle className="text-sm font-medium dark:text-gray-300">Unity Gateway services</CardTitle>
                <Server className="w-4 h-4 text-gray-400" />
              </CardHeader>
              <CardContent className="space-y-2">
                <p className="text-2xl font-semibold dark:text-gray-100">{(gwServices?.totals?.services ?? 0).toLocaleString()}</p>
                <p className="text-xs text-gray-500 dark:text-gray-400">
                  {(gwServices?.totals?.by_type?.MODEL_SERVICE ?? 0).toLocaleString()} model · {(gwServices?.totals?.by_type?.MCP_SERVICE ?? 0).toLocaleString()} MCP · {(gwServices?.totals?.with_traffic ?? 0).toLocaleString()} with traffic (7d)
                </p>
                <Link to="/ai-gateway" className="inline-flex items-center gap-1 text-xs text-db-red hover:underline">
                  Open Unity Gateway <ChevronRight className="w-3 h-3" />
                </Link>
              </CardContent>
            </Card>
          </div>
        ) : (
          <p className="text-sm text-gray-500 dark:text-gray-400">
            Live tools and gateway status live on the app&apos;s home workspace.
            You don&apos;t administer that workspace, so those resources aren&apos;t listed here.
          </p>
        )}
      </div>

      <div>
        <h3 className="text-sm font-semibold text-gray-900 dark:text-gray-100 mb-1">Shared cache jobs</h3>
        <p className="text-xs text-gray-500 dark:text-gray-400 mb-3">
          These refill shared caches. Running a job does not unhide other workspaces.
        </p>
        <div className="grid grid-cols-1 md:grid-cols-2 gap-3">
          <SharedJobCard
            title="Agent discovery"
            description="Re-scan serving endpoints, apps, and Genie spaces into the shared agent cache."
            lastSynced={discoveryStatus?.last_synced}
            isPending={syncAgents.isPending || !!discoveryStatus?.is_refreshing}
            onRun={() => syncAgents.mutate()}
          />
          <SharedJobCard
            title="Knowledge Bases"
            description="Rediscover Vector Search endpoints and indexes into the shared cache."
            isPending={refreshVs.isPending}
            onRun={() => refreshVs.mutate()}
          />
          <SharedJobCard
            title="Observability"
            description="Refresh MLflow experiments and runs from system tables into Lakebase."
            isPending={refreshMlflow.isPending}
            onRun={() => refreshMlflow.mutate()}
          />
          <SharedJobCard
            title="Tools"
            description="Rediscover MCP servers and UC functions on the home workspace."
            lastSynced={toolsOverview?.last_refreshed ?? null}
            isPending={syncTools.isPending || !!toolsOverview?.is_refreshing}
            onRun={() => syncTools.mutate()}
          />
          <SharedJobCard
            title="Gateway / Operations cache"
            description="Clear in-memory live caches so the next request fetches fresh home-workspace status."
            lastSynced={gwServices?.as_of ?? null}
            isPending={refreshGateway.isPending || refreshOps.isPending}
            onRun={() => {
              refreshGateway.mutate()
              refreshOps.mutate()
              queryClient.invalidateQueries({ queryKey: ['gateway'] })
              queryClient.invalidateQueries({ queryKey: ['operations'] })
            }}
          />
        </div>
      </div>
    </div>
  )
}

function SharedJobCard({
  title,
  description,
  lastSynced,
  isPending,
  onRun,
}: {
  title: string
  description: string
  lastSynced?: string | null
  isPending: boolean
  onRun: () => void
}) {
  return (
    <Card>
      <CardContent className="pt-4 flex items-start justify-between gap-3">
        <div className="min-w-0">
          <div className="flex items-center gap-2">
            <RefreshCw className={`w-3.5 h-3.5 text-gray-400 ${isPending ? 'animate-spin text-blue-500' : ''}`} />
            <p className="text-sm font-medium dark:text-gray-100">{title}</p>
          </div>
          <p className="text-xs text-gray-500 dark:text-gray-400 mt-1">{description}</p>
        </div>
        <RefreshButton
          onRefresh={onRun}
          isPending={isPending}
          lastSynced={lastSynced}
          title={`Run ${title} — updates the shared cache, not only the selected workspace`}
        />
      </CardContent>
    </Card>
  )
}

/* ── Workspace Detail View ───────────────────────────────────── */

function WorkspaceDetail({
  ws,
  wsId,
  currentWsId,
  onBack,
}: {
  ws: {
    summary: WorkspaceSummary
    agents: WorkspacePageData['all_agents']
    products: WorkspacePageData['products_by_workspace']
    types: WorkspacePageData['agent_type_breakdown']
    services: WorkspacePageData['top_services']
  }
  wsId: string
  currentWsId: string | null
  onBack: () => void
}) {
  const { data: wsDir } = useWorkspaceDirectory()
  const { summary: s, agents: wsAgents, products, types, services } = ws
  const delta = costDelta(Number(s.gateway_cost), Number(s.prev_gateway_cost))

  const { sort: epSort, toggle: epToggle } = useSort('cost', 'desc')
  const { sort: agentSort, toggle: agentToggle } = useSort('name', 'asc')

  const svcAccessor = useCallback((row: { service_name: string; total_cost?: number; total_dbus?: number; requests?: number }, key: string) => {
    switch (key) {
      case 'service': return (row.service_name || '').toLowerCase()
      case 'cost': return Number(row.total_cost || 0)
      case 'dbus': return Number(row.total_dbus || 0)
      case 'requests': return Number(row.requests || 0)
      default: return null
    }
  }, [])
  const agentAccessor = useCallback((row: { name?: string; type?: string; endpoint_name?: string; model_name?: string; source?: string }, key: string) => {
    switch (key) {
      case 'name': return (row.name || '').toLowerCase()
      case 'type': return (row.type || '').toLowerCase()
      case 'endpoint': return (row.endpoint_name || '').toLowerCase()
      case 'model': return (row.model_name || '').toLowerCase()
      case 'source': return (row.source || '').toLowerCase()
      default: return null
    }
  }, [])

  const sortedServices = useMemo(() => sortRows(services, epSort, svcAccessor), [services, epSort, svcAccessor])
  const sortedAgents = useMemo(() => sortRows(wsAgents, agentSort, agentAccessor), [wsAgents, agentSort, agentAccessor])

  // Pagination for detail services table
  const [epPage, setEpPage] = useState(0)
  const [epPageSize, setEpPageSize] = useState(10)
  const pagedServices = sortedServices.slice(epPage * epPageSize, (epPage + 1) * epPageSize)

  // Pagination for detail agent table
  const [agentPage, setAgentPage] = useState(0)
  const [agentPageSize, setAgentPageSize] = useState(10)
  const pagedAgents = sortedAgents.slice(agentPage * agentPageSize, (agentPage + 1) * agentPageSize)

  return (
    <div className="space-y-6">
      {/* Back button */}
      <button
        onClick={onBack}
        className="flex items-center gap-2 text-sm text-gray-500 hover:text-gray-800 dark:text-gray-400 dark:hover:text-gray-200 transition-colors"
      >
        <ArrowLeft className="w-4 h-4" /> Back to all workspaces
      </button>

      {/* Header */}
      <div>
        <h2 className="text-2xl font-bold dark:text-gray-100 flex items-center gap-2">
          <Building2 className="w-6 h-6 text-red-500" />
          {wsDir?.[wsId]?.name || `Workspace ${wsId}`}
          {wsId === currentWsId && (
            <Badge variant="success" className="text-xs ml-2">Current</Badge>
          )}
        </h2>
      </div>

      {/* KPI row */}
      <div className="grid grid-cols-2 md:grid-cols-4 gap-4">
        <KpiCard
          title="Model Spend"
          value={Number(s.gateway_cost)}
          format="currency"
          trend={{ value: delta.pct, direction: delta.dir }}
        />
        <KpiCard title="Total Product Cost" value={Number(s.total_all_product_cost)} format="currency" />
        <KpiCard title="Agents" value={Number(s.agent_count)} />
        <KpiCard title="Requests" value={Number(s.total_requests)} />
      </div>

      <div className="grid grid-cols-1 lg:grid-cols-2 gap-6">
        {/* Agent Types */}
        <Card>
          <CardHeader>
            <CardTitle className="text-sm font-medium dark:text-gray-300">Agent Types</CardTitle>
          </CardHeader>
          <CardContent>
            {types.length > 0 ? (
              <BarChart
                data={types.map((t) => ({ name: t.agent_type, count: t.count }))}
                dataKey="count"
                nameKey="name"
                multiColor
                height={220}
              />
            ) : (
              <p className="text-gray-400 text-sm">No agents discovered</p>
            )}
          </CardContent>
        </Card>

        {/* Product Costs */}
        <Card>
          <CardHeader>
            <CardTitle className="text-sm font-medium dark:text-gray-300">Cost by Product</CardTitle>
          </CardHeader>
          <CardContent>
            {products.length > 0 ? (
              <BarChart
                data={products.map((p) => ({
                  name: p.billing_origin_product
                    .replace(/_/g, ' ')
                    .replace(/\b\w/g, (c) => c.toUpperCase()),
                  cost: Number(p.total_cost),
                }))}
                dataKey="cost"
                nameKey="name"
                multiColor
                height={220}
              />
            ) : (
              <p className="text-gray-400 text-sm">No product cost data</p>
            )}
          </CardContent>
        </Card>
      </div>

      {/* Unity Gateway services for this workspace */}
      {services.length > 0 && (
        <Card>
          <CardHeader>
            <CardTitle className="text-sm font-medium dark:text-gray-300">Unity Gateway services by model spend ({services.length})</CardTitle>
          </CardHeader>
          <CardContent>
            <div className="overflow-x-auto">
              <table className="w-full text-sm">
                <thead>
                  <tr className="border-b dark:border-gray-700">
                    <SortableHeader label="Service" sortKey="service" current={epSort} onToggle={epToggle} className="py-2 px-3 text-gray-500 dark:text-gray-400" />
                    <SortableHeader label="Requests" sortKey="requests" current={epSort} onToggle={epToggle} align="right" className="py-2 px-3 text-gray-500 dark:text-gray-400" />
                    <SortableHeader label="Cost" sortKey="cost" current={epSort} onToggle={epToggle} align="right" className="py-2 px-3 text-gray-500 dark:text-gray-400" />
                    <SortableHeader label="DBUs" sortKey="dbus" current={epSort} onToggle={epToggle} align="right" className="py-2 px-3 text-gray-500 dark:text-gray-400" />
                  </tr>
                </thead>
                <tbody>
                  {pagedServices.map((sv) => (
                    <tr key={sv.service_name} className="border-b dark:border-gray-700/50 hover:bg-gray-50 dark:hover:bg-gray-800/40">
                      <td className="py-2 px-3 font-mono text-xs dark:text-gray-300">{sv.service_name}</td>
                      <td className="py-2 px-3 text-right dark:text-gray-300">{fmtNumber(Number(sv.requests || 0))}</td>
                      <td className="py-2 px-3 text-right dark:text-gray-300">{fmtCost(Number(sv.total_cost))}</td>
                      <td className="py-2 px-3 text-right dark:text-gray-300">{fmtNumber(Number(sv.total_dbus))}</td>
                    </tr>
                  ))}
                </tbody>
              </table>
            </div>
            <TablePagination
              page={epPage}
              totalItems={sortedServices.length}
              pageSize={epPageSize}
              onPageChange={setEpPage}
              onPageSizeChange={setEpPageSize}
            />
          </CardContent>
        </Card>
      )}

      {/* Agent Inventory */}
      <Card>
        <CardHeader>
          <CardTitle className="text-sm font-medium dark:text-gray-300">
            Agent Inventory ({wsAgents.length})
          </CardTitle>
        </CardHeader>
        <CardContent>
          {wsAgents.length > 0 ? (
            <>
              <div className="overflow-x-auto">
                <table className="w-full text-sm">
                <thead>
                  <tr className="border-b dark:border-gray-700">
                    <SortableHeader label="Name" sortKey="name" current={agentSort} onToggle={agentToggle} className="py-2 px-3 text-gray-500 dark:text-gray-400" />
                    <SortableHeader label="Type" sortKey="type" current={agentSort} onToggle={agentToggle} className="py-2 px-3 text-gray-500 dark:text-gray-400" />
                    <SortableHeader label="Endpoint" sortKey="endpoint" current={agentSort} onToggle={agentToggle} className="py-2 px-3 text-gray-500 dark:text-gray-400" />
                    <SortableHeader label="Model" sortKey="model" current={agentSort} onToggle={agentToggle} className="py-2 px-3 text-gray-500 dark:text-gray-400" />
                    <SortableHeader label="Source" sortKey="source" current={agentSort} onToggle={agentToggle} className="py-2 px-3 text-gray-500 dark:text-gray-400" />
                  </tr>
                </thead>
                  <tbody>
                    {pagedAgents.map((a, i) => (
                      <tr key={i} className="border-b dark:border-gray-700/50 hover:bg-gray-50 dark:hover:bg-gray-800/40">
                        <td className="py-2 px-3 font-medium dark:text-gray-200">{a.name}</td>
                        <td className="py-2 px-3">
                          <Badge variant="default" className="text-xs">{a.type?.replace(/_/g, ' ')}</Badge>
                        </td>
                        <td className="py-2 px-3 font-mono text-xs dark:text-gray-400">{a.endpoint_name || '—'}</td>
                        <td className="py-2 px-3 font-mono text-xs dark:text-gray-400">{a.model_name || '—'}</td>
                        <td className="py-2 px-3">
                          <Badge variant={a.source === 'api' ? 'success' : 'default'} className="text-xs">{a.source}</Badge>
                        </td>
                      </tr>
                    ))}
                  </tbody>
                </table>
              </div>
              <TablePagination
                page={agentPage}
                totalItems={sortedAgents.length}
                pageSize={agentPageSize}
                onPageChange={setAgentPage}
                onPageSizeChange={setAgentPageSize}
              />
            </>
          ) : (
            <p className="text-gray-400 text-sm">No agents discovered in this workspace</p>
          )}
        </CardContent>
      </Card>
    </div>
  )
}

/* ── Cost Breakdown Tab ──────────────────────────────────────── */

function CostBreakdownTab({ data }: { data: WorkspacePageData | undefined }) {
  const { data: wsDir } = useWorkspaceDirectory()
  const [page, setPage] = useState(0)
  const [pageSize, setPageSize] = useState(10)
  const { sort: costSort, toggle: costToggle } = useSort('gateway', 'desc')

  const wsCosts = useMemo(() => {
    if (!data?.workspace_summaries) return []
    return data.workspace_summaries.map((ws) => ({
      workspace: shortWs(ws.workspace_id, wsDir),
      full_id: ws.workspace_id,
      gateway: Number(ws.gateway_cost),
      total: Number(ws.total_all_product_cost),
      dbus: Number(ws.gateway_dbus),
    }))
  }, [data?.workspace_summaries, wsDir])

  const costAccessor = useCallback((row: { full_id: string; gateway: number; total: number; dbus: number }, key: string) => {
    switch (key) {
      case 'workspace_id': return (row.full_id || '').toLowerCase()
      case 'gateway': return Number(row.gateway || 0)
      case 'total': return Number(row.total || 0)
      case 'dbus': return Number(row.dbus || 0)
      default: return null
    }
  }, [])
  const sortedCosts = useMemo(() => sortRows(wsCosts, costSort, costAccessor), [wsCosts, costSort, costAccessor])

  if (!data) return null

  const pagedCosts = sortedCosts.slice(page * pageSize, (page + 1) * pageSize)

  // Product cost aggregated
  const productTotals = useMemo(() => {
    const map: Record<string, number> = {}
    for (const r of data.products_by_workspace) {
      const name = r.billing_origin_product
        .replace(/_/g, ' ')
        .replace(/\b\w/g, (c: string) => c.toUpperCase())
      map[name] = (map[name] || 0) + Number(r.total_cost)
    }
    return Object.entries(map)
      .map(([name, cost]) => ({ name, cost }))
      .sort((a, b) => b.cost - a.cost)
  }, [data.products_by_workspace])

  return (
    <div className="space-y-6">
      {/* Bar: model spend via Unity Gateway per workspace */}
      <Card>
        <CardHeader>
          <CardTitle className="text-sm font-medium dark:text-gray-300">Model Spend via Unity Gateway by Workspace</CardTitle>
        </CardHeader>
        <CardContent>
          {wsCosts.length > 0 ? (
            <BarChart data={wsCosts.slice(0, 15)} dataKey="gateway" nameKey="workspace" multiColor height={280} />
          ) : (
            <p className="text-gray-400 text-sm">No cost data</p>
          )}
        </CardContent>
      </Card>

      {/* Bar: product cost totals */}
      <Card>
        <CardHeader>
          <CardTitle className="text-sm font-medium dark:text-gray-300">Cost by Product (All Workspaces)</CardTitle>
        </CardHeader>
        <CardContent>
          {productTotals.length > 0 ? (
            <BarChart data={productTotals.slice(0, 12)} dataKey="cost" nameKey="name" multiColor height={280} />
          ) : (
            <p className="text-gray-400 text-sm">No product data</p>
          )}
        </CardContent>
      </Card>

      {/* Table: detailed workspace costs */}
      <Card>
        <CardHeader>
          <CardTitle className="text-sm font-medium dark:text-gray-300">Workspace Cost Details</CardTitle>
        </CardHeader>
        <CardContent>
          <div className="overflow-x-auto">
            <table className="w-full text-sm">
              <thead>
                <tr className="border-b dark:border-gray-700">
                  <SortableHeader label="Workspace ID" sortKey="workspace_id" current={costSort} onToggle={costToggle} className="py-2 px-3 text-gray-500 dark:text-gray-400" />
                  <SortableHeader label="Model Spend" sortKey="gateway" current={costSort} onToggle={costToggle} align="right" className="py-2 px-3 text-gray-500 dark:text-gray-400" />
                  <SortableHeader label="Total Cost" sortKey="total" current={costSort} onToggle={costToggle} align="right" className="py-2 px-3 text-gray-500 dark:text-gray-400" />
                  <SortableHeader label="DBUs" sortKey="dbus" current={costSort} onToggle={costToggle} align="right" className="py-2 px-3 text-gray-500 dark:text-gray-400" />
                </tr>
              </thead>
              <tbody>
                {pagedCosts.map((r, i) => (
                  <tr key={i} className="border-b dark:border-gray-700/50 hover:bg-gray-50 dark:hover:bg-gray-800/40">
                    <td className="py-2 px-3 font-mono text-xs dark:text-gray-300">{r.full_id}</td>
                    <td className="py-2 px-3 text-right dark:text-gray-300">{fmtCost(r.gateway)}</td>
                    <td className="py-2 px-3 text-right dark:text-gray-300">{fmtCost(r.total)}</td>
                    <td className="py-2 px-3 text-right dark:text-gray-300">{fmtNumber(r.dbus)}</td>
                  </tr>
                ))}
                {sortedCosts.length === 0 && (
                  <tr>
                    <td colSpan={4} className="py-8 text-center text-gray-400">No cost data</td>
                  </tr>
                )}
              </tbody>
            </table>
          </div>
          <TablePagination
            page={page}
            totalItems={sortedCosts.length}
            pageSize={pageSize}
            onPageChange={setPage}
            onPageSizeChange={setPageSize}
          />
        </CardContent>
      </Card>
    </div>
  )
}

/* ── Agent Inventory Tab ─────────────────────────────────────── */

function AgentInventoryTab({ data }: { data: WorkspacePageData | undefined }) {
  const { data: wsDir } = useWorkspaceDirectory()
  const [agentSearch, setAgentSearch] = useState('')
  const [page, setPage] = useState(0)
  const [pageSize, setPageSize] = useState(10)
  const { sort: agentInvSort, toggle: agentInvToggle } = useSort('name', 'asc')

  const agents = useMemo(() => {
    if (!data?.all_agents) return []
    let list = data.all_agents
    if (agentSearch) {
      const q = agentSearch.toLowerCase()
      list = list.filter(
        (a) =>
          a.name.toLowerCase().includes(q) ||
          a.type.toLowerCase().includes(q) ||
          a.workspace_id.toLowerCase().includes(q),
      )
    }
    return list
  }, [data?.all_agents, agentSearch])

  const agentInvAccessor = useCallback((row: { workspace_id?: string; name?: string; type?: string; endpoint_name?: string; model_name?: string; source?: string }, key: string) => {
    switch (key) {
      case 'workspace': return (row.workspace_id || '').toLowerCase()
      case 'name': return (row.name || '').toLowerCase()
      case 'type': return (row.type || '').toLowerCase()
      case 'endpoint': return (row.endpoint_name || '').toLowerCase()
      case 'model': return (row.model_name || '').toLowerCase()
      case 'source': return (row.source || '').toLowerCase()
      default: return null
    }
  }, [])
  const sortedAgentsInv = useMemo(() => sortRows(agents, agentInvSort, agentInvAccessor), [agents, agentInvSort, agentInvAccessor])

  const pagedAgents = sortedAgentsInv.slice(page * pageSize, (page + 1) * pageSize)

  // Type summary
  const typeSummary = useMemo(() => {
    if (!data?.agent_type_breakdown) return []
    const map: Record<string, number> = {}
    for (const r of data.agent_type_breakdown) {
      map[r.agent_type] = (map[r.agent_type] || 0) + r.count
    }
    return Object.entries(map)
      .map(([type, count]) => ({ type, count }))
      .sort((a, b) => b.count - a.count)
  }, [data?.agent_type_breakdown])

  if (!data) return null

  return (
    <div className="space-y-6">
      {/* Summary bar */}
      <div className="flex flex-wrap gap-2">
        {typeSummary.map(({ type, count }) => (
          <Badge key={type} variant="default" className="text-sm px-3 py-1">
            {type.replace(/_/g, ' ')} · {count}
          </Badge>
        ))}
      </div>

      {/* Agent type chart */}
      {typeSummary.length > 0 && (
        <Card>
          <CardHeader>
            <CardTitle className="text-sm font-medium dark:text-gray-300">Agents by Type (All Workspaces)</CardTitle>
          </CardHeader>
          <CardContent>
            <BarChart
              data={typeSummary.map((t) => ({ name: t.type.replace(/_/g, ' '), count: t.count }))}
              dataKey="count"
              nameKey="name"
              multiColor
              height={220}
            />
          </CardContent>
        </Card>
      )}

      {/* Agent table */}
      <Card>
        <CardHeader className="flex flex-row items-center justify-between">
          <CardTitle className="text-sm font-medium dark:text-gray-300">All Agents ({agents.length})</CardTitle>
          <div className="relative w-64">
            <Search className="absolute left-3 top-1/2 -translate-y-1/2 w-4 h-4 text-gray-400" />
            <input
              type="text"
              value={agentSearch}
              onChange={(e) => { setAgentSearch(e.target.value); setPage(0) }}
              placeholder="Search agents…"
              className="w-full pl-9 pr-3 py-1.5 text-sm border rounded-lg dark:bg-gray-700 dark:border-gray-600 dark:text-gray-200"
            />
          </div>
        </CardHeader>
        <CardContent>
          <div className="overflow-x-auto">
            <table className="w-full text-sm">
              <thead>
                <tr className="border-b dark:border-gray-700">
                  <SortableHeader label="Workspace" sortKey="workspace" current={agentInvSort} onToggle={agentInvToggle} className="py-2 px-3 text-gray-500 dark:text-gray-400" />
                  <SortableHeader label="Name" sortKey="name" current={agentInvSort} onToggle={agentInvToggle} className="py-2 px-3 text-gray-500 dark:text-gray-400" />
                  <SortableHeader label="Type" sortKey="type" current={agentInvSort} onToggle={agentInvToggle} className="py-2 px-3 text-gray-500 dark:text-gray-400" />
                  <SortableHeader label="Endpoint" sortKey="endpoint" current={agentInvSort} onToggle={agentInvToggle} className="py-2 px-3 text-gray-500 dark:text-gray-400" />
                  <SortableHeader label="Model" sortKey="model" current={agentInvSort} onToggle={agentInvToggle} className="py-2 px-3 text-gray-500 dark:text-gray-400" />
                  <SortableHeader label="Source" sortKey="source" current={agentInvSort} onToggle={agentInvToggle} className="py-2 px-3 text-gray-500 dark:text-gray-400" />
                </tr>
              </thead>
              <tbody>
                {pagedAgents.map((a, i) => (
                  <tr key={i} className="border-b dark:border-gray-700/50 hover:bg-gray-50 dark:hover:bg-gray-800/40">
                    <td className="py-2 px-3 font-mono text-xs dark:text-gray-400">{shortWs(a.workspace_id, wsDir)}</td>
                    <td className="py-2 px-3 font-medium dark:text-gray-200">{a.name}</td>
                    <td className="py-2 px-3">
                      <Badge variant="default" className="text-xs">{a.type?.replace(/_/g, ' ')}</Badge>
                    </td>
                    <td className="py-2 px-3 font-mono text-xs text-gray-500 dark:text-gray-400">{a.endpoint_name || '—'}</td>
                    <td className="py-2 px-3 font-mono text-xs text-gray-500 dark:text-gray-400">{a.model_name || '—'}</td>
                    <td className="py-2 px-3">
                      <Badge variant={a.source === 'api' ? 'success' : 'default'} className="text-xs">{a.source}</Badge>
                    </td>
                  </tr>
                ))}
                {sortedAgentsInv.length === 0 && (
                  <tr>
                    <td colSpan={6} className="py-8 text-center text-gray-400">
                      {agentSearch ? 'No agents match your search' : 'No agents found'}
                    </td>
                  </tr>
                )}
              </tbody>
            </table>
          </div>
          <TablePagination
            page={page}
            totalItems={sortedAgentsInv.length}
            pageSize={pageSize}
            onPageChange={setPage}
            onPageSizeChange={setPageSize}
          />
        </CardContent>
      </Card>
    </div>
  )
}

/* ── Top Unity Gateway Services Tab ──────────────────────────── */

function TopServicesTab({ data }: { data: WorkspacePageData | undefined }) {
  const { data: wsDir } = useWorkspaceDirectory()
  const [page, setPage] = useState(0)
  const [pageSize, setPageSize] = useState(10)
  const { sort: svcSort, toggle: svcToggle } = useSort('cost', 'desc')

  const topServices = useMemo(() => data?.top_services ?? [], [data?.top_services])
  const svcAccessor = useCallback((row: { workspace_id?: string; service_name?: string; total_cost?: number; total_dbus?: number; requests?: number }, key: string) => {
    switch (key) {
      case 'workspace': return (row.workspace_id || '').toLowerCase()
      case 'service': return (row.service_name || '').toLowerCase()
      case 'cost': return Number(row.total_cost || 0)
      case 'dbus': return Number(row.total_dbus || 0)
      case 'requests': return Number(row.requests || 0)
      default: return null
    }
  }, [])
  const sortedServices = useMemo(() => sortRows(topServices, svcSort, svcAccessor), [topServices, svcSort, svcAccessor])
  const pagedServices = sortedServices.slice(page * pageSize, (page + 1) * pageSize)

  // Chart: cost per service summed across workspaces (top 10)
  const chartData = useMemo(() => {
    const totals = new Map<string, number>()
    for (const r of topServices) {
      totals.set(r.service_name, (totals.get(r.service_name) || 0) + Number(r.total_cost || 0))
    }
    return Array.from(totals.entries())
      .sort((a, b) => b[1] - a[1])
      .slice(0, 10)
      .map(([name, cost]) => ({
        name: name.length > 30 ? name.slice(0, 27) + '…' : name,
        cost: Math.round(cost * 100) / 100,
      }))
  }, [topServices])

  if (!data) return null

  return (
    <div className="space-y-6">
      <Card>
        <CardHeader>
          <CardTitle className="text-sm font-medium dark:text-gray-300">
            Top 10 Unity Gateway services by model spend (all workspaces)
          </CardTitle>
          <p className="text-[11px] text-gray-400 dark:text-gray-500">
            Cost is list-price $ attributed to a service through its gateway endpoints. Requests come from the gateway usage fact (last 30 days).
          </p>
        </CardHeader>
        <CardContent>
          {chartData.length > 0 ? (
            <BarChart data={chartData} dataKey="cost" nameKey="name" multiColor height={300} />
          ) : (
            <p className="text-gray-400 text-sm">No Unity Gateway service cost data</p>
          )}
        </CardContent>
      </Card>

      <Card>
        <CardHeader>
          <CardTitle className="text-sm font-medium dark:text-gray-300">Service Details</CardTitle>
        </CardHeader>
        <CardContent>
          <div className="overflow-x-auto">
            <table className="w-full text-sm">
              <thead>
                <tr className="border-b dark:border-gray-700">
                  <SortableHeader label="Workspace" sortKey="workspace" current={svcSort} onToggle={svcToggle} className="py-2 px-3 text-gray-500 dark:text-gray-400" />
                  <SortableHeader label="Service" sortKey="service" current={svcSort} onToggle={svcToggle} className="py-2 px-3 text-gray-500 dark:text-gray-400" />
                  <SortableHeader label="Requests" sortKey="requests" current={svcSort} onToggle={svcToggle} align="right" className="py-2 px-3 text-gray-500 dark:text-gray-400" />
                  <SortableHeader label="Cost" sortKey="cost" current={svcSort} onToggle={svcToggle} align="right" className="py-2 px-3 text-gray-500 dark:text-gray-400" />
                  <SortableHeader label="DBUs" sortKey="dbus" current={svcSort} onToggle={svcToggle} align="right" className="py-2 px-3 text-gray-500 dark:text-gray-400" />
                </tr>
              </thead>
              <tbody>
                {pagedServices.map((sv, i) => (
                  <tr key={`${sv.workspace_id}-${sv.service_name}-${i}`} className="border-b dark:border-gray-700/50 hover:bg-gray-50 dark:hover:bg-gray-800/40">
                    <td className="py-2 px-3 font-mono text-xs dark:text-gray-400">{shortWs(sv.workspace_id, wsDir)}</td>
                    <td className="py-2 px-3 font-mono text-xs font-medium dark:text-gray-200">{sv.service_name}</td>
                    <td className="py-2 px-3 text-right dark:text-gray-300">{fmtNumber(Number(sv.requests || 0))}</td>
                    <td className="py-2 px-3 text-right dark:text-gray-300">{fmtCost(Number(sv.total_cost))}</td>
                    <td className="py-2 px-3 text-right dark:text-gray-300">{fmtNumber(Number(sv.total_dbus))}</td>
                  </tr>
                ))}
                {sortedServices.length === 0 && (
                  <tr>
                    <td colSpan={5} className="py-8 text-center text-gray-400">No Unity Gateway service data</td>
                  </tr>
                )}
              </tbody>
            </table>
          </div>
          <TablePagination
            page={page}
            totalItems={sortedServices.length}
            pageSize={pageSize}
            onPageChange={setPage}
            onPageSizeChange={setPageSize}
          />
        </CardContent>
      </Card>
    </div>
  )
}

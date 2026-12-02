import { useState, useMemo } from 'react'
import {
  useBillingPageData,
  useWorkspaceDirectory,
  type BillingPageData,
  type ExternalModelSpendRow,
  useUnitEconomics,
  useTagSpend,
  useUsageExplorer,
  type UnitEconomicsRow,
  type TagSpendRow,
} from '@/api/hooks'
import { usePersistedWorkspaceFilter } from '@/lib/usePersistedWorkspaceFilter'
import { WorkspaceSelect, workspaceOption, type WorkspaceOption } from '@/components/WorkspaceSelect'
import { Card, CardContent, CardHeader, CardTitle } from '@/components/ui/card'
import { Badge } from '@/components/ui/badge'
import { KpiCard } from '@/components/KpiCard'
import { TablePagination } from '@/components/TablePagination'
import { SortableHeader, useSort, sortRows } from '@/components/SortableTable'
import { LineChart } from '@/components/charts/LineChart'
import { BarChart } from '@/components/charts/BarChart'
import { PieChart } from '@/components/charts/PieChart'
import { DB_CHART } from '@/lib/brand'
import { ModelCreatorCard } from '@/components/ModelCreatorCard'
import { LayoutDashboard, Zap, Layers, Users, Boxes, Tag } from 'lucide-react'

/* ── helpers ──────────────────────────────────────────────────── */

/** Prettify a SKU name for display. */
function prettySku(sku: string): string {
  return sku
    .replace(/^ENTERPRISE_/, '')
    .replace(/^PREMIUM_/, '')
    .replace(/_US_EAST_N_VIRGINIA$/, '')
    .replace(/_US_WEST_OREGON$/, '')
    .replace(/_US_EAST_OHIO$/, '')
    .replace(/_/g, ' ')
    .replace(/\b\w/g, (c) => c.toUpperCase())
    .replace('Model Serving', 'Serving')
    .replace('Serverless Real Time Inference', 'Serverless RT')
}

function fmtCost(v: number): string {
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

/* ── tabs ─────────────────────────────────────────────────────── */

const TABS = [
  { key: 'overview', label: 'Cost Overview', icon: LayoutDashboard },
  { key: 'services', label: 'By Gateway Service', icon: Boxes },
  { key: 'tokens', label: 'Token Usage', icon: Zap },
  { key: 'products', label: 'All Products', icon: Layers },
] as const

type TabKey = (typeof TABS)[number]['key']

/* ── Workspace Selector ──────────────────────────────────────── */

const ALL_WORKSPACES = '__all__'

function WorkspaceSelector({
  values,
  onChange,
  workspaces,
  isLoading,
}: {
  values: string[]
  onChange: (ws: string[]) => void
  workspaces: BillingPageData['workspaces']
  isLoading: boolean
}) {
  const { data: wsDir } = useWorkspaceDirectory()
  const options: WorkspaceOption[] = (workspaces || []).map((ws) =>
    workspaceOption(
      String(ws.workspace_id),
      wsDir,
      Number(ws.endpoint_count) > 0 ? `${ws.endpoint_count} gateway endpoints` : undefined,
    ),
  )
  return (
    <WorkspaceSelect
      multiple
      values={values}
      onChangeMulti={onChange}
      options={options}
      allValue={ALL_WORKSPACES}
      disabled={isLoading}
    />
  )
}

/* ── main page ───────────────────────────────────────────────── */

export default function GovernancePage() {
  const [days, setDays] = useState(30)
  const [tab, setTab] = useState<TabKey>('overview')
  const [workspaceId, setWorkspaceId] = usePersistedWorkspaceFilter('ws-filter:governance', ALL_WORKSPACES)

  // Multi-select workspace filter. The persisted value is a comma-joined list of
  // ids (or the ALL_WORKSPACES sentinel = every workspace).
  const workspaceIds = workspaceId && workspaceId !== ALL_WORKSPACES
    ? workspaceId.split(',').filter(Boolean)
    : []
  const setWorkspaceIds = (ids: string[]) =>
    setWorkspaceId(ids.length ? ids.join(',') : ALL_WORKSPACES)

  // ★ Single composite fetch: ALL Unity Gateway billing data in one request (~0.8 s)
  const { data: pageData, isLoading } = useBillingPageData(days, workspaceIds)

  // Freshness comes from the composite snapshot (billing_cache_meta, stamped by the workflow).
  const cacheSource = pageData?.cache_status?.caches
  const newestRefresh = cacheSource
    ? Object.values(cacheSource).reduce<string | null>((newest: string | null, c: any) => {
        if (!c.last_refreshed) return newest
        if (!newest) return c.last_refreshed
        return c.last_refreshed > newest ? c.last_refreshed : newest
      }, null)
    : null
  const cacheAge = newestRefresh
    ? Math.round((Date.now() - new Date(newestRefresh).getTime()) / 60_000)
    : null

  return (
    <div className="space-y-6">
      {/* Header */}
      <div className="flex items-center justify-between flex-wrap gap-4">
        <div>
          <h2 className="text-2xl font-bold text-gray-900 dark:text-gray-100">Governance</h2>
          <p className="mt-1 text-sm text-gray-500 dark:text-gray-400">
            Model spend and token usage for traffic routed through Unity Gateway. Unity Gateway itself only bills inference-table and trace ingestion; the spend here is the models it routes to.
          </p>
        </div>
        <div className="flex items-center gap-3">
          <span
            className="text-xs text-gray-400 dark:text-gray-500"
            title="Billing is recomputed by the discovery workflow every 30 min (system.billing.usage itself lags ~24h)."
          >
            {cacheAge !== null
              ? `Synced ${cacheAge < 60 ? `${cacheAge}m` : `${Math.round(cacheAge / 60)}h`} ago`
              : 'No sync yet'}
          </span>

          <WorkspaceSelector
            values={workspaceIds}
            onChange={setWorkspaceIds}
            workspaces={pageData?.workspaces || []}
            isLoading={isLoading}
          />
          <select
            value={days}
            onChange={(e) => setDays(Number(e.target.value))}
            className="border rounded-lg px-3 py-2 text-sm dark:bg-gray-700 dark:border-gray-600 dark:text-gray-200"
          >
            <option value={7}>Last 7 days</option>
            <option value={14}>Last 14 days</option>
            <option value={30}>Last 30 days</option>
            <option value={90}>Last 90 days</option>
          </select>
        </div>
      </div>

      {/* Tabs */}
      <div className="flex gap-1 border-b border-gray-200 dark:border-gray-700">
        {TABS.map((t) => {
          const Icon = t.icon
          const active = tab === t.key
          return (
            <button
              key={t.key}
              onClick={() => setTab(t.key)}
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

      {/* Tab content — all data from pageData, zero extra fetches */}
      {tab === 'overview' && <OverviewTab data={pageData} loading={isLoading} />}
      {tab === 'services' && <ServiceCostTab data={pageData} workspaceIds={workspaceIds} />}
      {tab === 'tokens' && <TokenUsageTab data={pageData} />}
      {tab === 'products' && <AllProductsTab data={pageData} />}
    </div>
  )
}

/* ── Overview Tab ─────────────────────────────────────────────── */

function OverviewTab({ data, loading }: { data?: BillingPageData; loading: boolean }) {
  const summary = data?.summary
  const trend = data?.trend || []
  const skus = data?.by_sku || []

  const costTrend = trend.map((r: any) => ({
    timestamp: r.day,
    value: Number(r.total_cost_usd || 0),
  }))

  const dbuTrend = trend.map((r: any) => ({
    timestamp: r.day,
    value: Number(r.total_dbus || 0),
  }))

  // Aggregate SKUs into provider-level groupings
  const providerCosts: Record<string, number> = {}
  for (const s of skus) {
    const name = prettySku(s.sku_name)
    providerCosts[name] = (providerCosts[name] || 0) + Number(s.total_cost_usd || 0)
  }

  const providerPieData = Object.entries(providerCosts)
    .map(([name, value]) => ({ name, value: Math.round(value * 100) / 100 }))
    .sort((a, b) => b.value - a.value)
    .slice(0, 8)

  const avgDailyCost =
    costTrend.length > 0 ? costTrend.reduce((s: number, p: any) => s + p.value, 0) / costTrend.length : 0

  return (
    <div className="space-y-6">
      {/* KPIs */}
      <div className="grid grid-cols-1 sm:grid-cols-2 lg:grid-cols-4 gap-4">
        <KpiCard
          title="Model Spend via Unity Gateway"
          value={loading ? '…' : fmtCost(summary?.total_cost_usd || 0)}
        />
        <KpiCard
          title="Total DBUs"
          value={loading ? '…' : fmtNumber(summary?.total_dbus || 0)}
        />
        <KpiCard
          title="Gateway Endpoints"
          value={loading ? '…' : String(summary?.endpoint_count || 0)}
          format="number"
        />
        <KpiCard
          title="Avg Daily Model Spend"
          value={loading ? '…' : fmtCost(avgDailyCost)}
        />
      </div>

      {/* Cost trend + DBU trend */}
      <div className="grid grid-cols-1 lg:grid-cols-2 gap-6">
        <Card>
          <CardHeader>
            <CardTitle className="text-base">Daily Model Spend via Unity Gateway ($)</CardTitle>
          </CardHeader>
          <CardContent>
            {costTrend.length ? (
              <LineChart data={costTrend} name="Cost ($)" color={DB_CHART.success} />
            ) : (
              <div className="text-gray-400 dark:text-gray-500 text-center py-12">No data</div>
            )}
          </CardContent>
        </Card>
        <Card>
          <CardHeader>
            <CardTitle className="text-base">Daily DBU Consumption (Unity Gateway)</CardTitle>
          </CardHeader>
          <CardContent>
            {dbuTrend.length ? (
              <LineChart data={dbuTrend} name="DBUs" color={DB_CHART.primary} />
            ) : (
              <div className="text-gray-400 dark:text-gray-500 text-center py-12">No data</div>
            )}
          </CardContent>
        </Card>
      </div>

      {/* Cost by provider (SKU) */}
      <div className="grid grid-cols-1 lg:grid-cols-2 gap-6">
        <Card>
          <CardHeader>
            <CardTitle className="text-base">Cost by SKU</CardTitle>
          </CardHeader>
          <CardContent>
            {providerPieData.length ? (
              <PieChart data={providerPieData} />
            ) : (
              <div className="text-gray-400 dark:text-gray-500 text-center py-12">No data</div>
            )}
          </CardContent>
        </Card>
        <Card>
          <CardHeader>
            <CardTitle className="text-base">Top SKUs by Cost ($)</CardTitle>
          </CardHeader>
          <CardContent>
            {providerPieData.length ? (
              <BarChart
                data={providerPieData.slice(0, 6)}
                dataKey="value"
                nameKey="name"
                multiColor
              />
            ) : (
              <div className="text-gray-400 dark:text-gray-500 text-center py-12">No data</div>
            )}
          </CardContent>
        </Card>
      </div>

      {/* Cost by user */}
      <CostByUserSection costByUser={data?.cost_by_user || []} />
    </div>
  )
}

/* ── Cost by User (used in Overview tab) ─────────────────────── */

function CostByUserSection({ costByUser }: { costByUser: any[] }) {
  const [page, setPage] = useState(0)
  const [pageSize, setPageSize] = useState(10)
  const { sort, toggle } = useSort<string>('total_cost_usd')

  const sorted = useMemo(() => sortRows(costByUser, sort, (r: any, k) => {
    if (k === 'user_identity') return (r.user_identity || 'unknown').toLowerCase()
    return Number(r[k] || 0)
  }), [costByUser, sort])

  const barData = costByUser.slice(0, 10).map((u: any) => ({
    name: (u.user_identity || 'unknown').length > 25 ? (u.user_identity || 'unknown').slice(0, 25) + '…' : (u.user_identity || 'unknown'),
    value: Math.round(Number(u.total_cost_usd || 0) * 100) / 100,
  }))

  const pagedUsers = sorted.slice(page * pageSize, (page + 1) * pageSize)

  return (
    <div className="grid grid-cols-1 lg:grid-cols-2 gap-6">
      <Card>
        <CardHeader>
          <CardTitle className="text-base flex items-center gap-2">
            <Users className="w-4 h-4 text-blue-600" /> Top Users by Model Spend
          </CardTitle>
          <p className="text-[11px] text-gray-400 dark:text-gray-500">
            Attributed to the identity that ran each gateway request (<code>identity_metadata.run_by</code>).
          </p>
        </CardHeader>
        <CardContent>
          {barData.length ? (
            <BarChart data={barData} dataKey="value" nameKey="name" multiColor height={300} />
          ) : (
            <div className="text-gray-400 dark:text-gray-500 text-center py-12">No user-level cost data</div>
          )}
        </CardContent>
      </Card>
      <Card>
        <CardHeader>
          <CardTitle className="text-base flex items-center gap-2">
            <Users className="w-4 h-4 text-blue-600" /> Cost by User Detail
          </CardTitle>
        </CardHeader>
        <CardContent>
          <div className="overflow-x-auto">
            <table className="w-full text-sm">
              <thead>
                <tr className="border-b text-gray-500 dark:text-gray-400 dark:border-gray-700">
                  <SortableHeader label="User" sortKey="user_identity" current={sort} onToggle={toggle} />
                  <SortableHeader label="DBUs" sortKey="total_dbus" current={sort} onToggle={toggle} align="right" />
                  <SortableHeader label="Cost ($)" sortKey="total_cost_usd" current={sort} onToggle={toggle} align="right" />
                </tr>
              </thead>
              <tbody>
                {pagedUsers.map((u: any) => (
                  <tr key={u.user_identity} className="border-b border-gray-100 dark:border-gray-700/50">
                    <td className="py-2 text-xs font-mono truncate max-w-[200px]">{u.user_identity || 'unknown'}</td>
                    <td className="py-2 text-right">{fmtNumber(Number(u.total_dbus || 0))}</td>
                    <td className="py-2 text-right font-medium">{fmtCost(Number(u.total_cost_usd || 0))}</td>
                  </tr>
                ))}
                {costByUser.length === 0 && (
                  <tr><td colSpan={3} className="py-8 text-center text-gray-400">No user cost data</td></tr>
                )}
              </tbody>
            </table>
          </div>
          <TablePagination page={page} totalItems={sorted.length} pageSize={pageSize} onPageChange={setPage} onPageSizeChange={setPageSize} />
        </CardContent>
      </Card>
    </div>
  )
}

/* ── Token Usage by Requester type (used in Token Usage tab) ─── */

function TokensByRequesterSection({ rows }: { rows: any[] }) {
  const [page, setPage] = useState(0)
  const [pageSize, setPageSize] = useState(10)
  const { sort, toggle } = useSort<string>('total_tokens')

  const sorted = useMemo(() => sortRows(rows, sort, (r: any, k) => {
    if (k === 'requester_type') return (r.requester_type || '').toLowerCase()
    return Number(r[k] || 0)
  }), [rows, sort])

  const barData = rows.slice(0, 10).map((u: any) => ({
    name: u.requester_type || 'unknown',
    value: Number(u.total_tokens || 0),
  }))

  const pagedRows = sorted.slice(page * pageSize, (page + 1) * pageSize)

  return (
    <div className="grid grid-cols-1 lg:grid-cols-2 gap-6">
      <Card>
        <CardHeader>
          <CardTitle className="text-base flex items-center gap-2">
            <Users className="w-4 h-4 text-purple-600" /> Tokens by Requester Type
          </CardTitle>
          <p className="text-[11px] text-gray-400 dark:text-gray-500">
            The gateway usage fact records the requester type, not the individual user. Per-user cost is on the Cost Overview.
          </p>
        </CardHeader>
        <CardContent>
          {barData.length ? (
            <BarChart data={barData} dataKey="value" nameKey="name" multiColor height={300} />
          ) : (
            <div className="text-gray-400 dark:text-gray-500 text-center py-12">No requester token data</div>
          )}
        </CardContent>
      </Card>
      <Card>
        <CardHeader>
          <CardTitle className="text-base flex items-center gap-2">
            <Users className="w-4 h-4 text-purple-600" /> Requester Type Detail
          </CardTitle>
        </CardHeader>
        <CardContent>
          <div className="overflow-x-auto">
            <table className="w-full text-sm">
              <thead>
                <tr className="border-b text-gray-500 dark:text-gray-400 dark:border-gray-700">
                  <SortableHeader label="Requester" sortKey="requester_type" current={sort} onToggle={toggle} />
                  <SortableHeader label="Requests" sortKey="request_count" current={sort} onToggle={toggle} align="right" />
                  <SortableHeader label="Input Tokens" sortKey="total_input_tokens" current={sort} onToggle={toggle} align="right" />
                  <SortableHeader label="Output Tokens" sortKey="total_output_tokens" current={sort} onToggle={toggle} align="right" />
                  <SortableHeader label="Total Tokens" sortKey="total_tokens" current={sort} onToggle={toggle} align="right" />
                </tr>
              </thead>
              <tbody>
                {pagedRows.map((u: any, i: number) => (
                  <tr key={`${u.requester_type}-${i}`} className="border-b border-gray-100 dark:border-gray-700/50">
                    <td className="py-2 text-xs font-mono truncate max-w-[200px]">{u.requester_type || 'unknown'}</td>
                    <td className="py-2 text-right">{fmtNumber(Number(u.request_count || 0))}</td>
                    <td className="py-2 text-right">{fmtNumber(Number(u.total_input_tokens || 0))}</td>
                    <td className="py-2 text-right">{fmtNumber(Number(u.total_output_tokens || 0))}</td>
                    <td className="py-2 text-right font-medium">{fmtNumber(Number(u.total_tokens || 0))}</td>
                  </tr>
                ))}
                {rows.length === 0 && (
                  <tr><td colSpan={5} className="py-8 text-center text-gray-400">No requester token data</td></tr>
                )}
              </tbody>
            </table>
          </div>
          <TablePagination page={page} totalItems={sorted.length} pageSize={pageSize} onPageChange={setPage} onPageSizeChange={setPageSize} />
        </CardContent>
      </Card>
    </div>
  )
}

/* ── By Gateway Service (Unity Gateway-attributed serving cost) ──── */

const SVC_TYPE_LABEL: Record<string, string> = {
  MODEL_SERVICE: 'Model', MCP_SERVICE: 'MCP', MODEL_PROVIDER_SERVICE: 'Provider', AGENT_SERVICE: 'Agent',
}

/** Model spend share by model creator (30 days). Estimated: billing is attributed per
 *  gateway endpoint, not per model, so spend is tokens × the endpoint's $/token. */
function CreatorSpendCard({ workspaceIds }: { workspaceIds: string[] }) {
  const start = useMemo(() => new Date(Date.now() - 29 * 86400000).toISOString().slice(0, 10), [])
  const { data } = useUsageExplorer({ start_date: start, workspace_ids: workspaceIds })
  if (!data?.by_creator?.totals?.length) return null
  return (
    <ModelCreatorCard
      title="Model Spend by Model Creator (30 days)"
      subtitle="Estimated from tokens × each gateway endpoint’s $/token, since billing is attributed per endpoint rather than per model."
      totals={data.by_creator.totals}
      trend={data.by_creator.trend}
      defaultMetric="est_spend_usd"
    />
  )
}

function ServiceCostTab({ data, workspaceIds }: { data?: BillingPageData; workspaceIds: string[] }) {
  const rows = useMemo(() => (data?.cost_by_service || []).map((r) => ({
    ...r, cost: Number(r.total_cost_usd || 0), dbus: Number(r.total_dbus || 0), users: Number(r.users || 0),
  })), [data])
  const userRows = useMemo(() => (data?.cost_by_user_service || []).map((r) => ({ ...r, cost: Number(r.total_cost_usd || 0) })), [data])
  const total = rows.reduce((s, r) => s + r.cost, 0)
  const { sort, toggle } = useSort<string>('cost', 'desc')
  const sorted = useMemo(() => sortRows(rows, sort, (r: any, k) => (k === 'service_name' ? String(r.service_name).toLowerCase() : Number(r[k] ?? 0))), [rows, sort])
  const [page, setPage] = useState(0)
  const [pageSize, setPageSize] = useState(10)
  const [uPage, setUPage] = useState(0)
  const [uPageSize, setUPageSize] = useState(10)
  const barData = sorted.slice(0, 10).map((r) => ({
    name: r.service_name.length > 30 ? r.service_name.slice(0, 30) + '…' : r.service_name,
    value: Math.round(r.cost * 100) / 100,
  }))

  if (rows.length === 0) {
    return (
      <div className="space-y-6">
      <Card><CardContent className="py-12 text-center text-gray-400 dark:text-gray-500">
        No Unity Gateway-attributed serving cost in this window. Cost is attributed to a service only for
        traffic routed through Unity Gateway. Serving endpoints that are not on the gateway are under
        <strong> Unity Gateway › Legacy AI Gateway</strong>.
      </CardContent></Card>
      <UnitEconomicsCard />
      <CreatorSpendCard workspaceIds={workspaceIds} />
      <TagSpendCard />
      </div>
    )
  }
  return (
    <div className="space-y-6">
      <div className="grid grid-cols-1 sm:grid-cols-3 gap-4">
        <KpiCard title="Model Spend via Unity Gateway" value={fmtCost(total)} />
        <KpiCard title="Services Billed" value={rows.length} format="number" />
        <KpiCard title="Top Service Share" value={total ? `${Math.round((sorted[0]?.cost || 0) / total * 100)}%` : '—'} />
      </div>
      <div className="grid grid-cols-1 lg:grid-cols-2 gap-6">
        <Card>
          <CardHeader>
            <CardTitle className="text-base flex items-center gap-2">
              <Boxes className="w-4 h-4 text-db-red" /> Top Services by Cost
            </CardTitle>
            <p className="text-[11px] text-gray-400 dark:text-gray-500">
              List-price $ from <code>system.billing.usage</code>, attributed to a UC service via the Unity Gateway endpoint id.
            </p>
          </CardHeader>
          <CardContent><BarChart data={barData} dataKey="value" nameKey="name" multiColor height={300} /></CardContent>
        </Card>
        <Card>
          <CardHeader><CardTitle className="text-base flex items-center gap-2"><Users className="w-4 h-4 text-blue-600" /> Top Users × Service</CardTitle></CardHeader>
          <CardContent>
            <div className="overflow-x-auto">
              <table className="w-full text-sm">
                <thead className="border-b dark:border-gray-700 text-left text-gray-500 dark:text-gray-400">
                  <tr><th className="py-2 px-2 font-medium">User</th><th className="py-2 px-2 font-medium">Service</th><th className="py-2 px-2 font-medium text-right">Cost</th></tr>
                </thead>
                <tbody>
                  {userRows.slice(uPage * uPageSize, (uPage + 1) * uPageSize).map((r, i) => (
                    <tr key={`${r.user_identity}-${r.service_name}-${i}`} className="border-b border-gray-100 dark:border-gray-700/50">
                      <td className="py-2 px-2 truncate max-w-[200px]" title={r.user_identity}>{r.user_identity}</td>
                      <td className="py-2 px-2 font-mono text-xs truncate max-w-[220px]" title={r.service_name}>{r.service_name}</td>
                      <td className="py-2 px-2 text-right tabular-nums">{fmtCost(r.cost)}</td>
                    </tr>
                  ))}
                </tbody>
              </table>
            </div>
            <TablePagination page={uPage} totalItems={userRows.length} pageSize={uPageSize} onPageChange={setUPage} onPageSizeChange={setUPageSize} />
          </CardContent>
        </Card>
      </div>
      <Card>
        <CardHeader><CardTitle className="text-base">Cost by Service</CardTitle></CardHeader>
        <CardContent>
          <div className="overflow-x-auto">
            <table className="w-full text-sm">
              <thead className="border-b dark:border-gray-700">
                <tr>
                  <SortableHeader label="Service" sortKey="service_name" current={sort} onToggle={toggle} />
                  <th className="py-2 px-2 text-left text-xs text-gray-500 dark:text-gray-400">Type</th>
                  <SortableHeader label="Cost" sortKey="cost" current={sort} onToggle={toggle} align="right" />
                  <SortableHeader label="DBUs" sortKey="dbus" current={sort} onToggle={toggle} align="right" />
                  <SortableHeader label="Users" sortKey="users" current={sort} onToggle={toggle} align="right" />
                  <th className="py-2 px-2 text-right text-xs text-gray-500 dark:text-gray-400">Share</th>
                </tr>
              </thead>
              <tbody>
                {sorted.slice(page * pageSize, (page + 1) * pageSize).map((r) => (
                  <tr key={r.service_name} className="border-b border-gray-100 dark:border-gray-700/50">
                    <td className="py-2 px-2 font-mono text-xs truncate max-w-[340px]" title={r.service_name}>{r.service_name}</td>
                    <td className="py-2 px-2"><Badge variant="default" className="text-[10px]">{SVC_TYPE_LABEL[r.service_type || ''] || r.service_type || '—'}</Badge></td>
                    <td className="py-2 px-2 text-right tabular-nums">{fmtCost(r.cost)}</td>
                    <td className="py-2 px-2 text-right tabular-nums">{fmtNumber(r.dbus)}</td>
                    <td className="py-2 px-2 text-right tabular-nums">{r.users}</td>
                    <td className="py-2 px-2 text-right tabular-nums">{total ? `${(r.cost / total * 100).toFixed(1)}%` : '—'}</td>
                  </tr>
                ))}
              </tbody>
            </table>
          </div>
          <TablePagination page={page} totalItems={sorted.length} pageSize={pageSize} onPageChange={setPage} onPageSizeChange={setPageSize} />
        </CardContent>
      </Card>
      <UnitEconomicsCard />
      <CreatorSpendCard workspaceIds={workspaceIds} />
      <TagSpendCard />
    </div>
  )
}

function UnitEconomicsCard() {
  const { data, isLoading } = useUnitEconomics()
  const { sort, toggle } = useSort<string>('cost_usd', 'desc')
  const [page, setPage] = useState(0)
  const [pageSize, setPageSize] = useState(10)
  const rows = data?.services ?? []
  const sorted = useMemo(() => sortRows(rows, sort, (r: UnitEconomicsRow, k) =>
    k === 'service_name' ? r.service_name.toLowerCase() : Number((r as any)[k] ?? -1)), [rows, sort])
  if (isLoading || data?.restricted || rows.length === 0) return null
  return (
    <Card>
      <CardHeader>
        <CardTitle className="text-base">Unit Economics (30 days)</CardTitle>
        <p className="text-[11px] text-gray-400 dark:text-gray-500">
          Effective rate = attributed list-price $ ÷ tokens or requests through Unity Gateway. Input tokens include cache
          reads (billed at a discount), so heavily cached workloads show a lower effective $/1M than the list price.
        </p>
      </CardHeader>
      <CardContent>
        <div className="overflow-x-auto">
          <table className="w-full text-sm">
            <thead className="border-b dark:border-gray-700">
              <tr>
                <SortableHeader label="Service" sortKey="service_name" current={sort} onToggle={toggle} />
                <SortableHeader label="Cost" sortKey="cost_usd" current={sort} onToggle={toggle} align="right" />
                <SortableHeader label="Requests" sortKey="requests" current={sort} onToggle={toggle} align="right" />
                <SortableHeader label="Effective $/1M tokens" sortKey="usd_per_1m_tokens" current={sort} onToggle={toggle} align="right" />
                <SortableHeader label="$/1k requests" sortKey="usd_per_1k_requests" current={sort} onToggle={toggle} align="right" />
              </tr>
            </thead>
            <tbody>
              {sorted.slice(page * pageSize, (page + 1) * pageSize).map((r) => (
                <tr key={r.service_name} className="border-b border-gray-100 dark:border-gray-700/50">
                  <td className="py-2 px-2 font-mono text-xs truncate max-w-[340px]" title={r.service_name}>{r.service_name}</td>
                  <td className="py-2 px-2 text-right tabular-nums">{fmtCost(Number(r.cost_usd || 0))}</td>
                  <td className="py-2 px-2 text-right tabular-nums">{fmtNumber(Number(r.requests || 0))}</td>
                  <td className="py-2 px-2 text-right tabular-nums">{r.usd_per_1m_tokens == null ? '—' : `$${Number(r.usd_per_1m_tokens).toFixed(2)}`}</td>
                  <td className="py-2 px-2 text-right tabular-nums">{r.usd_per_1k_requests == null ? '—' : `$${Number(r.usd_per_1k_requests).toFixed(2)}`}</td>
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

function TagSpendCard() {
  const { data, isLoading } = useTagSpend()
  const rows = data?.tags ?? []
  const keys = useMemo(() => {
    const totals = new Map<string, number>()
    rows.forEach((r) => totals.set(r.tag_key, (totals.get(r.tag_key) || 0) + Number(r.cost_usd || 0)))
    return Array.from(totals.entries()).sort((a, b) => b[1] - a[1]).map(([k]) => k)
  }, [rows])
  const [key, setKey] = useState<string>('')
  const activeKey = key || keys.find((k) => !k.startsWith('ai.')) || keys[0] || ''
  if (isLoading || data?.restricted || rows.length === 0) return null
  const shown: TagSpendRow[] = rows.filter((r) => r.tag_key === activeKey).sort((a, b) => Number(b.cost_usd) - Number(a.cost_usd))
  const total = shown.reduce((t, r) => t + Number(r.cost_usd || 0), 0)
  return (
    <Card>
      <CardHeader>
        <CardTitle className="text-base flex items-center gap-2"><Tag className="w-4 h-4 text-db-red" /> Spend by Service Tag (30 days)</CardTitle>
        <p className="text-[11px] text-gray-400 dark:text-gray-500">
          Attributed spend of each Unity Gateway service, rolled up by the tags on the service (e.g. team, project, budget).
          <code> ai.*</code> tags are set by Databricks on <code>system.ai</code> models. A service with several tag values counts under each.
        </p>
        <div className="flex flex-wrap gap-1 pt-2">
          {keys.map((k) => (
            <button key={k} onClick={() => setKey(k)}
              className={`px-2.5 py-1 rounded-md text-xs font-medium ${k === activeKey ? 'bg-gray-900 text-white dark:bg-gray-100 dark:text-gray-900' : 'text-gray-500 hover:bg-gray-100 dark:text-gray-400 dark:hover:bg-gray-800'}`}>
              {k}
            </button>
          ))}
        </div>
      </CardHeader>
      <CardContent className="space-y-1.5">
        {shown.slice(0, 15).map((r) => {
          const pct = total ? (Number(r.cost_usd) / total) * 100 : 0
          return (
            <div key={r.tag_value} className="text-sm">
              <div className="flex justify-between gap-2">
                <span className="truncate" title={r.tag_value}>{r.tag_value || '(empty)'} <span className="text-xs text-gray-400">· {r.services} service{r.services === 1 ? '' : 's'}</span></span>
                <span className="tabular-nums">{fmtCost(Number(r.cost_usd || 0))}</span>
              </div>
              <div className="h-1.5 rounded bg-gray-100 dark:bg-gray-800 mt-0.5"><div className="h-1.5 rounded bg-db-red/70" style={{ width: `${Math.max(pct, 1)}%` }} /></div>
            </div>
          )
        })}
      </CardContent>
    </Card>
  )
}

/* ── Token Usage Tab ──────────────────────────────────────────── */

function TokenUsageTab({ data }: { data?: BillingPageData }) {
  const tokens = data?.tokens || []
  const dailyTokens = data?.daily_tokens || []
  const requesters = data?.tokens_by_requester || []

  const totalInputTokens = tokens.reduce((s: number, r: any) => s + Number(r.total_input_tokens || 0), 0)
  const totalOutputTokens = tokens.reduce((s: number, r: any) => s + Number(r.total_output_tokens || 0), 0)
  const totalRequests = tokens.reduce((s: number, r: any) => s + Number(r.request_count || 0), 0)

  const inputTrend = dailyTokens.map((r: any) => ({
    timestamp: r.day,
    value: Number(r.total_input_tokens || 0),
    output: Number(r.total_output_tokens || 0),
  }))

  const requestTrend = dailyTokens.map((r: any) => ({
    timestamp: r.day,
    value: Number(r.request_count || 0),
  }))

  // Top Unity Gateway services by total tokens
  const topServices = tokens
    .slice(0, 10)
    .map((r: any) => ({
      name: (r.service_name || 'unknown').length > 35 ? (r.service_name || 'unknown').slice(0, 35) + '…' : (r.service_name || 'unknown'),
      value: Number(r.total_tokens || 0),
    }))

  return (
    <div className="space-y-6">
      <p className="text-xs text-gray-400 dark:text-gray-500">
        Unity Gateway requests and tokens. These figures cover at most the last 30 days, whatever range is selected.
      </p>

      {/* KPIs */}
      <div className="grid grid-cols-1 sm:grid-cols-2 lg:grid-cols-4 gap-4">
        <KpiCard title="Total Input Tokens" value={fmtNumber(totalInputTokens)} />
        <KpiCard title="Total Output Tokens" value={fmtNumber(totalOutputTokens)} />
        <KpiCard title="Total Requests" value={fmtNumber(totalRequests)} />
        <KpiCard
          title="Avg Tokens / Request"
          value={totalRequests > 0 ? fmtNumber((totalInputTokens + totalOutputTokens) / totalRequests) : '—'}
        />
      </div>

      {/* Daily trends */}
      <div className="grid grid-cols-1 lg:grid-cols-2 gap-6">
        <Card>
          <CardHeader>
            <CardTitle className="text-base">Daily Token Volume</CardTitle>
          </CardHeader>
          <CardContent>
            {inputTrend.length ? (
              <LineChart
                data={inputTrend}
                name="Input Tokens"
                color={DB_CHART.info}
                series={{ output: 'Output Tokens' }}
              />
            ) : (
              <div className="text-gray-400 dark:text-gray-500 text-center py-12">No data</div>
            )}
          </CardContent>
        </Card>
        <Card>
          <CardHeader>
            <CardTitle className="text-base">Daily Request Count</CardTitle>
          </CardHeader>
          <CardContent>
            {requestTrend.length ? (
              <LineChart data={requestTrend} name="Requests" color={DB_CHART.primary} />
            ) : (
              <div className="text-gray-400 dark:text-gray-500 text-center py-12">No data</div>
            )}
          </CardContent>
        </Card>
      </div>

      {/* Top services by token usage bar */}
      {topServices.length > 0 && (
        <Card>
          <CardHeader>
            <CardTitle className="text-base">Top Services by Total Tokens</CardTitle>
          </CardHeader>
          <CardContent>
            <BarChart data={topServices} dataKey="value" nameKey="name" multiColor height={350} />
          </CardContent>
        </Card>
      )}

      {/* Detailed table */}
      <TokenBreakdownTable tokens={tokens} />

      {/* Token usage by requester type */}
      <TokensByRequesterSection rows={requesters} />
    </div>
  )
}

/* ── Token Breakdown Table (paginated, per Unity Gateway service) ─ */

function TokenBreakdownTable({ tokens }: { tokens: any[] }) {
  const [page, setPage] = useState(0)
  const [pageSize, setPageSize] = useState(10)
  const { sort, toggle } = useSort<string>('total_tokens')

  const sorted = useMemo(() => sortRows(tokens, sort, (r: any, k) => {
    if (k === 'service_name') return (r.service_name || '').toLowerCase()
    return Number(r[k] || 0)
  }), [tokens, sort])

  const pagedTokens = sorted.slice(page * pageSize, (page + 1) * pageSize)

  return (
    <Card>
      <CardHeader>
        <CardTitle className="text-base flex items-center gap-2">
          <Zap className="w-4 h-4" />
          Per-Service Token Breakdown
        </CardTitle>
      </CardHeader>
      <CardContent>
        <div className="overflow-x-auto">
          <table className="w-full text-sm">
            <thead>
              <tr className="border-b text-gray-500 dark:text-gray-400 dark:border-gray-700">
                <SortableHeader label="Service" sortKey="service_name" current={sort} onToggle={toggle} />
                <SortableHeader label="Requests" sortKey="request_count" current={sort} onToggle={toggle} align="right" />
                <SortableHeader label="Input Tokens" sortKey="total_input_tokens" current={sort} onToggle={toggle} align="right" />
                <SortableHeader label="Output Tokens" sortKey="total_output_tokens" current={sort} onToggle={toggle} align="right" />
                <SortableHeader label="Total Tokens" sortKey="total_tokens" current={sort} onToggle={toggle} align="right" />
                <SortableHeader label="Avg In / req" sortKey="avg_input_tokens" current={sort} onToggle={toggle} align="right" />
                <SortableHeader label="Avg Out / req" sortKey="avg_output_tokens" current={sort} onToggle={toggle} align="right" />
              </tr>
            </thead>
            <tbody>
              {pagedTokens.map((r: any, i: number) => (
                <tr key={`${r.service_name}-${i}`} className="border-b border-gray-100 dark:border-gray-700/50">
                  <td className="py-2 font-mono text-xs">
                    {r.service_name || 'unknown'}
                    {r.service_type && (
                      <Badge variant="default" className="ml-2 text-[10px]">{SVC_TYPE_LABEL[r.service_type] || r.service_type}</Badge>
                    )}
                  </td>
                  <td className="py-2 text-right">{fmtNumber(Number(r.request_count || 0))}</td>
                  <td className="py-2 text-right">{fmtNumber(Number(r.total_input_tokens || 0))}</td>
                  <td className="py-2 text-right">{fmtNumber(Number(r.total_output_tokens || 0))}</td>
                  <td className="py-2 text-right font-medium">{fmtNumber(Number(r.total_tokens || 0))}</td>
                  <td className="py-2 text-right text-gray-500">{fmtNumber(Number(r.avg_input_tokens || 0))}</td>
                  <td className="py-2 text-right text-gray-500">{fmtNumber(Number(r.avg_output_tokens || 0))}</td>
                </tr>
              ))}
              {tokens.length === 0 && (
                <tr>
                  <td colSpan={7} className="py-8 text-center text-gray-400">
                    No Unity Gateway token usage
                  </td>
                </tr>
              )}
            </tbody>
          </table>
        </div>
        <TablePagination page={page} totalItems={sorted.length} pageSize={pageSize} onPageChange={setPage} onPageSizeChange={setPageSize} />
      </CardContent>
    </Card>
  )
}

/* ── All Products Tab ─────────────────────────────────────────── */

function AllProductsTab({ data }: { data?: BillingPageData }) {
  const products = data?.products || []
  const [page, setPage] = useState(0)
  const [pageSize, setPageSize] = useState(10)
  const { sort, toggle } = useSort<string>('total_cost_usd')

  const total = products.reduce((s: number, r: any) => s + Number(r.total_cost_usd || 0), 0)

  const sorted = useMemo(() => {
    const enriched = products.map((r: any) => ({
      ...r,
      _cost: Number(r.total_cost_usd || 0),
      _dbus: Number(r.total_dbus || 0),
      _pct: total > 0 ? (Number(r.total_cost_usd || 0) / total) * 100 : 0,
    }))
    return sortRows(enriched, sort, (r: any, k) => {
      if (k === 'billing_origin_product') return (r.billing_origin_product || '').toLowerCase()
      if (k === 'total_cost_usd') return r._cost
      if (k === 'total_dbus') return r._dbus
      if (k === 'pct') return r._pct
      return Number(r[k] || 0)
    })
  }, [products, sort, total])

  const pieData = products
    .filter((r: any) => Number(r.total_cost_usd || 0) > 0)
    .map((r: any) => ({
      name: r.billing_origin_product,
      value: Math.round(Number(r.total_cost_usd) * 100) / 100,
    }))
    .slice(0, 10)

  return (
    <div className="space-y-6">
      {/* KPI */}
      <div className="grid grid-cols-1 sm:grid-cols-2 lg:grid-cols-3 gap-4">
        <KpiCard title="Total Platform Cost" value={fmtCost(total)} />
        <KpiCard title="Products Billed" value={String(products.length)} format="number" />
        <KpiCard
          title="Serving % of Total"
          value={
            total > 0
              ? `${((Number(products.find((p: any) => p.billing_origin_product === 'MODEL_SERVING')?.total_cost_usd || 0) / total) * 100).toFixed(1)}%`
              : '—'
          }
        />
      </div>

      {/* Pie + Table */}
      <div className="grid grid-cols-1 lg:grid-cols-2 gap-6">
        <Card>
          <CardHeader>
            <CardTitle className="text-base">Cost by Product</CardTitle>
          </CardHeader>
          <CardContent>
            {pieData.length ? (
              <PieChart data={pieData} />
            ) : (
              <div className="text-gray-400 dark:text-gray-500 text-center py-12">No data</div>
            )}
          </CardContent>
        </Card>
        <Card>
          <CardHeader>
            <CardTitle className="text-base">Product Cost Breakdown</CardTitle>
          </CardHeader>
          <CardContent>
            <div className="overflow-x-auto">
              <table className="w-full text-sm">
                <thead>
                  <tr className="border-b text-gray-500 dark:text-gray-400 dark:border-gray-700">
                    <SortableHeader label="Product" sortKey="billing_origin_product" current={sort} onToggle={toggle} />
                    <SortableHeader label="DBUs" sortKey="total_dbus" current={sort} onToggle={toggle} align="right" />
                    <SortableHeader label="Cost ($)" sortKey="total_cost_usd" current={sort} onToggle={toggle} align="right" />
                    <SortableHeader label="% of Total" sortKey="pct" current={sort} onToggle={toggle} align="right" />
                  </tr>
                </thead>
                <tbody>
                  {sorted.slice(page * pageSize, (page + 1) * pageSize).map((r: any) => (
                    <tr key={r.billing_origin_product} className="border-b border-gray-100 dark:border-gray-700/50">
                      <td className="py-2 font-medium text-xs">
                        <Badge variant="default" className="text-xs font-mono">
                          {r.billing_origin_product}
                        </Badge>
                      </td>
                      <td className="py-2 text-right">{fmtNumber(r._dbus)}</td>
                      <td className="py-2 text-right">{fmtCost(r._cost)}</td>
                      <td className="py-2 text-right">
                        <div className="flex items-center justify-end gap-2">
                          <div className="w-20 h-2 bg-gray-100 dark:bg-gray-700 rounded-full overflow-hidden">
                            <div
                              className="h-full rounded-full"
                              style={{
                                width: `${Math.min(r._pct, 100)}%`,
                                backgroundColor: DB_CHART.primary,
                              }}
                            />
                          </div>
                          <span className="text-gray-500 dark:text-gray-400 w-12 text-right text-xs">{r._pct.toFixed(1)}%</span>
                        </div>
                      </td>
                    </tr>
                  ))}
                  {products.length === 0 && (
                    <tr>
                      <td colSpan={4} className="py-8 text-center text-gray-400">
                        No billing data
                      </td>
                    </tr>
                  )}
                </tbody>
              </table>
            </div>
            <TablePagination page={page} totalItems={sorted.length} pageSize={pageSize} onPageChange={setPage} onPageSizeChange={setPageSize} />
          </CardContent>
        </Card>
      </div>

      {/* External-model spend (actual $ for external LLMs via the Unity Gateway) */}
      <ExternalModelSpendSection data={data} />
    </div>
  )
}

/* ── External-model spend (section of the All Products tab) ───── */

function ExternalModelSpendSection({ data }: { data?: BillingPageData }) {
  const rows = useMemo<ExternalModelSpendRow[]>(() => data?.external_model_spend || [], [data])
  const [page, setPage] = useState(0)
  const [pageSize, setPageSize] = useState(10)
  const { sort, toggle } = useSort<string>('total_cost_usd')

  const sorted = useMemo(() => sortRows(rows, sort, (r: ExternalModelSpendRow, k) => {
    if (k === 'call_count' || k === 'total_cost_usd') return Number((r as any)[k] || 0)
    return ((r as any)[k] || '').toString().toLowerCase()
  }), [rows, sort])

  const total = useMemo(() => rows.reduce((s, r) => s + Number(r.total_cost_usd || 0), 0), [rows])

  // By-provider rollup for the bar chart.
  const byProvider = useMemo(() => {
    const m: Record<string, number> = {}
    for (const r of rows) m[r.provider || '—'] = (m[r.provider || '—'] || 0) + Number(r.total_cost_usd || 0)
    return Object.entries(m)
      .map(([name, value]) => ({ name, value: Math.round(value * 1e6) / 1e6 }))
      .sort((a, b) => b.value - a.value)
      .slice(0, 10)
  }, [rows])

  const paged = sorted.slice(page * pageSize, (page + 1) * pageSize)

  // Secondary section — render nothing when there's no external-model routing.
  if (rows.length === 0) return null

  return (
    <div className="space-y-4 pt-2">
      <div className="border-t border-gray-100 dark:border-gray-700/50 pt-6">
        <h3 className="text-sm font-semibold text-gray-900 dark:text-gray-100 flex items-center gap-2">
          <Boxes className="w-4 h-4 text-blue-600" /> External Model Spend
          <span className="ml-1 text-xs font-normal text-gray-400">· {fmtCost(total)} total</span>
        </h3>
        <p className="text-xs text-gray-400 dark:text-gray-500 mt-1">
          Actual billed cost for external models (OpenAI, Microsoft Foundry, …) routed through the Unity Gateway.
          Real dollars from <code>system.ai_gateway.external_model_spend</code> — not estimated.
        </p>
      </div>

      <div className="grid grid-cols-1 lg:grid-cols-2 gap-6">
        <Card>
          <CardHeader>
            <CardTitle className="text-base flex items-center gap-2">
              <Boxes className="w-4 h-4 text-blue-600" /> Spend by Provider
            </CardTitle>
          </CardHeader>
          <CardContent>
            {byProvider.length ? (
              <BarChart data={byProvider} dataKey="value" nameKey="name" multiColor height={280} />
            ) : (
              <div className="text-gray-400 dark:text-gray-500 text-center py-12">No data</div>
            )}
          </CardContent>
        </Card>
        <Card>
          <CardHeader>
            <CardTitle className="text-base flex items-center gap-2">
              <Boxes className="w-4 h-4 text-blue-600" /> External Model Detail
            </CardTitle>
          </CardHeader>
          <CardContent>
            <div className="overflow-x-auto">
              <table className="w-full text-sm">
                <thead>
                  <tr className="border-b text-gray-500 dark:text-gray-400 dark:border-gray-700">
                    <SortableHeader label="Provider" sortKey="provider" current={sort} onToggle={toggle} />
                    <SortableHeader label="Model" sortKey="model" current={sort} onToggle={toggle} />
                    <SortableHeader label="Calls" sortKey="call_count" current={sort} onToggle={toggle} align="right" />
                    <SortableHeader label="Cost ($)" sortKey="total_cost_usd" current={sort} onToggle={toggle} align="right" />
                  </tr>
                </thead>
                <tbody>
                  {paged.map((r, i) => (
                    <tr key={`${r.provider}-${r.model}-${r.endpoint_name}-${i}`} className="border-b border-gray-100 dark:border-gray-700/50">
                      <td className="py-2 text-xs"><Badge variant="default" className="text-xs">{r.provider || '—'}</Badge></td>
                      <td className="py-2 text-xs font-mono truncate max-w-[200px]" title={`${r.model} · ${r.endpoint_name}`}>{r.model || '—'}</td>
                      <td className="py-2 text-right tabular-nums">{Number(r.call_count || 0).toLocaleString()}</td>
                      <td className="py-2 text-right font-medium">{fmtCost(Number(r.total_cost_usd || 0))}</td>
                    </tr>
                  ))}
                </tbody>
              </table>
            </div>
            <TablePagination page={page} totalItems={sorted.length} pageSize={pageSize} onPageChange={setPage} onPageSizeChange={setPageSize} />
          </CardContent>
        </Card>
      </div>
    </div>
  )
}


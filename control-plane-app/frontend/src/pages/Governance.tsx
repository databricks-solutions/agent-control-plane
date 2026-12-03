import { useState, useMemo } from 'react'
import {
  useBillingPageData,
  useWorkspaceDirectory,
  type BillingPageData,
  type ExternalModelSpendRow,
  useUnitEconomics,
  useTagSpend,
  useUsageExplorer,
  type AiUserRow,
  type AiUsersSummary,
  type UserServiceCostRow,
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
import { BarChart } from '@/components/charts/BarChart'
import { DB_CHART } from '@/lib/brand'
import { ModelCreatorCard } from '@/components/ModelCreatorCard'
import { UserSpendCard } from '@/components/UserSpendCard'
import { StackedBarChart } from '@/components/charts/StackedBarChart'
import { useChartColor } from '@/lib/useChartColor'
import { AI_PRODUCT_COLOR, AI_PRODUCT_LABEL, ATTRIBUTION_LABEL, sortAiProducts } from '@/lib/aiProducts'
import { LayoutDashboard, Layers, Users, Boxes, Tag } from 'lucide-react'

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
  if (!v) return '$0'
  if (v >= 1_000_000) return `$${(v / 1_000_000).toFixed(2)}M`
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
            Spend across every AI product, who drives it, and model spend through Unity Gateway by service and model creator. Unity Gateway itself only bills inference-table and trace ingestion; model spend is the cost of the models it routes to.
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
    </div>
  )
}

/* ── Overview Tab ─────────────────────────────────────────────── */

function OverviewTab({ data, loading }: { data?: BillingPageData; loading: boolean }) {
  const products = data?.ai_products || []
  const users = data?.ai_users
  const total = products.reduce((s, r) => s + Number(r.total_cost_usd || 0), 0)
  const attributed = Number(users?.attributed_usd || 0)
  const unattributed = Number(users?.unattributed_usd || 0)
  const productKeys = useMemo(
    () => sortAiProducts(products.filter((r) => Number(r.total_cost_usd || 0) > 0).map((r) => r.product)),
    [products],
  )

  // Daily spend, one stack per AI product.
  const daily = useMemo(() => {
    const byDay: Record<string, Record<string, number | string>> = {}
    for (const r of data?.ai_daily || []) {
      const d = byDay[r.day] || (byDay[r.day] = { day: r.day.slice(5) })
      d[r.product] = Number(d[r.product] || 0) + Number(r.total_cost_usd || 0)
    }
    return Object.keys(byDay).sort().map((k) => byDay[k])
  }, [data?.ai_daily])

  return (
    <div className="space-y-6">
      <div className="grid grid-cols-1 sm:grid-cols-2 lg:grid-cols-4 gap-4">
        <KpiCard title="AI Spend" value={loading ? '…' : fmtCost(total)} />
        <KpiCard title="Model Spend via Unity Gateway" value={loading ? '…' : fmtCost(data?.summary?.total_cost_usd || 0)} />
        <KpiCard title="AI Products in Use" value={loading ? '…' : String(productKeys.length)} format="number" />
        <KpiCard
          title="Spend Attributed to People"
          value={loading ? '…' : attributed + unattributed > 0 ? `${Math.round((attributed / (attributed + unattributed)) * 100)}%` : '—'}
        />
      </div>

      <Card>
        <CardHeader>
          <CardTitle className="text-base flex items-center gap-2"><Layers className="w-4 h-4 text-db-red" /> Daily AI Spend by Product</CardTitle>
          <p className="text-[11px] text-gray-400 dark:text-gray-500">
            List-price $ from <code>system.billing.usage</code> for every AI product: models, retrieval and memory,
            Genie, agents and evaluation. Apps and SQL are general-purpose and not included.
          </p>
        </CardHeader>
        <CardContent>
          {daily.length ? (
            <StackedBarChart data={daily} nameKey="day" series={productKeys} colors={AI_PRODUCT_COLOR}
                             seriesLabels={AI_PRODUCT_LABEL} height={300} valueFormatter={(v) => fmtCost(Number(v))} />
          ) : (
            <div className="text-gray-400 dark:text-gray-500 text-center py-12">No AI spend in this window</div>
          )}
        </CardContent>
      </Card>

      <AiTopUsersCard users={users} />
      <AiProductTable products={products} total={total} />
      <ExternalModelSpendSection data={data} />
    </div>
  )
}

/* ── Top users by AI product (Overview tab) ───────────────────── */

function AiTopUsersCard({ users }: { users?: AiUsersSummary }) {
  const cc = useChartColor()
  const rows = users?.users || []
  const { sort, toggle } = useSort<string>('total', 'desc')
  const [page, setPage] = useState(0)
  const [pageSize, setPageSize] = useState(10)
  const productKeys = useMemo(() => sortAiProducts([...new Set(rows.flatMap((u) => Object.keys(u.products)))]), [rows])
  const chart = useMemo(
    () => rows.slice(0, 15).map((u) => ({ user: u.principal, ...u.products })),
    [rows],
  )
  const sorted = useMemo(() => sortRows(rows, sort, (u: AiUserRow, k) => {
    if (k === 'principal') return u.principal.toLowerCase()
    if (k === 'top') return AI_PRODUCT_LABEL[topProduct(u)] ?? topProduct(u)
    if (k === 'products') return Object.keys(u.products).length
    return u.total_cost_usd
  }), [rows, sort])
  if (!rows.length) return null
  return (
    <Card>
      <CardHeader>
        <CardTitle className="text-base flex items-center gap-2"><Users className="w-4 h-4 text-blue-600" /> Top Users by AI Spend</CardTitle>
        <p className="text-[11px] text-gray-400 dark:text-gray-500">
          Last {users?.window_days} days, stacked by product. Billing names a person per product as whoever called it,
          ran it, or owns the resource (e.g. a Vector Search endpoint's owner).
          {users && users.unattributed_usd > 0 && <> {fmtCost(users.unattributed_usd)} has no person attached (mostly Lakebase).</>}
        </p>
      </CardHeader>
      <CardContent className="space-y-4">
        <StackedBarChart data={chart} nameKey="user" series={productKeys} colors={AI_PRODUCT_COLOR} seriesLabels={AI_PRODUCT_LABEL}
                         horizontal height={Math.max(260, chart.length * 28 + 60)} valueFormatter={(v) => fmtCost(Number(v))} />
        <div className="overflow-x-auto">
          <table className="w-full text-sm">
            <thead className="border-b dark:border-gray-700">
              <tr>
                <SortableHeader label="User" sortKey="principal" current={sort} onToggle={toggle} />
                <SortableHeader label="AI Spend" sortKey="total" current={sort} onToggle={toggle} align="right" />
                <SortableHeader label="Top Product" sortKey="top" current={sort} onToggle={toggle} />
                <SortableHeader label="Products" sortKey="products" current={sort} onToggle={toggle} align="right" />
                <th className="py-2 px-2 text-left text-xs text-gray-500 dark:text-gray-400">Attributed as</th>
              </tr>
            </thead>
            <tbody>
              {sorted.slice(page * pageSize, (page + 1) * pageSize).map((u) => (
                <tr key={u.principal} className="border-b border-gray-100 dark:border-gray-700/50">
                  <td className="py-2 px-2 truncate max-w-[280px]" title={u.principal}>{u.principal}</td>
                  <td className="py-2 px-2 text-right tabular-nums">{fmtCost(u.total_cost_usd)}</td>
                  <td className="py-2 px-2">
                    <span className="inline-flex items-center gap-1.5">
                      <span className="w-2.5 h-2.5 rounded-sm" style={{ backgroundColor: cc(AI_PRODUCT_COLOR[topProduct(u)] ?? '#C4CCD6') }} />
                      {AI_PRODUCT_LABEL[topProduct(u)] ?? topProduct(u)}
                    </span>
                  </td>
                  <td className="py-2 px-2 text-right tabular-nums">{Object.keys(u.products).length}</td>
                  <td className="py-2 px-2 text-xs text-gray-500 dark:text-gray-400">{ATTRIBUTION_LABEL[u.basis || 'none'] ?? u.basis}</td>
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

const topProduct = (u: AiUserRow) =>
  Object.entries(u.products).sort((a, b) => b[1] - a[1])[0]?.[0] ?? ''

/* ── AI product breakdown (Overview tab) ──────────────────────── */

function AiProductTable({ products, total }: { products: BillingPageData['ai_products']; total: number }) {
  const cc = useChartColor()
  const { sort, toggle } = useSort<string>('cost', 'desc')
  const sorted = useMemo(() => sortRows(products, sort, (r: any, k) => {
    if (k === 'product') return (AI_PRODUCT_LABEL[r.product] ?? r.product).toLowerCase()
    if (k === 'dbus') return Number(r.total_dbus || 0)
    if (k === 'workspaces') return Number(r.workspaces || 0)
    return Number(r.total_cost_usd || 0)
  }), [products, sort])
  if (!products.length) return null
  return (
    <Card>
      <CardHeader><CardTitle className="text-base">AI Spend by Product</CardTitle></CardHeader>
      <CardContent>
        <div className="overflow-x-auto">
          <table className="w-full text-sm">
            <thead className="border-b dark:border-gray-700">
              <tr>
                <SortableHeader label="Product" sortKey="product" current={sort} onToggle={toggle} />
                <SortableHeader label="Spend" sortKey="cost" current={sort} onToggle={toggle} align="right" />
                <th className="py-2 px-2 text-right text-xs text-gray-500 dark:text-gray-400">Share</th>
                <SortableHeader label="DBUs" sortKey="dbus" current={sort} onToggle={toggle} align="right" />
                <SortableHeader label="Workspaces" sortKey="workspaces" current={sort} onToggle={toggle} align="right" />
              </tr>
            </thead>
            <tbody>
              {sorted.map((r) => {
                const pct = total ? (Number(r.total_cost_usd || 0) / total) * 100 : 0
                return (
                  <tr key={r.product} className="border-b border-gray-100 dark:border-gray-700/50">
                    <td className="py-2 px-2">
                      <span className="inline-flex items-center gap-1.5">
                        <span className="w-2.5 h-2.5 rounded-sm" style={{ backgroundColor: cc(AI_PRODUCT_COLOR[r.product] ?? '#C4CCD6') }} />
                        {AI_PRODUCT_LABEL[r.product] ?? r.product}
                      </span>
                    </td>
                    <td className="py-2 px-2 text-right tabular-nums">{fmtCost(Number(r.total_cost_usd || 0))}</td>
                    <td className="py-2 px-2 text-right">
                      <div className="flex items-center justify-end gap-2">
                        <div className="w-20 h-2 bg-gray-100 dark:bg-gray-700 rounded-full overflow-hidden">
                          <div className="h-full rounded-full" style={{ width: `${Math.min(pct, 100)}%`, backgroundColor: cc(AI_PRODUCT_COLOR[r.product] ?? DB_CHART.primary) }} />
                        </div>
                        <span className="text-gray-500 dark:text-gray-400 w-12 text-right text-xs tabular-nums">{pct.toFixed(1)}%</span>
                      </div>
                    </td>
                    <td className="py-2 px-2 text-right tabular-nums">{fmtNumber(Number(r.total_dbus || 0))}</td>
                    <td className="py-2 px-2 text-right tabular-nums">{r.workspaces}</td>
                  </tr>
                )
              })}
            </tbody>
          </table>
        </div>
      </CardContent>
    </Card>
  )
}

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
  const total = rows.reduce((s, r) => s + r.cost, 0)
  const { sort, toggle } = useSort<string>('cost', 'desc')
  const sorted = useMemo(() => sortRows(rows, sort, (r: any, k) => (k === 'service_name' ? String(r.service_name).toLowerCase() : Number(r[k] ?? 0))), [rows, sort])
  const [page, setPage] = useState(0)
  const [pageSize, setPageSize] = useState(10)

  if (rows.length === 0) {
    return (
      <div className="space-y-6">
      <CreatorSpendCard workspaceIds={workspaceIds} />
      <Card><CardContent className="py-12 text-center text-gray-400 dark:text-gray-500">
        No model spend via Unity Gateway in this window. Spend is attributed to a service only for
        traffic routed through Unity Gateway. Serving endpoints that are not on the gateway are under
        <strong> Unity Gateway › Legacy AI Gateway</strong>.
      </CardContent></Card>
      <UnitEconomicsCard />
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
      <CreatorSpendCard workspaceIds={workspaceIds} />
      <UserServiceStackCard rows={data?.cost_by_user_service || []} />
      <UserSpendCard workspaceIds={workspaceIds} />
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
      <SkuCostCard skus={data?.by_sku || []} />
      <UnitEconomicsCard />
      <TagSpendCard />
    </div>
  )
}

/* ── Top users × gateway service, stacked (By Gateway Service tab) ── */

const MAX_STACKED_SERVICES = 8

function UserServiceStackCard({ rows }: { rows: UserServiceCostRow[] }) {
  const { chart, series } = useMemo(() => {
    const byUser: Record<string, Record<string, number>> = {}
    const bySvc: Record<string, number> = {}
    for (const r of rows) {
      const u = r.user_identity || 'unknown'
      const cost = Number(r.total_cost_usd || 0)
      ;(byUser[u] = byUser[u] || {})[r.service_name] = (byUser[u]?.[r.service_name] || 0) + cost
      bySvc[r.service_name] = (bySvc[r.service_name] || 0) + cost
    }
    // The biggest services get their own colour; the rest fold into "Other services".
    const top = Object.entries(bySvc).sort((a, b) => b[1] - a[1]).slice(0, MAX_STACKED_SERVICES).map(([s]) => s)
    const users = Object.entries(byUser)
      .map(([u, svc]) => ({ u, svc, total: Object.values(svc).reduce((a, b) => a + b, 0) }))
      .sort((a, b) => b.total - a.total).slice(0, 15)
    const chart = users.map(({ u, svc }) => {
      const row: Record<string, number | string> = { user: u }
      for (const [s, c] of Object.entries(svc)) {
        const k = top.includes(s) ? s : 'Other services'
        row[k] = Number(row[k] || 0) + c
      }
      return row
    })
    const hasOther = chart.some((r) => r['Other services'])
    return { chart, series: hasOther ? [...top, 'Other services'] : top }
  }, [rows])
  if (!chart.length) return null
  const short = (s: string) => (s.includes('.') ? s.split('.').pop()! : s)
  return (
    <Card>
      <CardHeader>
        <CardTitle className="text-base flex items-center gap-2"><Users className="w-4 h-4 text-blue-600" /> Top Users by Service</CardTitle>
        <p className="text-[11px] text-gray-400 dark:text-gray-500">
          Model spend via Unity Gateway per user, stacked by the gateway services they use (top {MAX_STACKED_SERVICES} services; the rest are grouped).
        </p>
      </CardHeader>
      <CardContent>
        <StackedBarChart data={chart} nameKey="user" series={series}
                         seriesLabels={Object.fromEntries(series.map((s) => [s, short(s)]))}
                         horizontal height={Math.max(260, chart.length * 28 + 60)} valueFormatter={(v) => fmtCost(Number(v))} />
      </CardContent>
    </Card>
  )
}

/* ── Model spend via Unity Gateway by SKU (moved from the Overview tab) ── */

function SkuCostCard({ skus }: { skus: any[] }) {
  const data = useMemo(() => {
    const by: Record<string, number> = {}
    for (const s of skus) {
      const name = prettySku(s.sku_name)
      by[name] = (by[name] || 0) + Number(s.total_cost_usd || 0)
    }
    return Object.entries(by).map(([name, value]) => ({ name, value: Math.round(value * 100) / 100 }))
      .sort((a, b) => b.value - a.value).slice(0, 8)
  }, [skus])
  if (!data.length) return null
  return (
    <Card>
      <CardHeader><CardTitle className="text-base">Model Spend by SKU</CardTitle></CardHeader>
      <CardContent><BarChart data={data} dataKey="value" nameKey="name" multiColor height={260} /></CardContent>
    </Card>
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

/* ── External-model spend (section of the Cost Overview tab) ───── */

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


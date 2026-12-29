import { useState, useMemo } from 'react'
import {
  useBillingPageData,
  useWorkspaceDirectory,
  type BillingPageData,
  type ExternalModelSpendRow,
  useUnitEconomics,
  useUsageExplorer,
  type RangeParams,
  type AiUserRow,
  type AiUsersSummary,
  type UserServiceCostRow,
  type UnitEconomicsRow,
} from '@/api/hooks'
import { usePersistedWorkspaceFilter } from '@/lib/usePersistedWorkspaceFilter'
import { WorkspaceSelect, workspaceOption, type WorkspaceOption } from '@/components/WorkspaceSelect'
import { Card, CardContent, CardHeader, CardTitle } from '@/components/ui/card'
import { Badge } from '@/components/ui/badge'
import { KpiCard } from '@/components/KpiCard'
import { SortablePagedTable } from '@/components/SortablePagedTable'
import { BarChart } from '@/components/charts/BarChart'
import { DB_CHART } from '@/lib/brand'
import { ModelCreatorCard } from '@/components/ModelCreatorCard'
import { spendSourceNote } from '@/lib/spendSource'
import { UserSpendCard } from '@/components/UserSpendCard'
import { TagSpendCard } from '@/components/TagSpendCard'
import { TimeRangePicker } from '@/components/TimeRangePicker'
import { bucketLabel, useTimeRange, type Grain } from '@/lib/timeRange'
import { StackedBarChart } from '@/components/charts/StackedBarChart'
import { useChartColor } from '@/lib/useChartColor'
import { AI_PRODUCT_COLOR, AI_PRODUCT_LABEL, ATTRIBUTION_LABEL, sortAiProducts } from '@/lib/aiProducts'
import { LayoutDashboard, Layers, Users, Boxes } from 'lucide-react'
import { fmtCost, fmtCount as fmtNumber } from '@/lib/formatters'

/* ── helpers ──────────────────────────────────────────────────── */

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
  const time = useTimeRange('overview', { preset: 'last28', grain: 'day' })
  const range: RangeParams & { grain: Grain } = { start: time.range.start, end: time.range.end, grain: time.range.grain }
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
  const { data: pageData, isLoading } = useBillingPageData(range, workspaceIds)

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
          <h2 className="text-2xl font-bold text-gray-900 dark:text-gray-100">Overview</h2>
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
          <TimeRangePicker state={time.state} onChange={time.setState} range={time.range}
            historyNote="Billing is kept for 12 months. Gateway usage detail (model creator, unit economics, users) covers the days the usage tables hold." />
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
      {tab === 'overview' && <OverviewTab data={pageData} loading={isLoading} grain={range.grain} />}
      {tab === 'services' && <ServiceCostTab data={pageData} workspaceIds={workspaceIds} range={range} />}
    </div>
  )
}

/* ── Overview Tab ─────────────────────────────────────────────── */

const GRAIN_TITLE: Record<Grain, string> = { day: 'Daily', week: 'Weekly', month: 'Monthly' }

function OverviewTab({ data, loading, grain }: { data?: BillingPageData; loading: boolean; grain: Grain }) {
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
      const d = byDay[r.day] || (byDay[r.day] = { day: bucketLabel(r.day, grain) })
      d[r.product] = Number(d[r.product] || 0) + Number(r.total_cost_usd || 0)
    }
    return Object.keys(byDay).sort().map((k) => byDay[k])
  }, [data?.ai_daily, grain])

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
          <CardTitle className="text-base flex items-center gap-2"><Layers className="w-4 h-4 text-db-red" /> {GRAIN_TITLE[grain]} AI Spend by Product</CardTitle>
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
  const productKeys = useMemo(() => sortAiProducts([...new Set(rows.flatMap((u) => Object.keys(u.products)))]), [rows])
  const chart = useMemo(
    () => rows.slice(0, 15).map((u) => ({ user: u.principal, ...u.products })),
    [rows],
  )
  if (!rows.length) return null
  return (
    <Card>
      <CardHeader>
        <CardTitle className="text-base flex items-center gap-2"><Users className="w-4 h-4 text-blue-600" /> Top Users by AI Spend</CardTitle>
        <p className="text-[11px] text-gray-400 dark:text-gray-500">
          For the selected dates, stacked by product. Billing names a person per product as whoever called it,
          ran it, or owns the resource (e.g. a Vector Search endpoint's owner).
          {users && users.unattributed_usd > 0 && <> {fmtCost(users.unattributed_usd)} has no person attached (mostly Lakebase).</>}
        </p>
      </CardHeader>
      <CardContent className="space-y-4">
        <StackedBarChart data={chart} nameKey="user" series={productKeys} colors={AI_PRODUCT_COLOR} seriesLabels={AI_PRODUCT_LABEL}
                         horizontal height={Math.max(260, chart.length * 28 + 60)} valueFormatter={(v) => fmtCost(Number(v))} />
        <SortablePagedTable rows={rows} defaultSort="total" rowKey={(u) => u.principal}
          search={(u) => u.principal} searchPlaceholder="Search users…"
          filter={{ value: (u) => topProduct(u), labels: AI_PRODUCT_LABEL }}
          columns={[
            { key: 'principal', label: 'User', className: 'truncate max-w-[280px]', render: (u) => <span title={u.principal}>{u.principal}</span> },
            { key: 'total', label: 'AI Spend', align: 'right', sortValue: (u) => u.total_cost_usd, render: (u) => fmtCost(u.total_cost_usd) },
            { key: 'top', label: 'Top Product', sortValue: (u) => AI_PRODUCT_LABEL[topProduct(u)] ?? topProduct(u), render: (u) => (
              <span className="inline-flex items-center gap-1.5">
                <span className="w-2.5 h-2.5 rounded-sm" style={{ backgroundColor: cc(AI_PRODUCT_COLOR[topProduct(u)] ?? '#C4CCD6') }} />
                {AI_PRODUCT_LABEL[topProduct(u)] ?? topProduct(u)}
              </span>) },
            { key: 'products', label: 'Products', align: 'right', sortValue: (u) => Object.keys(u.products).length,
              render: (u) => Object.keys(u.products).length },
            { key: 'basis', label: 'Attributed as', className: 'text-xs text-gray-500 dark:text-gray-400',
              sortValue: (u) => ATTRIBUTION_LABEL[u.basis || 'none'] ?? u.basis, render: (u) => ATTRIBUTION_LABEL[u.basis || 'none'] ?? u.basis },
          ]} />
      </CardContent>
    </Card>
  )
}

const topProduct = (u: AiUserRow) =>
  Object.entries(u.products).sort((a, b) => b[1] - a[1])[0]?.[0] ?? ''

/* ── AI product breakdown (Overview tab) ──────────────────────── */

function AiProductTable({ products, total }: { products: BillingPageData['ai_products']; total: number }) {
  const cc = useChartColor()
  if (!products.length) return null
  const cost = (r: (typeof products)[number]) => Number(r.total_cost_usd || 0)
  const pct = (r: (typeof products)[number]) => (total ? (cost(r) / total) * 100 : 0)
  return (
    <Card>
      <CardHeader><CardTitle className="text-base">AI Spend by Product</CardTitle></CardHeader>
      <CardContent>
        <SortablePagedTable rows={products} defaultSort="cost" rowKey={(r) => r.product}
          search={(r) => `${AI_PRODUCT_LABEL[r.product] ?? r.product} ${r.product}`} searchPlaceholder="Search products…"
          columns={[
            { key: 'product', label: 'Product', sortValue: (r) => AI_PRODUCT_LABEL[r.product] ?? r.product, render: (r) => (
              <span className="inline-flex items-center gap-1.5">
                <span className="w-2.5 h-2.5 rounded-sm" style={{ backgroundColor: cc(AI_PRODUCT_COLOR[r.product] ?? '#C4CCD6') }} />
                {AI_PRODUCT_LABEL[r.product] ?? r.product}
              </span>) },
            { key: 'cost', label: 'Spend', align: 'right', sortValue: cost, render: (r) => fmtCost(cost(r)) },
            { key: 'share', label: 'Share', align: 'right', sortValue: pct, render: (r) => (
              <div className="flex items-center justify-end gap-2">
                <div className="w-20 h-2 bg-gray-100 dark:bg-gray-700 rounded-full overflow-hidden">
                  <div className="h-full rounded-full" style={{ width: `${Math.min(pct(r), 100)}%`, backgroundColor: cc(AI_PRODUCT_COLOR[r.product] ?? DB_CHART.primary) }} />
                </div>
                <span className="text-gray-500 dark:text-gray-400 w-12 text-right text-xs tabular-nums">{pct(r).toFixed(1)}%</span>
              </div>) },
            { key: 'dbus', label: 'DBUs', align: 'right', sortValue: (r) => Number(r.total_dbus || 0), render: (r) => fmtNumber(Number(r.total_dbus || 0)) },
            { key: 'workspaces', label: 'Workspaces', align: 'right', sortValue: (r) => Number(r.workspaces || 0), render: (r) => r.workspaces },
          ]} />
      </CardContent>
    </Card>
  )
}

const SVC_TYPE_LABEL: Record<string, string> = {
  MODEL_SERVICE: 'Model', MCP_SERVICE: 'MCP', MODEL_PROVIDER_SERVICE: 'Provider', AGENT_SERVICE: 'Agent',
}

/** Model spend share by model creator, for the page's date range: actual request cost from the
 *  Unity Gateway cost table, tokens × the endpoint's $/token before it existed. */
function CreatorSpendCard({ workspaceIds, range }: { workspaceIds: string[]; range: RangeParams }) {
  const { data } = useUsageExplorer({ start_date: range.start, end_date: range.end, workspace_ids: workspaceIds })
  if (!data?.by_creator?.totals?.length) return null
  const f = data.filters
  const clipped = f && f.start_date > range.start
  return (
    <ModelCreatorCard
      title="Model Spend by Model Creator"
      subtitle={`${spendSourceNote(data.spend_source, f?.start_date ?? range.start)}${clipped ? ` Gateway usage detail covers ${f.start_date} – ${f.end_date}.` : ''}`}
      totals={data.by_creator.totals}
      trend={data.by_creator.trend}
      defaultMetric="est_spend_usd"
      grain={range.grain ?? 'day'}
    />
  )
}

function ServiceCostTab({ data, workspaceIds, range }: { data?: BillingPageData; workspaceIds: string[]; range: RangeParams & { grain: Grain } }) {
  const rows = useMemo(() => (data?.cost_by_service || []).map((r) => ({
    ...r, cost: Number(r.total_cost_usd || 0), dbus: Number(r.total_dbus || 0), users: Number(r.users || 0),
  })), [data])
  // Totals from the summary: cost_by_service lists only the top 50 services.
  const total = Number(data?.summary?.total_cost_usd || 0) || rows.reduce((s, r) => s + r.cost, 0)
  const topCost = rows.reduce((m, r) => Math.max(m, r.cost), 0)

  if (rows.length === 0) {
    return (
      <div className="space-y-6">
      <CreatorSpendCard workspaceIds={workspaceIds} range={range} />
      <Card><CardContent className="py-12 text-center text-gray-400 dark:text-gray-500">
        No model spend via Unity Gateway in this window. Spend is attributed to a service only for
        traffic routed through Unity Gateway. Serving endpoints that are not on the gateway are under
        <strong> Unity Gateway › Legacy AI Gateway</strong>.
      </CardContent></Card>
      <UnitEconomicsCard range={range} workspaceIds={workspaceIds} />
      <TagSpendCard range={range} workspaceIds={workspaceIds} />
      </div>
    )
  }
  return (
    <div className="space-y-6">
      <div className="grid grid-cols-1 sm:grid-cols-3 gap-4">
        <KpiCard title="Model Spend via Unity Gateway" value={fmtCost(total)} />
        <KpiCard title="Services Billed" value={rows.length} format="number" />
        <KpiCard title="Top Service Share" value={total ? `${Math.round(topCost / total * 100)}%` : '—'} />
      </div>
      <CreatorSpendCard workspaceIds={workspaceIds} range={range} />
      <UserServiceStackCard rows={data?.cost_by_user_service || []} />
      <UserSpendCard workspaceIds={workspaceIds} />
      <Card>
        <CardHeader><CardTitle className="text-base">Cost by Service</CardTitle></CardHeader>
        <CardContent>
          <SortablePagedTable rows={rows} defaultSort="cost" rowKey={(r) => r.service_name}
            search={(r) => r.service_name} searchPlaceholder="Search services…"
            filter={{ value: (r) => r.service_type || '', labels: SVC_TYPE_LABEL }}
            columns={[
              { key: 'service_name', label: 'Service', className: 'font-mono text-xs truncate max-w-[340px]',
                render: (r) => <span title={r.service_name}>{r.service_name}</span> },
              { key: 'service_type', label: 'Type', sortValue: (r) => SVC_TYPE_LABEL[r.service_type || ''] || r.service_type || '',
                render: (r) => <Badge variant="default" className="text-[10px]">{SVC_TYPE_LABEL[r.service_type || ''] || r.service_type || '—'}</Badge> },
              { key: 'cost', label: 'Cost', align: 'right', render: (r) => fmtCost(r.cost) },
              { key: 'dbus', label: 'DBUs', align: 'right', render: (r) => fmtNumber(r.dbus) },
              { key: 'users', label: 'Users', align: 'right' },
              { key: 'share', label: 'Share', align: 'right', sortValue: (r) => r.cost,
                render: (r) => (total ? `${(r.cost / total * 100).toFixed(1)}%` : '—') },
            ]} />
        </CardContent>
      </Card>
      <UnitEconomicsCard range={range} workspaceIds={workspaceIds} />
      <TagSpendCard range={range} workspaceIds={workspaceIds} />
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

function UnitEconomicsCard({ range, workspaceIds }: { range: RangeParams; workspaceIds: string[] }) {
  const { data, isLoading } = useUnitEconomics(range, workspaceIds)
  const rows: UnitEconomicsRow[] = data?.services ?? []
  if (isLoading || data?.restricted || rows.length === 0) return null
  return (
    <Card>
      <CardHeader>
        <CardTitle className="text-base">Unit Economics</CardTitle>
        <p className="text-[11px] text-gray-400 dark:text-gray-500">
          Effective rate = billed list-price $ ÷ tokens or requests through Unity Gateway, for the same days and workspaces.
          Input tokens include cache reads (billed at a discount), so heavily cached workloads show a lower effective $/1M
          than the list price.
          {data?.coverage?.partial && <> Gateway usage detail starts {data.coverage.start_date}, so rates use {data.coverage.start_date} – {data.coverage.end_date}.</>}
        </p>
      </CardHeader>
      <CardContent>
        <SortablePagedTable rows={rows} defaultSort="cost_usd" rowKey={(r) => r.service_name}
          search={(r) => r.service_name} searchPlaceholder="Search services…"
          columns={[
            { key: 'service_name', label: 'Service', className: 'font-mono text-xs truncate max-w-[340px]',
              render: (r) => <span title={r.service_name}>{r.service_name}</span> },
            { key: 'cost_usd', label: 'Cost', align: 'right', sortValue: (r) => Number(r.cost_usd || 0), render: (r) => fmtCost(Number(r.cost_usd || 0)) },
            { key: 'requests', label: 'Requests', align: 'right', sortValue: (r) => Number(r.requests || 0), render: (r) => fmtNumber(Number(r.requests || 0)) },
            { key: 'usd_per_1m_tokens', label: 'Effective $/1M tokens', align: 'right',
              render: (r) => (r.usd_per_1m_tokens == null ? '—' : `$${Number(r.usd_per_1m_tokens).toFixed(2)}`) },
            { key: 'usd_per_1k_requests', label: '$/1k requests', align: 'right',
              render: (r) => (r.usd_per_1k_requests == null ? '—' : `$${Number(r.usd_per_1k_requests).toFixed(2)}`) },
          ]} />
      </CardContent>
    </Card>
  )
}

/* ── Token Usage Tab ──────────────────────────────────────────── */

/* ── External-model spend (section of the Cost Overview tab) ───── */

function ExternalModelSpendSection({ data }: { data?: BillingPageData }) {
  const rows = useMemo<ExternalModelSpendRow[]>(() => data?.external_model_spend || [], [data])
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
          Real dollars from <code>system.ai_gateway.external_model_spend</code> — not estimated. Covers the last 12
          months; the date picker doesn't apply here yet.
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
            <SortablePagedTable rows={rows} defaultSort="total_cost_usd"
              rowKey={(r, i) => `${r.provider}-${r.model}-${r.endpoint_name}-${i}`}
              search={(r) => `${r.provider ?? ''} ${r.model ?? ''} ${r.endpoint_name ?? ''}`}
              searchPlaceholder="Search provider, model or endpoint…"
              filter={{ value: (r) => r.provider || '—' }}
              columns={[
                { key: 'provider', label: 'Provider', sortValue: (r) => r.provider || '',
                  render: (r) => <Badge variant="default" className="text-xs">{r.provider || '—'}</Badge> },
                { key: 'model', label: 'Model', className: 'text-xs font-mono truncate max-w-[200px]', sortValue: (r) => r.model || '',
                  render: (r) => <span title={`${r.model} · ${r.endpoint_name}`}>{r.model || '—'}</span> },
                { key: 'call_count', label: 'Calls', align: 'right', sortValue: (r) => Number(r.call_count || 0),
                  render: (r) => Number(r.call_count || 0).toLocaleString() },
                { key: 'total_cost_usd', label: 'Cost ($)', align: 'right', className: 'font-medium',
                  sortValue: (r) => Number(r.total_cost_usd || 0), render: (r) => fmtCost(Number(r.total_cost_usd || 0)) },
              ]} />
          </CardContent>
        </Card>
      </div>
    </div>
  )
}


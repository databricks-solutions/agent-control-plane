import { useMemo, useState } from 'react'
import { Info } from 'lucide-react'
import { Card, CardContent, CardHeader, CardTitle } from '@/components/ui/card'
import { KpiCard } from '@/components/KpiCard'
import { StackedBarChart } from '@/components/charts/StackedBarChart'
import { SortablePagedTable } from '@/components/SortablePagedTable'
import { useGatewayCost, useRequestTagSpend, type GatewayCost, type RangeParams } from '@/api/hooks'
import { bucketLabel, type Grain } from '@/lib/timeRange'
import { BRAND } from '@/lib/brand'
import { MODEL_CREATOR_COLORS } from '@/lib/modelCreator'
import { useChartColor } from '@/lib/useChartColor'
import { spendSourceNote } from '@/lib/spendSource'

const fmtUsd = (v: number | null | undefined) => {
  if (v === null || v === undefined) return '—'
  const a = Math.abs(v)
  const s = a >= 1e6 ? `$${(a / 1e6).toFixed(2)}M` : a >= 1000 ? `$${(a / 1000).toFixed(1)}k` : a >= 10 ? `$${a.toFixed(0)}` : `$${a.toFixed(2)}`
  return v < 0 ? `−${s}` : s
}
const fmtCompact = (v: number) =>
  v >= 1e12 ? `${(v / 1e12).toFixed(1)}T` : v >= 1e9 ? `${(v / 1e9).toFixed(1)}B` : v >= 1e6 ? `${(v / 1e6).toFixed(1)}M`
    : v >= 1e3 ? `${(v / 1e3).toFixed(1)}K` : String(Math.round(v))
const fmtPct = (v: number | null | undefined) => (v === null || v === undefined ? '—' : `${v.toFixed(1)}%`)

/** Token-type groups the backend returns, in stacking order (bottom → top). */
const TYPE_ORDER = ['Input', 'Cache read', 'Cache write (5 min)', 'Cache write (30 min)', 'Cache write (1 h)',
  'Output', 'Web search', 'Batch (DBU)', 'Audio / image', 'Other']
const TYPE_COLORS: Record<string, string> = {
  Input: BRAND.navy800,
  'Cache read': BRAND.green600,
  'Cache write (5 min)': BRAND.yellow600,
  'Cache write (30 min)': BRAND.yellow700,
  'Cache write (1 h)': BRAND.yellow800,
  Output: BRAND.lava600,
  'Web search': BRAND.maroon500,
  'Batch (DBU)': BRAND.grayText,
  'Audio / image': BRAND.maroon300,
  Other: BRAND.grayLines,
}

/**
 * Unity Gateway › Spend: actual request cost (system.ai_gateway.cost) for the page's
 * date range — spend by token type over time, what each token type costs per 1M, the
 * long-context premium, spend by model, how much of billed foundation-model spend went
 * through the gateway, and spend by request tag.
 */
export function GatewaySpendTab({ range, grain }: { range: RangeParams; grain: Grain }) {
  const { data, isLoading, isFetching } = useGatewayCost({ ...range, grain })
  if (isLoading) return <div className="py-12 text-center text-gray-400 dark:text-gray-500">Loading…</div>
  if (!data?.available) {
    return (
      <Card><CardContent className="py-12 text-center text-gray-400 dark:text-gray-500">
        No request-level cost in this date range{data?.scoped ? ' for the workspaces you administer' : ''}.
        {data?.spend_source.cost_start
          ? ` The Unity Gateway cost table starts on ${data.spend_source.cost_start}.`
          : ' The Unity Gateway cost table (system.ai_gateway.cost, Beta) isn’t readable yet.'}
      </CardContent></Card>
    )
  }
  return (
    <div className="space-y-6">
      <SpendKpis data={data} />
      <TokenTypeTrend data={data} grain={grain} updating={isFetching} />
      <div className="grid grid-cols-1 xl:grid-cols-2 gap-6">
        <TokenTypeTable data={data} />
        <ModelSpendTable data={data} />
      </div>
      <RequestTagSpendCard range={range} />
    </div>
  )
}

function SpendKpis({ data }: { data: GatewayCost }) {
  const t = data.totals
  const c = data.coverage
  return (
    <div className="space-y-2">
      <div className="grid grid-cols-2 md:grid-cols-4 gap-4">
        <KpiCard title="Gateway Spend" value={fmtUsd(t.spend_usd)} />
        <KpiCard title="Long-context Premium" value={`${fmtUsd(t.long_ctx_spend_usd)} · ${fmtPct(t.long_ctx_share)}`} />
        <KpiCard title="External Models (est.)" value={fmtUsd(t.external_usd)} />
        <KpiCard title="Billed Spend Through Gateway" value={fmtPct(c.attributed_share)} />
      </div>
      <p className="text-[11px] text-gray-500 dark:text-gray-400 flex items-start gap-1.5 max-w-5xl">
        <Info className="w-3.5 h-3.5 mt-0.5 flex-shrink-0 text-gray-400" />
        <span>
          Per-request cost from <code>system.ai_gateway.cost</code> at list price; external models show the provider’s
          estimated cost. Of {fmtUsd(c.billed_usd)} billed for foundation models in this range, {fmtUsd(c.attributed_usd)} is
          tied to gateway requests here; {fmtUsd(c.bypassed_usd)} bypassed the gateway (legacy serving endpoints, task
          AI Functions) and shows only in billing totals. Long context = charges the provider prices at its
          long-context rate.
        </span>
      </p>
    </div>
  )
}

function TokenTypeTrend({ data, grain, updating }: { data: GatewayCost; grain: Grain; updating: boolean }) {
  const cc = useChartColor()
  const series = useMemo(() => {
    const seen = new Set<string>()
    data.trend.forEach((r) => Object.keys(r.by_type).forEach((k) => seen.add(k)))
    return TYPE_ORDER.filter((t) => seen.has(t)).concat([...seen].filter((t) => !TYPE_ORDER.includes(t)))
  }, [data.trend])
  const rows = data.trend.map((r) => ({ period: bucketLabel(r.period, grain), ...r.by_type }))
  const colors = Object.fromEntries(series.map((s) => [s, cc(TYPE_COLORS[s] ?? BRAND.grayText)]))
  return (
    <Card>
      <CardHeader>
        <CardTitle className="text-sm">
          Spend by Token Type per {grain === 'month' ? 'Month' : grain === 'week' ? 'Week' : 'Day'}
          {updating && <span className="ml-2 text-[10px] font-normal text-gray-400">updating…</span>}
        </CardTitle>
        <p className="text-[11px] text-gray-400 dark:text-gray-500">
          Cache writes are split by how long the provider keeps the cache (5 min, 30 min, 1 h); cache reads are billed at a
          discount to fresh input.
        </p>
      </CardHeader>
      <CardContent>
        <StackedBarChart data={rows} nameKey="period" series={series} colors={colors} height={280}
          valueFormatter={(v) => fmtUsd(Number(v))} showTotals={rows.length <= 31} />
      </CardContent>
    </Card>
  )
}

function TokenTypeTable({ data }: { data: GatewayCost }) {
  return (
    <Card>
      <CardHeader>
        <CardTitle className="text-sm">What Each Token Type Costs</CardTitle>
        <p className="text-[11px] text-gray-400 dark:text-gray-500">Blended across models: spend ÷ tokens of that type.</p>
      </CardHeader>
      <CardContent>
        <SortablePagedTable rows={data.by_token_type} defaultSort="spend_usd" rowKey={(t) => t.token_type} columns={[
          { key: 'token_type', label: 'Token type', render: (t) => (
            <><span className="inline-block w-2.5 h-2.5 rounded-sm mr-2 align-middle" style={{ background: TYPE_COLORS[t.token_type] ?? BRAND.grayText }} />{t.token_type}</>) },
          { key: 'spend_usd', label: 'Spend', align: 'right', render: (t) => fmtUsd(t.spend_usd) },
          { key: 'share', label: 'Share', align: 'right', render: (t) => fmtPct(t.share) },
          { key: 'tokens', label: 'Tokens', align: 'right', render: (t) => (t.tokens ? fmtCompact(t.tokens) : '—') },
          { key: 'usd_per_1m_tokens', label: '$ / 1M tokens', align: 'right',
            render: (t) => (t.usd_per_1m_tokens === null ? '—' : `$${t.usd_per_1m_tokens.toFixed(2)}`) },
        ]} />
      </CardContent>
    </Card>
  )
}

function ModelSpendTable({ data }: { data: GatewayCost }) {
  return (
    <Card>
      <CardHeader>
        <CardTitle className="text-sm">Spend by Model</CardTitle>
        <p className="text-[11px] text-gray-400 dark:text-gray-500">Top 25 models in this range.</p>
      </CardHeader>
      <CardContent>
        <SortablePagedTable rows={data.by_model} defaultSort="spend_usd" rowKey={(m) => m.model}
          search={(m) => m.model} searchPlaceholder="Search models…" filter={{ value: (m) => m.creator }} columns={[
          { key: 'model', label: 'Model', className: 'font-mono text-xs truncate max-w-[240px]', render: (m) => <span title={m.model}>{m.model}</span> },
          { key: 'creator', label: 'Creator', className: 'text-xs', render: (m) => (
            <><span className="inline-block w-2 h-2 rounded-full mr-1.5 align-middle" style={{ background: MODEL_CREATOR_COLORS[m.creator] ?? BRAND.grayText }} />{m.creator}</>) },
          { key: 'spend_usd', label: 'Spend', align: 'right', render: (m) => fmtUsd(m.spend_usd) },
          { key: 'share', label: 'Share', align: 'right', render: (m) => fmtPct(m.share) },
          { key: 'long_ctx_spend_usd', label: 'Long context', align: 'right', render: (m) => (m.long_ctx_spend_usd ? fmtUsd(m.long_ctx_spend_usd) : '—') },
        ]} />
      </CardContent>
    </Card>
  )
}

/** Spend by request tag (tags callers attach per request), last 30 days at most. */
function RequestTagSpendCard({ range }: { range: RangeParams }) {
  const [key, setKey] = useState('')
  const { data, isFetching } = useRequestTagSpend(range, null, key || undefined)
  if (!data) return null
  const keys = data.keys
  const clipped = data.window.start_date > range.start
  return (
    <Card>
      <CardHeader className="space-y-2">
        <div className="flex flex-wrap items-start justify-between gap-3">
          <div>
            <CardTitle className="text-sm">
              Spend by Request Tag
              {isFetching && <span className="ml-2 text-[10px] font-normal text-gray-400">updating…</span>}
            </CardTitle>
            <p className="text-[11px] text-gray-400 dark:text-gray-500 max-w-3xl mt-0.5">
              Tags callers attach to each request (for example app, case or step). A request with several tags counts under
              each key. {spendSourceNote(data.spend_source, data.window.start_date)}
              {clipped && ` Request tags are kept for ${data.window_days} days: showing ${data.window.start_date} – ${data.window.end_date}.`}
            </p>
          </div>
          <select
            className="h-8 rounded-md border border-gray-200 dark:border-gray-700 bg-white dark:bg-gray-800 px-2 text-xs"
            value={key} onChange={(e) => setKey(e.target.value)} aria-label="Request tag key"
          >
            <option value="">All tag keys</option>
            {keys.map((k) => <option key={k.tag_key} value={k.tag_key}>{k.tag_key}</option>)}
          </select>
        </div>
      </CardHeader>
      <CardContent className="overflow-x-auto">
        {keys.length === 0 ? (
          <p className="py-6 text-center text-sm text-gray-400">No requests carried request tags in this range.</p>
        ) : !key ? (
          <SortablePagedTable rows={keys} defaultSort="spend_usd" rowKey={(k) => k.tag_key}
            search={(k) => k.tag_key} searchPlaceholder="Search tag keys…" onRowClick={(k) => setKey(k.tag_key)} columns={[
            { key: 'tag_key', label: 'Tag key', className: 'font-mono text-xs text-blue-600 dark:text-blue-400' },
            { key: 'values', label: 'Values', align: 'right', render: (k) => k.values.toLocaleString() },
            { key: 'requests', label: 'Requests', align: 'right', render: (k) => fmtCompact(k.requests) },
            { key: 'tokens', label: 'Tokens', align: 'right', render: (k) => fmtCompact(k.tokens) },
            { key: 'spend_usd', label: 'Spend', align: 'right', render: (k) => fmtUsd(k.spend_usd) },
          ]} />
        ) : (
          <SortablePagedTable rows={data.values} defaultSort="spend_usd" rowKey={(v) => v.tag_value}
            search={(v) => v.tag_value} searchPlaceholder="Search values…" columns={[
            { key: 'tag_value', label: `${key} =`, className: 'font-mono text-xs truncate max-w-[320px]',
              render: (v) => <span title={v.tag_value}>{v.tag_value || '(empty)'}</span> },
            { key: 'requests', label: 'Requests', align: 'right', render: (v) => fmtCompact(v.requests) },
            { key: 'tokens', label: 'Tokens', align: 'right', render: (v) => fmtCompact(v.tokens) },
            { key: 'spend_usd', label: 'Spend', align: 'right', render: (v) => fmtUsd(v.spend_usd) },
            { key: 'share', label: 'Share of key', align: 'right', render: (v) => fmtPct(v.share) },
          ]} />
        )}
        {key && data.truncated && <p className="text-[11px] text-gray-400 mt-2">Showing the 100 values with the most spend.</p>}
      </CardContent>
    </Card>
  )
}

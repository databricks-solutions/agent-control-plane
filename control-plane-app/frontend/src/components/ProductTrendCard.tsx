import { useMemo } from 'react'
import { Card, CardContent, CardHeader, CardTitle } from '@/components/ui/card'
import { StackedBarChart } from '@/components/charts/StackedBarChart'
import { WorkspaceSelect, workspaceOption, type WorkspaceDirMeta } from '@/components/WorkspaceSelect'
import { useWorkspaceProductTrend, type RangeParams } from '@/api/hooks'
import { AI_PRODUCT_COLOR, AI_PRODUCT_LABEL } from '@/lib/aiProducts'
import { BRAND, DB_COLORS } from '@/lib/brand'
import { bucketLabel, type Grain } from '@/lib/timeRange'

const fmtMoney = (v: number) =>
  v >= 1_000_000 ? `$${(v / 1_000_000).toFixed(1)}M` : v >= 1_000 ? `$${(v / 1_000).toFixed(1)}k` : `$${v.toFixed(v < 10 ? 2 : 0)}`

const SPECIAL: Record<string, string> = {
  SQL: 'SQL', DLT: 'Lakeflow Pipelines', ALL_PURPOSE: 'All-purpose compute', JOBS: 'Jobs', OTHER: 'Other products',
}
const prettyProduct = (p: string) =>
  AI_PRODUCT_LABEL[p] ?? SPECIAL[p] ?? p.toLowerCase().replace(/_/g, ' ').replace(/\b\w/g, (c) => c.toUpperCase())

/**
 * All-product list cost per period, stacked by billing product, for the page's date range.
 * Defaults to every workspace; pick workspaces to narrow it. Each bar shows its total.
 */
export function ProductTrendCard({
  range, grain, selected, onSelect, candidates, wsDir, title,
}: {
  range: RangeParams
  grain: Grain
  selected: string[]
  onSelect: (ids: string[]) => void
  candidates: Array<{ workspace_id: string; total: number }>
  wsDir?: Record<string, WorkspaceDirMeta>
  title: string
}) {
  // Every workspace ticked = no filter (and no URL with thousands of ids).
  const filter = selected.length >= candidates.length ? [] : selected
  const { data, isFetching } = useWorkspaceProductTrend({ ...range, grain }, filter)
  const { rows, series, colors, labels } = useMemo(() => {
    const byDay: Record<string, Record<string, number | string>> = {}
    for (const r of data?.rows ?? []) {
      const d = byDay[r.day] || (byDay[r.day] = { day: r.day, label: bucketLabel(r.day, grain) })
      d[r.product] = Number(d[r.product] || 0) + Number(r.cost || 0)
    }
    const products = data?.products ?? []
    const col: Record<string, string> = {}
    const lab: Record<string, string> = {}
    let next = 0
    for (const p of products) {
      lab[p] = prettyProduct(p)
      col[p] = p === 'OTHER' ? BRAND.grayLines : AI_PRODUCT_COLOR[p] ?? DB_COLORS[next++ % DB_COLORS.length]
    }
    return { rows: Object.keys(byDay).sort().map((k) => byDay[k]), series: products, colors: col, labels: lab }
  }, [data, grain])

  const options = useMemo(
    () => [...candidates].sort((a, b) => b.total - a.total).map((c) => workspaceOption(c.workspace_id, wsDir, fmtMoney(c.total))),
    [candidates, wsDir],
  )

  return (
    <Card>
      <CardHeader className="flex flex-row items-start justify-between gap-3 space-y-0">
        <div>
          <CardTitle className="text-base flex items-center gap-2">
            {title}
            {isFetching && <span className="text-[10px] font-normal text-gray-400">updating…</span>}
          </CardTitle>
          <p className="text-xs text-gray-500 dark:text-gray-400 mt-0.5">
            {filter.length ? `${filter.length} workspace${filter.length === 1 ? '' : 's'}` : 'All workspaces'}
            {' · list-price $ from system.billing.usage, every product'}
            {data ? ` · ${fmtMoney(data.total_cost)} total` : ''}
          </p>
        </div>
        <WorkspaceSelect
          multiple values={selected} onChangeMulti={onSelect} options={options}
          allValue="" allLabel="All workspaces" placeholder="All workspaces"
          className="text-xs border border-gray-300 dark:border-gray-600 rounded-md px-2.5 py-1.5 bg-white dark:bg-gray-800 dark:text-gray-200"
        />
      </CardHeader>
      <CardContent>
        {rows.length === 0 ? (
          <div className="text-center py-12 text-gray-400 dark:text-gray-500">No cost in this range</div>
        ) : (
          <StackedBarChart data={rows} nameKey="label" series={series} colors={colors} seriesLabels={labels}
                           height={320} showTotals valueFormatter={(v) => fmtMoney(Number(v))}
                           tooltipFormatter={(v) => `$${Number(v).toLocaleString(undefined, { maximumFractionDigits: 0 })}`} />
        )}
      </CardContent>
    </Card>
  )
}

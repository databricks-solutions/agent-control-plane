import { useMemo } from 'react'
import { Card, CardContent, CardHeader, CardTitle } from '@/components/ui/card'
import { StackedBarChart } from '@/components/charts/StackedBarChart'
import { WorkspaceSelect, workspaceOption, type WorkspaceDirMeta } from '@/components/WorkspaceSelect'
import { BRAND, DB_COLORS } from '@/lib/brand'
import { bucketLabel, type Grain } from '@/lib/timeRange'

/** One point: a workspace's cost on a day. */
export interface WorkspaceDailyPoint { date: string; workspace_id: string; cost: number }

/** A workspace the user can choose to plot, with its total over the window (sorts the list). */
export interface WorkspaceCandidate { workspace_id: string; total: number }

const fmtMoney = (v: number) =>
  v >= 1_000_000 ? `$${(v / 1_000_000).toFixed(1)}M` : v >= 1_000 ? `$${(v / 1_000).toFixed(1)}k` : `$${v.toFixed(v < 10 ? 2 : 0)}`

const OTHER = '__other'

/**
 * Cost per period (day / week / month) stacked by workspace, with a picker for which
 * workspaces get their own segment. Each bar adds up to the total: when `totals` (every
 * workspace's cost per period) is given, the rest is stacked as "All other workspaces".
 * `selected` = [] means the default (the top `defaultCount` by cost, which the parent's
 * query returns when no workspaces are passed).
 */
export function WorkspaceTrendChart({
  title, points, candidates, selected, onSelect, wsDir, defaultCount = 5, height = 300, emptyText = 'No data',
  totals, grain = 'day',
}: {
  title: string
  points: WorkspaceDailyPoint[]
  candidates: WorkspaceCandidate[]
  selected: string[]
  onSelect: (ids: string[]) => void
  wsDir?: Record<string, WorkspaceDirMeta>
  defaultCount?: number
  height?: number
  emptyText?: string
  /** every workspace's cost per period (same dates as points) → "All other workspaces" */
  totals?: Array<{ date: string; cost: number }>
  grain?: Grain
}) {
  const { data, series, labels, colors } = useMemo(() => {
    const byDate: Record<string, Record<string, number | string>> = {}
    const ids: string[] = []
    for (const p of points) {
      if (!p.date || !p.workspace_id) continue
      if (!ids.includes(p.workspace_id)) ids.push(p.workspace_id)
      const row = byDate[p.date] || (byDate[p.date] = { date: p.date })
      row[p.workspace_id] = Number(row[p.workspace_id] || 0) + Number(p.cost || 0)
    }
    // Segment / colour order follows the candidate ranking (biggest spender first).
    const rank = new Map(candidates.map((c, i) => [c.workspace_id, i]))
    ids.sort((a, b) => (rank.get(a) ?? 1e9) - (rank.get(b) ?? 1e9))
    let hasOther = false
    for (const t of totals || []) {
      if (!t.date) continue
      const row = byDate[t.date] || (byDate[t.date] = { date: t.date })
      const shown = ids.reduce((s, id) => s + Number(row[id] || 0), 0)
      const rest = Math.max(0, Number(t.cost || 0) - shown)
      if (rest > 0.005) { row[OTHER] = Math.round(rest * 100) / 100; hasOther = true }
    }
    const rows = Object.values(byDate)
      .sort((a, b) => (String(a.date) > String(b.date) ? 1 : -1))
      .map((r) => ({ ...r, label: bucketLabel(String(r.date), grain) }))
    const lab: Record<string, string> = { [OTHER]: 'All other workspaces' }
    const col: Record<string, string> = { [OTHER]: BRAND.grayLines }
    ids.forEach((id, i) => { lab[id] = workspaceOption(id, wsDir).label; col[id] = DB_COLORS[i % DB_COLORS.length] })
    return { data: rows, series: hasOther ? [...ids, OTHER] : ids, labels: lab, colors: col }
  }, [points, candidates, totals, grain, wsDir])

  const options = useMemo(
    () => [...candidates].sort((a, b) => b.total - a.total)
      .map((c) => workspaceOption(c.workspace_id, wsDir, fmtMoney(c.total))),
    [candidates, wsDir],
  )
  const segments = series.filter((x) => x !== OTHER).length
  const subtitle = selected.length
    ? selected.length > segments && segments > 0
      ? `${selected.length} selected · the ${segments} biggest shown, the rest in “All other workspaces”`
      : `${selected.length} selected`
    : `Top ${defaultCount} by cost`
  // The default top N start out ticked, so picking another workspace adds to them
  // rather than replacing them. Choosing the "Top N" row (an empty list) restores the default.
  const shown = selected.length ? selected : series.filter((s) => s !== OTHER)

  return (
    <Card>
      <CardHeader className="flex flex-row items-start justify-between gap-3 space-y-0">
        <div>
          <CardTitle className="text-base">{title}</CardTitle>
          <p className="text-xs text-gray-500 dark:text-gray-400 mt-0.5">
            {subtitle}{totals ? ' · each bar is the total, split by workspace' : ''}
          </p>
        </div>
        <WorkspaceSelect
          multiple
          values={shown}
          onChangeMulti={onSelect}
          options={options}
          allValue=""
          allLabel={`Top ${defaultCount} by cost`}
          placeholder="Choose workspaces"
          className="text-xs border border-gray-300 dark:border-gray-600 rounded-md px-2.5 py-1.5 bg-white dark:bg-gray-800 dark:text-gray-200"
        />
      </CardHeader>
      <CardContent>
        {data.length === 0 ? (
          <div className="text-center py-12 text-gray-400 dark:text-gray-500">{emptyText}</div>
        ) : (
          <StackedBarChart data={data} nameKey="label" series={series} colors={colors} seriesLabels={labels}
                           height={height} showTotals valueFormatter={(v) => fmtMoney(Number(v))}
                           tooltipFormatter={(v) => `$${Number(v).toLocaleString(undefined, { maximumFractionDigits: 2 })}`} />
        )}
      </CardContent>
    </Card>
  )
}

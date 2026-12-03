import { useMemo } from 'react'
import {
  LineChart, Line, XAxis, YAxis, CartesianGrid, Tooltip, Legend, ResponsiveContainer,
} from 'recharts'
import { Card, CardContent, CardHeader, CardTitle } from '@/components/ui/card'
import { LazyChart } from '@/components/charts/LazyChart'
import { WorkspaceSelect, workspaceOption, type WorkspaceDirMeta } from '@/components/WorkspaceSelect'
import { DB_AXIS_TEXT, DB_COLORS, DB_GRID } from '@/lib/brand'
import { useChartColor } from '@/lib/useChartColor'

/** One point: a workspace's cost on a day. */
export interface WorkspaceDailyPoint { date: string; workspace_id: string; cost: number }

/** A workspace the user can choose to plot, with its total over the window (sorts the list). */
export interface WorkspaceCandidate { workspace_id: string; total: number }

const fmtMoney = (v: number) =>
  v >= 1_000_000 ? `$${(v / 1_000_000).toFixed(1)}M` : v >= 1_000 ? `$${(v / 1_000).toFixed(1)}k` : `$${v.toFixed(v < 10 ? 2 : 0)}`

/**
 * Daily cost per workspace as one line each, with a picker for which workspaces to plot.
 * `selected` = [] means the default (the top `defaultCount` by cost, which the parent's
 * query returns when no workspaces are passed).
 */
export function WorkspaceTrendChart({
  title, points, candidates, selected, onSelect, wsDir, defaultCount = 5, height = 300, emptyText = 'No data',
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
}) {
  const cc = useChartColor()
  const { data, workspaces } = useMemo(() => {
    const byDate: Record<string, Record<string, number | string>> = {}
    const ids: string[] = []
    for (const p of points) {
      if (!p.date || !p.workspace_id) continue
      if (!ids.includes(p.workspace_id)) ids.push(p.workspace_id)
      byDate[p.date] = byDate[p.date] || { date: p.date }
      byDate[p.date][p.workspace_id] = Number(byDate[p.date][p.workspace_id] || 0) + Number(p.cost || 0)
    }
    // Legend / colour order follows the candidate ranking (biggest spender first).
    const rank = new Map(candidates.map((c, i) => [c.workspace_id, i]))
    ids.sort((a, b) => (rank.get(a) ?? 1e9) - (rank.get(b) ?? 1e9))
    return { data: Object.values(byDate).sort((a, b) => (String(a.date) > String(b.date) ? 1 : -1)), workspaces: ids }
  }, [points, candidates])

  const options = useMemo(
    () => [...candidates].sort((a, b) => b.total - a.total)
      .map((c) => workspaceOption(c.workspace_id, wsDir, fmtMoney(c.total))),
    [candidates, wsDir],
  )
  const subtitle = selected.length ? `${selected.length} selected` : `Top ${defaultCount} by cost`
  // The default top N start out ticked, so picking another workspace adds to them
  // rather than replacing them. Choosing the "Top N" row (an empty list) restores the default.
  const shown = selected.length ? selected : workspaces

  return (
    <Card>
      <CardHeader className="flex flex-row items-start justify-between gap-3 space-y-0">
        <div>
          <CardTitle className="text-base">{title}</CardTitle>
          <p className="text-xs text-gray-500 dark:text-gray-400 mt-0.5">{subtitle}</p>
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
          <LazyChart height={height}>
            <ResponsiveContainer width="100%" height={height}>
              <LineChart data={data}>
                <CartesianGrid strokeDasharray="3 3" stroke={DB_GRID} />
                <XAxis dataKey="date" tick={{ fontSize: 11, fill: DB_AXIS_TEXT }} tickFormatter={(v: string) => String(v).slice(5)} />
                <YAxis tick={{ fontSize: 11, fill: DB_AXIS_TEXT }} tickFormatter={(v: number) => fmtMoney(v)} />
                <Tooltip formatter={(v: number) => `$${Number(v).toFixed(2)}`} />
                <Legend wrapperStyle={{ fontSize: 12 }} />
                {workspaces.map((ws, i) => (
                  <Line key={ws} type="monotone" dataKey={ws} stroke={cc(DB_COLORS[i % DB_COLORS.length])}
                        strokeWidth={2} dot={false} name={workspaceOption(ws, wsDir).label} connectNulls />
                ))}
              </LineChart>
            </ResponsiveContainer>
          </LazyChart>
        )}
      </CardContent>
    </Card>
  )
}

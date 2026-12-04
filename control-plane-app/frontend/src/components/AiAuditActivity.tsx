import { useMemo, useState } from 'react'
import { Card, CardContent, CardHeader, CardTitle } from '@/components/ui/card'
import { Badge } from '@/components/ui/badge'
import { KpiCard } from '@/components/KpiCard'
import { StackedBarChart } from '@/components/charts/StackedBarChart'
import { TablePagination } from '@/components/TablePagination'
import { SortableHeader, useSort, sortRows } from '@/components/SortableTable'
import { TimeRangePicker } from '@/components/TimeRangePicker'
import { useAiAuditActivity } from '@/api/hooks'
import { BRAND, DB_COLORS } from '@/lib/brand'
import { bucketLabel, useTimeRange } from '@/lib/timeRange'

const MAX_DAYS = 90 // what the daily audit tables keep
const fmtCompact = (v: number) =>
  v >= 1e9 ? `${(v / 1e9).toFixed(1)}B` : v >= 1e6 ? `${(v / 1e6).toFixed(1)}M` : v >= 1e3 ? `${(v / 1e3).toFixed(1)}K` : String(Math.round(v || 0))

/** Friendlier names for the audit service_name values. */
const SERVICE_LABEL: Record<string, string> = {
  vectorSearch: 'Vector Search', mcpService: 'MCP', aibiGenie: 'Genie (AI/BI)', genieChat: 'Genie chat', genie: 'Genie',
  mlflowExperiment: 'MLflow experiments', mlflowTrace: 'MLflow traces', mlflowAcledArtifact: 'MLflow artifacts',
  modelRegistry: 'Model registry', agents: 'Agents', agentFramework: 'Agent framework', agentEvaluation: 'Agent evaluation',
  supervisorAgent: 'Supervisor agent', supervisor_agent: 'Supervisor agent', aiGateway: 'Unity Gateway',
  aiGatewaySkills: 'Unity Gateway skills', __other: 'Other services',
}
const label = (s: string) => SERVICE_LABEL[s] ?? s

/**
 * AI audit activity per day / week / month, stacked by AI service, with the per service ×
 * action totals for the same dates. From system.access.audit (AI services only).
 */
export function AiAuditActivity({ workspaceId }: { workspaceId?: string }) {
  const time = useTimeRange('ai-audit', { preset: 'last28', grain: 'day' }, MAX_DAYS)
  const ws = (workspaceId || '').split(',').filter((w) => w && w !== 'all')
  const { data, isLoading, isFetching } = useAiAuditActivity(
    { start: time.range.start, end: time.range.end, grain: time.range.grain }, ws)
  const { sort, toggle } = useSort<string>('events', 'desc')
  const [page, setPage] = useState(0)
  const [pageSize, setPageSize] = useState(15)

  const { rows, colors, labels } = useMemo(() => {
    const services = data?.services ?? []
    const col: Record<string, string> = {}
    const lab: Record<string, string> = {}
    services.forEach((s, i) => { col[s] = s === '__other' ? BRAND.grayLines : DB_COLORS[i % DB_COLORS.length]; lab[s] = label(s) })
    const r = (data?.trend ?? []).map((t) => ({ ...t, label: bucketLabel(t.period, time.range.grain) }))
    return { rows: r, colors: col, labels: lab }
  }, [data, time.range.grain])
  const actions = useMemo(() => sortRows(data?.actions ?? [], sort, (r: any, k) =>
    typeof r[k] === 'number' ? r[k] : String(r[k] ?? '').toLowerCase()), [data, sort])
  const k = data?.kpis

  return (
    <div className="space-y-4">
      <div className="flex flex-wrap items-center justify-between gap-3">
        <p className="text-sm text-gray-600 dark:text-gray-300 max-w-3xl">
          Governed audit events from <code>system.access.audit</code> for AI services: agents, MLflow, Genie, MCP,
          Vector Search, model registry and Unity Gateway.
          {isFetching && <span className="ml-2 text-[10px] text-gray-400">updating…</span>}
        </p>
        <TimeRangePicker state={time.state} onChange={time.setState} range={time.range} maxDays={MAX_DAYS}
          historyNote="AI audit activity is kept for 90 days." />
      </div>

      {isLoading && !data ? <div className="py-12 text-center text-gray-400">Loading…</div> : (
        <>
          <div className="grid grid-cols-2 sm:grid-cols-4 gap-3">
            <KpiCard title="Audited Events" value={fmtCompact(k?.events ?? 0)} />
            <KpiCard title="AI Services" value={k?.services ?? 0} format="number" />
            <KpiCard title="Errors" value={fmtCompact(k?.errors ?? 0)} />
            <KpiCard title="Error Rate" value={k?.error_rate == null ? '—' : `${k.error_rate}%`} />
          </div>

          <Card>
            <CardHeader>
              <CardTitle className="text-base">AI Activity per {time.range.grain}</CardTitle>
              <p className="text-[11px] text-gray-400 dark:text-gray-500">Audit events stacked by AI service (the 8 busiest; the rest under Other services). Each bar shows its total.</p>
            </CardHeader>
            <CardContent>
              {rows.length === 0 ? <div className="py-10 text-center text-xs text-gray-400">No AI audit activity in this range</div> : (
                <StackedBarChart data={rows} nameKey="label" series={data?.services ?? []} colors={colors} seriesLabels={labels}
                  height={300} showTotals valueFormatter={(v) => fmtCompact(Number(v))}
                  tooltipFormatter={(v) => Number(v).toLocaleString()} />
              )}
            </CardContent>
          </Card>

          <Card>
            <CardHeader>
              <CardTitle className="text-base">AI Activity by Service{data?.actions_by_workspace ? '' : ' & Action'}</CardTitle>
              <p className="text-[11px] text-gray-400 dark:text-gray-500">
                For the selected dates. Actors and workspaces are the most on any one day.
                {data?.actions_by_workspace && ' Per-action detail is account-wide, so with a workspace filter this lists services.'}
              </p>
            </CardHeader>
            <CardContent>
              <div className="overflow-x-auto">
                <table className="w-full text-sm">
                  <thead>
                    <tr className="text-left text-gray-500 dark:text-gray-400 border-b border-gray-100 dark:border-gray-700">
                      <SortableHeader label="Service" sortKey="service_name" current={sort} onToggle={toggle} />
                      {!data?.actions_by_workspace && <SortableHeader label="Action" sortKey="action_name" current={sort} onToggle={toggle} />}
                      <SortableHeader label="Events" sortKey="events" current={sort} onToggle={toggle} align="right" />
                      <SortableHeader label="Errors" sortKey="errors" current={sort} onToggle={toggle} align="right" />
                      <SortableHeader label="Actors" sortKey="peak_daily_actors" current={sort} onToggle={toggle} align="right" />
                      <SortableHeader label="Workspaces" sortKey="peak_daily_workspaces" current={sort} onToggle={toggle} align="right" />
                    </tr>
                  </thead>
                  <tbody>
                    {actions.slice(page * pageSize, (page + 1) * pageSize).map((r, i) => (
                      <tr key={`${r.service_name}|${r.action_name}|${i}`} className="border-b border-gray-50 dark:border-gray-800 last:border-0">
                        <td className="py-1.5"><Badge variant="default" className="text-xs">{label(r.service_name)}</Badge></td>
                        {!data?.actions_by_workspace && <td className="py-1.5 font-mono text-xs truncate max-w-[240px]" title={r.action_name ?? ''}>{r.action_name || '—'}</td>}
                        <td className="py-1.5 text-right tabular-nums">{r.events.toLocaleString()}</td>
                        <td className={`py-1.5 text-right tabular-nums ${r.errors ? 'text-red-600 dark:text-red-400' : ''}`}>{r.errors.toLocaleString()}</td>
                        <td className="py-1.5 text-right tabular-nums">{r.peak_daily_actors.toLocaleString()}</td>
                        <td className="py-1.5 text-right tabular-nums">{r.peak_daily_workspaces.toLocaleString()}</td>
                      </tr>
                    ))}
                  </tbody>
                </table>
              </div>
              <TablePagination page={page} totalItems={actions.length} pageSize={pageSize} onPageChange={setPage} onPageSizeChange={setPageSize} />
            </CardContent>
          </Card>
        </>
      )}
    </div>
  )
}

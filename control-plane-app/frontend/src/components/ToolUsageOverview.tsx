import { useMemo, useState } from 'react'
import { Card, CardContent, CardHeader, CardTitle } from '@/components/ui/card'
import { KpiCard } from '@/components/KpiCard'
import { LineChart } from '@/components/charts/LineChart'
import { TablePagination } from '@/components/TablePagination'
import { SortableHeader, useSort, sortRows } from '@/components/SortableTable'
import { TimeRangePicker } from '@/components/TimeRangePicker'
import { workspaceOption } from '@/components/WorkspaceSelect'
import { useToolUsageOverview, useWorkspaceDirectory } from '@/api/hooks'
import { DB_CHART } from '@/lib/brand'
import { useTimeRange } from '@/lib/timeRange'

const MAX_DAYS = 30 // what the MCP / index / Genie daily tables keep
const fmtInt = (v: number) => Math.round(v || 0).toLocaleString()
const fmtCompact = (v: number) =>
  v >= 1e9 ? `${(v / 1e9).toFixed(1)}B` : v >= 1e6 ? `${(v / 1e6).toFixed(1)}M` : v >= 1e3 ? `${(v / 1e3).toFixed(1)}K` : String(Math.round(v || 0))
const pct = (part: number, whole: number) => (whole ? `${((part / whole) * 100).toFixed(1)}%` : '—')

interface Col<T> { key: string; label: string; align?: 'right'; render: (r: T) => React.ReactNode }

function UsageTable<T extends Record<string, any>>({ title, subtitle, rows, cols, defaultSort, rowKey }: {
  title: string; subtitle?: string; rows: T[]; cols: Col<T>[]; defaultSort: string; rowKey: (r: T) => string
}) {
  const { sort, toggle } = useSort<string>(defaultSort, 'desc')
  const [page, setPage] = useState(0)
  const [pageSize, setPageSize] = useState(10)
  const sorted = useMemo(() => sortRows(rows, sort, (r: T, k) =>
    typeof r[k] === 'number' ? r[k] : String(r[k] ?? '').toLowerCase()), [rows, sort])
  return (
    <Card>
      <CardHeader>
        <CardTitle className="text-sm">{title}</CardTitle>
        {subtitle && <p className="text-[11px] text-gray-400 dark:text-gray-500">{subtitle}</p>}
      </CardHeader>
      <CardContent>
        {rows.length === 0 ? <div className="py-6 text-center text-xs text-gray-400">No activity in this range</div> : (
          <>
            <div className="overflow-x-auto">
              <table className="w-full text-sm">
                <thead className="border-b dark:border-gray-700">
                  <tr>{cols.map((c) => <SortableHeader key={c.key} label={c.label} sortKey={c.key} current={sort} onToggle={toggle} align={c.align} />)}</tr>
                </thead>
                <tbody>
                  {sorted.slice(page * pageSize, (page + 1) * pageSize).map((r) => (
                    <tr key={rowKey(r)} className="border-b border-gray-100 dark:border-gray-700/50">
                      {cols.map((c) => <td key={c.key} className={`py-1.5 px-2 ${c.align === 'right' ? 'text-right tabular-nums' : ''}`}>{c.render(r)}</td>)}
                    </tr>
                  ))}
                </tbody>
              </table>
            </div>
            <TablePagination page={page} totalItems={sorted.length} pageSize={pageSize} onPageChange={setPage} onPageSizeChange={setPageSize} />
          </>
        )}
      </CardContent>
    </Card>
  )
}

/**
 * Observability › Tool & Asset Usage: what agents and people call — MCP tools through Unity
 * Gateway, Vector Search indexes, Genie spaces — per day / week / month, plus span-level
 * tool calls from traces when traces carry them.
 */
export function ToolUsageOverview({ workspaceId }: { workspaceId?: string }) {
  const time = useTimeRange('tool-usage', { preset: 'last28', grain: 'day' }, MAX_DAYS)
  // 'all' is the page's "All Workspaces" value, not a workspace id.
  const ws = (workspaceId || '').split(',').filter((w) => w && w !== 'all')
  const { data, isLoading, isFetching } = useToolUsageOverview(
    { start: time.range.start, end: time.range.end, grain: time.range.grain }, ws)
  const { data: wsDir } = useWorkspaceDirectory()
  const k = data?.kpis
  const trend = useMemo(() => (data?.trend ?? []).map((t) => ({
    timestamp: `${t.period}T00:00:00`, value: t.mcp_calls, index_queries: t.index_queries, genie_messages: t.genie_messages,
  })), [data])

  return (
    <div className="space-y-6">
      <div className="flex flex-wrap items-center justify-between gap-3">
        <p className="text-sm text-gray-600 dark:text-gray-300 max-w-3xl">
          What agents and people call: MCP tools through Unity Gateway, Vector Search indexes and Genie spaces.
          {isFetching && <span className="ml-2 text-[10px] text-gray-400">updating…</span>}
        </p>
        <TimeRangePicker state={time.state} onChange={time.setState} range={time.range} maxDays={MAX_DAYS}
          historyNote="Tool, index and Genie activity is kept for 30 days." />
      </div>

      {isLoading && !data ? <div className="py-12 text-center text-gray-400">Loading…</div> : (
        <>
          <div className="grid grid-cols-2 md:grid-cols-6 gap-4">
            <KpiCard title="MCP Tool Calls" value={fmtCompact(k?.mcp_calls ?? 0)} />
            <KpiCard title="MCP Error Rate" value={pct(k?.mcp_errors ?? 0, k?.mcp_calls ?? 0)} />
            <KpiCard title="Tools Used" value={fmtInt(k?.mcp_tools ?? 0)} />
            <KpiCard title="Index Queries" value={fmtCompact(k?.index_queries ?? 0)} />
            <KpiCard title="Indexes Queried" value={fmtInt(k?.indexes ?? 0)} />
            <KpiCard title="Genie Messages" value={fmtCompact(k?.genie_messages ?? 0)} />
          </div>

          <Card>
            <CardHeader>
              <CardTitle className="text-sm">Activity per {time.range.grain}</CardTitle>
              <p className="text-[11px] text-gray-400 dark:text-gray-500">MCP tool calls (tools/call), Vector Search queries and Genie messages.</p>
            </CardHeader>
            <CardContent>
              <LineChart data={trend} name="MCP tool calls" color={DB_CHART.primary}
                series={{ index_queries: 'Index queries', genie_messages: 'Genie messages' }}
                height={240} valueFormatter={(v) => fmtCompact(Number(v))} />
            </CardContent>
          </Card>

          <UsageTable title="MCP Tools" subtitle="tools/call requests through Unity Gateway MCP services (list / initialize calls aren’t counted). Users = the most on any one day."
            rows={data?.mcp_tools ?? []} defaultSort="calls" rowKey={(r) => `${r.service_name}|${r.tool_name}`}
            cols={[
              { key: 'service_name', label: 'Service', render: (r) => <span className="font-mono text-xs truncate block max-w-[280px]" title={r.service_name}>{r.service_name}</span> },
              { key: 'tool_name', label: 'Tool', render: (r) => r.tool_name
                ? <span className="font-mono text-xs">{r.tool_name}</span>
                : <span className="text-xs text-gray-400">other methods (list, initialize…)</span> },
              { key: 'calls', label: 'Calls', align: 'right', render: (r) => fmtInt(r.calls) },
              { key: 'errors', label: 'Errors', align: 'right', render: (r) => r.errors ? `${fmtInt(r.errors)} (${pct(r.errors, r.calls)})` : '0' },
              { key: 'avg_latency_ms', label: 'Avg latency', align: 'right', render: (r) => r.avg_latency_ms == null ? '—' : `${fmtInt(r.avg_latency_ms)} ms` },
              { key: 'peak_daily_users', label: 'Users', align: 'right', render: (r) => fmtInt(r.peak_daily_users) },
            ]} />

          <div className="grid grid-cols-1 xl:grid-cols-2 gap-6">
            <UsageTable title="Vector Search Indexes" subtitle="Queries and scans from the audit log. Callers = the most on any one day."
              rows={data?.indexes ?? []} defaultSort="queries" rowKey={(r) => r.index_name}
              cols={[
                { key: 'index_name', label: 'Index', render: (r) => <span className="font-mono text-xs truncate block max-w-[260px]" title={r.index_name}>{r.index_name}</span> },
                { key: 'queries', label: 'Queries', align: 'right', render: (r) => fmtInt(r.queries) },
                { key: 'errors', label: 'Errors', align: 'right', render: (r) => r.errors ? `${fmtInt(r.errors)} (${pct(r.errors, r.queries)})` : '0' },
                { key: 'peak_daily_callers', label: 'Callers', align: 'right', render: (r) => fmtInt(r.peak_daily_callers) },
              ]} />
            <UsageTable title="Genie Spaces" subtitle="Messages asked in each space (audit log). Users = the most on any one day."
              rows={data?.genie_spaces ?? []} defaultSort="messages" rowKey={(r) => r.space_id}
              cols={[
                { key: 'name', label: 'Space', render: (r) => (
                  <span className="truncate block max-w-[240px]" title={r.space_id}>
                    {r.name || <span className="font-mono text-xs">{r.space_id}</span>}
                    {r.workspace_id && <span className="block text-[10px] text-gray-400">{workspaceOption(r.workspace_id, wsDir).label}</span>}
                  </span>) },
                { key: 'messages', label: 'Messages', align: 'right', render: (r) => fmtInt(r.messages) },
                { key: 'new_conversations', label: 'New chats', align: 'right', render: (r) => fmtInt(r.new_conversations) },
                { key: 'peak_daily_users', label: 'Users', align: 'right', render: (r) => fmtInt(r.peak_daily_users) },
              ]} />
          </div>

          {(data?.traced_tools ?? []).length > 0 && (
            <UsageTable title="Tool Calls in Traces" subtitle="TOOL and RETRIEVER spans in MLflow traces stored in Unity Catalog."
              rows={data!.traced_tools} defaultSort="call_count" rowKey={(r) => `${r.experiment_id}|${r.asset_name ?? r.tool_name}`}
              cols={[
                { key: 'asset_name', label: 'Tool / asset', render: (r) => <span className="font-mono text-xs">{r.asset_name ?? r.tool_name}</span> },
                { key: 'span_type', label: 'Type', render: (r) => r.span_type ?? r.asset_type ?? '—' },
                { key: 'call_count', label: 'Calls', align: 'right', render: (r) => fmtInt(r.call_count) },
              ]} />
          )}
        </>
      )}
    </div>
  )
}

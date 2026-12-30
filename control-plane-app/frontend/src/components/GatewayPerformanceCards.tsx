/**
 * AI Gateway › Performance: health over time, status codes and MCP server health (P3).
 * Every chart and table follows the page's date range and grain (clamped to the 30 days
 * the usage data keeps); the backend buckets the trends by grain.
 */
import { useMemo, useState } from 'react'
import { Activity, AlertTriangle, ListChecks, Server } from 'lucide-react'
import { Card, CardContent, CardHeader, CardTitle } from '@/components/ui/card'
import { KpiCard } from '@/components/KpiCard'
import { LineChart } from '@/components/charts/LineChart'
import { StackedBarChart } from '@/components/charts/StackedBarChart'
import { SortablePagedTable, type Column } from '@/components/SortablePagedTable'
import { SnapshotNote, rangeText, servedRange } from '@/components/RangeClampNote'
import {
  useMcpHealth, usePerformanceTrend, useStatusCodes,
  type McpServiceHealth, type StatusBreakdownRow, type StatusClassKey,
} from '@/api/hooks'
import { bucketLabel, type Grain } from '@/lib/timeRange'
import { formatNumber } from '@/lib/utils'

type GwRange = { start: string; end: string; days: number }
interface P { range: GwRange; grain: Grain }

/* ── shared bits ───────────────────────────────────────────────── */

const num = (v: number | null | undefined) => (v == null ? '—' : formatNumber(Number(v)))
const pct = (v: number | null | undefined) => (v == null ? '—' : `${Number(v).toFixed(v < 10 ? 2 : 1)}%`)
const ms = (v: number | null | undefined) =>
  v == null ? '—' : v >= 10_000 ? `${(v / 1000).toFixed(1)} s` : v >= 1000 ? `${(v / 1000).toFixed(2)} s` : `${Math.round(v)} ms`
const PCT_FMT = (v: any) => `${Number(v).toFixed(1)}%`
const MS_FMT = (v: any) => ms(Number(v))

/** Error-rate colour: ≥ 10% red, ≥ 2% amber, else neutral. */
function errClass(rate: number | null | undefined) {
  if (rate == null) return ''
  if (rate >= 10) return 'text-red-600 dark:text-red-400 font-medium'
  if (rate >= 2) return 'text-amber-600 dark:text-amber-400'
  return ''
}

const Muted = ({ children }: { children: React.ReactNode }) => (
  <div className="py-10 text-center text-sm text-gray-400 dark:text-gray-500">{children}</div>
)

/** Loading / restricted / not-synced / empty states shared by the three cards. */
function StateGate({ isLoading, data, empty, children }: {
  isLoading: boolean; data?: { restricted?: boolean; available?: boolean; note?: string | null }
  empty: boolean; children: React.ReactNode
}) {
  if (isLoading && !data) return <Muted>Loading…</Muted>
  if (data?.restricted)
    return <Muted>This view is account-wide, so it's only shown to account admins (or when the app's access mode is <em>open</em>).</Muted>
  if (data && data.available === false)
    return <Muted>{data.note || 'This data fills in after the next discovery run.'}</Muted>
  if (empty) return <Muted>No traffic in this date range.</Muted>
  return <>{children}</>
}

function Subtitle({ range, served, children }: { range: GwRange; served?: any; children?: React.ReactNode }) {
  return (
    <p className="text-[11px] text-gray-400 dark:text-gray-500">
      {rangeText(servedRange(range, served))}.{children ? <> {children}</> : null}<SnapshotNote served={served} />
    </p>
  )
}

const PERCENTILE_NOTE = 'Percentiles over several days are request-weighted daily values.'

/* ── 1. Health over time ───────────────────────────────────────── */

export function PerformanceHealthCard({ range, grain }: P) {
  const [model, setModel] = useState('')
  const { data, isLoading } = usePerformanceTrend({ ...range, grain }, model || undefined)
  const trend = data?.trend ?? []
  const rows = useMemo(() => trend.map((t) => ({
    timestamp: t.period,
    value: t.error_rate ?? null, throttle: t.throttle_rate ?? null,
    p50: t.p50_latency_ms, p95: t.p95_latency_ms,
    ttfb50: t.p50_ttfb_ms, ttfb95: t.p95_ttfb_ms,
  })), [trend])
  const latency = useMemo(() => rows.map((r) => ({ timestamp: r.timestamp, value: r.p50 as any, p95: r.p95 })), [rows])
  const ttfb = useMemo(() => rows.map((r) => ({ timestamp: r.timestamp, value: r.ttfb50 as any, p95: r.ttfb95 })), [rows])
  // Keep the picked model listed even if it drops out of the new range's top 15, so the
  // picker always names what the charts are filtered to.
  const top = data?.models ?? []
  const models = model && !top.some((m) => m.model === model) ? [...top, { model, requests: 0 }] : top

  return (
    <Card>
      <CardHeader>
        <div className="flex flex-wrap items-start justify-between gap-3">
          <div>
            <CardTitle className="text-base flex items-center gap-2"><Activity className="w-4 h-4 text-db-red" /> Health Over Time</CardTitle>
            <Subtitle range={range} served={data?.window}>
              Error and 429 rate, latency and time to first byte (streaming responses) per {grain}.
              {data?.percentile_method && ` ${PERCENTILE_NOTE}`}
            </Subtitle>
          </div>
          <select value={model} onChange={(e) => setModel(e.target.value)} aria-label="Model"
            className="text-sm border border-gray-300 dark:border-gray-600 rounded-lg px-2 py-1.5 bg-white dark:bg-gray-800 dark:text-gray-200 max-w-[260px]">
            <option value="">All models</option>
            {models.map((m) => <option key={m.model} value={m.model}>{m.model}{m.requests ? ` (${formatNumber(m.requests)})` : ' (not in top 15)'}</option>)}
          </select>
        </div>
      </CardHeader>
      <CardContent>
        <StateGate isLoading={isLoading} data={data} empty={rows.length === 0}>
          <div className="grid grid-cols-1 lg:grid-cols-3 gap-6">
            <div>
              <h4 className="text-xs font-medium text-gray-500 dark:text-gray-400 mb-1">Error rate and 429 rate</h4>
              <LineChart data={rows as any} name="Error rate" series={{ throttle: '429 rate' }} grain={grain}
                height={220} valueFormatter={PCT_FMT} />
            </div>
            <div>
              <h4 className="text-xs font-medium text-gray-500 dark:text-gray-400 mb-1">Latency</h4>
              <LineChart data={latency} name="p50" series={{ p95: 'p95' }} grain={grain} height={220} valueFormatter={MS_FMT} />
            </div>
            <div>
              <h4 className="text-xs font-medium text-gray-500 dark:text-gray-400 mb-1">Time to first byte (streaming)</h4>
              <LineChart data={ttfb} name="p50" series={{ p95: 'p95' }} grain={grain} height={220} valueFormatter={MS_FMT} />
            </div>
          </div>
        </StateGate>
      </CardContent>
    </Card>
  )
}

/* ── 2. Status codes ───────────────────────────────────────────── */

const CLASS_ORDER: StatusClassKey[] = ['ok', 'bad_request', 'auth', 'not_found', 'rate_limited', 'client_other', 'server', 'other']
const CLASS_LABELS: Record<StatusClassKey, string> = {
  ok: '2xx OK', bad_request: '400 Bad request', auth: '401/403 Auth', not_found: '404 Not found',
  rate_limited: '429 Rate-limited', client_other: 'Other 4xx', server: '5xx Server', other: 'Other',
}
/** Semantic: OK green, client errors amber shades, 429 orange, server red, other gray. */
const CLASS_COLORS: Record<StatusClassKey, string> = {
  ok: '#5BA672', bad_request: '#F2C14E', auth: '#E0A33B', not_found: '#D8B56A',
  rate_limited: '#EF7D22', client_other: '#C99A2E', server: '#D64545', other: '#9AA3A9',
}
const SERVICE_TYPES = [
  { id: '', label: 'All' }, { id: 'MODEL_SERVICE', label: 'Model' },
  { id: 'MCP_SERVICE', label: 'MCP' }, { id: 'MODEL_PROVIDER_SERVICE', label: 'Provider' },
]
const TYPE_LABELS: Record<string, string> = { MODEL_SERVICE: 'Model', MCP_SERVICE: 'MCP', MODEL_PROVIDER_SERVICE: 'Provider', AGENT_SERVICE: 'Agent', '': 'Unlabelled' }

function classColumns<T extends StatusBreakdownRow>(keys: StatusClassKey[], labels: Record<string, string>): Column<T>[] {
  return keys.map((k) => ({
    key: `c_${k}`, label: labels[k] ?? k, align: 'right' as const,
    sortValue: (r: T) => Number(r.by_class?.[k] ?? 0),
    render: (r: T) => {
      const v = Number(r.by_class?.[k] ?? 0)
      return v ? formatNumber(v) : <span className="text-gray-300 dark:text-gray-600">0</span>
    },
  }))
}

export function StatusCodesCard({ range, grain }: P) {
  const [serviceType, setServiceType] = useState('')
  const [view, setView] = useState<'model' | 'service'>('model')
  const { data, isLoading } = useStatusCodes({ ...range, grain }, serviceType || undefined)

  const labels = useMemo(() => {
    const l: Record<string, string> = { ...CLASS_LABELS }
    ;(data?.classes ?? []).forEach((c) => { l[c.key] = c.label })
    return l
  }, [data?.classes])
  // Only classes that occur in range (no empty legend entries), in the fixed order.
  const present = useMemo(() => CLASS_ORDER.filter((k) =>
    Number(data?.totals?.by_class?.[k] ?? 0) > 0 || (data?.trend ?? []).some((t) => Number(t[k] ?? 0) > 0)), [data])
  const chartRows = useMemo(() => (data?.trend ?? []).map((t) => {
    const row: Record<string, any> = { period: bucketLabel(String(t.period), grain) }
    present.forEach((k) => { row[k] = Number(t[k] ?? 0) })
    return row
  }), [data?.trend, present, grain])

  const total = data?.totals?.requests ?? 0
  // Same definition as the backend and the per-row error %: status >= 400 (not "everything but 2xx").
  const errorRate = (data?.totals as any)?.error_rate as number | undefined
  const byModel = useMemo(() => data?.by_model ?? [], [data?.by_model])
  const byService = useMemo(() => data?.by_service ?? [], [data?.by_service])
  const cls = useMemo(() => present.filter((k) => k !== 'ok'), [present])

  const modelCols: Column<StatusBreakdownRow & { model: string }>[] = useMemo(() => [
    { key: 'model', label: 'Model', className: 'font-mono text-xs max-w-[280px] truncate', render: (r) => r.model || '—' },
    { key: 'requests', label: 'Requests', align: 'right', render: (r) => formatNumber(r.requests) },
    { key: 'error_rate', label: 'Error %', align: 'right', className: (r) => errClass(r.error_rate), render: (r) => pct(r.error_rate) },
    ...classColumns<StatusBreakdownRow & { model: string }>(cls, labels),
  ], [cls, labels])
  const serviceCols: Column<StatusBreakdownRow & { service_name: string; service_type: string }>[] = useMemo(() => [
    { key: 'service_name', label: 'Service', className: 'font-mono text-xs max-w-[280px] truncate', render: (r) => r.service_name || '—' },
    { key: 'service_type', label: 'Type', render: (r) => TYPE_LABELS[r.service_type] ?? r.service_type },
    { key: 'requests', label: 'Requests', align: 'right', render: (r) => formatNumber(r.requests) },
    { key: 'error_rate', label: 'Error %', align: 'right', className: (r) => errClass(r.error_rate), render: (r) => pct(r.error_rate) },
    ...classColumns<StatusBreakdownRow & { service_name: string; service_type: string }>(cls, labels),
  ], [cls, labels])

  return (
    <Card>
      <CardHeader>
        <div className="flex flex-wrap items-start justify-between gap-3">
          <div>
            <CardTitle className="text-base flex items-center gap-2"><ListChecks className="w-4 h-4 text-db-red" /> Status Codes</CardTitle>
            <Subtitle range={range} served={data?.window}>
              Unity Gateway responses by HTTP status class per {grain}; error % is every 4xx / 5xx response.
            </Subtitle>
          </div>
          <div className="flex rounded-md border border-gray-200 dark:border-gray-700 overflow-hidden text-xs" role="group" aria-label="Service type">
            {SERVICE_TYPES.map((t) => (
              <button key={t.id} type="button" aria-pressed={serviceType === t.id} onClick={() => setServiceType(t.id)}
                className={`px-2.5 py-1.5 ${serviceType === t.id ? 'bg-gray-900 text-white dark:bg-gray-100 dark:text-gray-900' : 'text-gray-600 dark:text-gray-300 hover:bg-gray-50 dark:hover:bg-gray-800'}`}>
                {t.label}
              </button>
            ))}
          </div>
        </div>
      </CardHeader>
      <CardContent className="space-y-6">
        <StateGate isLoading={isLoading} data={data} empty={total === 0 && chartRows.length === 0}>
          <div className="grid grid-cols-1 lg:grid-cols-3 gap-6">
            <div className="lg:col-span-2">
              <StackedBarChart data={chartRows} nameKey="period" series={present} colors={CLASS_COLORS}
                seriesLabels={labels} height={280} valueFormatter={(v) => formatNumber(Number(v))} />
            </div>
            <div>
              <div className="grid grid-cols-2 gap-3 mb-4">
                <KpiCard title="Requests" value={total} />
                <KpiCard title="Error Rate (4xx/5xx)" value={total && errorRate != null ? `${Number(errorRate).toFixed(2)}%` : '—'} />
              </div>
              <h4 className="text-xs font-medium text-gray-500 dark:text-gray-400 mb-2">Top status codes</h4>
              <ul className="space-y-1.5">
                {(data?.top_codes ?? []).slice(0, 8).map((c) => (
                  <li key={String(c.status_code)} className="flex items-center justify-between text-sm">
                    <span className="font-mono">{c.status_code}</span>
                    <span className="tabular-nums text-gray-600 dark:text-gray-300">
                      {formatNumber(c.requests)} <span className="text-xs text-gray-400">({pct(c.share)})</span>
                    </span>
                  </li>
                ))}
              </ul>
            </div>
          </div>

          <div>
            <div className="flex gap-1 border-b border-gray-200 dark:border-gray-700 mb-3">
              {(['model', 'service'] as const).map((v) => (
                <button key={v} type="button" onClick={() => setView(v)}
                  className={`px-3 py-2 text-sm font-medium border-b-2 -mb-px ${view === v ? 'border-red-500 text-red-600 dark:text-red-400' : 'border-transparent text-gray-500 hover:text-gray-700 dark:text-gray-400'}`}>
                  {v === 'model' ? 'By model' : 'By service'}
                </button>
              ))}
            </div>
            {view === 'model' ? (
              <SortablePagedTable rows={byModel} columns={modelCols} defaultSort="requests" rowKey={(r) => r.model || '(none)'}
                search={(r) => r.model} searchPlaceholder="Search models…" empty="No model traffic in this date range." />
            ) : (
              <SortablePagedTable rows={byService} columns={serviceCols} defaultSort="requests"
                rowKey={(r) => `${r.service_type}/${r.service_name}`}
                search={(r) => r.service_name} searchPlaceholder="Search services…"
                filter={{ value: (r) => r.service_type, labels: TYPE_LABELS }} empty="No service traffic in this date range." />
            )}
          </div>
        </StateGate>
      </CardContent>
    </Card>
  )
}

/* ── 3. MCP server health ──────────────────────────────────────── */

export function McpHealthCard({ range, grain }: P) {
  const { data, isLoading } = useMcpHealth({ ...range, grain })
  const k = data?.kpis
  const services = useMemo(() => data?.services ?? [], [data?.services])
  const hot = services.filter((s) => (s.error_rate ?? 0) >= 10).length

  // Error rate per period for the top 5 services: one line each.
  const { rows: trendRows, names } = useMemo(() => {
    const st = data?.service_trend ?? []
    // Ordered by requests (services is sorted that way), so the busiest server gets the first colour.
    const inTrend = new Set(st.map((r) => r.service_name))
    const names = (data?.services ?? []).map((s) => s.service_name).filter((n) => inTrend.has(n)).slice(0, 5)
    const by: Record<string, Record<string, any>> = {}
    st.forEach((r) => {
      const row = (by[r.period] ??= { timestamp: r.period })
      row[`s${names.indexOf(r.service_name)}`] = r.error_rate
    })
    return { rows: Object.values(by).sort((a, b) => String(a.timestamp).localeCompare(String(b.timestamp))), names }
  }, [data?.service_trend, data?.services])

  const columns: Column<McpServiceHealth>[] = useMemo(() => [
    { key: 'service_name', label: 'MCP server', className: 'font-mono text-xs max-w-[300px] truncate',
      render: (s) => (
        <span className="inline-flex items-center gap-1.5">
          {(s.error_rate ?? 0) >= 10 && <AlertTriangle className="w-3.5 h-3.5 text-red-500 flex-shrink-0" aria-label="High error rate" />}
          {s.service_name}
        </span>
      ) },
    { key: 'requests', label: 'Requests', align: 'right', render: (s) => formatNumber(s.requests) },
    { key: 'error_rate', label: 'Error %', align: 'right', className: (s) => errClass(s.error_rate), render: (s) => pct(s.error_rate) },
    { key: 'error_count', label: 'Errors', align: 'right', render: (s) => num(s.error_count) },
    { key: 'p50_latency_ms', label: 'p50', align: 'right', render: (s) => ms(s.p50_latency_ms) },
    { key: 'p95_latency_ms', label: 'p95', align: 'right', render: (s) => ms(s.p95_latency_ms) },
    { key: 'throttled_count', label: '429s', align: 'right', render: (s) => num(s.throttled_count) },
    { key: 'last_seen', label: 'Last seen', className: 'text-xs text-gray-500 whitespace-nowrap',
      render: (s) => (s.last_seen ? String(s.last_seen).slice(0, 16).replace('T', ' ') : '—') },
  ], [])

  return (
    <section className="space-y-3">
      <h3 className="text-sm font-semibold text-gray-700 dark:text-gray-200 flex items-center gap-2">
        <Server className="w-4 h-4 text-db-red" /> MCP servers
      </h3>
      <Card>
        <CardHeader>
          <CardTitle className="text-base">MCP Server Health</CardTitle>
          <Subtitle range={range} served={data?.window}>
            Calls to MCP services through Unity Gateway: error rate (4xx / 5xx), latency and rate limits per server.
            {hot > 0 && <span className="text-red-600 dark:text-red-400"> {hot} server{hot === 1 ? '' : 's'} at ≥ 10% errors.</span>}
            {data?.percentile_method && ` ${PERCENTILE_NOTE}`}
          </Subtitle>
        </CardHeader>
        <CardContent className="space-y-6">
          <StateGate isLoading={isLoading} data={data} empty={!k || !k.requests}>
            <div className="grid grid-cols-2 md:grid-cols-5 gap-3">
              <KpiCard title="MCP Servers" value={k?.services ?? 0} />
              <KpiCard title="Requests" value={k?.requests ?? 0} />
              <KpiCard title="Error Rate" value={pct(k?.error_rate)} />
              <KpiCard title="p50 Latency" value={ms(k?.p50_latency_ms)} />
              <KpiCard title="p95 Latency" value={ms(k?.p95_latency_ms)} />
            </div>
            {names.length > 0 && (
              <div>
                <h4 className="text-xs font-medium text-gray-500 dark:text-gray-400 mb-1">Error rate, top {names.length} servers by requests</h4>
                <LineChart data={trendRows as any} dataKey="s0" name={names[0]}
                  series={Object.fromEntries(names.slice(1).map((n, i) => [`s${i + 1}`, n]))}
                  grain={grain} height={240} valueFormatter={PCT_FMT} />
              </div>
            )}
            <SortablePagedTable rows={services} columns={columns} defaultSort="requests" rowKey={(s) => s.service_name}
              search={(s) => s.service_name} searchPlaceholder="Search MCP servers…"
              empty="No MCP traffic in this date range."
              expand={(s) => (
                <div className="px-6 py-3 text-sm">
                  {s.top_errors == null ? (
                    <span className="text-gray-400 dark:text-gray-500">
                      {s.error_count > 0
                        ? `${formatNumber(s.error_count)} error responses; the per-status-code breakdown isn't synced yet (fills in after the next discovery run).`
                        : 'No error responses in this date range.'}
                    </span>
                  ) : s.top_errors.length === 0 ? (
                    <span className="text-gray-400 dark:text-gray-500">No error responses in this date range.</span>
                  ) : (
                    <div>
                      <div className="text-xs font-medium text-gray-500 dark:text-gray-400 mb-1.5">Top error status codes</div>
                      <div className="flex flex-wrap gap-2">
                        {(s.top_errors ?? []).map((e) => (
                          <span key={String(e.status_code)}
                            className="inline-flex items-center gap-1.5 rounded-md border border-gray-200 dark:border-gray-700 px-2 py-1 text-xs">
                            <span className="font-mono font-medium">{e.status_code}</span>
                            <span className="tabular-nums text-gray-500 dark:text-gray-400">{formatNumber(e.requests)}</span>
                          </span>
                        ))}
                      </div>
                    </div>
                  )}
                </div>
              )} />
          </StateGate>
        </CardContent>
      </Card>
    </section>
  )
}

import { useMemo } from 'react'
import { Info } from 'lucide-react'
import { Card, CardContent, CardHeader, CardTitle } from '@/components/ui/card'
import { KpiCard } from '@/components/KpiCard'
import { StackedBarChart } from '@/components/charts/StackedBarChart'
import { LineChart } from '@/components/charts/LineChart'
import { SortablePagedTable, type Column } from '@/components/SortablePagedTable'
import {
  useAiFunctions, useBudgetDenials, useIdentityDelegation, useUsersBySource,
  type AiFunctions, type AiFunctionRow, type RangeParams,
} from '@/api/hooks'
import { bucketLabel, rollupByGrain, rollupTimestamps, type Grain } from '@/lib/timeRange'
import { BRAND, DB_CHART } from '@/lib/brand'
import { useChartColor } from '@/lib/useChartColor'

const fmtCompact = (v: number) =>
  v >= 1e9 ? `${(v / 1e9).toFixed(1)}B` : v >= 1e6 ? `${(v / 1e6).toFixed(1)}M` : v >= 1e3 ? `${(v / 1e3).toFixed(1)}K` : String(Math.round(v))
const fmtUsd = (v: number) => (v >= 1000 ? `$${(v / 1000).toFixed(1)}k` : v >= 10 ? `$${v.toFixed(0)}` : `$${v.toFixed(2)}`)
const fmtMs = (v: number | null) => (v === null ? '—' : v >= 10_000 ? `${(v / 1000).toFixed(0)} s` : v >= 1000 ? `${(v / 1000).toFixed(1)} s` : `${v} ms`)
const fmtPct = (v: number | null | undefined, d = 1) => (v === null || v === undefined ? '—' : `${v.toFixed(d)}%`)
const fmtWhen = (v: string | null) => (v ? v.slice(0, 16).replace('T', ' ') : '—')

/** ai_classify → "ai_classify": the SQL name people write. */
const fnLabel = (s: string) => s.toLowerCase()
/** Calling-source enum → readable label. */
const SOURCE_LABELS: Record<string, string> = {
  EXTERNAL_CLIENT: 'External client (SDK / API / IDE)', DATABRICKS_APPS: 'Databricks Apps', GENIE_CODE: 'Genie Code',
  GENIE_ONE: 'Genie', GENIE_AGENT: 'Genie agent', AI_PLAYGROUND: 'AI Playground', GUARDRAIL: 'Guardrail judge',
  SAFEGUARD_CLASSIFIER: 'Safeguard classifier', MANAGED_AGENT: 'Managed agent', ROUTER: 'Smart router',
  UNITY_GATEWAY_UI: 'Unity Gateway UI', UNKNOWN: 'Unknown',
}
const sourceLabel = (s: string | null) =>
  !s ? '—' : SOURCE_LABELS[s] ?? (s.startsWith('AI_') ? `${fnLabel(s)} (AI Function)` : s)
const CONTEXT_LABELS: Record<string, string> = {
  PIPELINE: 'Pipeline', JOB: 'Job', SQL_WAREHOUSE: 'SQL warehouse', NOTEBOOK: 'Notebook',
  CLUSTER: 'Cluster (interactive)', OTHER: 'Not reported',
}
const PALETTE = [BRAND.navy800, BRAND.lava600, BRAND.green600, BRAND.yellow600, BRAND.maroon500, BRAND.navy500,
  BRAND.yellow800, BRAND.maroon300]

function Note({ children }: { children: React.ReactNode }) {
  return (
    <p className="text-[11px] text-gray-500 dark:text-gray-400 flex items-start gap-1.5 max-w-5xl">
      <Info className="w-3.5 h-3.5 mt-0.5 flex-shrink-0 text-gray-400" />
      <span>{children}</span>
    </p>
  )
}
const Empty = ({ children }: { children: React.ReactNode }) => (
  <div className="py-8 text-center text-sm text-gray-400 dark:text-gray-500">{children}</div>
)

/* ── AI Functions tab ─────────────────────────────────────────────────────── */

/**
 * Unity Gateway › AI Functions: ai_classify, ai_extract, ai_parse_document, ai_query, …
 * from system.ai_gateway.usage (calls, failures, latency, pages parsed, callers) plus the
 * billed AI_FUNCTIONS spend from system.billing.usage.
 */
export function AiFunctionsTab({ range, grain }: { range: RangeParams; grain: Grain }) {
  const { data, isLoading } = useAiFunctions(range)
  if (isLoading) return <div className="py-12 text-center text-gray-400 dark:text-gray-500">Loading…</div>
  if (!data || (!data.totals.requests && !data.totals.billed_usd)) {
    return (
      <Card><CardContent>
        <Empty>No AI Function calls in this date range{data?.scoped ? ' for the workspaces you administer' : ''}.</Empty>
      </CardContent></Card>
    )
  }
  const t = data.totals
  return (
    <div className="space-y-6">
      <div className="space-y-2">
        <div className="grid grid-cols-2 md:grid-cols-5 gap-4">
          <KpiCard title="AI Function Calls" value={fmtCompact(t.requests)} />
          <KpiCard title="Failed Calls" value={`${fmtCompact(t.errors)} · ${fmtPct(t.error_rate_pct, 2)}`} />
          <KpiCard title="Pages Parsed" value={t.pages_ok ? `${fmtCompact(t.pages_ok)}${t.pages_failed ? ` · ${fmtCompact(t.pages_failed)} failed` : ''}` : '—'} />
          <KpiCard title="Billed Spend" value={fmtUsd(t.billed_usd)} />
          <KpiCard title={`Callers · ${t.functions} functions`} value={t.users.toLocaleString()} />
        </div>
        <Note>
          Calls and latency from <code>system.ai_gateway.usage</code> (rows whose source is an AI Function). Billed spend is
          list price from <code>system.billing.usage</code> where the billing product is AI_FUNCTIONS; <code>ai_query</code>{' '}
          on a serving endpoint bills as that endpoint’s model, so it shows no spend here. Billing lags usage by a few hours.
        </Note>
      </div>
      <div className="grid grid-cols-1 xl:grid-cols-3 gap-6">
        <div className="xl:col-span-2"><AiFunctionTrend data={data} grain={grain} /></div>
        <AiFunctionContexts data={data} />
      </div>
      <AiFunctionTable data={data} />
      <AiFunctionCallers data={data} />
    </div>
  )
}

function AiFunctionTrend({ data, grain }: { data: AiFunctions; grain: Grain }) {
  const cc = useChartColor()
  const { rows, series, colors } = useMemo(() => {
    const fns = [...new Set(data.daily.map((d) => d.function_name))]
    const byDay: Record<string, Record<string, any>> = {}
    data.daily.forEach((d) => {
      const r = (byDay[d.usage_date] ??= { date: d.usage_date })
      r[fnLabel(d.function_name)] = (r[fnLabel(d.function_name)] ?? 0) + d.requests
    })
    const daily = Object.values(byDay).sort((a, b) => a.date.localeCompare(b.date)) as Array<{ date: string }>
    const rolled = rollupByGrain(daily, grain).map((r: any) => ({ ...r, period: bucketLabel(r.date, grain) }))
    const s = fns.map(fnLabel)
    return { rows: rolled, series: s, colors: Object.fromEntries(s.map((f, i) => [f, cc(PALETTE[i % PALETTE.length])])) }
  }, [data.daily, grain, cc])
  return (
    <Card>
      <CardHeader>
        <CardTitle className="text-sm">Calls per {grain === 'month' ? 'Month' : grain === 'week' ? 'Week' : 'Day'} (top 8 functions)</CardTitle>
      </CardHeader>
      <CardContent>
        <StackedBarChart data={rows} nameKey="period" series={series} colors={colors} height={260}
          valueFormatter={(v) => fmtCompact(Number(v))} />
      </CardContent>
    </Card>
  )
}

function AiFunctionTable({ data }: { data: AiFunctions }) {
  const anyPages = data.by_function.some((r) => r.pages_ok || r.pages_failed)
  const cols: Column<AiFunctionRow>[] = [
    { key: 'function_name', label: 'Function', className: 'font-mono text-xs', render: (r) => fnLabel(r.function_name) },
    { key: 'requests', label: 'Calls', align: 'right', render: (r) => (r.requests ? fmtCompact(r.requests) : '—') },
    { key: 'errors', label: 'Failed', align: 'right', render: (r) => (r.errors ? fmtCompact(r.errors) : '—') },
    { key: 'error_rate_pct', label: 'Failure rate', align: 'right', render: (r) => (
      <span className={(r.error_rate_pct ?? 0) >= 5 ? 'text-red-600 font-semibold' : (r.error_rate_pct ?? 0) >= 1 ? 'text-amber-600' : ''}>
        {r.requests ? fmtPct(r.error_rate_pct, 2) : '—'}
      </span>) },
    { key: 'avg_latency_ms', label: 'Avg latency', align: 'right', render: (r) => fmtMs(r.avg_latency_ms) },
    { key: 'p95_latency_ms', label: 'p95 latency', align: 'right', render: (r) => fmtMs(r.p95_latency_ms) },
    ...(anyPages ? [{ key: 'pages_ok', label: 'Pages', align: 'right' as const, render: (r: AiFunctionRow) =>
      (r.pages_ok || r.pages_failed ? `${fmtCompact(r.pages_ok)}${r.pages_failed ? ` (${r.pages_failed} failed)` : ''}` : '—') }] : []),
    { key: 'users', label: 'Callers', align: 'right', render: (r) => r.users || '—' },
    { key: 'billed_usd', label: 'Billed', align: 'right', render: (r) => (r.billed_usd ? fmtUsd(r.billed_usd) : '—') },
  ]
  return (
    <Card>
      <CardHeader>
        <CardTitle className="text-sm">By Function</CardTitle>
        <p className="text-[11px] text-gray-400 dark:text-gray-500">
          p95 latency is the typical day’s p95 (median across days). Task functions report no tokens.
        </p>
      </CardHeader>
      <CardContent>
        <SortablePagedTable rows={data.by_function} columns={cols} defaultSort="requests" rowKey={(r) => r.function_name}
          search={(r) => fnLabel(r.function_name)} searchPlaceholder="Search functions…" />
      </CardContent>
    </Card>
  )
}

function AiFunctionContexts({ data }: { data: AiFunctions }) {
  const total = data.by_context.reduce((s, r) => s + r.requests, 0) || 1
  return (
    <Card>
      <CardHeader>
        <CardTitle className="text-sm">Where They Run</CardTitle>
        <p className="text-[11px] text-gray-400 dark:text-gray-500">From the call’s pipeline, job, warehouse or cluster.</p>
      </CardHeader>
      <CardContent className="space-y-2.5">
        {data.by_context.map((c) => (
          <div key={c.context_type} className="space-y-1">
            <div className="flex justify-between text-xs">
              <span>{CONTEXT_LABELS[c.context_type] ?? c.context_type}</span>
              <span className="tabular-nums text-gray-500">{fmtCompact(c.requests)} · {fmtPct((c.requests * 100) / total)}</span>
            </div>
            <div className="h-1.5 rounded bg-gray-100 dark:bg-gray-700/60">
              <div className="h-1.5 rounded" style={{ width: `${(c.requests * 100) / total}%`, background: DB_CHART.primary }} />
            </div>
          </div>
        ))}
      </CardContent>
    </Card>
  )
}

type Caller = AiFunctions['callers'][number]

function AiFunctionCallers({ data }: { data: AiFunctions }) {
  const cols: Column<Caller>[] = [
    { key: 'requester', label: 'Caller', className: 'text-xs truncate max-w-[220px]',
      sortValue: (c) => c.requester_name || c.requester,
      render: (c) => <span title={c.requester}>{c.requester_name || c.requester || '—'}</span> },
    { key: 'function_name', label: 'Function', className: 'font-mono text-xs', render: (c) => fnLabel(c.function_name) },
    { key: 'context_type', label: 'Runs from', className: 'text-xs', render: (c) => (
      <>
        {CONTEXT_LABELS[c.context_type] ?? c.context_type}
        {c.context_id && <span className="ml-1 font-mono text-[11px] text-gray-500" title={c.context_id}>{c.context_id.slice(0, 12)}{c.context_id.length > 12 ? '…' : ''}</span>}
      </>) },
    { key: 'requests', label: 'Calls', align: 'right', render: (c) => fmtCompact(c.requests) },
    { key: 'errors', label: 'Failed', align: 'right', render: (c) => c.errors || '—' },
    { key: 'last_seen', label: 'Last call', className: 'text-xs text-gray-500 whitespace-nowrap', render: (c) => fmtWhen(c.last_seen) },
  ]
  return (
    <Card>
      <CardHeader>
        <CardTitle className="text-sm">Top Callers</CardTitle>
        <p className="text-[11px] text-gray-400 dark:text-gray-500">Who ran which function, and from which pipeline, job, warehouse or notebook (top 100).</p>
      </CardHeader>
      <CardContent>
        <SortablePagedTable rows={data.callers} columns={cols} defaultSort="requests"
          rowKey={(c) => `${c.requester}|${c.function_name}|${c.context_type}|${c.context_id}`}
          search={(c) => `${c.requester} ${c.requester_name ?? ''} ${fnLabel(c.function_name)} ${c.context_id ?? ''}`}
          searchPlaceholder="Search callers, functions or ids…"
          filter={{ value: (c) => c.context_type, labels: CONTEXT_LABELS }} />
      </CardContent>
    </Card>
  )
}

/* ── Budgets › requests blocked by budgets ───────────────────────────────── */

/** Model calls a budget policy refused (HTTP 403) in the page's date range. */
export function BudgetDenialsCard({ range, grain }: { range: RangeParams; grain: Grain }) {
  const { data } = useBudgetDenials(range)
  const cc = useChartColor()
  if (!data || (!data.totals.denied && !data.totals.allowed)) return null
  const t = data.totals
  const rows = rollupByGrain(data.daily.map((d) => ({ date: d.usage_date, Allowed: d.allowed, Denied: d.denied })), grain)
    .map((r) => ({ ...r, period: bucketLabel(r.date, grain) }))
  const clipped = data.window.start_date > range.start
  return (
    <Card>
      <CardHeader>
        <CardTitle className="text-base">Requests Blocked by Budgets</CardTitle>
        <p className="text-[11px] text-gray-400 dark:text-gray-500 max-w-3xl">
          Model calls a budget matched, and the ones it refused with HTTP 403 because the budget was at its cap
          (<code>budget_decision</code> in <code>system.ai_gateway.usage</code>). The usage row doesn’t say which budget
          refused a call.{data.scoped ? ' Only calls from the workspaces you administer.' : ''}
          {clipped && ` Usage is kept for ${data.retention_days} days, so this starts on ${data.window.start_date}.`}
        </p>
      </CardHeader>
      <CardContent className="space-y-5">
        <div className="grid grid-cols-2 md:grid-cols-4 gap-4">
          <KpiCard title="Denied" value={fmtCompact(t.denied)} />
          <KpiCard title="Allowed (budget matched)" value={fmtCompact(t.allowed)} />
          <KpiCard title="Denied Share" value={fmtPct(t.denied_share_of_matched)} />
          <KpiCard title="Requesters Blocked" value={String(t.requesters)} />
        </div>
        <StackedBarChart data={rows} nameKey="period" series={['Allowed', 'Denied']} height={220}
          colors={{ Allowed: cc(BRAND.grayLines), Denied: cc(BRAND.lava600) }} valueFormatter={(v) => fmtCompact(Number(v))} />
        {data.by_requester.length > 0 && (
          <div className="grid grid-cols-1 lg:grid-cols-2 gap-6">
            <SortablePagedTable rows={data.by_requester} defaultSort="requests" rowKey={(r) => r.requester}
              search={(r) => `${r.requester} ${r.requester_name ?? ''}`} searchPlaceholder="Search requesters…" columns={[
              { key: 'requester', label: 'Requester', className: 'text-xs truncate max-w-[260px]',
                sortValue: (r) => r.requester_name || r.requester,
                render: (r) => <span title={r.requester}>{r.requester_name || r.requester || '—'}</span> },
              { key: 'requests', label: 'Denied', align: 'right', render: (r) => fmtCompact(r.requests) },
              { key: 'last_denied', label: 'Last denied', className: 'text-xs text-gray-500 whitespace-nowrap', render: (r) => fmtWhen(r.last_denied) },
            ]} />
            <SortablePagedTable rows={data.by_service} defaultSort="requests" rowKey={(r) => r.service_name}
              search={(r) => r.service_name} searchPlaceholder="Search services…" columns={[
              { key: 'service_name', label: 'Service', className: 'font-mono text-xs truncate max-w-[260px]',
                render: (r) => <span title={r.service_name}>{r.service_name || '—'}</span> },
              { key: 'requests', label: 'Denied', align: 'right', render: (r) => fmtCompact(r.requests) },
              { key: 'last_denied', label: 'Last denied', className: 'text-xs text-gray-500 whitespace-nowrap', render: (r) => fmtWhen(r.last_denied) },
            ]} />
          </div>
        )}
      </CardContent>
    </Card>
  )
}

/* ── Usage › who is calling ──────────────────────────────────────────────── */

/** Distinct active requesters per calling source, and the daily peak for the top sources. */
export function UsersBySourceCard({ range, grain }: { range: RangeParams; grain: Grain }) {
  const { data } = useUsersBySource(range)
  const series = useMemo(() => {
    const top = (data?.sources ?? []).slice(0, 6).map((s) => s.source)
    return Object.fromEntries(top.map((s) => [s, sourceLabel(s)]))
  }, [data?.sources])
  const points = useMemo(() => {
    const byDay: Record<string, Record<string, any>> = {}
    ;(data?.daily ?? []).forEach((d) => {
      if (!(d.source in series)) return
      const r = (byDay[d.usage_date] ??= { timestamp: d.usage_date, value: 0 })
      r[d.source] = d.users
    })
    const rows = Object.values(byDay).sort((a, b) => a.timestamp.localeCompare(b.timestamp)) as Array<{ timestamp: string; value: number }>
    return rollupTimestamps(rows, grain, 'max')
  }, [data?.daily, series, grain])
  if (!data?.sources.length) return null
  const max = Math.max(...data.sources.map((s) => s.users), 1)
  return (
    <Card>
      <CardHeader>
        <CardTitle className="text-sm">Active Users by Source</CardTitle>
        <p className="text-[11px] text-gray-400 dark:text-gray-500 max-w-3xl">
          Distinct requesters per calling surface in the range ({data.total_users} in total; one person often uses several).
          The chart shows daily active users{grain === 'day' ? '' : ` (busiest day per ${grain})`} for the top six sources.
        </p>
      </CardHeader>
      <CardContent className="grid grid-cols-1 xl:grid-cols-5 gap-6">
        <div className="xl:col-span-2 space-y-2">
          {data.sources.slice(0, 14).map((s) => (
            <div key={s.source} className="space-y-0.5">
              <div className="flex justify-between text-xs gap-2">
                <span className="truncate" title={s.source}>{sourceLabel(s.source)}</span>
                <span className="tabular-nums text-gray-500 whitespace-nowrap">{s.users} users · {fmtCompact(s.requests)} req</span>
              </div>
              <div className="h-1.5 rounded bg-gray-100 dark:bg-gray-700/60">
                <div className="h-1.5 rounded" style={{ width: `${(s.users * 100) / max}%`, background: DB_CHART.primary }} />
              </div>
            </div>
          ))}
        </div>
        <div className="xl:col-span-3">
          <LineChart data={points} series={series} height={300} grain={grain} valueFormatter={(v) => String(v)} />
        </div>
      </CardContent>
    </Card>
  )
}

/** run_by ≠ run_as: apps, jobs and agents calling on behalf of someone else. */
export function DelegationCard({ range }: { range: RangeParams }) {
  const { data } = useIdentityDelegation(range)
  if (!data?.totals.requests) return null
  const name = (id: string, n: string | null) => (n ? <span title={id}>{n}</span> : <span className="font-mono text-[11px]" title={id}>{id}</span>)
  return (
    <Card>
      <CardHeader>
        <CardTitle className="text-sm">Requests Made on Someone’s Behalf</CardTitle>
        <p className="text-[11px] text-gray-400 dark:text-gray-500 max-w-3xl">
          Calls where the identity that started the request (<code>run_by</code>, usually an app or job service principal)
          differs from the identity whose permissions it used (<code>run_as</code>, the requester shown elsewhere):{' '}
          {fmtCompact(data.totals.requests)} requests from {data.totals.run_by} principals for {data.totals.run_as} identities.
          Service principals show their name when this workspace lists them, otherwise their application id.
        </p>
      </CardHeader>
      <CardContent className="grid grid-cols-1 xl:grid-cols-2 gap-6">
        <SortablePagedTable rows={data.by_run_by} defaultSort="requests" rowKey={(r) => r.run_by}
          search={(r) => `${r.run_by} ${r.run_by_name ?? ''}`} searchPlaceholder="Search principals…" columns={[
          { key: 'run_by', label: 'Started by', className: 'text-xs truncate max-w-[240px]',
            sortValue: (r) => r.run_by_name || r.run_by, render: (r) => name(r.run_by, r.run_by_name) },
          { key: 'requests', label: 'Requests', align: 'right', render: (r) => fmtCompact(r.requests) },
          { key: 'users', label: 'On behalf of', align: 'right', render: (r) => `${r.users} ${r.users === 1 ? 'identity' : 'identities'}` },
          { key: 'sources', label: 'Sources', unsortable: true, className: 'text-xs text-gray-500', render: (r) => r.sources.map(sourceLabel).join(', ') },
        ]} />
        <SortablePagedTable rows={data.pairs} defaultSort="requests"
          rowKey={(p) => `${p.run_by}|${p.run_as}|${p.source}|${p.service_type}`}
          search={(p) => `${p.run_by} ${p.run_by_name ?? ''} ${p.run_as} ${p.run_as_name ?? ''}`}
          searchPlaceholder="Search identities…"
          filter={{ value: (p) => p.source ?? '', labels: Object.fromEntries(data.pairs.map((p) => [p.source ?? '', sourceLabel(p.source)])) }}
          columns={[
          { key: 'run_by', label: 'Started by', className: 'text-xs truncate max-w-[180px]',
            sortValue: (p) => p.run_by_name || p.run_by, render: (p) => name(p.run_by, p.run_by_name) },
          { key: 'run_as', label: 'Ran as', className: 'text-xs truncate max-w-[200px]',
            sortValue: (p) => p.run_as_name || p.run_as, render: (p) => <span title={p.run_as}>{p.run_as_name || p.run_as}</span> },
          { key: 'source', label: 'Source', className: 'text-xs text-gray-500', sortValue: (p) => sourceLabel(p.source), render: (p) => sourceLabel(p.source) },
          { key: 'requests', label: 'Requests', align: 'right', render: (p) => fmtCompact(p.requests) },
        ]} />
      </CardContent>
    </Card>
  )
}

import { useMemo } from 'react'
import { Info } from 'lucide-react'
import { Card, CardContent, CardHeader, CardTitle } from '@/components/ui/card'
import { KpiCard } from '@/components/KpiCard'
import { StackedBarChart } from '@/components/charts/StackedBarChart'
import { LineChart } from '@/components/charts/LineChart'
import { SortableHeader, useSort, sortRows } from '@/components/SortableTable'
import {
  useAiFunctions, useBudgetDenials, useIdentityDelegation, useUsersBySource,
  type AiFunctions, type RangeParams,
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
const th = 'py-2 px-2 text-left text-xs font-medium text-gray-500'
const td = 'py-1.5 px-2'
const row = 'border-b border-gray-100 dark:border-gray-700/50'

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
      <AiFunctionTrend data={data} grain={grain} />
      <AiFunctionTable data={data} />
      <div className="grid grid-cols-1 xl:grid-cols-3 gap-6">
        <AiFunctionContexts data={data} />
        <div className="xl:col-span-2"><AiFunctionCallers data={data} /></div>
      </div>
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
  const { sort, toggle } = useSort<string>('requests', 'desc')
  const rows = useMemo(() => sortRows(data.by_function, sort, (r, k) =>
    k === 'function_name' ? r.function_name : Number((r as any)[k] ?? -Infinity)), [data.by_function, sort])
  const anyPages = rows.some((r) => r.pages_ok || r.pages_failed)
  return (
    <Card>
      <CardHeader>
        <CardTitle className="text-sm">By Function</CardTitle>
        <p className="text-[11px] text-gray-400 dark:text-gray-500">
          p95 latency is the typical day’s p95 (median across days). Task functions report no tokens.
        </p>
      </CardHeader>
      <CardContent className="overflow-x-auto">
        <table className="w-full text-sm">
          <thead className="border-b dark:border-gray-700">
            <tr>
              <SortableHeader label="Function" sortKey="function_name" current={sort} onToggle={toggle} />
              <SortableHeader label="Calls" sortKey="requests" current={sort} onToggle={toggle} align="right" />
              <SortableHeader label="Failed" sortKey="errors" current={sort} onToggle={toggle} align="right" />
              <SortableHeader label="Failure rate" sortKey="error_rate_pct" current={sort} onToggle={toggle} align="right" />
              <SortableHeader label="Avg latency" sortKey="avg_latency_ms" current={sort} onToggle={toggle} align="right" />
              <SortableHeader label="p95 latency" sortKey="p95_latency_ms" current={sort} onToggle={toggle} align="right" />
              {anyPages && <SortableHeader label="Pages" sortKey="pages_ok" current={sort} onToggle={toggle} align="right" />}
              <SortableHeader label="Callers" sortKey="users" current={sort} onToggle={toggle} align="right" />
              <SortableHeader label="Billed" sortKey="billed_usd" current={sort} onToggle={toggle} align="right" />
            </tr>
          </thead>
          <tbody>
            {rows.map((r) => (
              <tr key={r.function_name} className={row}>
                <td className={`${td} font-mono text-xs`}>{fnLabel(r.function_name)}</td>
                <td className={`${td} text-right tabular-nums`}>{r.requests ? fmtCompact(r.requests) : '—'}</td>
                <td className={`${td} text-right tabular-nums`}>{r.errors ? fmtCompact(r.errors) : '—'}</td>
                <td className={`${td} text-right tabular-nums ${(r.error_rate_pct ?? 0) >= 5 ? 'text-red-600 font-semibold' : (r.error_rate_pct ?? 0) >= 1 ? 'text-amber-600' : ''}`}>
                  {r.requests ? fmtPct(r.error_rate_pct, 2) : '—'}
                </td>
                <td className={`${td} text-right tabular-nums`}>{fmtMs(r.avg_latency_ms)}</td>
                <td className={`${td} text-right tabular-nums`}>{fmtMs(r.p95_latency_ms)}</td>
                {anyPages && (
                  <td className={`${td} text-right tabular-nums`}>
                    {r.pages_ok || r.pages_failed ? `${fmtCompact(r.pages_ok)}${r.pages_failed ? ` (${r.pages_failed} failed)` : ''}` : '—'}
                  </td>
                )}
                <td className={`${td} text-right tabular-nums`}>{r.users || '—'}</td>
                <td className={`${td} text-right tabular-nums`}>{r.billed_usd ? fmtUsd(r.billed_usd) : '—'}</td>
              </tr>
            ))}
          </tbody>
        </table>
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

function AiFunctionCallers({ data }: { data: AiFunctions }) {
  return (
    <Card>
      <CardHeader>
        <CardTitle className="text-sm">Top Callers</CardTitle>
        <p className="text-[11px] text-gray-400 dark:text-gray-500">Who ran which function, and from which pipeline, job, warehouse or notebook.</p>
      </CardHeader>
      <CardContent className="overflow-x-auto max-h-[420px] overflow-y-auto">
        <table className="w-full text-sm">
          <thead className="border-b dark:border-gray-700 sticky top-0 bg-white dark:bg-gray-800">
            <tr>
              <th className={th}>Caller</th><th className={th}>Function</th><th className={th}>Runs from</th>
              <th className={`${th} text-right`}>Calls</th><th className={`${th} text-right`}>Failed</th>
              <th className={th}>Last call</th>
            </tr>
          </thead>
          <tbody>
            {data.callers.map((c, i) => (
              <tr key={i} className={row}>
                <td className={`${td} text-xs truncate max-w-[220px]`} title={c.requester}>{c.requester_name || c.requester || '—'}</td>
                <td className={`${td} font-mono text-xs`}>{fnLabel(c.function_name)}</td>
                <td className={`${td} text-xs`}>
                  {CONTEXT_LABELS[c.context_type] ?? c.context_type}
                  {c.context_id && <span className="ml-1 font-mono text-[11px] text-gray-500" title={c.context_id}>{c.context_id.slice(0, 12)}{c.context_id.length > 12 ? '…' : ''}</span>}
                </td>
                <td className={`${td} text-right tabular-nums`}>{fmtCompact(c.requests)}</td>
                <td className={`${td} text-right tabular-nums`}>{c.errors || '—'}</td>
                <td className={`${td} text-xs text-gray-500 whitespace-nowrap`}>{fmtWhen(c.last_seen)}</td>
              </tr>
            ))}
          </tbody>
        </table>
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
            <div className="overflow-x-auto">
              <table className="w-full text-sm">
                <thead className="border-b dark:border-gray-700">
                  <tr><th className={th}>Requester</th><th className={`${th} text-right`}>Denied</th><th className={th}>Last denied</th></tr>
                </thead>
                <tbody>
                  {data.by_requester.map((r) => (
                    <tr key={r.requester} className={row}>
                      <td className={`${td} text-xs truncate max-w-[260px]`} title={r.requester}>{r.requester_name || r.requester || '—'}</td>
                      <td className={`${td} text-right tabular-nums`}>{fmtCompact(r.requests)}</td>
                      <td className={`${td} text-xs text-gray-500 whitespace-nowrap`}>{fmtWhen(r.last_denied)}</td>
                    </tr>
                  ))}
                </tbody>
              </table>
            </div>
            <div className="overflow-x-auto">
              <table className="w-full text-sm">
                <thead className="border-b dark:border-gray-700">
                  <tr><th className={th}>Service</th><th className={`${th} text-right`}>Denied</th><th className={th}>Last denied</th></tr>
                </thead>
                <tbody>
                  {data.by_service.map((r) => (
                    <tr key={r.service_name} className={row}>
                      <td className={`${td} font-mono text-xs truncate max-w-[260px]`} title={r.service_name}>{r.service_name || '—'}</td>
                      <td className={`${td} text-right tabular-nums`}>{fmtCompact(r.requests)}</td>
                      <td className={`${td} text-xs text-gray-500 whitespace-nowrap`}>{fmtWhen(r.last_denied)}</td>
                    </tr>
                  ))}
                </tbody>
              </table>
            </div>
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
        <div className="overflow-x-auto">
          <table className="w-full text-sm">
            <thead className="border-b dark:border-gray-700">
              <tr><th className={th}>Started by</th><th className={`${th} text-right`}>Requests</th>
                <th className={`${th} text-right`}>On behalf of</th><th className={th}>Sources</th></tr>
            </thead>
            <tbody>
              {data.by_run_by.map((r) => (
                <tr key={r.run_by} className={row}>
                  <td className={`${td} text-xs truncate max-w-[240px]`}>{name(r.run_by, r.run_by_name)}</td>
                  <td className={`${td} text-right tabular-nums`}>{fmtCompact(r.requests)}</td>
                  <td className={`${td} text-right tabular-nums`}>{r.users} {r.users === 1 ? 'identity' : 'identities'}</td>
                  <td className={`${td} text-xs text-gray-500`}>{r.sources.map(sourceLabel).join(', ')}</td>
                </tr>
              ))}
            </tbody>
          </table>
        </div>
        <div className="overflow-x-auto max-h-[380px] overflow-y-auto">
          <table className="w-full text-sm">
            <thead className="border-b dark:border-gray-700 sticky top-0 bg-white dark:bg-gray-800">
              <tr><th className={th}>Started by</th><th className={th}>Ran as</th><th className={th}>Source</th>
                <th className={`${th} text-right`}>Requests</th></tr>
            </thead>
            <tbody>
              {data.pairs.map((p, i) => (
                <tr key={i} className={row}>
                  <td className={`${td} text-xs truncate max-w-[180px]`}>{name(p.run_by, p.run_by_name)}</td>
                  <td className={`${td} text-xs truncate max-w-[200px]`} title={p.run_as}>{p.run_as_name || p.run_as}</td>
                  <td className={`${td} text-xs text-gray-500`}>{sourceLabel(p.source)}</td>
                  <td className={`${td} text-right tabular-nums`}>{fmtCompact(p.requests)}</td>
                </tr>
              ))}
            </tbody>
          </table>
        </div>
      </CardContent>
    </Card>
  )
}

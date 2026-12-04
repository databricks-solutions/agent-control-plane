import { useMemo } from 'react'
import {
  Bar, BarChart, CartesianGrid, ComposedChart, Legend, Line, LineChart, ResponsiveContainer, Tooltip, XAxis, YAxis,
} from 'recharts'
import { Loader2 } from 'lucide-react'
import { Card, CardContent, CardHeader, CardTitle } from '@/components/ui/card'
import { LazyChart } from '@/components/charts/LazyChart'
import { workspaceOption, type WorkspaceDirMeta } from '@/components/WorkspaceSelect'
import {
  useVsSpendVsUsage, useVsCallerMix, type VsRange, type VsReliability,
} from '@/api/hooks'
import { BRAND, DB_AXIS_TEXT, DB_GRID } from '@/lib/brand'
import { bucketLabel, grainAdjective, rollupByGrain, type Grain } from '@/lib/timeRange'

/* Retrieval & Memory insight cards: spend vs usage, throttling vs real errors, caller mix. */

const TOOLTIP_STYLE = {
  borderRadius: 8,
  border: `1px solid ${DB_GRID}`,
  fontSize: 13,
  backgroundColor: 'var(--tooltip-bg, #fff)',
  color: 'var(--tooltip-text, #1B3139)',
}

const fmtNum = (v: number) =>
  v >= 1e6 ? `${(v / 1e6).toFixed(1)}M` : v >= 1e3 ? `${(v / 1e3).toFixed(1)}K` : String(Math.round(v))
const fmtUsd = (v: number) =>
  v >= 1e6 ? `$${(v / 1e6).toFixed(2)}M` : v >= 1e3 ? `$${(v / 1e3).toFixed(1)}k` : `$${v.toFixed(2)}`
const pct = (n: number, d: number) => (d > 0 ? `${((n / d) * 100).toFixed(1)}%` : '—')

/** Says whose data a card shows: billing / audit cover the account, REST inventory one workspace. */
export function ScopeBadge({ scope }: { scope: 'account' | 'workspace' }) {
  const account = scope === 'account'
  return (
    <span
      className={`ml-2 inline-flex items-center rounded-full px-2 py-0.5 text-[11px] font-medium align-middle ${
        account
          ? 'bg-blue-50 text-blue-700 dark:bg-blue-900/30 dark:text-blue-300'
          : 'bg-gray-100 text-gray-600 dark:bg-gray-800 dark:text-gray-300'
      }`}
      title={account
        ? 'From system tables: every workspace in the account you can see'
        : 'From the REST API of the workspace the discovery job runs in'}
    >
      {account ? 'Account-wide' : 'This workspace'}
    </span>
  )
}

function Stat({ label, value, hint, tone }: { label: string; value: string; hint?: string; tone?: 'warn' }) {
  return (
    <div className="rounded-lg border border-gray-200 dark:border-gray-700 px-4 py-3">
      <div className="text-xs uppercase tracking-wide text-gray-500 dark:text-gray-400">{label}</div>
      <div className={`mt-1 text-xl font-semibold tabular-nums ${tone === 'warn' ? 'text-amber-600 dark:text-amber-400' : 'text-gray-900 dark:text-gray-100'}`}>
        {value}
      </div>
      {hint && <div className="mt-1 text-[11px] leading-snug text-gray-400">{hint}</div>}
    </div>
  )
}

const Loading = ({ what }: { what: string }) => (
  <div className="flex items-center justify-center py-10 text-gray-400">
    <Loader2 className="w-4 h-4 animate-spin mr-2" /> Loading {what}...
  </div>
)

/* ── Spend vs usage ─────────────────────────────────────────────── */

export function VsSpendVsUsageCard({ days, grain, wsIds }: { days: VsRange; grain: Grain; wsIds: string[] }) {
  const { data, isLoading } = useVsSpendVsUsage(days, wsIds)
  const t = data?.totals ?? {}
  const rows = useMemo(() => {
    const from = t.usage_from || '9999-12-31'
    const daily = (data?.daily ?? []).map((d) => ({
      date: d.usage_date,
      ab_cost: d.ab_cost,
      other_cost: Math.max(0, d.cost - d.ab_cost),
      // no audit data before usage_from: leave a gap instead of a misleading zero
      ...(d.usage_date >= from ? { queries: d.queries } : {}),
    }))
    return rollupByGrain(daily, grain)
  }, [data, grain, t.usage_from])

  return (
    <Card>
      <CardHeader className="pb-3">
        <CardTitle className="text-base">
          {grainAdjective(grain)} Spend vs Queries <ScopeBadge scope="account" />
        </CardTitle>
        <p className="text-xs text-gray-500 dark:text-gray-400">
          Vector Search is billed for endpoint uptime, not per query, so spend stays flat while traffic moves.
        </p>
      </CardHeader>
      <CardContent className="space-y-4">
        {isLoading ? <Loading what="spend vs usage" /> : (
          <>
            <div className="grid grid-cols-1 sm:grid-cols-2 xl:grid-cols-4 gap-3">
              <Stat
                label="Agent Bricks share"
                value={t.cost ? pct(t.ab_cost ?? 0, t.cost) : '—'}
                hint={`${fmtUsd(t.ab_cost ?? 0)} of ${fmtUsd(t.cost ?? 0)} on Knowledge Assistant (ka-*) and Supervisor (mas-*) endpoints`}
              />
              <Stat
                label="Cost per 1k queries"
                value={t.cost_per_1k_queries != null ? fmtUsd(t.cost_per_1k_queries) : '—'}
                hint={t.usage_days ? `Serving spend of the ${t.audited_workspaces ?? 0} workspaces with query data, since ${t.usage_from}` : 'No query data in this range'}
              />
              <Stat
                label="Spend without traffic"
                value={fmtUsd(t.idle_cost ?? 0)}
                tone={(t.idle_cost ?? 0) > 0 ? 'warn' : undefined}
                hint={`Serving cost on days ${t.idle_workspaces ?? 0} of those workspaces logged no request (${pct(t.idle_cost ?? 0, t.audited_cost ?? 0)} of their serving spend)`}
              />
              <Stat
                label="Not in audit log"
                value={fmtUsd(t.unaudited_cost ?? 0)}
                hint={`${(t.unaudited_workspaces ?? 0).toLocaleString()} workspaces billed for serving with no Vector Search audit events, so no usage to compare (${pct(t.unaudited_cost ?? 0, t.serving_cost ?? 0)} of serving)`}
              />
            </div>
            {rows.length === 0 ? (
              <p className="py-8 text-center text-sm text-gray-400">No Vector Search spend in this range</p>
            ) : (
              <LazyChart height={280}>
                <ResponsiveContainer width="100%" height={280}>
                  <ComposedChart data={rows}>
                    <CartesianGrid strokeDasharray="3 3" stroke={DB_GRID} />
                    <XAxis dataKey="date" tick={{ fontSize: 12, fill: DB_AXIS_TEXT }} tickFormatter={(v: string) => bucketLabel(String(v), grain)} />
                    <YAxis yAxisId="usd" tick={{ fontSize: 12, fill: DB_AXIS_TEXT }} tickFormatter={(v: number) => fmtUsd(v)} />
                    <YAxis yAxisId="q" orientation="right" tick={{ fontSize: 12, fill: DB_AXIS_TEXT }} tickFormatter={(v: number) => fmtNum(v)} />
                    <Tooltip
                      contentStyle={TOOLTIP_STYLE}
                      labelFormatter={(v: string) => bucketLabel(String(v), grain)}
                      formatter={(v: number, name: string) => [name === 'Queries' ? fmtNum(v) : fmtUsd(v), name]}
                    />
                    <Legend wrapperStyle={{ fontSize: 13 }} />
                    <Bar yAxisId="usd" dataKey="ab_cost" stackId="c" fill={BRAND.lava600} name="Agent Bricks spend" />
                    <Bar yAxisId="usd" dataKey="other_cost" stackId="c" fill={BRAND.navy500} name="Other spend" />
                    <Line yAxisId="q" type="monotone" dataKey="queries" stroke={BRAND.blue600} strokeWidth={2} dot={false} name="Queries" connectNulls={false} />
                  </ComposedChart>
                </ResponsiveContainer>
              </LazyChart>
            )}
          </>
        )}
      </CardContent>
    </Card>
  )
}

/* ── Reliability: throttling vs real errors ─────────────────────── */

const STATUS_MEANING: Record<number, string> = {
  400: 'Bad request (query or payload rejected)',
  401: 'Not authenticated',
  403: 'Permission denied',
  404: 'Index or endpoint not found',
  429: 'Throttled: endpoint at capacity',
  500: 'Server error',
  503: 'Endpoint unavailable',
}
const ACTION_LABEL: Record<string, string> = {
  queryVectorIndex: 'query', scanVectorIndex: 'scan',
  upsertDataVectorIndex: 'upsert', deleteDataVectorIndex: 'delete',
}

export function VsReliabilityCards({ data, grain, wsDir }: { data?: VsReliability; grain: Grain; wsDir?: Record<string, WorkspaceDirMeta> }) {
  const rows = useMemo(() => rollupByGrain(
    (data?.daily ?? []).map((d) => ({ date: d.usage_date, queries: d.queries, throttled: d.throttled, other_errors: d.other_errors })),
    grain,
  ), [data, grain])
  const totalErrors = (data?.by_status ?? []).reduce((s, r) => s + r.error_count, 0)

  return (
    <>
      <Card>
        <CardHeader className="pb-3">
          <CardTitle className="text-base">{grainAdjective(grain)} Queries, Throttling &amp; Errors <ScopeBadge scope="account" /></CardTitle>
          <p className="text-xs text-gray-500 dark:text-gray-400">
            Throttled requests (HTTP 429) mean the endpoint is at capacity: add capacity or spread load. Other errors point at the caller or the index.
          </p>
        </CardHeader>
        <CardContent>
          {rows.length === 0 ? (
            <p className="py-8 text-center text-sm text-gray-400">No Vector Search audit events in this range</p>
          ) : (
            <LazyChart height={260}>
              <ResponsiveContainer width="100%" height={260}>
                <LineChart data={rows}>
                  <CartesianGrid strokeDasharray="3 3" stroke={DB_GRID} />
                  <XAxis dataKey="date" tick={{ fontSize: 12, fill: DB_AXIS_TEXT }} tickFormatter={(v: string) => bucketLabel(String(v), grain)} />
                  <YAxis yAxisId="q" tick={{ fontSize: 12, fill: DB_AXIS_TEXT }} tickFormatter={(v: number) => fmtNum(v)} />
                  <YAxis yAxisId="e" orientation="right" tick={{ fontSize: 12, fill: DB_AXIS_TEXT }} tickFormatter={(v: number) => fmtNum(v)} />
                  <Tooltip contentStyle={TOOLTIP_STYLE} labelFormatter={(v: string) => bucketLabel(String(v), grain)} formatter={(v: number, n: string) => [fmtNum(v), n]} />
                  <Legend wrapperStyle={{ fontSize: 13 }} />
                  <Line yAxisId="q" type="monotone" dataKey="queries" stroke={BRAND.navy800} strokeWidth={2} dot={false} name="Queries (left)" />
                  <Line yAxisId="e" type="monotone" dataKey="throttled" stroke={BRAND.yellow600} strokeWidth={2} dot={false} name="Throttled 429 (right)" />
                  <Line yAxisId="e" type="monotone" dataKey="other_errors" stroke={BRAND.lava600} strokeWidth={2} dot={false} name="Other errors (right)" />
                </LineChart>
              </ResponsiveContainer>
            </LazyChart>
          )}
        </CardContent>
      </Card>

      <div className="grid grid-cols-1 lg:grid-cols-2 gap-4">
        <Card>
          <CardHeader className="pb-3">
            <CardTitle className="text-base">Most Throttled Workspaces</CardTitle>
          </CardHeader>
          <CardContent>
            {(data?.by_workspace ?? []).length === 0 ? (
              <p className="py-6 text-center text-sm text-gray-400">No errors in this range</p>
            ) : (
              <div className="overflow-x-auto">
                <table className="w-full text-sm">
                  <thead>
                    <tr className="border-b border-gray-200 dark:border-gray-700 text-left text-gray-500 dark:text-gray-400">
                      <th className="pb-2 pr-3 font-medium">Workspace</th>
                      <th className="pb-2 pr-3 font-medium text-right">Requests</th>
                      <th className="pb-2 pr-3 font-medium text-right">Throttled</th>
                      <th className="pb-2 font-medium text-right">Other errors</th>
                    </tr>
                  </thead>
                  <tbody className="divide-y divide-gray-100 dark:divide-gray-800">
                    {(data?.by_workspace ?? []).map((r) => (
                      <tr key={r.workspace_id}>
                        <td className="py-2 pr-3 text-xs text-gray-900 dark:text-gray-100 truncate max-w-[220px]" title={r.workspace_id}>
                          {workspaceOption(r.workspace_id, wsDir).label}
                        </td>
                        <td className="py-2 pr-3 text-right tabular-nums text-gray-700 dark:text-gray-300">{fmtNum(r.requests)}</td>
                        <td className="py-2 pr-3 text-right tabular-nums">
                          <span className={r.throttled > 0 ? 'text-amber-600 dark:text-amber-400' : 'text-gray-500'}>
                            {fmtNum(r.throttled)} <span className="text-[11px] text-gray-400">({pct(r.throttled, r.requests)})</span>
                          </span>
                        </td>
                        <td className="py-2 text-right tabular-nums text-gray-700 dark:text-gray-300">{fmtNum(Math.max(0, r.errors - r.throttled))}</td>
                      </tr>
                    ))}
                  </tbody>
                </table>
              </div>
            )}
          </CardContent>
        </Card>

        <Card>
          <CardHeader className="pb-3">
            <CardTitle className="text-base">Errors by Status</CardTitle>
          </CardHeader>
          <CardContent>
            {(data?.by_status ?? []).length === 0 ? (
              <p className="py-6 text-center text-sm text-gray-400">No errors in this range</p>
            ) : (
              <div className="overflow-x-auto">
                <table className="w-full text-sm">
                  <thead>
                    <tr className="border-b border-gray-200 dark:border-gray-700 text-left text-gray-500 dark:text-gray-400">
                      <th className="pb-2 pr-3 font-medium">Status</th>
                      <th className="pb-2 pr-3 font-medium">Action</th>
                      <th className="pb-2 pr-3 font-medium text-right">Errors</th>
                      <th className="pb-2 font-medium text-right">Share</th>
                    </tr>
                  </thead>
                  <tbody className="divide-y divide-gray-100 dark:divide-gray-800">
                    {(data?.by_status ?? []).slice(0, 10).map((r) => (
                      <tr key={`${r.status_code}-${r.action}`}>
                        <td className="py-2 pr-3 text-xs">
                          <span className={`font-mono font-semibold ${r.status_code === 429 ? 'text-amber-600 dark:text-amber-400' : r.status_code >= 500 ? 'text-red-600 dark:text-red-400' : 'text-gray-900 dark:text-gray-100'}`}>
                            {r.status_code}
                          </span>
                          <span className="ml-2 text-gray-500 dark:text-gray-400">{STATUS_MEANING[r.status_code] ?? ''}</span>
                        </td>
                        <td className="py-2 pr-3 text-xs text-gray-600 dark:text-gray-300">{ACTION_LABEL[r.action] ?? r.action}</td>
                        <td className="py-2 pr-3 text-right tabular-nums text-gray-700 dark:text-gray-300">{fmtNum(r.error_count)}</td>
                        <td className="py-2 text-right tabular-nums text-gray-500">{pct(r.error_count, totalErrors)}</td>
                      </tr>
                    ))}
                  </tbody>
                </table>
              </div>
            )}
          </CardContent>
        </Card>
      </div>
    </>
  )
}

/* ── Who queries ────────────────────────────────────────────────── */

const CLASS_COLOR: Record<string, string> = {
  User: BRAND.navy800,
  App: BRAND.lava600,
  Genie: BRAND.green600,
  'Service principal': BRAND.blue500,
}
const CLASS_HINT: Record<string, string> = {
  User: 'People: notebooks, SQL, playground',
  App: 'Databricks Apps service principals',
  Genie: 'Genie spaces querying on a user’s behalf',
  'Service principal': 'Jobs, serving endpoints and other service principals',
}

export function VsCallerMixCard({ days, grain, wsIds }: { days: VsRange; grain: Grain; wsIds: string[] }) {
  const { data, isLoading } = useVsCallerMix(days, wsIds)
  const classes = data?.classes ?? []
  const total = classes.reduce((s, c) => s + c.requests, 0)
  const rows = useMemo(() => {
    const byDate: Record<string, Record<string, number> & { date: string }> = {}
    for (const d of data?.daily ?? []) {
      const r = byDate[d.usage_date] || (byDate[d.usage_date] = { date: d.usage_date } as Record<string, number> & { date: string })
      r[d.caller_class] = (r[d.caller_class] || 0) + d.requests
    }
    return rollupByGrain(Object.values(byDate).sort((a, b) => a.date.localeCompare(b.date)), grain)
  }, [data, grain])

  return (
    <Card>
      <CardHeader className="pb-3">
        <CardTitle className="text-base">Who Queries Vector Search <ScopeBadge scope="account" /></CardTitle>
      </CardHeader>
      <CardContent>
        {isLoading ? <Loading what="callers" /> : classes.length === 0 ? (
          <p className="py-8 text-center text-sm text-gray-400">No Vector Search audit events in this range</p>
        ) : (
          <div className="grid grid-cols-1 lg:grid-cols-5 gap-6">
            <div className="lg:col-span-3">
              <LazyChart height={240}>
                <ResponsiveContainer width="100%" height={240}>
                  <BarChart data={rows}>
                    <CartesianGrid strokeDasharray="3 3" stroke={DB_GRID} />
                    <XAxis dataKey="date" tick={{ fontSize: 12, fill: DB_AXIS_TEXT }} tickFormatter={(v: string) => bucketLabel(String(v), grain)} />
                    <YAxis tick={{ fontSize: 12, fill: DB_AXIS_TEXT }} tickFormatter={(v: number) => fmtNum(v)} />
                    <Tooltip contentStyle={TOOLTIP_STYLE} labelFormatter={(v: string) => bucketLabel(String(v), grain)} formatter={(v: number, n: string) => [fmtNum(v), n]} />
                    {classes.map((c) => (
                      <Bar key={c.caller_class} dataKey={c.caller_class} stackId="cc" fill={CLASS_COLOR[c.caller_class] ?? BRAND.navy400} name={c.caller_class} />
                    ))}
                  </BarChart>
                </ResponsiveContainer>
              </LazyChart>
            </div>
            <table className="lg:col-span-2 w-full text-sm self-start">
              <thead>
                <tr className="border-b border-gray-200 dark:border-gray-700 text-left text-gray-500 dark:text-gray-400">
                  <th className="pb-2 pr-3 font-medium">Caller</th>
                  <th className="pb-2 pr-3 font-medium text-right">Requests</th>
                  <th className="pb-2 font-medium text-right">Throttled</th>
                </tr>
              </thead>
              <tbody className="divide-y divide-gray-100 dark:divide-gray-800">
                {classes.map((c) => (
                  <tr key={c.caller_class}>
                    <td className="py-2 pr-3">
                      <div className="flex items-center gap-2 text-gray-900 dark:text-gray-100">
                        <span className="h-2.5 w-2.5 rounded-sm" style={{ background: CLASS_COLOR[c.caller_class] ?? BRAND.navy400 }} />
                        {c.caller_class}
                      </div>
                      <div className="text-[11px] text-gray-400">{CLASS_HINT[c.caller_class] ?? ''}</div>
                    </td>
                    <td className="py-2 pr-3 text-right tabular-nums text-gray-700 dark:text-gray-300">
                      {fmtNum(c.requests)} <span className="text-[11px] text-gray-400">({pct(c.requests, total)})</span>
                    </td>
                    <td className="py-2 text-right tabular-nums text-gray-500">{pct(c.throttled, c.requests)}</td>
                  </tr>
                ))}
              </tbody>
            </table>
          </div>
        )}
      </CardContent>
    </Card>
  )
}

import { useMemo, useState } from 'react'
import { CartesianGrid, Legend, Line, LineChart, ResponsiveContainer, Tooltip, XAxis, YAxis } from 'recharts'
import { Info, Loader2 } from 'lucide-react'
import { Card, CardContent, CardHeader, CardTitle } from '@/components/ui/card'
import { LazyChart } from '@/components/charts/LazyChart'
import { TablePagination } from '@/components/TablePagination'
import { workspaceOption, type WorkspaceDirMeta } from '@/components/WorkspaceSelect'
import {
  useLakebaseCoverage, useLakebaseSessions, useLakebaseErrors, useLakebaseTopQueries, type VsRange,
} from '@/api/hooks'
import { BRAND, DB_AXIS_TEXT, DB_GRID } from '@/lib/brand'
import { bucketLabel, grainAdjective, rollupByGrain, type Grain } from '@/lib/timeRange'

/* Lakebase insight cards: telemetry coverage, billing lifecycle, sessions, errors, top queries. */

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
const fmtMs = (ms: number) =>
  ms >= 3_600_000 ? `${(ms / 3_600_000).toFixed(1)} h` : ms >= 60_000 ? `${(ms / 60_000).toFixed(1)} min`
    : ms >= 1000 ? `${(ms / 1000).toFixed(1)} s` : `${ms.toFixed(ms < 10 ? 2 : 0)} ms`
const pct = (n: number, d: number) => (d > 0 ? `${((n / d) * 100).toFixed(1)}%` : '—')
const projectLabel = (name: string, id: string) => name || (id ? `${id.slice(0, 8)}…` : '—')

const Loading = ({ what }: { what: string }) => (
  <div className="flex items-center justify-center py-10 text-gray-400">
    <Loader2 className="w-4 h-4 animate-spin mr-2" /> Loading {what}...
  </div>
)

function Stat({ label, value, hint, tone }: { label: string; value: string; hint?: string; tone?: 'warn' | 'bad' }) {
  const color = tone === 'bad' ? 'text-red-600 dark:text-red-400' : tone === 'warn' ? 'text-amber-600 dark:text-amber-400' : 'text-gray-900 dark:text-gray-100'
  return (
    <div className="rounded-lg border border-gray-200 dark:border-gray-700 px-4 py-3">
      <div className="text-xs uppercase tracking-wide text-gray-500 dark:text-gray-400">{label}</div>
      <div className={`mt-1 text-xl font-semibold tabular-nums ${color}`}>{value}</div>
      {hint && <div className="mt-1 text-[11px] leading-snug text-gray-400">{hint}</div>}
    </div>
  )
}

/* ── Coverage banner ─────────────────────────────────────────────── */

export function LakebaseCoverageBanner({ wsIds }: { wsIds: string[] }) {
  const { data } = useLakebaseCoverage(wsIds)
  if (!data || !data.billed_projects) return null
  return (
    <div className="flex items-start gap-2 rounded-lg border border-blue-200 bg-blue-50 px-4 py-3 text-sm text-blue-900 dark:border-blue-900/60 dark:bg-blue-900/20 dark:text-blue-200">
      <Info className="mt-0.5 h-4 w-4 shrink-0" />
      <div>
        Health telemetry covers <strong>{data.covered_projects.toLocaleString()}</strong> of the{' '}
        <strong>{data.billed_projects.toLocaleString()}</strong> projects billed in the last 30 days ({pct(data.covered_projects, data.billed_projects)}).
        The cards below describe only those projects. The rest send no samples to{' '}
        <code className="text-xs">system.lakebase</code>, often because they scaled to zero.
      </div>
    </div>
  )
}

/* ── Billing lifecycle ───────────────────────────────────────────── */

const LIFECYCLE: Record<string, { label: string; hint: string }> = {
  active: { label: 'Billed this week', hint: 'Compute or storage charged in the last 7 days' },
  idle_7d: { label: 'Last billed 7–30 days ago', hint: 'No charge this week: scaled to zero or deleted' },
  idle_30d: { label: 'Last billed 30–90 days ago', hint: 'Dormant: candidates to clean up' },
}

export function LakebaseLifecycleCard({ wsIds }: { wsIds: string[] }) {
  const { data, isLoading } = useLakebaseCoverage(wsIds)
  const byState = Object.fromEntries((data?.lifecycle ?? []).map((r) => [r.state, r]))
  return (
    <Card>
      <CardHeader className="pb-3">
        <CardTitle className="text-base">Project Lifecycle <span className="text-xs font-normal text-gray-400">· from billing, last 90 days</span></CardTitle>
      </CardHeader>
      <CardContent>
        {isLoading ? <Loading what="lifecycle" /> : (
          <div className="grid grid-cols-1 sm:grid-cols-3 gap-3">
            {(['active', 'idle_7d', 'idle_30d'] as const).map((k) => {
              const r = byState[k]
              const cost = k === 'active' ? r?.cost_7d : k === 'idle_7d' ? r?.cost_30d : r?.cost_90d
              return (
                <Stat
                  key={k}
                  label={LIFECYCLE[k].label}
                  value={`${(r?.projects ?? 0).toLocaleString()} projects`}
                  hint={`${LIFECYCLE[k].hint}. ${fmtUsd(cost ?? 0)} ${k === 'active' ? 'this week' : k === 'idle_7d' ? 'in the last 30 days' : 'in the last 90 days'}.`}
                />
              )
            })}
          </div>
        )}
      </CardContent>
    </Card>
  )
}

/* ── Sessions & transactions ─────────────────────────────────────── */

export function LakebaseSessionsCard({ days, grain, wsIds, wsDir }: { days: VsRange; grain: Grain; wsIds: string[]; wsDir?: Record<string, WorkspaceDirMeta> }) {
  const { data, isLoading } = useLakebaseSessions(days, wsIds)
  const rows = useMemo(() => rollupByGrain((data?.daily ?? []).map((d) => ({
    date: d.usage_date,
    commits: d.commits,
    rollbacks: d.rollbacks,
    deadlocks: d.deadlocks,
    failed_sessions: d.fatal + d.killed + d.abandoned,
  })), grain), [data, grain])
  const t = (data?.daily ?? []).reduce((a, d) => ({
    commits: a.commits + d.commits, rollbacks: a.rollbacks + d.rollbacks, deadlocks: a.deadlocks + d.deadlocks,
    sessions: a.sessions + d.sessions, failed: a.failed + d.fatal + d.killed + d.abandoned,
    bp: a.bp + d.backpressure_seconds, cpu: a.cpu + d.cpu_seconds,
  }), { commits: 0, rollbacks: 0, deadlocks: 0, sessions: 0, failed: 0, bp: 0, cpu: 0 })
  const [page, setPage] = useState(0)
  const [pageSize, setPageSize] = useState(10)
  const projects = data?.projects ?? []

  return (
    <Card>
      <CardHeader className="pb-3">
        <CardTitle className="text-base">Sessions &amp; Transactions</CardTitle>
        <p className="text-xs text-gray-500 dark:text-gray-400">
          From <code>database_counters</code> and <code>compute_counters</code>. Failed sessions are ones that ended fatally, were killed or were abandoned by the client.
          Backpressure is time the compute throttled writes because storage could not keep up.
        </p>
      </CardHeader>
      <CardContent className="space-y-4">
        {isLoading ? <Loading what="session health" /> : (
          <>
            <div className="grid grid-cols-2 lg:grid-cols-4 gap-3">
              <Stat label="Rollback rate" value={pct(t.rollbacks, t.commits + t.rollbacks)} hint={`${fmtNum(t.rollbacks)} rollbacks, ${fmtNum(t.commits)} commits. Includes the ROLLBACK connection pools send when a connection is returned, so a high rate alone is not an error`} />
              <Stat label="Deadlocks" value={fmtNum(t.deadlocks)} tone={t.deadlocks > 0 ? 'warn' : undefined} />
              <Stat label="Failed sessions" value={fmtNum(t.failed)} tone={t.failed > 0 ? 'warn' : undefined} hint={`${pct(t.failed, t.sessions)} of ${fmtNum(t.sessions)} sessions`} />
              <Stat label="Write backpressure" value={fmtMs(t.bp * 1000)} tone={t.bp > 0 ? 'warn' : undefined} hint={`${pct(t.bp, t.cpu)} of ${fmtMs(t.cpu * 1000)} CPU time`} />
            </div>
            {rows.length === 0 ? (
              <p className="py-8 text-center text-sm text-gray-400">No session counters in this range</p>
            ) : (
              <LazyChart height={240}>
                <ResponsiveContainer width="100%" height={240}>
                  <LineChart data={rows}>
                    <CartesianGrid strokeDasharray="3 3" stroke={DB_GRID} />
                    <XAxis dataKey="date" tick={{ fontSize: 12, fill: DB_AXIS_TEXT }} tickFormatter={(v: string) => bucketLabel(String(v), grain)} />
                    <YAxis yAxisId="c" tick={{ fontSize: 12, fill: DB_AXIS_TEXT }} tickFormatter={(v: number) => fmtNum(v)} />
                    <YAxis yAxisId="p" orientation="right" tick={{ fontSize: 12, fill: DB_AXIS_TEXT }} tickFormatter={(v: number) => fmtNum(v)} />
                    <Tooltip contentStyle={TOOLTIP_STYLE} labelFormatter={(v: string) => bucketLabel(String(v), grain)} formatter={(v: number, n: string) => [fmtNum(v), n]} />
                    <Legend wrapperStyle={{ fontSize: 13 }} />
                    <Line yAxisId="c" type="monotone" dataKey="commits" stroke={BRAND.navy800} strokeWidth={2} dot={false} name={`${grainAdjective(grain)} commits (left)`} />
                    <Line yAxisId="c" type="monotone" dataKey="rollbacks" stroke={BRAND.navy400} strokeWidth={2} strokeDasharray="4 3" dot={false} name="Rollbacks (left)" />
                    <Line yAxisId="p" type="monotone" dataKey="failed_sessions" stroke={BRAND.lava600} strokeWidth={2} dot={false} name="Failed sessions (right)" />
                    <Line yAxisId="p" type="monotone" dataKey="deadlocks" stroke={BRAND.yellow600} strokeWidth={2} dot={false} name="Deadlocks (right)" />
                  </LineChart>
                </ResponsiveContainer>
              </LazyChart>
            )}
            {projects.length > 0 && (
              <div className="overflow-x-auto">
                <div className="mb-2 text-sm font-medium text-gray-700 dark:text-gray-200">Projects needing attention</div>
                <table className="w-full text-sm">
                  <thead>
                    <tr className="border-b border-gray-200 dark:border-gray-700 text-left text-gray-500 dark:text-gray-400">
                      <th className="pb-2 pr-3 font-medium">Project</th>
                      <th className="pb-2 pr-3 font-medium text-right">Backpressure</th>
                      <th className="pb-2 pr-3 font-medium text-right">Failed sessions</th>
                      <th className="pb-2 pr-3 font-medium text-right">Deadlocks</th>
                      <th className="pb-2 font-medium text-right">Rollback rate</th>
                    </tr>
                  </thead>
                  <tbody className="divide-y divide-gray-100 dark:divide-gray-800">
                    {projects.slice(page * pageSize, (page + 1) * pageSize).map((p) => (
                      <tr key={`${p.workspace_id}-${p.project_id}`}>
                        <td className="py-2 pr-3">
                          <div className="text-xs font-medium text-gray-900 dark:text-gray-100" title={p.project_id}>{projectLabel(p.project_name, p.project_id)}</div>
                          <div className="text-[11px] text-gray-400 truncate max-w-[240px]">{workspaceOption(p.workspace_id, wsDir).label}</div>
                        </td>
                        <td className="py-2 pr-3 text-right tabular-nums text-gray-700 dark:text-gray-300">{p.backpressure_seconds > 0 ? fmtMs(p.backpressure_seconds * 1000) : '—'}</td>
                        <td className="py-2 pr-3 text-right tabular-nums text-gray-700 dark:text-gray-300">{p.failed_sessions ? fmtNum(p.failed_sessions) : '—'}</td>
                        <td className="py-2 pr-3 text-right tabular-nums text-gray-700 dark:text-gray-300">{p.deadlocks ? fmtNum(p.deadlocks) : '—'}</td>
                        <td className="py-2 text-right tabular-nums text-gray-500">{pct(p.rollbacks, p.commits + p.rollbacks)}</td>
                      </tr>
                    ))}
                  </tbody>
                </table>
                <TablePagination page={page} totalItems={projects.length} pageSize={pageSize} onPageChange={setPage} onPageSizeChange={setPageSize} />
              </div>
            )}
          </>
        )}
      </CardContent>
    </Card>
  )
}

/* ── Postgres errors ─────────────────────────────────────────────── */

export function LakebaseErrorsCard({ wsIds, wsDir }: { wsIds: string[]; wsDir?: Record<string, WorkspaceDirMeta> }) {
  const { data, isLoading } = useLakebaseErrors(wsIds)
  const classes = data?.classes ?? []
  const total = classes.reduce((s, c) => s + c.errors, 0)
  return (
    <Card>
      <CardHeader className="pb-3">
        <CardTitle className="text-base">Postgres Errors <span className="text-xs font-normal text-gray-400">· last 7 days, by SQLSTATE class</span></CardTitle>
      </CardHeader>
      <CardContent>
        {isLoading ? <Loading what="errors" /> : classes.length === 0 ? (
          <p className="py-8 text-center text-sm text-gray-400">No ERROR / FATAL log lines in the last 7 days</p>
        ) : (
          <div className="grid grid-cols-1 xl:grid-cols-5 gap-6">
            <div className="xl:col-span-3 overflow-x-auto">
              <table className="w-full text-sm">
                <thead>
                  <tr className="border-b border-gray-200 dark:border-gray-700 text-left text-gray-500 dark:text-gray-400">
                    <th className="pb-2 pr-3 font-medium">Class</th>
                    <th className="pb-2 pr-3 font-medium text-right">Errors</th>
                    <th className="pb-2 font-medium text-right">Projects</th>
                  </tr>
                </thead>
                <tbody className="divide-y divide-gray-100 dark:divide-gray-800">
                  {classes.slice(0, 12).map((c) => (
                    <tr key={`${c.sqlstate_class}-${c.severity}`} className="align-top">
                      <td className="py-2 pr-3">
                        <div className="flex items-center gap-2 text-xs">
                          <span className="font-mono font-semibold text-gray-900 dark:text-gray-100">{c.sqlstate_class || '—'}</span>
                          <span className="text-gray-700 dark:text-gray-200">{c.label}</span>
                          {c.severity !== 'ERROR' && (
                            <span className="rounded bg-red-50 px-1.5 py-0.5 text-[10px] font-semibold text-red-700 dark:bg-red-900/30 dark:text-red-300">{c.severity}</span>
                          )}
                        </div>
                        <div className="mt-0.5 text-[11px] text-gray-400 line-clamp-2 max-w-[520px]" title={c.sample_message}>{c.sample_message}</div>
                      </td>
                      <td className="py-2 pr-3 text-right tabular-nums text-gray-700 dark:text-gray-300">
                        {fmtNum(c.errors)} <span className="text-[11px] text-gray-400">({pct(c.errors, total)})</span>
                      </td>
                      <td className="py-2 text-right tabular-nums text-gray-500">{c.projects.toLocaleString()}</td>
                    </tr>
                  ))}
                </tbody>
              </table>
            </div>
            <div className="xl:col-span-2 overflow-x-auto">
              <div className="mb-2 text-sm font-medium text-gray-700 dark:text-gray-200">Noisiest projects</div>
              <table className="w-full text-sm">
                <thead>
                  <tr className="border-b border-gray-200 dark:border-gray-700 text-left text-gray-500 dark:text-gray-400">
                    <th className="pb-2 pr-3 font-medium">Project</th>
                    <th className="pb-2 pr-3 font-medium text-right">Errors</th>
                    <th className="pb-2 font-medium text-right">Fatal</th>
                  </tr>
                </thead>
                <tbody className="divide-y divide-gray-100 dark:divide-gray-800">
                  {(data?.projects ?? []).slice(0, 10).map((p) => (
                    <tr key={`${p.workspace_id}-${p.project_id}`}>
                      <td className="py-2 pr-3">
                        <div className="text-xs font-medium text-gray-900 dark:text-gray-100" title={p.project_id}>{projectLabel(p.project_name, p.project_id)}</div>
                        <div className="text-[11px] text-gray-400 truncate max-w-[220px]">{p.top_class} · {workspaceOption(p.workspace_id, wsDir).label}</div>
                      </td>
                      <td className="py-2 pr-3 text-right tabular-nums text-gray-700 dark:text-gray-300">{fmtNum(p.errors)}</td>
                      <td className="py-2 text-right tabular-nums text-gray-500">{p.fatal ? fmtNum(p.fatal) : '—'}</td>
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

/* ── Heaviest queries ────────────────────────────────────────────── */

export function LakebaseTopQueriesCard({ wsIds, wsDir }: { wsIds: string[]; wsDir?: Record<string, WorkspaceDirMeta> }) {
  const { data, isLoading } = useLakebaseTopQueries(wsIds)
  const [page, setPage] = useState(0)
  const [pageSize, setPageSize] = useState(10)
  const rows = data ?? []
  return (
    <Card>
      <CardHeader className="pb-3">
        <CardTitle className="text-base">Heaviest Queries <span className="text-xs font-normal text-gray-400">· last 7 days, by total execution time</span></CardTitle>
      </CardHeader>
      <CardContent>
        {isLoading ? <Loading what="queries" /> : rows.length === 0 ? (
          <p className="py-8 text-center text-sm text-gray-400">No pg_stat_statements samples in the last 7 days</p>
        ) : (
          <div className="overflow-x-auto">
            <table className="w-full text-sm">
              <thead>
                <tr className="border-b border-gray-200 dark:border-gray-700 text-left text-gray-500 dark:text-gray-400">
                  <th className="pb-2 pr-3 font-medium">Query</th>
                  <th className="pb-2 pr-3 font-medium text-right">Total time</th>
                  <th className="pb-2 pr-3 font-medium text-right">Calls</th>
                  <th className="pb-2 font-medium text-right">Mean</th>
                </tr>
              </thead>
              <tbody className="divide-y divide-gray-100 dark:divide-gray-800">
                {rows.slice(page * pageSize, (page + 1) * pageSize).map((q) => (
                  <tr key={`${q.workspace_id}-${q.project_id}-${q.queryid}`} className="align-top">
                    <td className="py-2 pr-3">
                      <code className="block max-w-[640px] truncate text-xs text-gray-900 dark:text-gray-100" title={q.query}>{q.query.replace(/\s+/g, ' ')}</code>
                      <div className="text-[11px] text-gray-400 truncate max-w-[640px]">
                        {projectLabel(q.project_name, q.project_id)}{q.branch_name ? ` · ${q.branch_name}` : ''} · {workspaceOption(q.workspace_id, wsDir).label}
                      </div>
                    </td>
                    <td className="py-2 pr-3 text-right tabular-nums text-gray-700 dark:text-gray-300">{fmtMs(q.total_exec_ms)}</td>
                    <td className="py-2 pr-3 text-right tabular-nums text-gray-700 dark:text-gray-300">{fmtNum(q.calls)}</td>
                    <td className="py-2 text-right tabular-nums text-gray-500">{q.mean_ms != null ? fmtMs(q.mean_ms) : '—'}</td>
                  </tr>
                ))}
              </tbody>
            </table>
            <TablePagination page={page} totalItems={rows.length} pageSize={pageSize} onPageChange={setPage} onPageSizeChange={setPageSize} />
          </div>
        )}
      </CardContent>
    </Card>
  )
}

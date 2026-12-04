import { Fragment, useMemo, useState } from 'react'
import { ArrowRight, Check, ChevronDown, ChevronRight, Copy, ExternalLink } from 'lucide-react'
import { Card, CardContent, CardHeader, CardTitle } from '@/components/ui/card'
import { KpiCard } from '@/components/KpiCard'
import { StackedBarChart } from '@/components/charts/StackedBarChart'
import { TablePagination } from '@/components/TablePagination'
import { SortableHeader, useSort, sortRows } from '@/components/SortableTable'
import { workspaceOption } from '@/components/WorkspaceSelect'
import { useMigrationPlan, useWorkspaceDirectory, type MigrationPlanEndpoint, type MigrationStatus } from '@/api/hooks'
import { BRAND } from '@/lib/brand'
import { GRAINS, bucketLabel, type Grain } from '@/lib/timeRange'

const fmtInt = (v: number) => Math.round(v).toLocaleString()
const fmtCompact = (v: number) =>
  v >= 1e9 ? `${(v / 1e9).toFixed(1)}B` : v >= 1e6 ? `${(v / 1e6).toFixed(1)}M` : v >= 1e3 ? `${(v / 1e3).toFixed(1)}K` : String(Math.round(v))

const STATUS_STYLE: Record<MigrationStatus, string> = {
  switch: 'bg-green-100 text-green-800 dark:bg-green-900/30 dark:text-green-300',
  no_service: 'bg-yellow-100 text-yellow-800 dark:bg-yellow-900/30 dark:text-yellow-300',
  provider_service: 'bg-blue-100 text-blue-800 dark:bg-blue-900/30 dark:text-blue-300',
  not_supported: 'bg-gray-100 text-gray-700 dark:bg-gray-800 dark:text-gray-300',
}

/** What to do for each status, in the user's terms. */
const STATUS_ACTION: Record<MigrationStatus, string> = {
  switch: 'Point callers at the Unity Gateway model service instead of the serving endpoint.',
  no_service: 'This model isn’t offered as a Unity Gateway service yet; keep it, or move callers to a similar system.ai model.',
  provider_service: 'Create a Unity Gateway model-provider service for this external model, then move callers to it.',
  not_supported: 'Custom models, feature specs and agents on Model Serving can’t move to Unity Gateway yet.',
}

function StatusBadge({ status, label }: { status: MigrationStatus; label: string }) {
  return <span className={`inline-flex rounded px-1.5 py-0.5 text-[11px] font-medium ${STATUS_STYLE[status]}`}>{label}</span>
}

function CopyButton({ text, label }: { text: string; label: string }) {
  const [done, setDone] = useState(false)
  return (
    <button type="button" onClick={() => { navigator.clipboard?.writeText(text); setDone(true); setTimeout(() => setDone(false), 1500) }}
      className="inline-flex items-center gap-1 rounded-md border border-gray-200 dark:border-gray-600 px-2 py-1 text-xs text-gray-600 dark:text-gray-300 hover:bg-gray-50 dark:hover:bg-gray-800">
      {done ? <Check className="w-3.5 h-3.5 text-green-600" /> : <Copy className="w-3.5 h-3.5" />}
      {done ? 'Copied' : label}
    </button>
  )
}

/**
 * Migration Helper: which legacy serving endpoints still take traffic that bypasses Unity
 * Gateway, what each one moves to, who calls them, and whether the move is progressing.
 * "Enforce Unity Gateway" turns legacy pay-per-token endpoints off, so these callers need
 * to move first.
 */
export function MigrationHelper() {
  const [grain, setGrain] = useState<Grain>('week')
  const { data, isLoading } = useMigrationPlan(grain)
  const { data: wsDir } = useWorkspaceDirectory()
  const [status, setStatus] = useState<MigrationStatus | ''>('')
  const [open, setOpen] = useState<string | null>(null)
  const [page, setPage] = useState(0)
  const [pageSize, setPageSize] = useState(15)
  const { sort, toggle } = useSort<string>('request_count', 'desc')
  const callerSort = useSort<string>('requests', 'desc')
  const [callerPage, setCallerPage] = useState(0)
  const [callerPageSize, setCallerPageSize] = useState(15)

  const plan = data?.plan ?? []
  const rows = useMemo(() => sortRows(plan.filter((p) => !status || p.status === status), sort,
    (r: MigrationPlanEndpoint, k) => (typeof (r as any)[k] === 'number' ? (r as any)[k] : String((r as any)[k] ?? '').toLowerCase())),
  [plan, status, sort])
  const callers = useMemo(() => sortRows(data?.callers ?? [], callerSort.sort, (r: any, k) =>
    typeof r[k] === 'number' ? r[k] : String(r[k] ?? '').toLowerCase()), [data, callerSort.sort])

  const trend = useMemo(() => (data?.trend ?? []).map((t) => ({
    label: bucketLabel(t.period, grain),
    gateway: t.gateway_requests ?? 0,
    legacy_ppt: t.legacy_pay_per_token,
    legacy_other: Math.max(0, t.legacy_requests - t.legacy_pay_per_token),
  })), [data, grain])

  if (isLoading && !data) return <div className="py-12 text-center text-gray-400 dark:text-gray-500">Loading…</div>
  if (!data?.available) {
    return <Card><CardContent className="py-12 text-center text-gray-400 dark:text-gray-500">{data?.note || 'No legacy traffic data yet.'}</CardContent></Card>
  }
  const t = data.totals
  const switchReq = data.status_summary.find((s) => s.status === 'switch')?.requests ?? 0
  const planReq = data.status_summary.reduce((s, x) => s + x.requests, 0)
  const labels = data.status_labels
  const emails = (data.callers ?? []).map((c) => c.requester).filter((r) => r && r.includes('@'))

  return (
    <div className="space-y-6">
      <p className="text-sm text-gray-600 dark:text-gray-300 max-w-4xl">
        Serving endpoints that still receive traffic outside Unity Gateway (last {data.window_days} days). Turning on
        <strong> Enforce Unity Gateway</strong> switches legacy pay-per-token endpoints off, so move these callers first.{' '}
        <a href={data.docs_url} target="_blank" rel="noopener noreferrer" className="text-blue-600 hover:underline inline-flex items-center gap-0.5">
          Unity Gateway docs <ExternalLink className="w-3 h-3" />
        </a>
      </p>

      <div className="grid grid-cols-2 md:grid-cols-5 gap-4">
        <KpiCard title="Still on legacy" value={data.legacy_share == null ? '—' : `${data.legacy_share.toFixed(1)}%`} />
        <KpiCard title={`Legacy requests (${data.window_days}d)`} value={fmtCompact(t.requests)} />
        <KpiCard title="Ready to switch" value={planReq ? `${Math.round((switchReq / planReq) * 100)}%` : '—'} />
        <KpiCard title="Endpoints to move" value={fmtInt(t.endpoints)} />
        <KpiCard title="Callers to contact" value={fmtInt(t.requesters)} />
      </div>
      <p className="text-[11px] text-gray-500 dark:text-gray-400 -mt-3">
        “Still on legacy” = legacy requests ÷ (legacy + Unity Gateway model requests) over the days both are recorded.
        “Ready to switch” = share of legacy requests on pay-per-token endpoints that already have a Unity Gateway model service.
      </p>

      <Card>
        <CardHeader className="flex flex-row items-start justify-between gap-3 space-y-0">
          <div>
            <CardTitle className="text-sm">Migration Progress</CardTitle>
            <p className="text-[11px] text-gray-400 dark:text-gray-500">Model requests through Unity Gateway vs legacy serving endpoints. Legacy history covers 90 days; Unity Gateway detail covers the days the usage tables hold.</p>
          </div>
          <div className="flex h-8 rounded-lg border border-gray-200 dark:border-gray-600 overflow-hidden text-xs" role="group" aria-label="Group by">
            {GRAINS.map((g) => (
              <button key={g.id} type="button" aria-pressed={grain === g.id} onClick={() => setGrain(g.id)}
                className={`px-3 ${grain === g.id ? 'bg-db-red text-white' : 'bg-white dark:bg-gray-700 text-gray-600 dark:text-gray-300'}`}>{g.label}</button>
            ))}
          </div>
        </CardHeader>
        <CardContent>
          <StackedBarChart data={trend} nameKey="label" series={['gateway', 'legacy_ppt', 'legacy_other']}
            colors={{ gateway: BRAND.green600, legacy_ppt: BRAND.lava600, legacy_other: BRAND.navy500 }}
            seriesLabels={{ gateway: 'Unity Gateway', legacy_ppt: 'Legacy pay-per-token', legacy_other: 'Legacy custom / external' }}
            height={260} showTotals valueFormatter={(v) => fmtCompact(Number(v))} tooltipFormatter={(v) => fmtInt(Number(v))} />
        </CardContent>
      </Card>

      <div className="grid grid-cols-1 md:grid-cols-4 gap-3">
        {(['switch', 'no_service', 'provider_service', 'not_supported'] as MigrationStatus[]).map((s) => {
          const b = data.status_summary.find((x) => x.status === s)
          const active = status === s
          return (
            <button key={s} type="button" onClick={() => { setStatus(active ? '' : s); setPage(0) }} aria-pressed={active}
              className={`text-left rounded-lg border p-3 transition-colors ${active ? 'border-db-red ring-1 ring-db-red' : 'border-gray-200 dark:border-gray-700 hover:bg-gray-50 dark:hover:bg-gray-800/50'}`}>
              <StatusBadge status={s} label={labels[s]} />
              <div className="mt-2 text-lg font-semibold tabular-nums">{fmtInt(b?.endpoints ?? 0)} <span className="text-xs font-normal text-gray-500">endpoints</span></div>
              <div className="text-xs text-gray-500 dark:text-gray-400 tabular-nums">{fmtCompact(b?.requests ?? 0)} requests</div>
              <div className="mt-1.5 text-[11px] text-gray-500 dark:text-gray-400 leading-snug">{STATUS_ACTION[s]}</div>
            </button>
          )
        })}
      </div>

      <Card>
        <CardHeader>
          <CardTitle className="text-sm">Migration Plan{status ? ` · ${labels[status]}` : ''}</CardTitle>
          <p className="text-[11px] text-gray-400 dark:text-gray-500">One row per legacy endpoint still taking traffic. Click a row for its top callers and what to do.</p>
        </CardHeader>
        <CardContent>
          <div className="overflow-x-auto">
            <table className="w-full text-sm">
              <thead className="border-b dark:border-gray-700">
                <tr>
                  <th className="w-6" />
                  <SortableHeader label="Endpoint" sortKey="endpoint_name" current={sort} onToggle={toggle} />
                  <SortableHeader label="Workspace" sortKey="workspace_id" current={sort} onToggle={toggle} />
                  <SortableHeader label="Status" sortKey="status" current={sort} onToggle={toggle} />
                  <th className="py-2 px-2 text-left text-xs text-gray-500 dark:text-gray-400">Move to</th>
                  <SortableHeader label="Requests" sortKey="request_count" current={sort} onToggle={toggle} align="right" />
                  <SortableHeader label="Callers" sortKey="requesters" current={sort} onToggle={toggle} align="right" />
                  <SortableHeader label="Last seen" sortKey="last_seen" current={sort} onToggle={toggle} />
                </tr>
              </thead>
              <tbody>
                {rows.slice(page * pageSize, (page + 1) * pageSize).map((r) => {
                  const key = `${r.workspace_id}/${r.endpoint_name}`
                  const expanded = open === key
                  return (
                    <Fragment key={key}>
                      <tr className="border-b border-gray-100 dark:border-gray-700/50 cursor-pointer hover:bg-gray-50 dark:hover:bg-gray-800/50"
                          onClick={() => setOpen(expanded ? null : key)} tabIndex={0} aria-expanded={expanded}
                          onKeyDown={(e) => { if (e.key === 'Enter' || e.key === ' ') { e.preventDefault(); setOpen(expanded ? null : key) } }}>
                        <td className="py-1.5 pl-1 text-gray-400">{expanded ? <ChevronDown className="w-3.5 h-3.5" /> : <ChevronRight className="w-3.5 h-3.5" />}</td>
                        <td className="py-1.5 px-2 font-mono text-xs truncate max-w-[260px]" title={r.endpoint_name}>{r.endpoint_name}</td>
                        <td className="py-1.5 px-2 text-xs truncate max-w-[180px]">{workspaceOption(r.workspace_id, wsDir).label}</td>
                        <td className="py-1.5 px-2"><StatusBadge status={r.status} label={labels[r.status]} /></td>
                        <td className="py-1.5 px-2 font-mono text-xs">
                          {r.replacement ? <span className="inline-flex items-center gap-1"><ArrowRight className="w-3 h-3 text-green-600" />{r.replacement}</span> : '—'}
                        </td>
                        <td className="py-1.5 px-2 text-right tabular-nums">{fmtInt(r.request_count)}</td>
                        <td className="py-1.5 px-2 text-right tabular-nums">{fmtInt(r.requesters)}</td>
                        <td className="py-1.5 px-2 text-xs text-gray-500 dark:text-gray-400">{r.last_seen ? r.last_seen.slice(0, 10) : '—'}</td>
                      </tr>
                      {expanded && (
                        <tr className="border-b border-gray-100 dark:border-gray-700/50 bg-gray-50/60 dark:bg-gray-800/30">
                          <td />
                          <td colSpan={7} className="px-2 py-3">
                            <div className="grid grid-cols-1 md:grid-cols-2 gap-6 text-xs">
                              <div>
                                <div className="font-medium text-gray-500 dark:text-gray-400 mb-1">What to do</div>
                                <p className="text-gray-700 dark:text-gray-200">{STATUS_ACTION[r.status]}</p>
                                <dl className="mt-2 grid grid-cols-[7rem_1fr] gap-y-0.5 text-gray-500 dark:text-gray-400">
                                  <dt>Kind</dt><dd>{r.is_pay_per_token ? 'Pay-per-token foundation model' : (r.entity_type || 'Unknown').replace(/_/g, ' ').toLowerCase()}</dd>
                                  {r.served_model && <><dt>Serves</dt><dd className="font-mono">{r.served_model}</dd></>}
                                  {r.task && <><dt>Task</dt><dd>{r.task}</dd></>}
                                  {r.replacement && <><dt>Replacement</dt><dd className="font-mono text-green-700 dark:text-green-400">{r.replacement}</dd></>}
                                </dl>
                              </div>
                              <div>
                                <div className="font-medium text-gray-500 dark:text-gray-400 mb-1">Top callers</div>
                                {(r.top_requesters ?? []).length === 0 ? <div className="text-gray-400">None recorded</div> : (
                                  <ul className="space-y-0.5">
                                    {r.top_requesters.map((c) => (
                                      <li key={c.requester} className="flex justify-between gap-2">
                                        <span className="truncate" title={c.requester}>{c.requester}</span>
                                        <span className="tabular-nums text-gray-500">{fmtInt(c.request_count)}</span>
                                      </li>
                                    ))}
                                  </ul>
                                )}
                              </div>
                            </div>
                          </td>
                        </tr>
                      )}
                    </Fragment>
                  )
                })}
              </tbody>
            </table>
          </div>
          <TablePagination page={page} totalItems={rows.length} pageSize={pageSize} onPageChange={setPage} onPageSizeChange={setPageSize} />
        </CardContent>
      </Card>

      <Card>
        <CardHeader className="flex flex-row items-start justify-between gap-3 space-y-0">
          <div>
            <CardTitle className="text-sm">Callers to Contact</CardTitle>
            <p className="text-[11px] text-gray-400 dark:text-gray-500">People and service principals still calling legacy endpoints (top {callers.length.toLocaleString()} by requests).</p>
          </div>
          {emails.length > 0 && <CopyButton text={emails.join(', ')} label={`Copy ${emails.length} emails`} />}
        </CardHeader>
        <CardContent>
          <div className="overflow-x-auto">
            <table className="w-full text-sm">
              <thead className="border-b dark:border-gray-700">
                <tr>
                  <SortableHeader label="Caller" sortKey="requester" current={callerSort.sort} onToggle={callerSort.toggle} />
                  <SortableHeader label="Requests" sortKey="requests" current={callerSort.sort} onToggle={callerSort.toggle} align="right" />
                  <SortableHeader label="Endpoints" sortKey="endpoints" current={callerSort.sort} onToggle={callerSort.toggle} align="right" />
                  <SortableHeader label="Pay-per-token share" sortKey="pay_per_token_requests" current={callerSort.sort} onToggle={callerSort.toggle} align="right" />
                  <SortableHeader label="Last seen" sortKey="last_seen" current={callerSort.sort} onToggle={callerSort.toggle} />
                </tr>
              </thead>
              <tbody>
                {callers.slice(callerPage * callerPageSize, (callerPage + 1) * callerPageSize).map((c) => (
                  <tr key={c.requester} className="border-b border-gray-100 dark:border-gray-700/50">
                    <td className="py-1.5 px-2 truncate max-w-[300px]" title={c.requester}>{c.requester}</td>
                    <td className="py-1.5 px-2 text-right tabular-nums">{fmtInt(c.requests)}</td>
                    <td className="py-1.5 px-2 text-right tabular-nums">{fmtInt(c.endpoints)}</td>
                    <td className="py-1.5 px-2 text-right tabular-nums">{c.requests ? `${Math.round((c.pay_per_token_requests / c.requests) * 100)}%` : '—'}</td>
                    <td className="py-1.5 px-2 text-xs text-gray-500 dark:text-gray-400">{c.last_seen ? c.last_seen.slice(0, 10) : '—'}</td>
                  </tr>
                ))}
              </tbody>
            </table>
          </div>
          <TablePagination page={callerPage} totalItems={callers.length} pageSize={callerPageSize}
                           onPageChange={setCallerPage} onPageSizeChange={setCallerPageSize} />
        </CardContent>
      </Card>
    </div>
  )
}

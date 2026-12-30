import { useMemo, useState } from 'react'
import { ArrowRight, Check, Copy, ExternalLink } from 'lucide-react'
import { Card, CardContent, CardHeader, CardTitle } from '@/components/ui/card'
import { KpiCard } from '@/components/KpiCard'
import { StackedBarChart } from '@/components/charts/StackedBarChart'
import { SortablePagedTable } from '@/components/SortablePagedTable'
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
  const plan = data?.plan ?? []
  const rows = useMemo<MigrationPlanEndpoint[]>(() => plan.filter((p) => !status || p.status === status), [plan, status])
  const callers = useMemo(() => data?.callers ?? [], [data])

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
            <button key={s} type="button" onClick={() => setStatus(active ? '' : s)} aria-pressed={active}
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
          <SortablePagedTable rows={rows} rowKey={(r) => `${r.workspace_id}/${r.endpoint_name}`} defaultSort="request_count"
            search={(r) => `${r.endpoint_name} ${workspaceOption(r.workspace_id, wsDir).label} ${r.replacement ?? ''} ${r.served_model ?? ''} ${(r.top_requesters ?? []).map((c) => c.requester).join(' ')}`}
            searchPlaceholder="Search endpoints, workspaces or callers…"
            columns={[
              { key: 'endpoint_name', label: 'Endpoint', className: 'font-mono text-xs truncate max-w-[260px]',
                render: (r) => <span title={r.endpoint_name}>{r.endpoint_name}</span> },
              { key: 'workspace_id', label: 'Workspace', className: 'text-xs truncate max-w-[180px]',
                sortValue: (r) => workspaceOption(r.workspace_id, wsDir).label, render: (r) => workspaceOption(r.workspace_id, wsDir).label },
              { key: 'status', label: 'Status', render: (r) => <StatusBadge status={r.status} label={labels[r.status]} /> },
              { key: 'replacement', label: 'Move to', className: 'font-mono text-xs', render: (r) => (
                r.replacement ? <span className="inline-flex items-center gap-1"><ArrowRight className="w-3 h-3 text-green-600" />{r.replacement}</span> : '—') },
              { key: 'request_count', label: 'Requests', align: 'right', render: (r) => fmtInt(r.request_count) },
              { key: 'requesters', label: 'Callers', align: 'right', render: (r) => fmtInt(r.requesters) },
              { key: 'last_seen', label: 'Last seen', className: 'text-xs text-gray-500 dark:text-gray-400',
                render: (r) => (r.last_seen ? r.last_seen.slice(0, 10) : '—') },
            ]}
            expand={(r) => (
                          <div className="px-2 py-3">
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
                          </div>
            )} />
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
          <SortablePagedTable rows={callers} rowKey={(c) => c.requester} defaultSort="requests"
            search={(c) => c.requester} searchPlaceholder="Search callers…" columns={[
              { key: 'requester', label: 'Caller', className: 'truncate max-w-[300px]', render: (c) => <span title={c.requester}>{c.requester}</span> },
              { key: 'requests', label: 'Requests', align: 'right', render: (c) => fmtInt(c.requests) },
              { key: 'endpoints', label: 'Endpoints', align: 'right', render: (c) => fmtInt(c.endpoints) },
              { key: 'pay_per_token_requests', label: 'Pay-per-token share', align: 'right',
                sortValue: (c) => (c.requests ? c.pay_per_token_requests / c.requests : 0),
                render: (c) => (c.requests ? `${Math.round((c.pay_per_token_requests / c.requests) * 100)}%` : '—') },
              { key: 'last_seen', label: 'Last seen', className: 'text-xs text-gray-500 dark:text-gray-400',
                render: (c) => (c.last_seen ? c.last_seen.slice(0, 10) : '—') },
            ]} />
        </CardContent>
      </Card>
    </div>
  )
}

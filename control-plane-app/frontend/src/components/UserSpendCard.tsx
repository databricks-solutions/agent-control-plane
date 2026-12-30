import { Fragment, useMemo, useState } from 'react'
import { daysAgo, spendLabel, spendSourceNote } from '@/lib/spendSource'
import { ChevronDown, ChevronRight, Search, UserRound } from 'lucide-react'
import { Card, CardContent, CardHeader, CardTitle } from '@/components/ui/card'
import { TablePagination } from '@/components/TablePagination'
import { SortableHeader, useSort, sortRows } from '@/components/SortableTable'
import { useUserSpend, useUserSpendDetail, useWorkspaceDirectory, type UserSpendMixRow, type UserSpendRow } from '@/api/hooks'
import { workspaceOption } from '@/components/WorkspaceSelect'
import { MODEL_CREATOR_COLORS } from '@/lib/modelCreator'
import { BRAND } from '@/lib/brand'
import { useChartColor } from '@/lib/useChartColor'

const fmtUsd = (v: number | null | undefined) => {
  if (v === null || v === undefined) return '—'
  if (v >= 1e6) return `$${(v / 1e6).toFixed(2)}M`
  if (v >= 1000) return `$${(v / 1000).toFixed(1)}k`
  if (v >= 10) return `$${v.toFixed(0)}`
  return v ? `$${v.toFixed(2)}` : '$0'
}
const fmtCompact = (v: number) =>
  v >= 1e9 ? `${(v / 1e9).toFixed(1)}B` : v >= 1e6 ? `${(v / 1e6).toFixed(1)}M` : v >= 1e3 ? `${(v / 1e3).toFixed(1)}K` : String(Math.round(v))
const fmtPct = (v: number | null | undefined, d = 1) => (v === null || v === undefined ? '—' : `${v.toFixed(d)}%`)

/** A service principal shows up as its application id (a UUID). */
const isSp = (r: string) => /^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/i.test(r)

function MixList({ title, rows, color, label, mono = true }: { title: string; rows: UserSpendMixRow[]; color: (r: UserSpendMixRow) => string; label?: (r: UserSpendMixRow) => string; mono?: boolean }) {
  const max = Math.max(1e-9, ...rows.map((r) => r.est_spend_usd))
  const total = rows.reduce((s, r) => s + r.est_spend_usd, 0)
  return (
    <div>
      <div className="text-xs font-medium text-gray-500 dark:text-gray-400 mb-2">{title}</div>
      {rows.length === 0 ? <div className="text-xs text-gray-400">None</div> : (
        <ul className="space-y-1.5">
          {rows.slice(0, 8).map((r) => (
            <li key={r.name} className="grid grid-cols-[minmax(0,1fr)_5rem_4rem] items-center gap-2 text-xs">
              <div className="min-w-0">
                <div className={`truncate ${mono ? 'font-mono' : ''}`} title={r.name}>{label ? label(r) : r.name}</div>
                <div className="h-1.5 mt-0.5 rounded-sm bg-gray-100 dark:bg-gray-700/60 overflow-hidden">
                  <div className="h-full rounded-sm" style={{ width: `${(r.est_spend_usd / max) * 100}%`, backgroundColor: color(r) }} />
                </div>
              </div>
              <span className="text-right tabular-nums">{fmtUsd(r.est_spend_usd)}</span>
              <span className="text-right tabular-nums text-gray-400">{total ? `${((r.est_spend_usd / total) * 100).toFixed(0)}%` : '—'}</span>
            </li>
          ))}
        </ul>
      )}
    </div>
  )
}

function UserDetail({ requester, workspaceIds }: { requester: string; workspaceIds: string[] }) {
  const { data, isLoading } = useUserSpendDetail(requester, workspaceIds)
  const cc = useChartColor()
  const { data: wsDir } = useWorkspaceDirectory()
  if (isLoading) return <div className="py-4 text-xs text-gray-400">Loading…</div>
  if (!data) return null
  return (
    <div className="grid grid-cols-1 md:grid-cols-3 gap-6 py-3">
      <MixList title="Models" rows={data.models} color={(r) => cc(MODEL_CREATOR_COLORS[r.creator || ''] ?? BRAND.navy400)} />
      <MixList title="Services" rows={data.services} color={() => cc(BRAND.navy800)} />
      <MixList title="Workspaces" rows={data.workspaces} color={() => BRAND.blue600} mono={false}
        label={(r) => workspaceOption(r.name, wsDir).label} />
    </div>
  )
}

/**
 * Per-user model spend over the last 30 days: per request (actual request cost from the
 * Unity Gateway cost table, estimated before it existed) next to billed (system.billing run_by), with active days, average daily spend, cache hit
 * rate, long-context spend and the user's top model and service. Click a row for the
 * user's model, service and workspace mix.
 */
export function UserSpendCard({ workspaceIds }: { workspaceIds: string[] }) {
  const { data, isLoading, isFetching } = useUserSpend(workspaceIds)
  const [q, setQ] = useState('')
  const [open, setOpen] = useState<string | null>(null)
  const [page, setPage] = useState(0)
  const [pageSize, setPageSize] = useState(15)
  const { sort, toggle } = useSort<string>('est_spend_usd', 'desc')
  const rows = useMemo(() => {
    const needle = q.trim().toLowerCase()
    const filtered = (data?.users ?? []).filter((u) => !needle || u.requester.toLowerCase().includes(needle)
      || (u.top_model || '').toLowerCase().includes(needle))
    return sortRows(filtered, sort, (r: UserSpendRow, k) =>
      k === 'requester' || k === 'top_model' ? String((r as any)[k] || '').toLowerCase() : Number((r as any)[k] ?? -Infinity))
  }, [data, q, sort])

  if (isLoading) return null
  if (!data?.available) return null
  const t = data.totals
  const windowStart = daysAgo(data.window_days)
  const spendCol = spendLabel(data.spend_source, windowStart)
  return (
    <Card>
      <CardHeader className="space-y-2">
        <div className="flex flex-wrap items-start justify-between gap-3">
          <div>
            <CardTitle className="text-base flex items-center gap-2">
              <UserRound className="w-4 h-4 text-blue-600" /> Model Spend by User (30 days)
              {isFetching && <span className="text-[10px] font-normal text-gray-400">updating…</span>}
            </CardTitle>
            <p className="text-[11px] text-gray-400 dark:text-gray-500 mt-0.5 max-w-3xl">
              {spendSourceNote(data.spend_source, windowStart)} Billed = gateway-attributed Model Serving
              charges for the same person. Cache hit = cached input ÷ input tokens. Long context = spend the provider prices
              at its long-context rate. Click a user for their model, service and workspace mix.
              {data.approx_active_days && ' Active days are the most in any one of your workspaces.'}
            </p>
          </div>
          <div className="relative">
            <Search className="w-3.5 h-3.5 text-gray-400 absolute left-2 top-1/2 -translate-y-1/2" />
            <input
              value={q} onChange={(e) => { setQ(e.target.value); setPage(0) }} placeholder="Search users or models…"
              className="h-8 w-64 rounded-md border border-gray-200 dark:border-gray-700 bg-white dark:bg-gray-800 pl-7 pr-2 text-xs"
              aria-label="Search users or models"
            />
          </div>
        </div>
        <dl className="grid grid-cols-2 md:grid-cols-5 gap-3 text-xs">
          {[
            ['Users', (t.users ?? 0).toLocaleString()],
            [spendCol, fmtUsd(t.est_spend_usd)],
            ['Top 10 users', fmtPct(t.top10_share)],
            ['Cache hit', fmtPct(t.cache_hit_rate)],
            ['Long-context spend', `${fmtUsd(t.long_ctx_spend_usd)} · ${fmtPct(t.long_ctx_share)}`],
          ].map(([k, v]) => (
            <div key={k} className="rounded-md bg-gray-50 dark:bg-gray-800/60 px-3 py-2">
              <dt className="text-gray-500 dark:text-gray-400">{k}</dt>
              <dd className="text-sm font-semibold tabular-nums mt-0.5">{v}</dd>
            </div>
          ))}
        </dl>
      </CardHeader>
      <CardContent>
        <div className="overflow-x-auto">
          <table className="w-full text-sm">
            <thead className="border-b dark:border-gray-700">
              <tr>
                <th className="w-6" />
                <SortableHeader label="User" sortKey="requester" current={sort} onToggle={toggle} />
                <SortableHeader label={spendCol} sortKey="est_spend_usd" current={sort} onToggle={toggle} align="right" />
                <SortableHeader label="Billed" sortKey="billed_usd" current={sort} onToggle={toggle} align="right" />
                <SortableHeader label="Share" sortKey="share" current={sort} onToggle={toggle} align="right" />
                <SortableHeader label="Active days" sortKey="active_days" current={sort} onToggle={toggle} align="right" />
                <SortableHeader label="Avg / day" sortKey="avg_daily_usd" current={sort} onToggle={toggle} align="right" />
                <SortableHeader label="Cache hit" sortKey="cache_hit_rate" current={sort} onToggle={toggle} align="right" />
                <SortableHeader label="Long-context $" sortKey="long_ctx_spend_usd" current={sort} onToggle={toggle} align="right" />
                <th className="w-4" />
                <SortableHeader label="Top model" sortKey="top_model" current={sort} onToggle={toggle} />
              </tr>
            </thead>
            <tbody>
              {rows.slice(page * pageSize, (page + 1) * pageSize).map((u) => {
                const expanded = open === u.requester
                return (
                  <Fragment key={u.requester}>
                    <tr
                      className="border-b border-gray-100 dark:border-gray-700/50 cursor-pointer hover:bg-gray-50 dark:hover:bg-gray-800/50"
                      onClick={() => setOpen(expanded ? null : u.requester)}
                      onKeyDown={(e) => { if (e.key === 'Enter' || e.key === ' ') { e.preventDefault(); setOpen(expanded ? null : u.requester) } }}
                      tabIndex={0} aria-expanded={expanded}
                    >
                      <td className="py-1.5 pl-1 text-gray-400">{expanded ? <ChevronDown className="w-3.5 h-3.5" /> : <ChevronRight className="w-3.5 h-3.5" />}</td>
                      <td className="py-1.5 px-2 truncate max-w-[260px]" title={u.requester}>
                        {u.requester}
                        {isSp(u.requester) && <span className="ml-1.5 text-[10px] text-gray-400">service principal</span>}
                      </td>
                      <td className="py-1.5 px-2 text-right tabular-nums" title={u.unpriced_tokens ? `${fmtCompact(u.unpriced_tokens)} tokens without a price aren't included` : undefined}>{fmtUsd(u.est_spend_usd)}</td>
                      <td className="py-1.5 px-2 text-right tabular-nums">{fmtUsd(u.billed_usd)}</td>
                      <td className="py-1.5 px-2 text-right tabular-nums">{fmtPct(u.share)}</td>
                      <td className="py-1.5 px-2 text-right tabular-nums">{u.active_days}</td>
                      <td className="py-1.5 px-2 text-right tabular-nums">{fmtUsd(u.avg_daily_usd)}</td>
                      <td className="py-1.5 px-2 text-right tabular-nums">{fmtPct(u.cache_hit_rate)}</td>
                      <td className="py-1.5 px-2 text-right tabular-nums" title={u.long_ctx_requests ? `${u.long_ctx_requests.toLocaleString()} long-context requests` : undefined}>{u.long_ctx_spend_usd ? fmtUsd(u.long_ctx_spend_usd) : '—'}</td>
                      <td />
                      <td className="py-1.5 px-2 font-mono text-xs text-gray-500 dark:text-gray-400 truncate max-w-[200px]" title={u.top_service ? `top service: ${u.top_service}` : undefined}>{u.top_model || '—'}</td>
                    </tr>
                    {expanded && (
                      <tr className="border-b border-gray-100 dark:border-gray-700/50 bg-gray-50/60 dark:bg-gray-800/30">
                        <td />
                        <td colSpan={10} className="px-2"><UserDetail requester={u.requester} workspaceIds={workspaceIds} /></td>
                      </tr>
                    )}
                  </Fragment>
                )
              })}
            </tbody>
          </table>
        </div>
        <TablePagination page={page} totalItems={rows.length} pageSize={pageSize} onPageChange={setPage} onPageSizeChange={setPageSize} />
        {data.truncated && <p className="text-[11px] text-gray-400 mt-2">Showing the top 500 users by spend.</p>}
      </CardContent>
    </Card>
  )
}

/**
 * AI Gateway › Coding Agents › depth (P4): who uses which coding agent and how heavily.
 * Active users by harness over time, per-harness depth (sessions per user, tokens and
 * cost per session, subagent use), sessions by model, session-size distributions and the
 * heaviest users. Every card follows the page's date range and grain (clamped to the 30
 * days the usage data keeps) and the harness chips at the top of the section.
 *
 * Harnesses are families: raw `coding_agent` values that are the same product (copilot,
 * copilot-cli, Github Copilot Chat…) fold into one row; the raw names show on expand.
 * Some harnesses send no session id (Cursor, Antigravity…): their per-session figures
 * don't exist and show "—", never 0.
 */
import { useEffect, useMemo, useState } from 'react'
import { Bot } from 'lucide-react'
import { Card, CardContent, CardHeader, CardTitle } from '@/components/ui/card'
import { BarChart } from '@/components/charts/BarChart'
import { StackedBarChart } from '@/components/charts/StackedBarChart'
import { SortablePagedTable, type Column } from '@/components/SortablePagedTable'
import { SnapshotNote, rangeText, servedRange } from '@/components/RangeClampNote'
import { useCodingDepth, type CodingDepth, type CodingDepthHarness } from '@/api/hooks'
import { bucketLabel, grainAdjective, type Grain } from '@/lib/timeRange'
import { DB_COLORS } from '@/lib/brand'
import { MODEL_CREATOR_COLORS, sortCreators } from '@/lib/modelCreator'
import { spendLabel, spendSourceNote } from '@/lib/spendSource'
import { formatNumber } from '@/lib/utils'

type GwRange = { start: string; end: string; days: number }

/* ── formatting ────────────────────────────────────────────────── */

const compact = (v: number | null | undefined) => {
  if (v == null) return '—'
  const n = Number(v)
  return n >= 1e9 ? `${(n / 1e9).toFixed(1)}B` : n >= 1e6 ? `${(n / 1e6).toFixed(1)}M`
    : n >= 1e3 ? `${(n / 1e3).toFixed(1)}K` : String(Math.round(n))
}
const usd = (v: number | null | undefined) => {
  if (v == null) return '—'
  const n = Number(v)
  return n >= 1e6 ? `$${(n / 1e6).toFixed(2)}M` : n >= 1000 ? `$${(n / 1000).toFixed(1)}k`
    : n >= 10 ? `$${n.toFixed(0)}` : n >= 0.01 ? `$${n.toFixed(2)}` : n > 0 ? '<$0.01' : '$0'
}
const pct = (v: number | null | undefined) => (v == null ? '—' : `${Number(v).toFixed(v < 10 ? 1 : 0)}%`)
const ratio = (v: number | null | undefined) => (v == null ? '—' : Number(v).toFixed(1))
const num = (v: number | null | undefined) => (v == null ? '—' : formatNumber(Number(v)))

const NO_SESSIONS = "This harness doesn't report sessions (it sends no session id), so per-session figures aren't available."

/** A per-session cell: "—" with an explanation for harnesses that don't report sessions. */
function PerSession({ h, children }: { h: CodingDepthHarness; children: React.ReactNode }) {
  if (!h.has_sessions) return <span title={NO_SESSIONS} className="text-gray-400 dark:text-gray-500 cursor-help">—</span>
  return <>{children}</>
}

const Muted = ({ children }: { children: React.ReactNode }) => (
  <div className="py-10 text-center text-sm text-gray-400 dark:text-gray-500">{children}</div>
)

/** Loading / restricted / not-synced / empty states (same pattern as the Performance cards). */
function StateGate({ isLoading, data, children }: {
  isLoading: boolean; data?: CodingDepth; children: React.ReactNode
}) {
  if (isLoading && !data) return <Muted>Loading…</Muted>
  if (data?.restricted)
    return <Muted>This view is account-wide, so it's only shown to account admins (or when the app's access mode is <em>open</em>).</Muted>
  if (data && data.available === false)
    return <Muted>{data.note || 'This data fills in after the next discovery run.'}</Muted>
  if (!data?.kpis?.users) return <Muted>No coding-agent traffic in this date range.</Muted>
  return <>{children}</>
}

/** KPI tile with an optional second line (p90, per-session detail). */
function Stat({ title, value, sub }: { title: string; value: string; sub?: string }) {
  return (
    <div className="rounded-lg border border-gray-200 dark:border-gray-700 bg-white dark:bg-gray-900 p-4">
      <div className="text-xs font-medium text-gray-500 dark:text-gray-400">{title}</div>
      <div className="mt-1 text-2xl font-semibold tabular-nums text-gray-900 dark:text-gray-100">{value}</div>
      {sub && <div className="mt-0.5 text-[11px] text-gray-400 dark:text-gray-500">{sub}</div>}
    </div>
  )
}

function Chips({ value, options, onChange }: {
  value: string; options: Array<{ id: string; label: string; n?: number }>; onChange: (v: string) => void
}) {
  return (
    <div className="flex flex-wrap gap-1" role="group" aria-label="Harness">
      {options.map((o) => (
        <button key={o.id || 'all'} type="button" aria-pressed={value === o.id} onClick={() => onChange(o.id)}
          className={`px-2.5 py-1 rounded-md text-xs font-medium ${value === o.id
            ? 'bg-gray-900 text-white dark:bg-gray-100 dark:text-gray-900'
            : 'text-gray-500 hover:bg-gray-100 dark:text-gray-400 dark:hover:bg-gray-800'}`}>
          {o.label}{o.n != null && <span className="ml-1 opacity-60 tabular-nums">{compact(o.n)}</span>}
        </button>
      ))}
    </div>
  )
}

const OTHER = 'Other'

/* ── section ───────────────────────────────────────────────────── */

/**
 * The depth section of Coding Agents: harness chips, depth KPIs, active users by harness,
 * the harness depth table, sessions by model, session-size distributions and top users.
 */
export function CodingDepthSection({ range, grain }: { range: GwRange; grain: Grain }) {
  const [harness, setHarness] = useState('')
  const { data, isLoading, isPlaceholderData } = useCodingDepth({ ...range, grain }, harness || undefined)

  // Chip list: the families from the unfiltered view (a filtered response only lists the
  // picked harness), kept while a chip is selected so the others stay clickable. Only a
  // fresh unfiltered response rebuilds it: the placeholder after clicking All can still be
  // the previous one-harness response.
  const [families, setFamilies] = useState<Array<{ id: string; label: string; n: number }>>([])
  useEffect(() => {
    if (!harness && !isPlaceholderData && data && !data.harness && data.harnesses) {
      setFamilies(data.harnesses.map((h) => ({ id: h.harness, label: h.harness, n: h.users })))
    }
  }, [harness, isPlaceholderData, data])
  const chipOptions = useMemo(() => {
    const opts = [{ id: '', label: 'All' }, ...families]
    if (harness && !families.some((f) => f.id === harness)) opts.push({ id: harness, label: harness, n: 0 })
    return opts
  }, [families, harness])

  const k = data?.kpis
  const spendCol = spendLabel(data?.spend_source, range.start)

  return (
    <section className="space-y-4">
      <Card>
        <CardHeader>
          <div className="flex flex-wrap items-start justify-between gap-3">
            <div>
              <CardTitle className="text-base flex items-center gap-2">
                <Bot className="w-4 h-4 text-db-red" /> Coding-Agent Usage Depth
              </CardTitle>
              <p className="text-[11px] text-gray-400 dark:text-gray-500">
                {rangeText(servedRange(range, data?.window))}{harness ? ` · ${harness}` : ' · all harnesses'}.
                {' '}How many people use each coding agent, how much they use it, and what a session costs.
                {data?.spend_source && ` ${spendSourceNote(data.spend_source, range.start)}`}
                <SnapshotNote served={data?.window} />
              </p>
            </div>
            {families.length > 1 && <Chips value={harness} options={chipOptions} onChange={setHarness} />}
          </div>
        </CardHeader>
        <CardContent className="space-y-6">
          <StateGate isLoading={isLoading} data={data}>
            <div className="grid grid-cols-2 md:grid-cols-5 gap-3">
              <Stat title="Active Users" value={num(k?.users)} sub={`${num(k?.sessions)} sessions`} />
              <Stat title="Sessions per User" value={ratio(k?.sessions_per_user)} sub="users with sessions" />
              <Stat title="Tokens per Session" value={compact(k?.tokens_per_session_median)}
                sub={`median · p90 ${compact(k?.tokens_per_session_p90)}`} />
              <Stat title={`${spendCol} per Session`} value={usd(k?.cost_per_session_median)}
                sub={`median · p90 ${usd(k?.cost_per_session_p90)}`} />
              <Stat title="Sessions Using Subagents" value={pct(k?.subagent_session_pct)}
                sub={k?.subagents_per_session != null ? `${ratio(k.subagents_per_session)} subagents per such session` : undefined} />
            </div>
            <ActiveUsersChart data={data!} grain={grain} />
            <HarnessTable data={data!} spendCol={spendCol} />
          </StateGate>
        </CardContent>
      </Card>

      {data && data.available !== false && !data.restricted && !!k?.users && (
        <>
          <div className="grid grid-cols-1 lg:grid-cols-2 gap-6">
            <SessionsByModelCard data={data} spendCol={spendCol} />
            <DistributionCard data={data} spendCol={spendCol} />
          </div>
          <TopUsersCard data={data} spendCol={spendCol} />
        </>
      )}
    </section>
  )
}

/* ── active users by harness ───────────────────────────────────── */

function ActiveUsersChart({ data, grain }: { data: CodingDepth; grain: Grain }) {
  const { rows, series, colors } = useMemo(() => {
    const trend = data.active_users_trend ?? []
    const keys = new Set<string>()
    trend.forEach((t) => Object.keys(t).forEach((key) => { if (key !== 'period' && key !== 'total') keys.add(key) }))
    // Biggest harnesses first, "Other" last, so the stack order is stable.
    const totals: Record<string, number> = {}
    trend.forEach((t) => keys.forEach((key) => { totals[key] = (totals[key] ?? 0) + (Number(t[key]) || 0) }))
    const series = [...keys].sort((a, b) => (a === OTHER ? 1 : b === OTHER ? -1 : totals[b] - totals[a]))
    const colors = Object.fromEntries(series.map((s, i) => [s, s === OTHER ? '#90A5B1' : DB_COLORS[i % DB_COLORS.length]]))
    const rows = trend.map((t) => ({ ...t, period: bucketLabel(String(t.period), grain) }))
    return { rows, series, colors }
  }, [data.active_users_trend, grain])

  if (rows.length === 0) return null
  return (
    <div>
      <h4 className="text-sm font-medium text-gray-700 dark:text-gray-200">{grainAdjective(grain)} Active Users by Harness</h4>
      <p className="text-[11px] text-gray-400 dark:text-gray-500 mb-2">
        Each bar counts a person once per harness in that {grain}; someone using two harnesses appears in both, and
        bars don't add up across {grain}s (a regular user is in every one).
      </p>
      <StackedBarChart data={rows} nameKey="period" series={series} colors={colors} height={260}
        valueFormatter={(v) => compact(Number(v))} tooltipFormatter={(v) => num(Number(v))} />
    </div>
  )
}

/* ── harness depth table ───────────────────────────────────────── */

function HarnessTable({ data, spendCol }: { data: CodingDepth; spendCol: string }) {
  const rows = useMemo(() => data.harnesses ?? [], [data.harnesses])
  const columns: Column<CodingDepthHarness>[] = useMemo(() => [
    { key: 'harness', label: 'Harness', className: 'font-medium whitespace-nowrap',
      render: (h) => <>{h.harness}{h.variants.length > 1 && <span className="ml-1 text-[11px] text-gray-400">×{h.variants.length}</span>}</> },
    { key: 'users', label: 'Users', align: 'right', render: (h) => num(h.users) },
    { key: 'avg_daily_users', label: 'Avg / day', align: 'right', render: (h) => ratio(h.avg_daily_users) },
    { key: 'peak_daily_users', label: 'Peak / day', align: 'right', render: (h) => num(h.peak_daily_users) },
    { key: 'sessions', label: 'Sessions', align: 'right', sortValue: (h) => (h.has_sessions ? h.sessions : null),
      render: (h) => <PerSession h={h}>{num(h.sessions)}</PerSession> },
    { key: 'sessions_per_user', label: 'Sessions / user', align: 'right',
      sortValue: (h) => (h.has_sessions ? h.sessions_per_user : null),
      render: (h) => <PerSession h={h}>{ratio(h.sessions_per_user)}</PerSession> },
    { key: 'tokens_per_session_median', label: 'Tokens / session', align: 'right',
      sortValue: (h) => (h.has_sessions ? h.tokens_per_session_median : null),
      render: (h) => <PerSession h={h}>{compact(h.tokens_per_session_median)}</PerSession> },
    { key: 'cost_per_session_median', label: `${spendCol} / session`, align: 'right',
      sortValue: (h) => (h.has_sessions ? h.cost_per_session_median : null),
      render: (h) => <PerSession h={h}>{usd(h.cost_per_session_median)}</PerSession> },
    { key: 'cost_per_session_p90', label: 'p90 / session', align: 'right',
      sortValue: (h) => (h.has_sessions ? h.cost_per_session_p90 : null),
      render: (h) => <PerSession h={h}>{usd(h.cost_per_session_p90)}</PerSession> },
    { key: 'subagent_session_pct', label: 'Subagent sessions', align: 'right',
      sortValue: (h) => (h.has_sessions ? h.subagent_session_pct : null),
      render: (h) => <PerSession h={h}>{pct(h.subagent_session_pct)}</PerSession> },
    { key: 'cost_usd', label: spendCol, align: 'right', render: (h) => usd(h.cost_usd) },
    { key: 'models', label: 'Models', align: 'right', render: (h) => num(h.models) },
    { key: 'top_model', label: 'Top model', className: 'font-mono text-xs truncate max-w-[200px]',
      render: (h) => <span title={h.top_model ?? undefined}>{h.top_model ?? '—'}</span> },
  ], [spendCol])

  return (
    <div>
      <h4 className="text-sm font-medium text-gray-700 dark:text-gray-200 mb-2">By Harness</h4>
      <SortablePagedTable rows={rows} columns={columns} defaultSort="users" rowKey={(h) => h.harness}
        search={(h) => `${h.harness} ${h.variants.join(' ')} ${h.top_model ?? ''}`}
        searchPlaceholder="Search harnesses or models…" empty="No coding-agent traffic in this date range."
        expand={(h) => (
          <div className="px-6 py-3 text-xs text-gray-600 dark:text-gray-300 space-y-1">
            <div>
              <span className="text-gray-400 dark:text-gray-500">Reported as: </span>
              {h.variants.map((v) => (
                <code key={v} className="mr-1.5 rounded bg-gray-100 dark:bg-gray-800 px-1.5 py-0.5">{v}</code>
              ))}
            </div>
            <div className="text-gray-400 dark:text-gray-500">
              {h.has_sessions
                ? `${num(h.requests)} requests · ${compact(h.tokens)} tokens in this date range.`
                : `${num(h.requests)} requests · ${compact(h.tokens)} tokens. ${NO_SESSIONS}`}
            </div>
          </div>
        )} />
    </div>
  )
}

/* ── sessions by model ─────────────────────────────────────────── */

type ModelRow = NonNullable<CodingDepth['sessions_by_model']>[number]

function SessionsByModelCard({ data, spendCol }: { data: CodingDepth; spendCol: string }) {
  const rows = useMemo(() => data.sessions_by_model ?? [], [data.sessions_by_model])
  // Horizontal bar of the top models, one stacked series per creator so each bar takes
  // its creator's colour (a model has one creator, so each bar has one segment).
  const { chart, creators } = useMemo(() => {
    const top = [...rows].sort((a, b) => b.sessions - a.sessions).slice(0, 12)
    const creators = sortCreators([...new Set(top.map((r) => r.model_creator || 'Other'))])
    return { chart: top.map((r) => ({ model: r.model, [r.model_creator || 'Other']: r.sessions })), creators }
  }, [rows])
  const columns: Column<ModelRow>[] = useMemo(() => [
    { key: 'model', label: 'Model', className: 'font-mono text-xs truncate max-w-[220px]',
      render: (r) => <span title={r.model}>{r.model}</span> },
    { key: 'model_creator', label: 'Creator', className: 'text-xs whitespace-nowrap',
      render: (r) => (
        <span className="inline-flex items-center gap-1.5">
          <span className="w-2 h-2 rounded-full" style={{ background: MODEL_CREATOR_COLORS[r.model_creator] ?? MODEL_CREATOR_COLORS.Other }} />
          {r.model_creator || 'Other'}
        </span>) },
    { key: 'sessions', label: 'Sessions', align: 'right', render: (r) => num(r.sessions) },
    { key: 'users', label: 'Users', align: 'right', render: (r) => num(r.users) },
    { key: 'tokens', label: 'Tokens', align: 'right', render: (r) => compact(r.tokens) },
    { key: 'cost_usd', label: spendCol, align: 'right', render: (r) => usd(r.cost_usd) },
  ], [spendCol])

  return (
    <Card>
      <CardHeader>
        <CardTitle className="text-sm">Sessions by Model</CardTitle>
        <p className="text-[11px] text-gray-400 dark:text-gray-500">
          Coding-agent sessions that used each model; a session that switches models counts once per model.
        </p>
      </CardHeader>
      <CardContent className="space-y-4">
        {chart.length > 0 && (
          <StackedBarChart data={chart} nameKey="model" series={creators} colors={MODEL_CREATOR_COLORS}
            horizontal categoryWidth={190} height={Math.max(200, chart.length * 26 + 40)}
            valueFormatter={(v) => compact(Number(v))} tooltipFormatter={(v) => num(Number(v))} />
        )}
        <SortablePagedTable rows={rows} columns={columns} defaultSort="sessions" rowKey={(r) => r.model}
          search={(r) => `${r.model} ${r.model_creator}`} searchPlaceholder="Search models…"
          filter={{ value: (r) => r.model_creator || 'Other' }} empty="No sessions in this date range." />
      </CardContent>
    </Card>
  )
}

/* ── session size distributions ────────────────────────────────── */

function DistributionCard({ data, spendCol }: { data: CodingDepth; spendCol: string }) {
  const tokens = data.distribution?.tokens_per_session ?? []
  const cost = data.distribution?.cost_per_session ?? []
  return (
    <Card>
      <CardHeader>
        <CardTitle className="text-sm">Session Size</CardTitle>
        <p className="text-[11px] text-gray-400 dark:text-gray-500">
          How many sessions fall in each size band, by tokens and by {spendCol.toLowerCase()}. Harnesses that don't
          report sessions aren't included.
        </p>
      </CardHeader>
      <CardContent className="space-y-6">
        {tokens.length === 0 && cost.length === 0 ? (
          <Muted>No sessions in this date range.</Muted>
        ) : (
          <>
            <div>
              <h4 className="text-xs font-medium text-gray-500 dark:text-gray-400 mb-1">Tokens per session</h4>
              <BarChart data={tokens} dataKey="sessions" nameKey="bucket" seriesName="Sessions" height={180}
                legend={false} valueFormatter={(v) => compact(Number(v))} tooltipFormatter={(v) => num(Number(v))} />
            </div>
            <div>
              <h4 className="text-xs font-medium text-gray-500 dark:text-gray-400 mb-1">{spendCol} per session</h4>
              <BarChart data={cost} dataKey="sessions" nameKey="bucket" seriesName="Sessions" height={180}
                color={DB_COLORS[2]} legend={false}
                valueFormatter={(v) => compact(Number(v))} tooltipFormatter={(v) => num(Number(v))} />
            </div>
          </>
        )}
      </CardContent>
    </Card>
  )
}

/* ── top users ─────────────────────────────────────────────────── */

type UserRow = NonNullable<CodingDepth['top_users']>[number]

function TopUsersCard({ data, spendCol }: { data: CodingDepth; spendCol: string }) {
  const rows = useMemo(() => data.top_users ?? [], [data.top_users])
  const columns: Column<UserRow>[] = useMemo(() => [
    { key: 'requester', label: 'User', className: 'truncate max-w-[240px]',
      sortValue: (u) => (u.requester_name || u.requester || '').toLowerCase(),
      render: (u) => <span title={u.requester}>{u.requester_name || u.requester}</span> },
    { key: 'sessions', label: 'Sessions', align: 'right', render: (u) => num(u.sessions) },
    { key: 'active_days', label: 'Active days', align: 'right', render: (u) => num(u.active_days) },
    { key: 'requests', label: 'Requests', align: 'right', render: (u) => num(u.requests) },
    { key: 'tokens', label: 'Tokens', align: 'right', render: (u) => compact(u.tokens) },
    { key: 'cost_usd', label: spendCol, align: 'right', render: (u) => usd(u.cost_usd) },
    { key: 'top_harness', label: 'Top harness', className: 'text-xs whitespace-nowrap', render: (u) => u.top_harness ?? '—' },
  ], [spendCol])
  return (
    <Card>
      <CardHeader>
        <CardTitle className="text-sm">Top Users</CardTitle>
        <p className="text-[11px] text-gray-400 dark:text-gray-500">
          The heaviest coding-agent users in this date range, by {spendCol.toLowerCase()}.
        </p>
      </CardHeader>
      <CardContent>
        <SortablePagedTable rows={rows} columns={columns} defaultSort="cost_usd" rowKey={(u) => u.requester}
          search={(u) => `${u.requester} ${u.requester_name ?? ''} ${u.top_harness ?? ''}`}
          searchPlaceholder="Search users or harnesses…"
          filter={{ value: (u) => u.top_harness || '' }} empty="No users in this date range." />
      </CardContent>
    </Card>
  )
}

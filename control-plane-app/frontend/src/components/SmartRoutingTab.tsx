import { useMemo, useState } from 'react'
import { daysAgo, spendSourceNote } from '@/lib/spendSource'
import { rollupTimestamps, type Grain } from '@/lib/timeRange'
import { Info } from 'lucide-react'
import { Card, CardContent, CardHeader, CardTitle } from '@/components/ui/card'
import { KpiCard } from '@/components/KpiCard'
import { LineChart } from '@/components/charts/LineChart'
import { StackedBarChart } from '@/components/charts/StackedBarChart'
import { WorkspaceSelect, workspaceOption } from '@/components/WorkspaceSelect'
import { SortableHeader, useSort, sortRows } from '@/components/SortableTable'
import { useSmartRouting, useWorkspaceDirectory, type SmartRoutingAgent } from '@/api/hooks'
import { MODEL_CREATOR_COLORS, sortCreators } from '@/lib/modelCreator'
import { DB_CHART } from '@/lib/brand'
import { useChartColor } from '@/lib/useChartColor'

const WINDOWS = [7, 30, 90] as const

const inputCls =
  'h-8 rounded-md border border-gray-200 dark:border-gray-700 bg-white dark:bg-gray-800 px-2 text-xs text-gray-700 dark:text-gray-200'

const fmtUsd = (v: number | null | undefined) => {
  if (v === null || v === undefined) return '—'
  const a = Math.abs(v)
  const s = a >= 1e6 ? `$${(a / 1e6).toFixed(2)}M` : a >= 1000 ? `$${(a / 1000).toFixed(1)}k` : a >= 10 ? `$${a.toFixed(0)}` : `$${a.toFixed(2)}`
  return v < 0 ? `−${s}` : s
}
const fmtInt = (v: number) => Math.round(v).toLocaleString()
const fmtCompact = (v: number) =>
  v >= 1e9 ? `${(v / 1e9).toFixed(1)}B` : v >= 1e6 ? `${(v / 1e6).toFixed(1)}M` : v >= 1e3 ? `${(v / 1e3).toFixed(1)}K` : String(Math.round(v))
const fmtPct = (v: number | null | undefined, digits = 1) => (v === null || v === undefined ? '—' : `${v.toFixed(digits)}%`)

function Hint({ children }: { children: React.ReactNode }) {
  return (
    <span className="group relative inline-flex">
      <Info className="w-3.5 h-3.5 text-gray-400 cursor-help" tabIndex={0} />
      <span role="tooltip" className="pointer-events-none absolute left-0 top-full z-50 mt-1.5 hidden w-96 rounded-lg border border-gray-200 bg-white p-3 text-left text-[11px] font-normal leading-relaxed text-gray-600 shadow-lg group-hover:block group-focus-within:block dark:border-gray-700 dark:bg-gray-800 dark:text-gray-300">
        {children}
      </span>
    </span>
  )
}

/**
 * Unity Gateway › Smart Routing: what the smart router saved coding agents against each
 * agent's baseline model, how much traffic it routes, and which models it picks.
 */
export function SmartRoutingTab({ grain = 'day' }: { grain?: Grain }) {
  const [days, setDays] = useState<number>(30)
  const [wsIds, setWsIds] = useState<string[]>([])
  const [agent, setAgent] = useState('')
  const { data, isLoading, isFetching } = useSmartRouting({ days, workspace_ids: wsIds, coding_agent: agent })
  const { data: wsDir } = useWorkspaceDirectory()
  const cc = useChartColor()
  const k = data?.kpis ?? {}

  // Cost per period from the daily rows (falls back to the weekly series from older backends).
  const cost = useMemo(() => {
    if (data?.cost_daily?.length) {
      return rollupTimestamps(data.cost_daily.map((d) => ({
        timestamp: d.usage_date, value: d.routed_spend_usd, baseline: d.baseline_spend_usd,
      })), grain)
    }
    return (data?.weekly ?? []).map((w) => ({ timestamp: w.week, value: w.routed_spend_usd, baseline: w.baseline_spend_usd }))
  }, [data, grain])
  // Routed sessions / users are distinct per day: weeks and months show the peak day.
  const daily = useMemo(() => rollupTimestamps((data?.daily ?? []).map((d) => ({
    timestamp: d.usage_date, value: d.routed_sessions, routed_users: d.routed_users,
  })), grain, 'max'), [data, grain])
  const unit = grain === 'month' ? 'Month' : grain === 'week' ? 'Week' : 'Day'

  // Model mix: share of requests by creator, routed vs not.
  const { mix, creators } = useMemo(() => {
    const sides = [
      { label: 'Routed', rows: data?.model_mix.routed ?? [] },
      { label: 'Not routed', rows: data?.model_mix.not_routed ?? [] },
    ]
    const all = sortCreators([...new Set(sides.flatMap((s) => s.rows.map((r) => r.creator)))])
    const rows = sides.map((s) => {
      const total = s.rows.reduce((a, r) => a + r.requests, 0)
      const row: Record<string, number | string> = { side: s.label }
      for (const r of s.rows) row[r.creator] = total ? Math.round((r.requests / total) * 1000) / 10 : 0
      return row
    })
    return { mix: rows, creators: all }
  }, [data])

  const { sort, toggle } = useSort<string>('routed_requests', 'desc')
  const agents = useMemo(() => sortRows((data?.agents ?? []).filter((a) => a.routed_requests > 0), sort,
    (r: SmartRoutingAgent, key) => (key === 'coding_agent' ? r.coding_agent.toLowerCase() : Number((r as any)[key] ?? -Infinity))), [data, sort])

  const filters = (
    <div className="flex flex-wrap items-center gap-2">
      <div className="flex rounded-md border border-gray-200 dark:border-gray-700 overflow-hidden text-xs" role="group" aria-label="Window">
        {WINDOWS.map((w) => (
          <button key={w} type="button" aria-pressed={days === w} onClick={() => setDays(w)}
            className={`px-2.5 py-1 ${days === w ? 'bg-db-red text-white' : 'text-gray-600 dark:text-gray-300 hover:bg-gray-50 dark:hover:bg-gray-800'}`}>
            {w} days
          </button>
        ))}
      </div>
      <WorkspaceSelect
        multiple values={wsIds} onChangeMulti={setWsIds} allValue="" allLabel="All workspaces"
        options={(data?.options.workspaces ?? []).map((id) => workspaceOption(id, wsDir))}
        className={inputCls}
      />
      <select className={inputCls} value={agent} onChange={(e) => setAgent(e.target.value)} aria-label="Coding agent">
        <option value="">All coding agents</option>
        {(data?.options.agents ?? []).map((a) => <option key={a} value={a}>{a}</option>)}
      </select>
      {isFetching && !isLoading && <span className="text-[10px] text-gray-400">updating…</span>}
    </div>
  )

  if (isLoading) return <div className="py-12 text-center text-gray-400 dark:text-gray-500">Loading…</div>
  if (!data?.available || !k.requests) {
    return (
      <div className="space-y-4">
        {filters}
        <Card><CardContent className="py-12 text-center text-gray-400 dark:text-gray-500">
          No coding-agent traffic through Unity Gateway in this window{data?.scoped ? ' in the workspaces you administer' : ''}.
          Smart routing applies to coding agents (Claude Code, Codex, …) that run through the gateway.
        </CardContent></Card>
      </div>
    )
  }

  const savings = k.est_savings_usd ?? null
  return (
    <div className="space-y-6">
      {filters}
      <div className="grid grid-cols-2 md:grid-cols-4 gap-4">
        <KpiCard title={`Est. Savings (${data.window_days}d)`} value={fmtUsd(savings)} />
        <KpiCard title="Saved vs Baseline" value={fmtPct(k.pct_saved)} />
        <KpiCard title="Sessions Routed" value={`${fmtPct(k.routed_session_share, 2)} · ${fmtInt(k.routed_sessions ?? 0)}`} />
        <KpiCard title="Users Routed" value={`${fmtPct(k.routed_user_share)} · ${fmtInt(k.routed_users ?? 0)}`} />
      </div>
      <p className="text-[11px] text-gray-500 dark:text-gray-400 -mt-3 flex items-start gap-1.5">
        <Hint>
          A request is <strong>routed</strong> when the gateway logged a smart-router name for it; a session or user counts as
          routed when any of their requests were. <strong>Savings</strong> = the routed requests' tokens priced at the agent's
          baseline model (its blended $/token) minus what those requests cost on the model the router picked.
          {' '}{spendSourceNote(data.spend_source, daysAgo(data.window_days))}
          {' '}Negative means routing cost more than the baseline. Agents without a baseline
          (only Claude Code and Codex have one) show no savings.
        </Hint>
        <span>
          {fmtInt(k.routed_requests ?? 0)} of {fmtInt(k.requests ?? 0)} coding-agent requests were routed ({fmtPct(k.routed_request_share, 2)}).
          Routed spend {fmtUsd(k.routed_spend_usd)} vs {fmtUsd(k.baseline_spend_usd)} on the baseline models.
          {(k.unpriced_routed_tokens ?? 0) > 0 && <> {fmtCompact(k.unpriced_routed_tokens!)} routed tokens went to models with no billed rate and aren't counted.</>}
          {k.approx_distinct && <> Session and user counts are summed per workspace.</>}
          {' '}Opt-out rate isn't reported by the platform yet.
        </span>
      </p>

      <div className="grid grid-cols-1 lg:grid-cols-2 gap-6">
        <Card>
          <CardHeader>
            <CardTitle className="text-sm">{grain === 'day' ? 'Daily' : grain === 'week' ? 'Weekly' : 'Monthly'} Cost: Routed vs Baseline</CardTitle>
            <p className="text-[11px] text-gray-400 dark:text-gray-500">Routed requests, priced on the model used and on the baseline model. The gap is the saving.</p>
          </CardHeader>
          <CardContent>
            {cost.length ? (
              <LineChart data={cost} name="Actual (routed)" color={DB_CHART.primary} series={{ baseline: 'Baseline' }}
                height={240} valueFormatter={(v) => fmtUsd(Number(v))} grain={data?.cost_daily?.length ? grain : 'week'} />
            ) : <div className="py-10 text-center text-xs text-gray-400">No priced routed traffic in this window.</div>}
          </CardContent>
        </Card>
        <Card>
          <CardHeader>
            <CardTitle className="text-sm">{grain === 'day' ? 'Routed Sessions and Users per Day' : `Routed Sessions and Users (peak day per ${unit.toLowerCase()})`}</CardTitle>
            <p className="text-[11px] text-gray-400 dark:text-gray-500">
              Sessions and users with at least one routed request that day.{grain !== 'day' && ' They can’t be added across days, so each point is the busiest day.'}
            </p>
          </CardHeader>
          <CardContent>
            <LineChart data={daily} name="Routed sessions" color={DB_CHART.primary} series={{ routed_users: 'Routed users' }} height={240} grain={grain} />
          </CardContent>
        </Card>
      </div>

      <Card>
        <CardHeader><CardTitle className="text-sm">By Coding Agent</CardTitle></CardHeader>
        <CardContent>
          <div className="overflow-x-auto">
            <table className="w-full text-sm">
              <thead className="border-b dark:border-gray-700">
                <tr>
                  <SortableHeader label="Agent" sortKey="coding_agent" current={sort} onToggle={toggle} />
                  <th className="py-2 px-2 text-left text-xs text-gray-500 dark:text-gray-400">Baseline model</th>
                  <SortableHeader label="Routed requests" sortKey="routed_requests" current={sort} onToggle={toggle} align="right" />
                  <SortableHeader label="Routed share" sortKey="routed_share" current={sort} onToggle={toggle} align="right" />
                  <SortableHeader label="Routed cost" sortKey="routed_spend_usd" current={sort} onToggle={toggle} align="right" />
                  <SortableHeader label="Baseline cost" sortKey="baseline_spend_usd" current={sort} onToggle={toggle} align="right" />
                  <SortableHeader label="Est. savings" sortKey="est_savings_usd" current={sort} onToggle={toggle} align="right" />
                  <SortableHeader label="Saved" sortKey="pct_saved" current={sort} onToggle={toggle} align="right" />
                </tr>
              </thead>
              <tbody>
                {agents.map((a) => (
                  <tr key={a.coding_agent} className="border-b border-gray-100 dark:border-gray-700/50">
                    <td className="py-1.5 px-2">{a.coding_agent}</td>
                    <td className="py-1.5 px-2 font-mono text-xs text-gray-500 dark:text-gray-400">{a.baseline_model || 'none'}</td>
                    <td className="py-1.5 px-2 text-right tabular-nums">{fmtInt(a.routed_requests)}</td>
                    <td className="py-1.5 px-2 text-right tabular-nums">{fmtPct(a.routed_share, 2)}</td>
                    <td className="py-1.5 px-2 text-right tabular-nums">{a.baseline_model ? fmtUsd(a.routed_spend_usd) : '—'}</td>
                    <td className="py-1.5 px-2 text-right tabular-nums">{a.baseline_model ? fmtUsd(a.baseline_spend_usd) : '—'}</td>
                    <td className={`py-1.5 px-2 text-right tabular-nums ${a.est_savings_usd !== null && a.est_savings_usd < 0 ? 'text-red-600 dark:text-red-400' : ''}`}>{fmtUsd(a.est_savings_usd)}</td>
                    <td className="py-1.5 px-2 text-right tabular-nums">{fmtPct(a.pct_saved)}</td>
                  </tr>
                ))}
              </tbody>
            </table>
          </div>
        </CardContent>
      </Card>

      <div className="grid grid-cols-1 lg:grid-cols-2 gap-6">
        <Card>
          <CardHeader>
            <CardTitle className="text-sm">Model Mix: Routed vs Not</CardTitle>
            <p className="text-[11px] text-gray-400 dark:text-gray-500">Share of requests by model creator.</p>
          </CardHeader>
          <CardContent>
            <StackedBarChart data={mix} nameKey="side" series={creators} colors={MODEL_CREATOR_COLORS}
              horizontal categoryWidth={90} height={180} valueFormatter={(v) => `${Number(v).toFixed(0)}%`}
              tooltipFormatter={(v) => `${Number(v).toFixed(1)}%`} />
          </CardContent>
        </Card>
        <Card>
          <CardHeader><CardTitle className="text-sm">Models the Router Picked</CardTitle></CardHeader>
          <CardContent>
            <table className="w-full text-sm">
              <thead className="border-b dark:border-gray-700 text-left text-xs text-gray-500 dark:text-gray-400">
                <tr><th className="py-2 px-2">Model</th><th className="py-2 px-2 text-right">Requests</th><th className="py-2 px-2 text-right">Tokens</th><th className="py-2 px-2 text-right">Est. cost</th></tr>
              </thead>
              <tbody>
                {data.top_routed_models.slice(0, 10).map((m) => (
                  <tr key={m.destination_model} className="border-b border-gray-100 dark:border-gray-700/50">
                    <td className="py-1.5 px-2 font-mono text-xs">
                      <span className="inline-flex items-center gap-1.5">
                        <span className="w-2.5 h-2.5 rounded-sm shrink-0" style={{ backgroundColor: cc(MODEL_CREATOR_COLORS[m.creator] ?? '#90A5B1') }} />
                        {m.destination_model}
                      </span>
                    </td>
                    <td className="py-1.5 px-2 text-right tabular-nums">{fmtInt(m.requests)}</td>
                    <td className="py-1.5 px-2 text-right tabular-nums">{fmtCompact(m.tokens)}</td>
                    <td className="py-1.5 px-2 text-right tabular-nums">{fmtUsd(m.est_spend_usd)}</td>
                  </tr>
                ))}
              </tbody>
            </table>
          </CardContent>
        </Card>
      </div>

      {data.routers.length > 0 && (
        <Card>
          <CardHeader>
            <CardTitle className="text-sm">Router Versions</CardTitle>
            <p className="text-[11px] text-gray-400 dark:text-gray-500">The smart-router name the gateway logged on each routed request.</p>
          </CardHeader>
          <CardContent>
            <table className="w-full text-sm">
              <thead className="border-b dark:border-gray-700 text-left text-xs text-gray-500 dark:text-gray-400">
                <tr><th className="py-2 px-2">Router</th><th className="py-2 px-2 text-right">Requests</th><th className="py-2 px-2 text-right">Tokens</th><th className="py-2 px-2 text-right">Est. savings</th><th className="py-2 px-2">Seen</th></tr>
              </thead>
              <tbody>
                {data.routers.map((r) => (
                  <tr key={r.router_name} className="border-b border-gray-100 dark:border-gray-700/50">
                    <td className="py-1.5 px-2 font-mono text-xs">{r.router_name}</td>
                    <td className="py-1.5 px-2 text-right tabular-nums">{fmtInt(r.requests)}</td>
                    <td className="py-1.5 px-2 text-right tabular-nums">{fmtCompact(r.tokens)}</td>
                    <td className={`py-1.5 px-2 text-right tabular-nums ${r.est_savings_usd < 0 ? 'text-red-600 dark:text-red-400' : ''}`}>{fmtUsd(r.est_savings_usd)}</td>
                    <td className="py-1.5 px-2 text-xs text-gray-500 dark:text-gray-400">{r.first_seen} → {r.last_seen}</td>
                  </tr>
                ))}
              </tbody>
            </table>
          </CardContent>
        </Card>
      )}
    </div>
  )
}

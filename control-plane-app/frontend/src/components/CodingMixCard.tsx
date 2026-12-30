import { useMemo, useState } from 'react'
import { Card, CardContent, CardHeader, CardTitle } from '@/components/ui/card'
import { StackedBarChart } from '@/components/charts/StackedBarChart'
import type { CodingSessions } from '@/api/hooks'
import { bucketLabel, rollupByGrain, type Grain } from '@/lib/timeRange'
import { BRAND, DB_COLORS } from '@/lib/brand'
import { MODEL_CREATORS, MODEL_CREATOR_COLORS, sortCreators } from '@/lib/modelCreator'
import { useChartColor } from '@/lib/useChartColor'

type MixRow = NonNullable<CodingSessions['mix']>[number]
type Dim = 'model' | 'model_creator' | 'coding_agent'
type Measure = 'requests' | 'tokens' | 'est_cost_usd' | 'sessions'

const DIMS: Array<{ id: Dim; label: string }> = [
  { id: 'model', label: 'Model' }, { id: 'model_creator', label: 'Model provider' }, { id: 'coding_agent', label: 'Harness' },
]
const TOP_N = 10
const OTHER = 'All other'

/** Shades per model provider, so a model chart still reads as a provider split. */
const CREATOR_SHADES: Record<string, string[]> = {
  Anthropic: [BRAND.lava600, BRAND.lava800, BRAND.lava400, BRAND.lava700, BRAND.lava300, BRAND.lava500],
  OpenAI: [BRAND.green600, BRAND.green800, BRAND.green400, BRAND.green700, BRAND.green300, BRAND.green500],
  Google: [BRAND.blue600, BRAND.blue800, BRAND.blue400, BRAND.blue700, BRAND.blue300, BRAND.blue500],
  xAI: [BRAND.navy800, BRAND.navy600, BRAND.navy400],
  'Open source': [BRAND.yellow600, BRAND.yellow800, BRAND.yellow400, BRAND.yellow700, BRAND.yellow300],
  Other: [BRAND.navy500, BRAND.navy400, BRAND.navy300],
}

const fmtCompact = (v: number) =>
  v >= 1e9 ? `${(v / 1e9).toFixed(1)}B` : v >= 1e6 ? `${(v / 1e6).toFixed(1)}M` : v >= 1e3 ? `${(v / 1e3).toFixed(1)}K` : String(Math.round(v))
const fmtUsd = (v: number) => (v >= 1e6 ? `$${(v / 1e6).toFixed(2)}M` : v >= 1000 ? `$${(v / 1000).toFixed(1)}k` : `$${v.toFixed(v >= 10 ? 0 : 2)}`)

function Toggle<T extends string>({ value, options, onChange }: {
  value: T; options: Array<{ id: T; label: string }>; onChange: (v: T) => void
}) {
  return (
    <div className="inline-flex rounded-md border border-gray-200 dark:border-gray-700 overflow-hidden text-xs">
      {options.map((o) => (
        <button key={o.id} onClick={() => onChange(o.id)}
          className={`px-2.5 py-1 ${value === o.id
            ? 'bg-gray-900 text-white dark:bg-gray-100 dark:text-gray-900'
            : 'text-gray-600 hover:bg-gray-50 dark:text-gray-300 dark:hover:bg-gray-800'}`}>
          {o.label}
        </button>
      ))}
    </div>
  )
}

/**
 * Coding Agents › what the agents run on: a stacked chart over time by model, model
 * provider or harness (requests, tokens, spend or sessions), and each harness's
 * provider mix. Sessions count once per model they used that day, so they don't sum
 * to the session totals.
 */
export function CodingMixCard({ mix, grain, spendLabel }: { mix: MixRow[]; grain: Grain; spendLabel: string }) {
  const [dim, setDim] = useState<Dim>('model')
  const [measure, setMeasure] = useState<Measure>('requests')
  const cc = useChartColor()
  const measures: Array<{ id: Measure; label: string }> = [
    { id: 'requests', label: 'Requests' }, { id: 'tokens', label: 'Tokens' },
    { id: 'est_cost_usd', label: spendLabel }, { id: 'sessions', label: 'Sessions' },
  ]
  const fmt = measure === 'est_cost_usd' ? fmtUsd : fmtCompact

  const creatorOf = useMemo(() => {
    const m: Record<string, string> = {}
    mix.forEach((r) => { m[r.model] = r.model_creator })
    return m
  }, [mix])

  const { rows, series, colors } = useMemo(() => {
    const totals: Record<string, number> = {}
    mix.forEach((r) => { totals[r[dim]] = (totals[r[dim]] ?? 0) + r[measure] })
    let ranked = Object.keys(totals).filter((k) => totals[k] > 0).sort((a, b) => totals[b] - totals[a])
    if (dim === 'model_creator') ranked = sortCreators(ranked)
    const keep = new Set(ranked.slice(0, TOP_N))
    const byDay: Record<string, Record<string, any>> = {}
    mix.forEach((r) => {
      const key = keep.has(r[dim]) ? r[dim] : OTHER
      const d = (byDay[r.usage_date] ??= { date: r.usage_date })
      d[key] = (d[key] ?? 0) + r[measure]
    })
    const daily = Object.values(byDay).sort((a, b) => a.date.localeCompare(b.date)) as Array<{ date: string }>
    const rolled = rollupByGrain(daily, grain).map((r: any) => ({ ...r, period: bucketLabel(r.date, grain) }))
    let s = ranked.slice(0, TOP_N)
    if (dim === 'model') {   // group a provider's models together in the stack
      const rank = (m: string) => { const i = MODEL_CREATORS.indexOf(creatorOf[m] as any); return i < 0 ? 99 : i }
      s = [...s].sort((a, b) => rank(a) - rank(b) || totals[b] - totals[a])
    }
    if (ranked.length > TOP_N) s.push(OTHER)
    const used: Record<string, number> = {}
    const col = (k: string, i: number) => {
      if (k === OTHER) return BRAND.grayLines
      if (dim === 'model_creator') return MODEL_CREATOR_COLORS[k] ?? BRAND.navy400
      if (dim === 'model') {
        const c = creatorOf[k] in CREATOR_SHADES ? creatorOf[k] : 'Other'
        const n = (used[c] = (used[c] ?? -1) + 1)
        return CREATOR_SHADES[c][n % CREATOR_SHADES[c].length]
      }
      return DB_COLORS[i % DB_COLORS.length]
    }
    return { rows: rolled, series: s, colors: Object.fromEntries(s.map((k, i) => [k, cc(col(k, i))])) }
  }, [mix, dim, measure, grain, creatorOf, cc])

  // Provider share per harness (requests), for the harness strip below the chart.
  const harnessMix = useMemo(() => {
    const h: Record<string, Record<string, number>> = {}
    mix.forEach((r) => {
      const x = (h[r.coding_agent] ??= {})
      x[r.model_creator || 'Other'] = (x[r.model_creator || 'Other'] ?? 0) + r[measure]
    })
    return Object.entries(h)
      .map(([agent, by]) => ({ agent, by, total: Object.values(by).reduce((a, b) => a + b, 0) }))
      .filter((x) => x.total > 0).sort((a, b) => b.total - a.total).slice(0, 10)
  }, [mix, measure])

  if (!mix.length) return null
  const unit = grain === 'month' ? 'Month' : grain === 'week' ? 'Week' : 'Day'
  return (
    <Card>
      <CardHeader className="space-y-3">
        <div className="flex flex-wrap items-center justify-between gap-3">
          <CardTitle className="text-sm">
            {measures.find((m) => m.id === measure)?.label} per {unit} by {DIMS.find((d) => d.id === dim)?.label.toLowerCase()}
          </CardTitle>
          <div className="flex flex-wrap gap-2">
            <Toggle value={dim} options={DIMS} onChange={setDim} />
            <Toggle value={measure} options={measures} onChange={setMeasure} />
          </div>
        </div>
        <p className="text-[11px] text-gray-400 dark:text-gray-500 max-w-4xl">
          The model each request was served by, the provider that makes it, and the coding agent (harness) that sent it.
          Top {TOP_N}, the rest under “{OTHER}”.{dim === 'model' && ' Models are shaded by provider.'}
          {measure === 'sessions' && ' A session counts once for each model it used that day, so these add up to more than the session totals.'}
        </p>
      </CardHeader>
      <CardContent className="space-y-6">
        <StackedBarChart data={rows} nameKey="period" series={series} colors={colors} height={320}
          valueFormatter={(v) => fmt(Number(v))} showTotals={rows.length <= 31} />
        {harnessMix.length > 0 && (
          <div className="space-y-2">
            <div className="text-xs font-medium text-gray-600 dark:text-gray-300">Model providers each harness uses</div>
            {harnessMix.map((h) => (
              <div key={h.agent} className="grid grid-cols-[140px_1fr_70px] items-center gap-3 text-xs">
                <span className="truncate" title={h.agent}>{h.agent}</span>
                <div className="flex h-3 rounded overflow-hidden bg-gray-100 dark:bg-gray-700/60">
                  {sortCreators(Object.keys(h.by)).map((c) => {
                    const pct = (h.by[c] * 100) / h.total
                    return pct > 0 ? (
                      <div key={c} title={`${c}: ${pct.toFixed(1)}% (${fmt(h.by[c])})`}
                        style={{ width: `${pct}%`, background: cc(MODEL_CREATOR_COLORS[c] ?? BRAND.navy400) }} />
                    ) : null
                  })}
                </div>
                <span className="text-right tabular-nums text-gray-500">{fmt(h.total)}</span>
              </div>
            ))}
            <div className="flex flex-wrap gap-3 pt-1 text-[11px] text-gray-500">
              {sortCreators([...new Set(harnessMix.flatMap((h) => Object.keys(h.by)))]).map((c) => (
                <span key={c} className="inline-flex items-center gap-1">
                  <span className="w-2.5 h-2.5 rounded-sm" style={{ background: cc(MODEL_CREATOR_COLORS[c] ?? BRAND.navy400) }} />{c}
                </span>
              ))}
            </div>
          </div>
        )}
      </CardContent>
    </Card>
  )
}

import { useMemo, useState } from 'react'
import { bucketLabel, bucketStart, type Grain } from '@/lib/timeRange'
import { Card, CardContent, CardHeader, CardTitle } from '@/components/ui/card'
import { StackedBarChart } from '@/components/charts/StackedBarChart'
import { MODEL_CREATOR_COLORS, sortCreators } from '@/lib/modelCreator'
import type { ModelCreatorRow } from '@/api/hooks'
import { useChartColor } from '@/lib/useChartColor'

type Metric = 'requests' | 'tokens' | 'est_spend_usd'

const METRICS: Array<{ key: Metric; label: string }> = [
  { key: 'requests', label: 'Requests' },
  { key: 'tokens', label: 'Tokens' },
  { key: 'est_spend_usd', label: 'Spend' },
]

const fmt = (m: Metric, v: number) => {
  if (m === 'est_spend_usd') return v >= 1000 ? `$${(v / 1000).toFixed(1)}k` : `$${v.toFixed(v < 10 ? 2 : 0)}`
  return v >= 1e9 ? `${(v / 1e9).toFixed(1)}B` : v >= 1e6 ? `${(v / 1e6).toFixed(1)}M` : v >= 1e3 ? `${(v / 1e3).toFixed(1)}K` : String(Math.round(v))
}

/**
 * Usage by model creator: a metric toggle, the daily series stacked by creator, and each
 * creator's share. Spend is the actual request cost from the Unity Gateway cost table where it
 * exists, tokens × $/token before (callers pass the note via `subtitle`).
 */
export function ModelCreatorCard({
  title = 'By Model Creator',
  subtitle,
  totals,
  trend,
  defaultMetric = 'requests',
  grain = 'day',
}: {
  title?: string
  subtitle?: string
  totals: ModelCreatorRow[]
  trend: Array<ModelCreatorRow & { usage_date: string }>
  defaultMetric?: Metric
  /** roll the daily trend up to week / month */
  grain?: Grain
}) {
  const [metric, setMetric] = useState<Metric>(defaultMetric)
  const cc = useChartColor()
  const creators = useMemo(() => sortCreators(totals.map((t) => t.creator)), [totals])

  const series = useMemo(() => {
    const byDay: Record<string, Record<string, number | string>> = {}
    for (const r of trend) {
      const k = bucketStart(r.usage_date, grain)
      const d = byDay[k] || (byDay[k] = { day: bucketLabel(k, grain) })
      d[r.creator] = Number(d[r.creator] || 0) + Number(r[metric] || 0)
    }
    return Object.keys(byDay).sort().map((k) => byDay[k])
  }, [trend, metric, grain])

  const sum = (m: Metric) => totals.reduce((s, t) => s + Number(t[m] || 0), 0)
  const share = (t: ModelCreatorRow, m: Metric) => {
    const all = sum(m)
    return all ? `${((Number(t[m] || 0) / all) * 100).toFixed(1)}%` : '—'
  }

  if (!totals.length) return null
  return (
    <Card>
      <CardHeader className="flex flex-row items-start justify-between gap-3 space-y-0">
        <div>
          <CardTitle className="text-sm">{title}</CardTitle>
          <p className="text-[11px] text-gray-400 dark:text-gray-500 mt-0.5">
            {subtitle ?? 'Anthropic, OpenAI, Google, xAI, open-source and other models, by the model the gateway routed to. Spend is estimated from tokens × the endpoint’s $/token.'}
          </p>
        </div>
        <div className="flex rounded-md border border-gray-200 dark:border-gray-700 overflow-hidden text-xs shrink-0" role="group" aria-label="Metric">
          {METRICS.map((m) => (
            <button
              key={m.key}
              type="button"
              aria-pressed={metric === m.key}
              onClick={() => setMetric(m.key)}
              className={`px-2.5 py-1 ${metric === m.key ? 'bg-db-red text-white' : 'text-gray-600 dark:text-gray-300 hover:bg-gray-50 dark:hover:bg-gray-800'}`}
            >
              {m.label}
            </button>
          ))}
        </div>
      </CardHeader>
      <CardContent>
        <div className="grid grid-cols-1 lg:grid-cols-3 gap-6">
          <div className="lg:col-span-2">
            <StackedBarChart
              data={series}
              nameKey="day"
              series={creators}
              colors={MODEL_CREATOR_COLORS}
              height={260}
              valueFormatter={(v) => fmt(metric, Number(v))}
            />
          </div>
          <table className="w-full text-sm self-start">
            <thead className="border-b dark:border-gray-700 text-left text-xs text-gray-500 dark:text-gray-400">
              <tr>
                <th className="py-2 pr-2">Creator</th>
                <th className="py-2 px-2 text-right">Request share</th>
                <th className="py-2 px-2 text-right">Token share</th>
                <th className="py-2 px-2 text-right">Spend share</th>
                <th className="py-2 pl-2 text-right">Est. spend</th>
              </tr>
            </thead>
            <tbody>
              {sortCreators(totals.map((t) => t.creator)).map((c) => {
                const t = totals.find((x) => x.creator === c)!
                return (
                  <tr key={c} className="border-b border-gray-100 dark:border-gray-700/50">
                    <td className="py-1.5 pr-2">
                      <span className="inline-flex items-center gap-1.5">
                        <span className="w-2.5 h-2.5 rounded-sm" style={{ backgroundColor: cc(MODEL_CREATOR_COLORS[c] ?? '#C4CCD6') }} />
                        {c}
                      </span>
                    </td>
                    <td className="py-1.5 px-2 text-right tabular-nums" title={fmt('requests', t.requests)}>{share(t, 'requests')}</td>
                    <td className="py-1.5 px-2 text-right tabular-nums" title={fmt('tokens', t.tokens)}>{share(t, 'tokens')}</td>
                    <td className="py-1.5 px-2 text-right tabular-nums">{share(t, 'est_spend_usd')}</td>
                    <td className="py-1.5 pl-2 text-right tabular-nums">{fmt('est_spend_usd', t.est_spend_usd)}</td>
                  </tr>
                )
              })}
            </tbody>
          </table>
        </div>
      </CardContent>
    </Card>
  )
}

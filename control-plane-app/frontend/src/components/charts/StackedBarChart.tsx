import {
  BarChart as RechartsBarChart,
  Bar,
  XAxis,
  YAxis,
  CartesianGrid,
  Tooltip,
  Legend,
  LabelList,
  ResponsiveContainer,
} from 'recharts'
import { LazyChart } from './LazyChart'
import { useChartColor } from '@/lib/useChartColor'
import { DB_GRID, DB_AXIS_TEXT, DB_COLORS } from '@/lib/brand'

interface StackedBarChartProps {
  /** Pre-pivoted data: one row per X category, with one numeric field per series. */
  data: Array<Record<string, any>>
  /** Field name for the X-axis category. */
  nameKey: string
  /** Series field names — each becomes a stacked segment. */
  series: string[]
  height?: number
  valueFormatter?: (v: any) => string
  tooltipFormatter?: (v: any) => string
  /** Fixed colour per series name (falls back to the brand palette). */
  colors?: Record<string, string>
  /** Horizontal bars (one row per category) — for long category names such as users. */
  horizontal?: boolean
  /** Category-axis width in horizontal mode. */
  categoryWidth?: number
  /** Display label per series name (legend / tooltip). */
  seriesLabels?: Record<string, string>
  /** Show each bar's total above it and as a Total row in the tooltip. */
  showTotals?: boolean
}

const TOTAL_KEY = "__total"

export function StackedBarChart({
  data,
  nameKey,
  series,
  height = 300,
  valueFormatter,
  tooltipFormatter,
  colors,
  horizontal = false,
  categoryWidth = 200,
  seriesLabels,
  showTotals = false,
}: StackedBarChartProps) {
  const ttFmt = tooltipFormatter ?? valueFormatter
  const cc = useChartColor()
  const rows = showTotals
    ? data.map((d) => ({ ...d, [TOTAL_KEY]: series.reduce((t, s) => t + (Number(d[s]) || 0), 0) }))
    : data
  return (
    <LazyChart height={height}>
      <ResponsiveContainer width="100%" height={height}>
        <RechartsBarChart data={rows} layout={horizontal ? 'vertical' : 'horizontal'} margin={showTotals ? { top: 18 } : undefined}>
          <CartesianGrid strokeDasharray="3 3" stroke={DB_GRID} />
          {horizontal ? (
            <>
              <XAxis type="number" tick={{ fontSize: 12, fill: DB_AXIS_TEXT }} tickFormatter={valueFormatter} />
              <YAxis
                type="category"
                dataKey={nameKey}
                width={categoryWidth}
                interval={0}
                tick={{ fontSize: 11, fill: DB_AXIS_TEXT }}
                tickFormatter={(v: string) => (String(v).length > 30 ? `${String(v).slice(0, 29)}…` : v)}
              />
            </>
          ) : (
            <>
              <XAxis dataKey={nameKey} tick={{ fontSize: 12, fill: DB_AXIS_TEXT }} />
              <YAxis
                tick={{ fontSize: 12, fill: DB_AXIS_TEXT }}
                tickFormatter={valueFormatter}
                width={valueFormatter ? 60 : undefined}
              />
            </>
          )}
          <Tooltip
            cursor={{ fill: '#000', fillOpacity: 0.04 }}
            formatter={ttFmt ? (v: any) => ttFmt(v) : undefined}
            itemSorter={(item: any) => -(Number(item?.value) || 0)}
            labelFormatter={showTotals
              ? (label: any, payload: any) => {
                  const t = payload?.[0]?.payload?.[TOTAL_KEY]
                  return t === undefined ? label : `${label} · Total ${ttFmt ? ttFmt(t) : t}`
                }
              : undefined}
            contentStyle={{
              borderRadius: 8,
              border: `1px solid ${DB_GRID}`,
              fontSize: 13,
              backgroundColor: 'var(--tooltip-bg, #fff)',
              color: 'var(--tooltip-text, #1B3139)',
            }}
          />
          <Legend wrapperStyle={{ fontSize: 13 }} />
          {series.map((s, i) => (
            <Bar
              key={s}
              dataKey={s}
              stackId="x"
              name={seriesLabels?.[s] ?? s}
              fill={cc(colors?.[s] ?? DB_COLORS[i % DB_COLORS.length])}
              radius={i === series.length - 1 ? (horizontal ? [0, 4, 4, 0] : [4, 4, 0, 0]) : 0}
            >
              {showTotals && i === series.length - 1 && (
                <LabelList dataKey={TOTAL_KEY} position={horizontal ? 'right' : 'top'}
                           formatter={(v: any) => (valueFormatter ? valueFormatter(v) : v)}
                           style={{ fontSize: 10, fill: DB_AXIS_TEXT }} />
              )}
            </Bar>
          ))}
        </RechartsBarChart>
      </ResponsiveContainer>
    </LazyChart>
  )
}

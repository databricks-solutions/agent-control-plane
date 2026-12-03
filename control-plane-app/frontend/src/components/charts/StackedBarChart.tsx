import {
  BarChart as RechartsBarChart,
  Bar,
  XAxis,
  YAxis,
  CartesianGrid,
  Tooltip,
  Legend,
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
}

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
}: StackedBarChartProps) {
  const ttFmt = tooltipFormatter ?? valueFormatter
  const cc = useChartColor()
  return (
    <LazyChart height={height}>
      <ResponsiveContainer width="100%" height={height}>
        <RechartsBarChart data={data} layout={horizontal ? 'vertical' : 'horizontal'}>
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
            />
          ))}
        </RechartsBarChart>
      </ResponsiveContainer>
    </LazyChart>
  )
}

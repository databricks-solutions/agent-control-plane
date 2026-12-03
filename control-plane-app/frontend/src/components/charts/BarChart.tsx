import {
  BarChart as RechartsBarChart,
  Bar,
  XAxis,
  YAxis,
  CartesianGrid,
  Tooltip,
  Legend,
  ResponsiveContainer,
  Cell,
} from 'recharts'
import { LazyChart } from './LazyChart'
import { useChartColor } from '@/lib/useChartColor'
import { DB_RED, DB_GRID, DB_AXIS_TEXT, DB_COLORS } from '@/lib/brand'

interface BarChartProps {
  data: Array<Record<string, any>>
  dataKey: string
  nameKey: string
  color?: string
  /** If true, each bar gets a unique color from the Databricks palette */
  multiColor?: boolean
  height?: number
  /** Formatter for Y-axis ticks (compact, e.g. 1.38B). */
  valueFormatter?: (v: any) => string
  /** Formatter for tooltip values (full precision, defaults to valueFormatter). */
  tooltipFormatter?: (v: any) => string
  /** Series name shown in the tooltip (defaults to dataKey). */
  seriesName?: string
  /** Show the legend (a single-series chart usually doesn't need one). */
  legend?: boolean
}

export function BarChart({
  data,
  dataKey,
  nameKey,
  color,
  multiColor = false,
  height = 300,
  valueFormatter,
  tooltipFormatter,
  seriesName,
  legend = true,
}: BarChartProps) {
  const cc = useChartColor()
  const mainColor = color ?? DB_RED
  const ttFmt = tooltipFormatter ?? valueFormatter

  return (
    <LazyChart height={height}>
      <ResponsiveContainer width="100%" height={height}>
        <RechartsBarChart data={data}>
          <CartesianGrid strokeDasharray="3 3" stroke={DB_GRID} />
          <XAxis dataKey={nameKey} tick={{ fontSize: 12, fill: DB_AXIS_TEXT }} />
          <YAxis tick={{ fontSize: 12, fill: DB_AXIS_TEXT }} tickFormatter={valueFormatter} width={valueFormatter ? 60 : undefined} />
          <Tooltip
            cursor={{ fill: DB_RED, fillOpacity: 0.05 }}
            formatter={ttFmt ? (v: any) => ttFmt(v) : undefined}
            contentStyle={{
              borderRadius: 8,
              border: `1px solid ${DB_GRID}`,
              fontSize: 13,
              backgroundColor: 'var(--tooltip-bg, #fff)',
              color: 'var(--tooltip-text, #1B3139)',
            }}
          />
          {legend && <Legend wrapperStyle={{ fontSize: 13 }} />}
          <Bar dataKey={dataKey} name={seriesName ?? dataKey} fill={cc(mainColor)} radius={[4, 4, 0, 0]}>
            {multiColor &&
              data.map((_, index) => (
                <Cell key={`cell-${index}`} fill={cc(DB_COLORS[index % DB_COLORS.length])} />
              ))}
          </Bar>
        </RechartsBarChart>
      </ResponsiveContainer>
    </LazyChart>
  )
}

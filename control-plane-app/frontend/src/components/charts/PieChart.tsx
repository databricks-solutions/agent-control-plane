import {
  PieChart as RechartsPieChart,
  Pie,
  Cell,
  Tooltip,
  Legend,
  ResponsiveContainer,
} from 'recharts'
import { LazyChart } from './LazyChart'
import { useChartColor } from '@/lib/useChartColor'
import { DB_COLORS, DB_GRID } from '@/lib/brand'

interface PieChartProps {
  data: Array<{ name: string; value: number }>
  height?: number
  /** If true, render as a donut (hollow ring). */
  donut?: boolean
  /** Formatter for tooltip values + legend (e.g. $12K). */
  valueFormatter?: (v: any) => string
}

export function PieChart({ data, height = 300, donut = false, valueFormatter }: PieChartProps) {
  const cc = useChartColor()
  return (
    <LazyChart height={height}>
      <ResponsiveContainer width="100%" height={height}>
        <RechartsPieChart>
        <Pie
          data={data}
          cx="50%"
          cy="50%"
          labelLine={false}
          label={({ name, percent }) => `${name} ${(percent * 100).toFixed(0)}%`}
          innerRadius={donut ? 50 : 0}
          outerRadius={80}
          fill={cc(DB_COLORS[0])}
          dataKey="value"
        >
          {data.map((_, index) => (
            <Cell key={`cell-${index}`} fill={cc(DB_COLORS[index % DB_COLORS.length])} />
          ))}
        </Pie>
        <Tooltip
          formatter={valueFormatter ? (v: any) => valueFormatter(v) : undefined}
          contentStyle={{
            borderRadius: 8,
            border: `1px solid ${DB_GRID}`,
            fontSize: 13,
            backgroundColor: 'var(--tooltip-bg, #fff)',
            color: 'var(--tooltip-text, #1B3139)',
          }}
        />
        <Legend wrapperStyle={{ fontSize: 13 }} />
      </RechartsPieChart>
    </ResponsiveContainer>
    </LazyChart>
  )
}

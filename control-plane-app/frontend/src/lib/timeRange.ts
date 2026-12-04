import { useEffect, useMemo, useState } from 'react'

/**
 * Time controls shared by every page: a preset or custom date range plus a
 * granularity (day / week / month). Dates are local calendar days as YYYY-MM-DD.
 * The selection is remembered per page in localStorage.
 */
export type Grain = 'day' | 'week' | 'month'

export type PresetId =
  | 'last7' | 'last14' | 'last28' | 'last90' | 'last180' | 'last365'
  | 'mtd' | 'lastMonth' | 'custom'

export interface TimeRangeState {
  preset: PresetId
  /** only for preset = custom */
  start?: string
  end?: string
  grain: Grain
}

export interface ResolvedRange {
  start: string
  end: string
  days: number
  grain: Grain
  label: string
}

export const PRESETS: Array<{ id: Exclude<PresetId, 'custom'>; label: string; days?: number }> = [
  { id: 'last7', label: 'Last 7 days', days: 7 },
  { id: 'last14', label: 'Last 14 days', days: 14 },
  { id: 'last28', label: 'Last 28 days', days: 28 },
  { id: 'last90', label: 'Last 3 months', days: 90 },
  { id: 'last180', label: 'Last 6 months', days: 180 },
  { id: 'last365', label: 'Last 12 months', days: 365 },
  { id: 'mtd', label: 'Month to date' },
  { id: 'lastMonth', label: 'Last month' },
]

export const GRAINS: Array<{ id: Grain; label: string }> = [
  { id: 'day', label: 'Day' },
  { id: 'week', label: 'Week' },
  { id: 'month', label: 'Month' },
]

const pad = (n: number) => String(n).padStart(2, '0')
export const isoDay = (d: Date) => `${d.getFullYear()}-${pad(d.getMonth() + 1)}-${pad(d.getDate())}`
const parseDay = (s: string) => { const [y, m, d] = s.split('-').map(Number); return new Date(y, m - 1, d) }
const addDays = (d: Date, n: number) => { const x = new Date(d); x.setDate(x.getDate() + n); return x }
export const daysBetween = (a: string, b: string) =>
  Math.round((parseDay(b).getTime() - parseDay(a).getTime()) / 86_400_000) + 1

const fmtShort = (s: string) =>
  parseDay(s).toLocaleDateString(undefined, { day: 'numeric', month: 'short', year: parseDay(s).getFullYear() === new Date().getFullYear() ? undefined : 'numeric' })

/** Turn a preset (or custom dates) into concrete start / end days, clamped to maxDays. */
export function resolveRange(state: TimeRangeState, maxDays = 365, now = new Date()): ResolvedRange {
  const today = new Date(now.getFullYear(), now.getMonth(), now.getDate())
  let start: Date
  let end: Date = today
  const preset = PRESETS.find((p) => p.id === state.preset)
  if (state.preset === 'custom' && state.start && state.end) {
    start = parseDay(state.start)
    end = parseDay(state.end) > today ? today : parseDay(state.end)
  } else if (state.preset === 'mtd') {
    start = new Date(today.getFullYear(), today.getMonth(), 1)
  } else if (state.preset === 'lastMonth') {
    start = new Date(today.getFullYear(), today.getMonth() - 1, 1)
    end = new Date(today.getFullYear(), today.getMonth(), 0)
  } else {
    start = addDays(today, -((preset?.days ?? 28) - 1))
  }
  const floor = addDays(today, -(maxDays - 1))
  if (start < floor) start = floor
  if (start > end) start = end
  const s = isoDay(start), e = isoDay(end)
  const label = state.preset === 'custom' || !preset ? `${fmtShort(s)} – ${fmtShort(e)}` : preset.label
  return { start: s, end: e, days: daysBetween(s, e), grain: state.grain, label }
}

/** Pick a sensible grain for a range when the user hasn't chosen one explicitly. */
export const suggestedGrain = (days: number): Grain => (days > 120 ? 'month' : days > 45 ? 'week' : 'day')

/** Page-level time range, persisted under `time:<pageKey>`. */
export function useTimeRange(pageKey: string, initial: TimeRangeState = { preset: 'last28', grain: 'day' }, maxDays = 365) {
  const storageKey = `time:${pageKey}`
  const [state, setState] = useState<TimeRangeState>(() => {
    try {
      const raw = localStorage.getItem(storageKey)
      if (raw) {
        const v = JSON.parse(raw)
        if (v && typeof v.preset === 'string' && typeof v.grain === 'string') return v
      }
    } catch { /* ignore */ }
    return initial
  })
  useEffect(() => {
    try { localStorage.setItem(storageKey, JSON.stringify(state)) } catch { /* ignore */ }
  }, [storageKey, state])
  // Recompute daily so "Last 7 days" rolls forward without a reload.
  const dayKey = isoDay(new Date())
  const range = useMemo(() => resolveRange(state, maxDays), [state, maxDays, dayKey])
  return { state, setState, range }
}

/** Short x-axis label for a bucket start date at a grain. */
export function bucketLabel(day: string, grain: Grain): string {
  const d = parseDay(day.slice(0, 10))
  if (grain === 'month') return d.toLocaleDateString(undefined, { month: 'short', year: '2-digit' })
  return d.toLocaleDateString(undefined, { day: 'numeric', month: 'short' })
}

/** First day (YYYY-MM-DD) of the day / week (Monday) / month bucket a day falls in. */
export function bucketStart(day: string, grain: Grain): string {
  const s = day.slice(0, 10)
  if (grain === 'day') return s
  const d = parseDay(s)
  if (grain === 'month') return isoDay(new Date(d.getFullYear(), d.getMonth(), 1))
  return isoDay(addDays(d, -((d.getDay() + 6) % 7)))
}

/** "Daily" / "Weekly" / "Monthly" for chart titles. */
export const grainAdjective = (grain: Grain) => (grain === 'month' ? 'Monthly' : grain === 'week' ? 'Weekly' : 'Daily')

export type RollupHow = 'sum' | 'max' | Record<string, 'sum' | 'max'>

/**
 * Roll daily rows ({ date, ...numbers }) up to the grain. Flows (cost, queries) are summed;
 * pass `how = 'max'` for gauges (peak connections, database size, distinct users per day)
 * where adding days is wrong, or a per-field map such as `{ users: 'max' }` (others sum).
 */
export function rollupByGrain<T extends { date: string }>(rows: T[], grain: Grain, how: RollupHow = 'sum'): T[] {
  if (grain === 'day') return rows
  const out: Record<string, Record<string, unknown>> = {}
  for (const r of rows) {
    const k = bucketStart(String(r.date), grain)
    const acc = out[k] || (out[k] = { date: k })
    for (const [key, v] of Object.entries(r)) {
      if (key === 'date' || typeof v !== 'number') continue
      const prev = acc[key] as number | undefined
      const h = typeof how === 'string' ? how : (how[key] ?? 'sum')
      acc[key] = prev === undefined ? v : h === 'max' ? Math.max(prev, v) : prev + v
    }
  }
  return (Object.values(out) as unknown as T[]).sort((a, b) => String(a.date).localeCompare(String(b.date)))
}

/** rollupByGrain for chart rows keyed by `timestamp` (the shared LineChart's shape). */
export function rollupTimestamps<T extends { timestamp: string }>(rows: T[], grain: Grain, how: RollupHow = 'sum'): T[] {
  if (grain === 'day') return rows
  const asDate = rows.map(({ timestamp, ...rest }) => ({ ...rest, date: timestamp }))
  return rollupByGrain(asDate, grain, how).map(({ date, ...rest }) => ({ ...rest, timestamp: date })) as unknown as T[]
}

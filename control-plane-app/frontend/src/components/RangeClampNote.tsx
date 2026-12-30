import { Info } from 'lucide-react'
import { daysBetween, isoDay } from '@/lib/timeRange'

/** Days of history each kind of Unity Gateway data keeps (the app's caches). */
export const GW_HISTORY = { usage: 30, routing: 90, legacy: 90, spend: 365 } as const

/** What an endpoint says it served: the gateway `window` ({start, end, clamped}) or the older
 *  WindowInfo ({start_date, end_date}). */
export interface ServedWindow {
  start?: string; end?: string; start_date?: string; end_date?: string; clamped?: boolean
}

const parse = (s: string) => { const [y, m, d] = s.slice(0, 10).split('-').map(Number); return new Date(y, m - 1, d) }
const fmt = (s: string) =>
  parse(s).toLocaleDateString(undefined, {
    day: 'numeric', month: 'short', year: parse(s).getFullYear() === new Date().getFullYear() ? undefined : 'numeric',
  })

/** The start a tab with `maxDays` of history can actually show for `range`, or null if it
 *  covers the whole range. Prefers what the server reports; falls back to `maxDays`. */
export function clampedStart(range: { start: string; end: string }, maxDays: number, served?: ServedWindow | null): string | null {
  const s = served?.start ?? served?.start_date
  if (served && s) {
    if (served.clamped === false) return null
    return s.slice(0, 10) > range.start ? s.slice(0, 10) : null
  }
  const floor = isoDay(new Date(Date.now() - (maxDays - 1) * 86_400_000))
  return floor > range.start ? floor : null
}

/**
 * A small line under a card or tab title when its data covers less than the page's range
 * (each Unity Gateway tab keeps its own history), e.g.
 * "Showing 1 Dec – 30 Dec · performance data is kept for 30 days".
 */
export function RangeClampNote({
  range, maxDays, served, what, className = '',
}: {
  range: { start: string; end: string }
  maxDays: number
  served?: ServedWindow | null
  /** e.g. "Performance data" */
  what: string
  className?: string
}) {
  const start = clampedStart(range, maxDays, served)
  if (!start) return null
  const end = (served?.end ?? served?.end_date ?? range.end).slice(0, 10)
  const kept = maxDays >= 365 ? '12 months' : `${maxDays} days`
  return (
    <p className={`flex items-center gap-1.5 text-xs text-amber-700 dark:text-amber-400 ${className}`}>
      <Info className="w-3.5 h-3.5 flex-shrink-0" />
      <span>
        Showing {fmt(start)} – {fmt(end)} ({daysBetween(start, end)} days) · {what} is kept for {kept}.
      </span>
    </p>
  )
}

/** The part of `range` a tab with `maxDays` of history can show (start moved up if needed). */
export function clampRange<R extends { start: string; end: string; days: number }>(range: R, maxDays: number): R {
  const floor = isoDay(new Date(Date.now() - (maxDays - 1) * 86_400_000))
  if (range.start >= floor) return range
  const start = floor > range.end ? range.end : floor
  return { ...range, start, days: daysBetween(start, range.end) }
}

/** "Last 28 days" / "1 Dec – 30 Dec" style label for a card subtitle. */
export function rangeText(range: { start: string; end: string }): string {
  return `${fmt(range.start)} – ${fmt(range.end)}`
}

/** The range a card's figures actually cover: what the server served, else the requested range. */
export function servedRange(range: { start: string; end: string },
                            served?: { start?: string; end?: string } | null): { start: string; end: string } {
  return served?.start && served?.end ? { start: served.start, end: served.end } : range
}

/** Inline (fits inside a subtitle <p>): shown when the server fell back to the old fixed-window
 *  snapshot because the daily table isn't synced yet, so the page's range doesn't apply. */
export function SnapshotNote({ served }: { served?: { fallback?: boolean; days?: number } | null }) {
  if (!served?.fallback) return null
  return (
    <span className="ml-1 text-amber-700 dark:text-amber-400">
      Daily history isn't synced yet, so this shows the last {served.days ?? 7} days; the date range applies after the next discovery run.
    </span>
  )
}

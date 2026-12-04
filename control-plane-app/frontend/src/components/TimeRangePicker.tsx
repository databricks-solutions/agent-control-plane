import { useEffect, useRef, useState } from 'react'
import { CalendarDays, ChevronDown } from 'lucide-react'
import { GRAINS, PRESETS, daysBetween, isoDay, type Grain, type ResolvedRange, type TimeRangeState } from '@/lib/timeRange'

const btn = 'h-9 inline-flex items-center gap-2 rounded-lg border border-gray-200 dark:border-gray-600 bg-white dark:bg-gray-700 px-3 text-sm text-gray-700 dark:text-gray-200'

/**
 * Date range control: presets (last 7 / 14 / 28 days, 3 / 6 / 12 months, month to
 * date, last month) and a custom from–to range, plus a Day / Week / Month toggle.
 * Presets longer than the data the app keeps (`maxDays`) are disabled.
 */
export function TimeRangePicker({
  state, onChange, range, maxDays = 365, showGrain = true, historyNote,
}: {
  state: TimeRangeState
  onChange: (s: TimeRangeState) => void
  range: ResolvedRange
  maxDays?: number
  showGrain?: boolean
  /** shown under the presets, e.g. which data is kept for how long */
  historyNote?: string
}) {
  const [open, setOpen] = useState(false)
  const [from, setFrom] = useState(range.start)
  const [to, setTo] = useState(range.end)
  const ref = useRef<HTMLDivElement>(null)
  const today = isoDay(new Date())
  const minDay = isoDay(new Date(Date.now() - (maxDays - 1) * 86_400_000))

  useEffect(() => { if (open) { setFrom(range.start); setTo(range.end) } }, [open, range.start, range.end])
  useEffect(() => {
    if (!open) return
    const onDown = (e: MouseEvent) => { if (ref.current && !ref.current.contains(e.target as Node)) setOpen(false) }
    const onKey = (e: KeyboardEvent) => { if (e.key === 'Escape') setOpen(false) }
    document.addEventListener('mousedown', onDown)
    document.addEventListener('keydown', onKey)
    return () => { document.removeEventListener('mousedown', onDown); document.removeEventListener('keydown', onKey) }
  }, [open])

  const pick = (preset: TimeRangeState['preset']) => { onChange({ ...state, preset, start: undefined, end: undefined }); setOpen(false) }
  const applyCustom = () => {
    if (!from || !to || from > to) return
    onChange({ ...state, preset: 'custom', start: from, end: to })
    setOpen(false)
  }
  const setGrain = (grain: Grain) => onChange({ ...state, grain })

  return (
    <div className="flex items-center gap-2">
      <div className="relative" ref={ref}>
        <button type="button" className={btn} onClick={() => setOpen((o) => !o)} aria-haspopup="dialog" aria-expanded={open}>
          <CalendarDays className="w-4 h-4 text-gray-400" />
          <span>{range.label}</span>
          {state.preset !== 'custom' && <span className="hidden md:inline text-xs text-gray-400">{range.start.slice(5)} → {range.end.slice(5)}</span>}
          <ChevronDown className="w-3.5 h-3.5 text-gray-400" />
        </button>
        {open && (
          <div role="dialog" aria-label="Choose a date range"
               className="absolute right-0 z-50 mt-1.5 w-[22rem] rounded-lg border border-gray-200 bg-white p-3 shadow-lg dark:border-gray-700 dark:bg-gray-800">
            <div className="grid grid-cols-2 gap-1">
              {PRESETS.map((p) => {
                const disabled = !!p.days && p.days > maxDays
                const active = state.preset === p.id
                return (
                  <button key={p.id} type="button" disabled={disabled} onClick={() => pick(p.id)}
                    title={disabled ? `The app keeps ${maxDays} days of this data` : undefined}
                    className={`rounded-md px-2.5 py-1.5 text-left text-sm ${active ? 'bg-db-red text-white'
                      : disabled ? 'text-gray-300 dark:text-gray-600 cursor-not-allowed'
                      : 'text-gray-700 dark:text-gray-200 hover:bg-gray-100 dark:hover:bg-gray-700'}`}>
                    {p.label}
                  </button>
                )
              })}
            </div>
            <div className="mt-3 border-t border-gray-100 dark:border-gray-700 pt-3">
              <div className="text-xs font-medium text-gray-500 dark:text-gray-400 mb-1.5">Custom range</div>
              <div className="flex items-center gap-2">
                <input type="date" aria-label="From" value={from} min={minDay} max={to || today} onChange={(e) => setFrom(e.target.value)}
                  className="h-8 flex-1 rounded-md border border-gray-200 dark:border-gray-600 bg-white dark:bg-gray-700 px-2 text-xs" />
                <span className="text-xs text-gray-400">to</span>
                <input type="date" aria-label="To" value={to} min={from || minDay} max={today} onChange={(e) => setTo(e.target.value)}
                  className="h-8 flex-1 rounded-md border border-gray-200 dark:border-gray-600 bg-white dark:bg-gray-700 px-2 text-xs" />
              </div>
              <div className="mt-2 flex items-center justify-between">
                <span className="text-[11px] text-gray-400">{from && to && from <= to ? `${daysBetween(from, to)} days` : 'Pick a start and end'}</span>
                <button type="button" onClick={applyCustom} disabled={!from || !to || from > to}
                  className="rounded-md bg-db-red px-3 py-1 text-xs font-medium text-white disabled:opacity-40">Apply</button>
              </div>
              {historyNote && <p className="mt-2 text-[11px] text-gray-400">{historyNote}</p>}
            </div>
          </div>
        )}
      </div>
      {showGrain && (
        <div className="flex h-9 rounded-lg border border-gray-200 dark:border-gray-600 overflow-hidden text-sm" role="group" aria-label="Group by">
          {GRAINS.map((g) => (
            <button key={g.id} type="button" aria-pressed={state.grain === g.id} onClick={() => setGrain(g.id)}
              className={`px-3 ${state.grain === g.id ? 'bg-db-red text-white' : 'bg-white dark:bg-gray-700 text-gray-600 dark:text-gray-300 hover:bg-gray-50 dark:hover:bg-gray-600'}`}>
              {g.label}
            </button>
          ))}
        </div>
      )}
    </div>
  )
}

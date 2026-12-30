import type { SpendSource } from '@/api/hooks'

const fmtDay = (d: string) =>
  new Date(`${d}T00:00:00Z`).toLocaleDateString(undefined, { month: 'short', day: 'numeric', year: 'numeric', timeZone: 'UTC' })

/**
 * One line explaining where a gateway spend figure comes from, for a view whose data
 * starts at `windowStart` (YYYY-MM-DD). Actual = system.ai_gateway.cost (per request,
 * list price; estimated provider cost for external models); before `cost_start` the
 * workflow prices tokens at each model's blended $/token.
 */
export function spendSourceNote(src: SpendSource | undefined, windowStart?: string): string {
  if (!src?.actual || !src.cost_start) {
    return 'Estimated: tokens × each model’s blended $/token from billing (request-level cost isn’t available yet).'
  }
  const since = fmtDay(src.cost_start)
  if (windowStart && windowStart >= src.cost_start) {
    return 'Actual request cost from the Unity Gateway cost table (list price; estimated provider cost for external models).'
  }
  return `Actual request cost from the Unity Gateway cost table since ${since}; earlier days are estimated (tokens × each model’s blended $/token).`
}

/** True when every day of the view is priced from the cost table. */
export const isAllActual = (src: SpendSource | undefined, windowStart?: string) =>
  !!(src?.actual && src.cost_start && windowStart && windowStart >= src.cost_start)

/** Column / KPI label: "Spend" when actual throughout, "Est. spend" when any of it is estimated. */
export const spendLabel = (src: SpendSource | undefined, windowStart?: string) =>
  (isAllActual(src, windowStart) ? 'Spend' : 'Est. spend')

/** YYYY-MM-DD `n` days before today (the start of a trailing window). */
export const daysAgo = (n: number) => new Date(Date.now() - n * 86_400_000).toISOString().slice(0, 10)

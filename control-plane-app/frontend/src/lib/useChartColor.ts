import { useEffect, useState } from 'react'
import { BRAND } from '@/lib/brand'

// Navy series colours vanish on the dark theme's Navy background; swap them for the
// light end of the same family (still on-palette).
const DARK_SWAP: Record<string, string> = {
  [BRAND.navy800]: BRAND.navy300,
  [BRAND.navy900]: BRAND.navy300,
  [BRAND.grayNavigation]: BRAND.navy400,
}

function isDark() {
  return typeof document !== 'undefined' && document.documentElement.classList.contains('dark')
}

/** Returns a mapper for series colours that keeps them visible in dark mode. Re-renders
 *  when the theme class on <html> changes. */
export function useChartColor(): (c: string) => string {
  const [dark, setDark] = useState(isDark)
  useEffect(() => {
    const obs = new MutationObserver(() => setDark(isDark()))
    obs.observe(document.documentElement, { attributes: true, attributeFilter: ['class'] })
    return () => obs.disconnect()
  }, [])
  return (c: string) => (dark ? DARK_SWAP[c?.toUpperCase?.() ?? c] ?? c : c)
}

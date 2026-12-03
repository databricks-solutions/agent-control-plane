/** Model creators as classified by workflow 11 (from the destination model's name),
 *  in display order, with one colour each so every chart agrees. */
export const MODEL_CREATORS = ['Anthropic', 'OpenAI', 'Google', 'xAI', 'Open source', 'Other'] as const

export const MODEL_CREATOR_COLORS: Record<string, string> = {
  Anthropic: '#FF3621',     // Lava 600 (primary)
  OpenAI: '#00A972',        // Green 600
  Google: '#2272B4',        // Blue 600
  xAI: '#1B3139',           // Navy 800 (primary)
  'Open source': '#FFAB00', // Yellow 600
  Other: '#90A5B1',         // Navy 400 (Navy 800 swaps to 300 in dark mode)
}

/** Sort creator names in display order; unknown names go last. */
export const sortCreators = (names: string[]) =>
  [...names].sort((a, b) => {
    const ia = MODEL_CREATORS.indexOf(a as any), ib = MODEL_CREATORS.indexOf(b as any)
    return (ia < 0 ? 99 : ia) - (ib < 0 ? 99 : ib)
  })

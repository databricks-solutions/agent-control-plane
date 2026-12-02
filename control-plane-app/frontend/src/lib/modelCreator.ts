/** Model creators as classified by workflow 11 (from the destination model's name),
 *  in display order, with one colour each so every chart agrees. */
export const MODEL_CREATORS = ['Anthropic', 'OpenAI', 'Google', 'xAI', 'Open source', 'Other'] as const

export const MODEL_CREATOR_COLORS: Record<string, string> = {
  Anthropic: '#D97757',
  OpenAI: '#10A37F',
  Google: '#4285F4',
  xAI: '#6B7280',
  'Open source': '#8B5CF6',
  Other: '#CBD5E1',
}

/** Sort creator names in display order; unknown names go last. */
export const sortCreators = (names: string[]) =>
  [...names].sort((a, b) => {
    const ia = MODEL_CREATORS.indexOf(a as any), ib = MODEL_CREATORS.indexOf(b as any)
    return (ia < 0 ? 99 : ia) - (ib < 0 ? 99 : ib)
  })

/** AI products on Governance › Cost Overview (billing_origin_product values), with a
 *  readable label and one colour each so every chart agrees. Order = display order. */
export const AI_PRODUCT_META: Array<{ key: string; label: string; color: string }> = [
  { key: 'MODEL_SERVING', label: 'Model Serving', color: '#FF3621' },
  { key: 'VECTOR_SEARCH', label: 'Vector Search', color: '#1B3139' },
  { key: 'LAKEBASE', label: 'Lakebase', color: '#2272B4' },
  { key: 'DATABASE', label: 'Lakebase (Provisioned)', color: '#8ACAFF' },
  { key: 'GENIE', label: 'Genie', color: '#00A972' },
  { key: 'AI_FUNCTIONS', label: 'AI Functions', color: '#FFAB00' },
  { key: 'AGENT_BRICKS', label: 'Agent Bricks', color: '#AB4057' },
  { key: 'SUPERVISOR_AGENT', label: 'Supervisor Agent', color: '#D69EA8' },
  { key: 'AGENT_EVALUATION', label: 'Agent Evaluation', color: '#70C4AB' },
  { key: 'AI_RUNTIME', label: 'AI Runtime', color: '#618794' },
  { key: 'AI_GATEWAY', label: 'Unity Gateway (inference tables)', color: '#90A5B1' },
]

export const AI_PRODUCT_LABEL: Record<string, string> = Object.fromEntries(AI_PRODUCT_META.map((p) => [p.key, p.label]))
export const AI_PRODUCT_COLOR: Record<string, string> = Object.fromEntries(AI_PRODUCT_META.map((p) => [p.key, p.color]))

/** Sort product keys in display order (unknown keys last). */
export const sortAiProducts = (keys: string[]) => {
  const order = AI_PRODUCT_META.map((p) => p.key)
  return [...keys].sort((a, b) => (order.indexOf(a) < 0 ? 99 : order.indexOf(a)) - (order.indexOf(b) < 0 ? 99 : order.indexOf(b)))
}

/** How billing names the person a row is attributed to. */
export const ATTRIBUTION_LABEL: Record<string, string> = {
  invoked: 'Called it',
  run_as: 'Ran it',
  owner: 'Owns the resource',
  mixed: 'Mixed (varies by product)',
  none: 'Unattributed',
}

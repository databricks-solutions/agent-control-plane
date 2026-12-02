import { Link, useParams } from 'react-router-dom'
import { useAgent, useAgentMetrics } from '@/api/hooks'
import { StatusBadge } from '@/components/StatusBadge'
import { Card, CardContent, CardHeader, CardTitle } from '@/components/ui/card'
import { Badge } from '@/components/ui/badge'

// A metric with no source is null → "—", never a misleading 0.
function fmt(v: number | null | undefined, f: (v: number) => string): string {
  return v === null || v === undefined ? '—' : f(Number(v))
}

// Shape of GET /agents/{id}/metrics → { data, meta } (see agent_service.get_agent_metrics).
interface AgentMetrics {
  endpoint_name: string | null
  workspace_id: string | null
  window_days: number
  on_unity_gateway: boolean
  service_name: string | null
  service_type: string | null
  request_count: number | null
  error_count: number | null
  error_rate: number | null
  input_tokens: number | null
  output_tokens: number | null
  p50_latency: number | null
  p95_latency: number | null
  latency_window_days: number | null
}

function PerformanceCard({ m }: { m: AgentMetrics | undefined }) {
  const windowDays = m?.window_days ?? 7
  return (
    <Card>
      <CardHeader>
        <CardTitle>Unity Gateway metrics (last {windowDays} days)</CardTitle>
      </CardHeader>
      <CardContent>
        {!m?.endpoint_name ? (
          <div>No serving endpoint linked to this agent, so there are no usage metrics.</div>
        ) : !m.on_unity_gateway ? (
          <div className="space-y-2 text-sm">
            <p>
              This agent isn't served through Unity Gateway, so there are no Unity Gateway metrics for it.
            </p>
            <p className="text-gray-500">
              See{' '}
              <Link to="/ai-gateway?tab=legacy" className="text-blue-600 hover:underline">
                Unity Gateway › Legacy AI Gateway
              </Link>{' '}
              for its endpoint usage.
            </p>
          </div>
        ) : (
          <div className="space-y-2">
            <div>
              <strong>Service:</strong> <span className="font-mono text-xs">{m.service_name}</span>{' '}
              {m.service_type && <Badge variant="default" className="text-[10px] ml-1">{m.service_type}</Badge>}
            </div>
            <div><strong>Requests:</strong> {fmt(m.request_count, v => v.toLocaleString())}</div>
            <div><strong>Error Rate:</strong> {fmt(m.error_rate, v => `${v.toFixed(2)}%`)}</div>
            <div>
              <strong>Tokens (in / out):</strong>{' '}
              {fmt(m.input_tokens, v => v.toLocaleString())} / {fmt(m.output_tokens, v => v.toLocaleString())}
            </div>
            <div><strong>P50 Latency:</strong> {fmt(m.p50_latency, v => `${Math.round(v)} ms`)}</div>
            <div><strong>P95 Latency:</strong> {fmt(m.p95_latency, v => `${Math.round(v)} ms`)}</div>
            <p className="text-xs text-gray-500 pt-1">
              Counts are this agent's workspace traffic to the service. Latency is the service's
              last {m.latency_window_days ?? 7} days and is shown only when no other workspace sends it traffic.
            </p>
          </div>
        )}
      </CardContent>
    </Card>
  )
}

export default function AgentDetailPage() {
  const { agentId } = useParams<{ agentId: string }>()
  const { data: agent, isLoading } = useAgent(agentId || '')
  const { data: metrics } = useAgentMetrics(agentId || '', 168)

  if (isLoading) return <div>Loading agent details...</div>
  if (!agent) return <div>Agent not found</div>

  return (
    <div className="space-y-6">
      <div>
        <h2 className="text-3xl font-bold text-gray-900">{agent.name}</h2>
        <p className="mt-1 text-sm text-gray-500">{agent.description || "No description"}</p>
      </div>

      <div className="grid grid-cols-1 md:grid-cols-2 gap-6">
        <Card>
          <CardHeader><CardTitle>Basic Information</CardTitle></CardHeader>
          <CardContent className="space-y-2">
            <div><strong>Agent ID:</strong> {agent.agent_id}</div>
            <div><strong>Type:</strong> {agent.type}</div>
            <div><strong>Status:</strong> <StatusBadge status={agent.endpoint_status || "UNKNOWN"} /></div>
            <div><strong>Endpoint Type:</strong> {agent.endpoint_type || "N/A"}</div>
            <div><strong>Version:</strong> {agent.version || "N/A"}</div>
          </CardContent>
        </Card>

        <PerformanceCard m={metrics?.data as AgentMetrics | undefined} />
      </div>

      {agent.config && (
        <Card>
          <CardHeader><CardTitle>Configuration</CardTitle></CardHeader>
          <CardContent>
            <pre className="bg-gray-100 p-4 rounded text-sm overflow-auto">
              {JSON.stringify(agent.config, null, 2)}
            </pre>
          </CardContent>
        </Card>
      )}
    </div>
  )
}

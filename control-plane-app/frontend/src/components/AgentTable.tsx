import { useAgents } from "@/api/hooks"
import { StatusBadge } from "./StatusBadge"
import { SortablePagedTable } from "./SortablePagedTable"
import { Card, CardContent, CardHeader, CardTitle } from "./ui/card"

export function AgentTable() {
  const { data: agents, isLoading } = useAgents()

  if (isLoading) {
    return <div>Loading agents...</div>
  }

  const rows: any[] = agents ?? []
  return (
    <Card>
      <CardHeader>
        <CardTitle>Agents</CardTitle>
      </CardHeader>
      <CardContent>
        <SortablePagedTable rows={rows} defaultSort="name" defaultDir="asc" rowKey={(a) => a.agent_id}
          search={(a) => `${a.name ?? ''} ${a.type ?? ''} ${a.endpoint_type ?? ''}`} searchPlaceholder="Search agents…"
          filter={{ value: (a) => a.type || '—' }} empty="No agents."
          columns={[
            { key: 'name', label: 'Name' },
            { key: 'type', label: 'Type' },
            { key: 'endpoint_status', label: 'Status', sortValue: (a) => a.endpoint_status || 'UNKNOWN',
              render: (a) => <StatusBadge status={a.endpoint_status || "UNKNOWN"} /> },
            { key: 'endpoint_type', label: 'Endpoint Type', render: (a) => a.endpoint_type || "N/A" },
          ]} />
      </CardContent>
    </Card>
  )
}

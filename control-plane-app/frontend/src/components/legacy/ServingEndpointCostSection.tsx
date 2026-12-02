import { useMemo, useState } from 'react'
import { useServingEndpointCost } from '@/api/hooks'
import { Card, CardContent, CardHeader, CardTitle } from '@/components/ui/card'
import { TablePagination } from '@/components/TablePagination'
import { SortableHeader, useSort, sortRows } from '@/components/SortableTable'
import { PieChart } from '@/components/charts/PieChart'
import { DB_CHART } from '@/lib/brand'
import { Server } from 'lucide-react'

/* Legacy (v1) per-endpoint serving cost. Covers every MODEL_SERVING endpoint,
 * including non-gateway ones, so it is NOT limited to Unity Gateway traffic. Mount it on the
 * Unity Gateway › Legacy AI Gateway tab only. Data: billing_serving_daily via
 * GET /billing/serving/summary, scoped server-side to the caller's workspaces. */

function fmtCost(v: number): string {
  if (v >= 1000) return `$${(v / 1000).toFixed(1)}k`
  if (v >= 1) return `$${v.toFixed(2)}`
  return `$${v.toFixed(4)}`
}

function fmtNumber(v: number): string {
  if (v >= 1_000_000_000) return `${(v / 1_000_000_000).toFixed(1)}B`
  if (v >= 1_000_000) return `${(v / 1_000_000).toFixed(1)}M`
  if (v >= 1_000) return `${(v / 1_000).toFixed(1)}K`
  return String(Math.round(v))
}

export interface ServingEndpointCostSectionProps {
  /** Lookback window in days. Default 30. */
  days?: number
  /** Workspace ids to restrict to (multi-select). Omit or empty = every workspace the caller can see. */
  workspaceIds?: string[] | null
}

export function ServingEndpointCostSection({ days = 30, workspaceIds }: ServingEndpointCostSectionProps) {
  const { data, isLoading } = useServingEndpointCost(days, workspaceIds)
  const [page, setPage] = useState(0)
  const [pageSize, setPageSize] = useState(10)
  const { sort, toggle } = useSort<string>('cost')

  const totalCost = Number(data?.total_cost_usd || 0)

  const endpoints = useMemo(() => {
    const raw = Object.entries(data?.cost_by_endpoint || {}).map(([name, cost]) => ({
      name,
      cost: Number(cost),
      dbus: Number(data?.dbus_by_endpoint?.[name] || 0),
      pct: totalCost > 0 ? (Number(cost) / totalCost) * 100 : 0,
    }))
    return sortRows(raw, sort ?? { key: 'cost', dir: 'desc' }, (r, k) => {
      if (k === 'name') return r.name.toLowerCase()
      return (r as any)[k]
    })
  }, [data, sort, totalCost])

  const pagedEndpoints = endpoints.slice(page * pageSize, (page + 1) * pageSize)

  return (
    <section className="space-y-4" aria-labelledby="serving-endpoint-cost-heading">
      <div>
        <h3 id="serving-endpoint-cost-heading" className="text-base font-semibold text-gray-900 dark:text-gray-100">
          Serving endpoint cost (legacy)
        </h3>
        <p className="text-xs text-gray-500 dark:text-gray-400 mt-1">
          Model-serving spend per endpoint over the last {days} days, including endpoints that do not route through
          Unity Gateway. Model spend via Unity Gateway is on the Governance page.
        </p>
      </div>

      <div className="grid grid-cols-1 sm:grid-cols-2 gap-4">
        <Card>
          <CardContent className="pt-4">
            <p className="text-xs text-gray-500 dark:text-gray-400">Total serving cost</p>
            <p className="text-xl font-semibold tabular-nums">{isLoading ? '…' : fmtCost(totalCost)}</p>
          </CardContent>
        </Card>
        <Card>
          <CardContent className="pt-4">
            <p className="text-xs text-gray-500 dark:text-gray-400">Endpoints billed</p>
            <p className="text-xl font-semibold tabular-nums">{isLoading ? '…' : Number(data?.endpoint_count || 0)}</p>
          </CardContent>
        </Card>
      </div>

      <div className="grid grid-cols-1 lg:grid-cols-2 gap-6">
        <Card>
          <CardHeader>
            <CardTitle className="text-base flex items-center gap-2">
              <Server className="w-4 h-4" />
              Cost by endpoint ({endpoints.length})
            </CardTitle>
          </CardHeader>
          <CardContent>
            <div className="overflow-x-auto">
              <table className="w-full text-sm">
                <thead>
                  <tr className="border-b text-gray-500 dark:text-gray-400 dark:border-gray-700">
                    <SortableHeader label="Endpoint" sortKey="name" current={sort} onToggle={toggle} />
                    <SortableHeader label="Cost ($)" sortKey="cost" current={sort} onToggle={toggle} align="right" />
                    <SortableHeader label="DBUs" sortKey="dbus" current={sort} onToggle={toggle} align="right" />
                    <SortableHeader label="% of Total" sortKey="pct" current={sort} onToggle={toggle} align="right" />
                  </tr>
                </thead>
                <tbody>
                  {pagedEndpoints.map((ep) => (
                    <tr key={ep.name} className="border-b border-gray-100 dark:border-gray-700/50">
                      <td className="py-2 font-medium font-mono text-xs truncate max-w-[180px]" title={ep.name}>{ep.name}</td>
                      <td className="py-2 text-right">{fmtCost(ep.cost)}</td>
                      <td className="py-2 text-right">{fmtNumber(ep.dbus)}</td>
                      <td className="py-2 text-right">
                        <div className="flex items-center justify-end gap-2">
                          <div className="w-16 h-2 bg-gray-100 dark:bg-gray-700 rounded-full overflow-hidden">
                            <div
                              className="h-full rounded-full"
                              style={{ width: `${Math.min(ep.pct, 100)}%`, backgroundColor: DB_CHART.primary }}
                            />
                          </div>
                          <span className="text-gray-500 dark:text-gray-400 w-12 text-right text-xs">{ep.pct.toFixed(1)}%</span>
                        </div>
                      </td>
                    </tr>
                  ))}
                  {!isLoading && endpoints.length === 0 && (
                    <tr>
                      <td colSpan={4} className="py-8 text-center text-gray-400">No serving endpoint cost data</td>
                    </tr>
                  )}
                </tbody>
              </table>
            </div>
            <TablePagination
              page={page}
              totalItems={endpoints.length}
              pageSize={pageSize}
              onPageChange={setPage}
              onPageSizeChange={setPageSize}
            />
          </CardContent>
        </Card>

        <Card>
          <CardHeader>
            <CardTitle className="text-base">Top 10 most expensive endpoints</CardTitle>
          </CardHeader>
          <CardContent>
            {endpoints.length > 0 ? (
              <PieChart
                data={endpoints.slice(0, 10).map((ep) => ({
                  name: ep.name.length > 30 ? ep.name.slice(0, 30) + '…' : ep.name,
                  value: Math.round(ep.cost * 100) / 100,
                }))}
              />
            ) : (
              <div className="text-gray-400 dark:text-gray-500 text-center py-12">No data</div>
            )}
          </CardContent>
        </Card>
      </div>
    </section>
  )
}

export default ServingEndpointCostSection

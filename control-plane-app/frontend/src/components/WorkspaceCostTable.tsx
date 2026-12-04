import { useMemo, useState } from 'react'
import { Search } from 'lucide-react'
import { Card, CardContent, CardHeader, CardTitle } from '@/components/ui/card'
import { TablePagination } from '@/components/TablePagination'
import { SortableHeader, sortRows, useSort } from '@/components/SortableTable'
import { workspaceOption, type WorkspaceDirMeta } from '@/components/WorkspaceSelect'
import { fmtCost, fmtCount } from '@/lib/formatters'

export interface WorkspaceCostColumn {
  key: string
  label: string
  kind: 'cost' | 'count'
  /** emphasise (e.g. the total column) */
  strong?: boolean
}

type Row = { workspace_id: string } & Record<string, number | string>

/**
 * Workspaces with their cost columns. Rows show the workspace name (ID underneath),
 * sort by name by default, and can be searched by name, deployment or ID.
 */
export function WorkspaceCostTable({
  title, subtitle, rows, columns, wsDir, emptyText = 'No workspace cost data.',
}: {
  title: string
  subtitle?: string
  rows: Row[]
  columns: WorkspaceCostColumn[]
  wsDir?: Record<string, WorkspaceDirMeta>
  emptyText?: string
}) {
  const { sort, toggle } = useSort<string>()
  const [query, setQuery] = useState('')
  const [page, setPage] = useState(0)
  const [pageSize, setPageSize] = useState(10)

  const named = useMemo(() => rows.map((r) => {
    const opt = workspaceOption(r.workspace_id, wsDir)
    const meta = wsDir?.[r.workspace_id]
    const hasName = !!(meta?.name || meta?.deployment_name)
    return { ...r, _name: opt.label, _hasName: hasName, _search: `${opt.label} ${meta?.deployment_name ?? ''} ${r.workspace_id}`.toLowerCase() }
  }), [rows, wsDir])

  const filtered = useMemo(() => {
    const q = query.trim().toLowerCase()
    return q ? named.filter((r) => r._search.includes(q)) : named
  }, [named, query])

  const sorted = useMemo(() => {
    // Default (and the "unsorted" third click): A–Z by name, unnamed workspaces last.
    const byName = [...filtered].sort((a, b) =>
      a._hasName === b._hasName ? a._name.localeCompare(b._name) : a._hasName ? -1 : 1)
    if (!sort) return byName
    return sortRows(byName, sort, (r, k) => (k === 'name' ? r._name : (r as Record<string, unknown>)[k]))
  }, [filtered, sort])

  const pageSafe = Math.min(page, Math.max(0, Math.ceil(sorted.length / pageSize) - 1))
  const paged = sorted.slice(pageSafe * pageSize, (pageSafe + 1) * pageSize)
  const fmt = (c: WorkspaceCostColumn, v: unknown) => (c.kind === 'cost' ? fmtCost(Number(v || 0)) : fmtCount(Number(v || 0)))

  return (
    <Card>
      <CardHeader className="pb-3">
        <div className="flex flex-wrap items-center justify-between gap-3">
          <div>
            <CardTitle className="text-base">{title}</CardTitle>
            {subtitle && <p className="mt-0.5 text-xs text-gray-500 dark:text-gray-400">{subtitle}</p>}
          </div>
          <label className="relative">
            <Search className="pointer-events-none absolute left-2.5 top-1/2 h-3.5 w-3.5 -translate-y-1/2 text-gray-400" />
            <input
              value={query}
              onChange={(e) => { setQuery(e.target.value); setPage(0) }}
              placeholder="Search workspaces"
              aria-label="Search workspaces"
              className="w-56 rounded-md border border-gray-300 bg-white py-1.5 pl-8 pr-2.5 text-xs text-gray-800 placeholder:text-gray-400 focus:border-gray-400 focus:outline-none dark:border-gray-600 dark:bg-gray-800 dark:text-gray-200"
            />
          </label>
        </div>
      </CardHeader>
      <CardContent>
        {rows.length === 0 ? (
          <div className="py-8 text-center text-gray-400 dark:text-gray-500">{emptyText}</div>
        ) : (
          <>
            <div className="overflow-x-auto">
              <table className="w-full text-sm">
                <thead>
                  <tr className="border-b border-gray-200 dark:border-gray-700 text-gray-500 dark:text-gray-400">
                    <SortableHeader label="Workspace" sortKey="name" current={sort} onToggle={toggle} className="pr-4" />
                    {columns.map((c, i) => (
                      <SortableHeader key={c.key} label={c.label} sortKey={c.key} current={sort} onToggle={toggle} align="right"
                        className={i < columns.length - 1 ? 'pr-4' : ''} />
                    ))}
                  </tr>
                </thead>
                <tbody className="divide-y divide-gray-100 dark:divide-gray-800">
                  {paged.length === 0 ? (
                    <tr><td colSpan={columns.length + 1} className="py-6 text-center text-xs text-gray-400">No workspace matches “{query}”</td></tr>
                  ) : paged.map((r) => (
                    <tr key={r.workspace_id} className="hover:bg-gray-50 dark:hover:bg-gray-800/50">
                      <td className="py-2 pr-4">
                        <div className="font-medium text-gray-900 dark:text-gray-100 truncate max-w-[320px]" title={r._name}>{r._name}</div>
                        {r._hasName && <div className="text-[11px] text-gray-400 tabular-nums">{r.workspace_id}</div>}
                      </td>
                      {columns.map((c, i) => (
                        <td key={c.key} className={`py-2 text-right tabular-nums ${i < columns.length - 1 ? 'pr-4' : ''} ${c.strong ? 'font-medium text-gray-900 dark:text-gray-100' : 'text-gray-700 dark:text-gray-300'}`}>
                          {fmt(c, (r as Record<string, unknown>)[c.key])}
                        </td>
                      ))}
                    </tr>
                  ))}
                </tbody>
              </table>
            </div>
            <TablePagination page={pageSafe} totalItems={sorted.length} pageSize={pageSize} onPageChange={setPage} onPageSizeChange={setPageSize} />
          </>
        )}
      </CardContent>
    </Card>
  )
}

import { Fragment, useEffect, useMemo, useState, type ReactNode } from 'react'
import { ChevronDown, ChevronRight, Search } from 'lucide-react'
import { SortableHeader, useSort, sortRows } from '@/components/SortableTable'
import { TablePagination } from '@/components/TablePagination'

export interface Column<T> {
  key: string
  label: string
  align?: 'left' | 'right'
  /** Cell content (defaults to the row's `key` field). */
  render?: (row: T) => ReactNode
  /** Value to sort by (defaults to the row's `key` field; strings sort case-insensitively). */
  sortValue?: (row: T) => string | number | null | undefined
  /** Extra classes for the cell (e.g. truncation, mono, colour). */
  className?: string | ((row: T) => string)
  /** Not sortable (e.g. a list of tags). */
  unsortable?: boolean
}

export interface TableFilter<T> {
  /** Value of the row this filter matches against. */
  value: (row: T) => string
  /** Chip labels by value; values not listed show as themselves. */
  labels?: Record<string, string>
  /** Most chips to show (by row count); the rest are reachable through search. */
  max?: number
}

/**
 * The app's standard table, after Unity Gateway › Services: search box, filter chips with
 * counts, sortable headers, 10 rows per page with TablePagination (10 / 25 / 50), hover rows.
 */
export function SortablePagedTable<T>({
  rows, columns, defaultSort, defaultDir = 'desc', rowKey, pageSize: initial = 10,
  search, searchPlaceholder = 'Search…', filter, onRowClick, empty = 'No rows.', expand, toolbar, footer,
}: {
  rows: T[]
  columns: Column<T>[]
  defaultSort: string
  defaultDir?: 'asc' | 'desc'
  rowKey: (row: T, i: number) => string
  pageSize?: number
  /** Text a row is searched by; no search box when omitted. */
  search?: (row: T) => string
  searchPlaceholder?: string
  /** Filter chips (All + one per value); none when omitted. */
  filter?: TableFilter<T>
  onRowClick?: (row: T) => void
  empty?: ReactNode
  /** Expandable rows (like Services): clicking a row toggles this content under it. */
  expand?: (row: T) => ReactNode
  /** Extra controls on the search row (e.g. a select or toggle the card owns). */
  toolbar?: ReactNode
  /** Rows after the page (e.g. a totals row), rendered inside <tbody>. */
  footer?: ReactNode
}) {
  const [open, setOpen] = useState<string | null>(null)
  const { sort, toggle } = useSort<string>(defaultSort, defaultDir)
  const [page, setPage] = useState(0)
  const [pageSize, setPageSize] = useState(initial)
  const [q, setQ] = useState('')
  const [chip, setChip] = useState('all')
  useEffect(() => setPage(0), [rows, sort, q, chip])

  const chips = useMemo(() => {
    if (!filter) return []
    const n: Record<string, number> = {}
    rows.forEach((r) => { const v = filter.value(r); n[v] = (n[v] ?? 0) + 1 })
    return Object.entries(n).sort((a, b) => b[1] - a[1]).slice(0, filter.max ?? 6)
  }, [rows, filter])

  const filtered = useMemo(() => {
    const needle = q.trim().toLowerCase()
    return rows.filter((r) =>
      (chip === 'all' || !filter || filter.value(r) === chip) &&
      (!needle || !search || search(r).toLowerCase().includes(needle)))
  }, [rows, q, chip, filter, search])

  const byKey = useMemo(() => Object.fromEntries(columns.map((c) => [c.key, c])), [columns])
  const sorted = useMemo(() => sortRows(filtered, sort, (r: T, k: string) => {
    const c = byKey[k]
    const v = c?.sortValue ? c.sortValue(r) : (r as any)[k]
    if (v === null || v === undefined) return -Infinity
    return typeof v === 'string' ? v.toLowerCase() : v
  }), [filtered, sort, byKey])
  const shown = sorted.slice(page * pageSize, (page + 1) * pageSize)

  return (
    <div>
      {(search || chips.length > 1 || toolbar) && (
        <div className="flex flex-wrap items-center gap-2 mb-3">
          {search && (
            <div className="relative max-w-xs flex-1 min-w-[180px]">
              <Search className="absolute left-2.5 top-1/2 -translate-y-1/2 w-4 h-4 text-gray-400 pointer-events-none" />
              <input type="text" placeholder={searchPlaceholder} value={q} onChange={(e) => setQ(e.target.value)}
                className="pl-8 pr-3 py-1.5 border border-gray-300 dark:border-gray-600 rounded-lg text-sm bg-white dark:bg-gray-800 dark:text-gray-200 w-full" />
            </div>
          )}
          {chips.length > 1 && (
            <div className="flex flex-wrap gap-1">
              {[['all', rows.length] as [string, number], ...chips].map(([v, n]) => (
                <button key={v} onClick={() => setChip(v)}
                  className={`px-2.5 py-1 rounded-md text-xs font-medium ${chip === v
                    ? 'bg-gray-900 text-white dark:bg-gray-100 dark:text-gray-900'
                    : 'text-gray-500 hover:bg-gray-100 dark:text-gray-400 dark:hover:bg-gray-800'}`}>
                  {v === 'all' ? 'All' : (filter?.labels?.[v] ?? (v || '—'))} {n}
                </button>
              ))}
            </div>
          )}
          {toolbar && <div className="ml-auto flex items-center gap-2">{toolbar}</div>}
        </div>
      )}
      <div className="overflow-x-auto">
        <table className="w-full text-sm">
          <thead className="border-b dark:border-gray-700">
            <tr>
              {columns.map((c) => c.unsortable ? (
                <th key={c.key} className={`pb-2 px-2 font-medium ${c.align === 'right' ? 'text-right' : 'text-left'}`}>{c.label}</th>
              ) : (
                <SortableHeader key={c.key} label={c.label} sortKey={c.key} current={sort} onToggle={toggle} align={c.align}
                  className="px-2 whitespace-nowrap" />
              ))}
            </tr>
          </thead>
          <tbody>
            {shown.length === 0 ? (
              <tr><td colSpan={columns.length} className="py-8 text-center text-sm text-gray-400 dark:text-gray-500">
                {q || chip !== 'all' ? 'No rows match.' : empty}
              </td></tr>
            ) : shown.map((r, i) => {
              const k = rowKey(r, page * pageSize + i)
              const isOpen = !!expand && open === k
              const click = expand ? () => setOpen(isOpen ? null : k) : onRowClick ? () => onRowClick(r) : undefined
              return (
                <Fragment key={k}>
                  <tr onClick={click}
                    className={`border-b border-gray-100 dark:border-gray-700/50 hover:bg-gray-50 dark:hover:bg-gray-800/50 ${click ? 'cursor-pointer' : ''}`}>
                    {columns.map((c, ci) => (
                      <td key={c.key} className={`py-2 px-2 ${c.align === 'right' ? 'text-right tabular-nums' : ''} ${
                        typeof c.className === 'function' ? c.className(r) : (c.className ?? '')}`}>
                        {expand && ci === 0 ? (
                          <span className="inline-flex items-center gap-1">
                            {isOpen ? <ChevronDown className="w-3 h-3 flex-shrink-0" /> : <ChevronRight className="w-3 h-3 flex-shrink-0" />}
                            {c.render ? c.render(r) : ((r as any)[c.key] ?? '—')}
                          </span>
                        ) : (c.render ? c.render(r) : ((r as any)[c.key] ?? '—'))}
                      </td>
                    ))}
                  </tr>
                  {isOpen && (
                    <tr className="bg-gray-50/60 dark:bg-gray-800/30"><td colSpan={columns.length}>{expand!(r)}</td></tr>
                  )}
                </Fragment>
              )
            })}
            {footer}
          </tbody>
        </table>
      </div>
      <TablePagination page={page} totalItems={sorted.length} pageSize={pageSize}
        onPageChange={setPage} onPageSizeChange={setPageSize} />
    </div>
  )
}

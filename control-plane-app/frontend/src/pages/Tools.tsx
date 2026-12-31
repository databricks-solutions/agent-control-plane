import { useState, useMemo, Fragment } from 'react'
import { Link } from 'react-router-dom'
import {
  useToolsOverview,
  useMcpServers,
  useUcFunctions,
  useSyncTools,
  useGatewaySkills,
  type SkillUsageRow,
} from '@/api/hooks'
import { RefreshButton } from '@/components/RefreshButton'
import { AccessPanel, AccessToggle } from '@/components/AccessPanel'
import { SortableHeader, useSort, sortRows } from '@/components/SortableTable'
import { Card, CardContent, CardHeader, CardTitle } from '@/components/ui/card'
import { Badge } from '@/components/ui/badge'
import { KpiCard } from '@/components/KpiCard'
import { TablePagination } from '@/components/TablePagination'
import { SortablePagedTable } from '@/components/SortablePagedTable'
import { formatAsOf } from '@/lib/formatters'
import {
  Server,
  Code2,
  Search,
  LayoutDashboard,
  Info,
  Sparkles,
} from 'lucide-react'

type TabKey = 'overview' | 'mcp' | 'functions' | 'skills'

export default function ToolsPage() {
  const [tab, setTab] = useState<TabKey>('overview')
  const [searchQuery, setSearchQuery] = useState('')
  const [overviewPage, setOverviewPage] = useState(0)
  const [overviewPageSize, setOverviewPageSize] = useState(10)
  const [mcpPage, setMcpPage] = useState(0)
  const [mcpPageSize, setMcpPageSize] = useState(10)
  const [fnPage, setFnPage] = useState(0)
  const [fnPageSize, setFnPageSize] = useState(10)
  const [fnAccess, setFnAccess] = useState<string | null>(null)

  const { data: overview, isLoading: overviewLoading } = useToolsOverview()
  const { data: mcpServers, isLoading: mcpLoading } = useMcpServers()
  const { data: ucFunctions, isLoading: fnLoading } = useUcFunctions()
  const syncTools = useSyncTools()
  const overviewSort = useSort<string>('name', 'asc')
  const mcpSort = useSort<string>('name', 'asc')
  const fnSort = useSort<string>('name', 'asc')

  const q = searchQuery.toLowerCase().trim()

  // Unified tool list for Overview tab
  const allTools = useMemo(() => {
    const mcp = (mcpServers || []).map((s: any) => ({
      id: s.tool_id,
      name: s.name,
      kind: 'MCP Server',
      source: s.config?.url || s.endpoint_name || '',
      status: s.status || 'ACTIVE',
      description: s.description || '',
      sub_type: s.sub_type,
    }))
    const fns = (ucFunctions || []).map((f: any) => ({
      id: f.tool_id,
      name: f.name,
      kind: 'UC Function',
      source: [f.catalog_name, f.schema_name].filter(Boolean).join('.'),
      status: f.status || 'ACTIVE',
      description: f.description || '',
      sub_type: f.sub_type,
    }))
    return [...mcp, ...fns]
  }, [mcpServers, ucFunctions])

  const filteredAll = useMemo(() => {
    if (!q) return allTools
    return allTools.filter((t) =>
      t.name.toLowerCase().includes(q) ||
      t.kind.toLowerCase().includes(q) ||
      t.source.toLowerCase().includes(q) ||
      t.description.toLowerCase().includes(q),
    )
  }, [allTools, q])

  const filteredMcp = (mcpServers || []).filter((s: any) =>
    !q || s.name?.toLowerCase().includes(q) || s.config?.url?.toLowerCase().includes(q),
  )
  const filteredFn = (ucFunctions || []).filter((f: any) =>
    !q || f.name?.toLowerCase().includes(q) || f.catalog_name?.toLowerCase().includes(q) || f.schema_name?.toLowerCase().includes(q),
  )

  const tabs: { key: TabKey; label: string; icon: any }[] = [
    { key: 'overview',   label: 'Overview',     icon: LayoutDashboard },
    { key: 'mcp',        label: 'MCP Servers',   icon: Server },
    { key: 'functions',  label: 'UC Functions',  icon: Code2 },
    { key: 'skills',     label: 'Skills',        icon: Sparkles },
  ]

  return (
    <div className="space-y-6">
      {/* Header */}
      <div className="flex items-center justify-between flex-wrap gap-4">
        <div>
          <h2 className="text-2xl font-bold text-gray-900 dark:text-gray-100">Tools</h2>
          <p className="mt-1 text-sm text-gray-500 dark:text-gray-400">
            MCP servers, UC functions, and tool call analytics from agent traces
          </p>
        </div>
        <div className="flex items-center gap-3">
          <RefreshButton
            onRefresh={() => syncTools.mutate()}
            isPending={syncTools.isPending}
            isRefreshing={overview?.is_refreshing}
            lastSynced={overview?.last_refreshed ?? null}
            title="Updates the shared cache, not only the selected workspace"
          />
          <div className="relative">
            <Search className="absolute left-2.5 top-1/2 -translate-y-1/2 w-4 h-4 text-gray-400 pointer-events-none" />
            <input
              type="text"
              placeholder="Search tools…"
              value={searchQuery}
              onChange={(e) => {
                setSearchQuery(e.target.value)
                setOverviewPage(0)
                setMcpPage(0)
                setFnPage(0)
              }}
              className="pl-8 pr-3 py-1.5 border border-gray-300 dark:border-gray-600 rounded-lg text-sm bg-white dark:bg-gray-800 dark:text-gray-200 focus:ring-2 focus:ring-db-red/30 focus:border-db-red w-56"
            />
          </div>
        </div>
      </div>

      <div className="flex items-center gap-2 px-3 py-2 bg-amber-50 dark:bg-amber-900/20 border border-amber-200 dark:border-amber-800 rounded-lg text-xs text-amber-700 dark:text-amber-400">
        <Info className="w-3.5 h-3.5 flex-shrink-0" />
        Shared workspace — live data from the app home workspace.
      </div>

      {/* Tabs */}
      <div className="flex gap-1 border-b border-gray-200 dark:border-gray-700">
        {tabs.map(({ key, label, icon: Icon }) => (
          <button
            key={key}
            onClick={() => setTab(key)}
            className={`flex items-center gap-1.5 px-4 py-2.5 text-sm font-medium border-b-2 transition-colors whitespace-nowrap ${
              tab === key
                ? 'border-red-500 text-red-600 dark:text-red-400'
                : 'border-transparent text-gray-500 hover:text-gray-700 dark:text-gray-400 dark:hover:text-gray-300'
            }`}
          >
            <Icon className="w-4 h-4" />
            {label}
          </button>
        ))}
      </div>

      {/* TAB: Overview */}
      {tab === 'overview' && (
        <div className="space-y-6">
          {overviewLoading || mcpLoading || fnLoading ? (
            <div className="flex items-center justify-center h-32 text-gray-400 dark:text-gray-500">Loading…</div>
          ) : (
            <>
              {/* KPI row */}
              <div className="grid grid-cols-1 sm:grid-cols-3 gap-4">
                <KpiCard title="Total Tools" value={overview?.total_tools || 0} format="number" />
                <KpiCard title="MCP Servers" value={overview?.mcp_servers || 0} format="number" />
                <KpiCard title="UC Functions" value={overview?.uc_functions || 0} format="number" />
              </div>
              <p className="text-[11px] text-gray-400 dark:text-gray-500 -mt-2">
                How often tools are called is on <Link to="/observability" className="text-db-red hover:underline">Observability › Tool &amp; Asset Usage</Link>.
              </p>

              {/* All-tools table */}
              {(() => {
                const sorted = sortRows(filteredAll, overviewSort.sort, (r: any, k) => {
                  if (k === 'name') return r.name.toLowerCase()
                  if (k === 'kind') return r.kind.toLowerCase()
                  if (k === 'source') return r.source.toLowerCase()
                  if (k === 'status') return r.status.toLowerCase()
                  if (k === 'description') return r.description.toLowerCase()
                  return ''
                })
                const totalPages = Math.max(1, Math.ceil(sorted.length / overviewPageSize))
                const safePage = Math.min(overviewPage, totalPages - 1)
                const paged = sorted.slice(safePage * overviewPageSize, (safePage + 1) * overviewPageSize)

                return (
                  <Card>
                    <CardHeader className="pb-2">
                      <CardTitle className="text-base dark:text-gray-100">
                        All Tools
                        <span className="ml-2 text-xs font-normal text-gray-400">({filteredAll.length})</span>
                      </CardTitle>
                    </CardHeader>
                    <CardContent className="pt-0">
                      {filteredAll.length === 0 ? (
                        <div className="py-12 text-center text-gray-400">
                          {q ? 'No tools match your search.' : 'No tools discovered. Click refresh to scan UC connections and catalogs.'}
                        </div>
                      ) : (
                        <>
                          <div className="overflow-x-auto">
                            <table className="w-full text-sm">
                              <thead>
                                <tr className="border-b dark:border-gray-700 text-left text-gray-500 dark:text-gray-400">
                                  <SortableHeader label="Name" sortKey="name" current={overviewSort.sort} onToggle={overviewSort.toggle} />
                                  <SortableHeader label="Type" sortKey="kind" current={overviewSort.sort} onToggle={overviewSort.toggle} />
                                  <SortableHeader label="Source / Catalog" sortKey="source" current={overviewSort.sort} onToggle={overviewSort.toggle} />
                                  <SortableHeader label="Status" sortKey="status" current={overviewSort.sort} onToggle={overviewSort.toggle} />
                                  <SortableHeader label="Description" sortKey="description" current={overviewSort.sort} onToggle={overviewSort.toggle} />
                                </tr>
                              </thead>
                              <tbody>
                                {paged.map((t: any) => (
                                  <tr key={t.id} className="border-b border-gray-100 dark:border-gray-700 hover:bg-gray-50 dark:hover:bg-gray-800/50">
                                    <td className="py-2.5">
                                      <div className="flex items-center gap-2">
                                        {t.kind === 'MCP Server'
                                          ? <Server className="w-4 h-4 text-gray-400 flex-shrink-0" />
                                          : <Code2 className="w-4 h-4 text-purple-500 flex-shrink-0" />}
                                        <span className="font-medium dark:text-gray-200">{t.name}</span>
                                      </div>
                                    </td>
                                    <td className="py-2.5">
                                      <Badge
                                        variant={t.kind === 'MCP Server' ? 'default' : 'info'}
                                        className="text-xs"
                                      >
                                        {t.kind}
                                      </Badge>
                                    </td>
                                    <td className="py-2.5 max-w-xs">
                                      {t.source ? (
                                        <span className="text-xs font-mono text-gray-500 dark:text-gray-400 truncate block" title={t.source}>
                                          {t.source.length > 50 ? t.source.slice(0, 50) + '…' : t.source}
                                        </span>
                                      ) : (
                                        <span className="text-gray-400 text-xs">—</span>
                                      )}
                                    </td>
                                    <td className="py-2.5">
                                      <Badge
                                        variant={t.status === 'ACTIVE' ? 'default' : 'info'}
                                        className="text-xs"
                                      >
                                        {t.status}
                                      </Badge>
                                    </td>
                                    <td className="py-2.5 text-xs text-gray-500 dark:text-gray-400 max-w-xs truncate">
                                      {t.description || '—'}
                                    </td>
                                  </tr>
                                ))}
                              </tbody>
                            </table>
                          </div>
                          <TablePagination
                            page={safePage}
                            totalItems={filteredAll.length}
                            pageSize={overviewPageSize}
                            onPageChange={setOverviewPage}
                            onPageSizeChange={setOverviewPageSize}
                          />
                        </>
                      )}
                    </CardContent>
                  </Card>
                )
              })()}
            </>
          )}
        </div>
      )}

      {/* TAB: MCP Servers */}
      {tab === 'mcp' && (() => {
        const sorted = sortRows(filteredMcp, mcpSort.sort, (r: any, k) => {
          if (k === 'name') return (r.name || '').toLowerCase()
          if (k === 'type') return (r.sub_type || '').toLowerCase()
          if (k === 'url') return (r.config?.url || r.endpoint_name || '').toLowerCase()
          if (k === 'owner') return (r.config?.owner || r.config?.creator || '').toLowerCase()
          if (k === 'status') return (r.status || '').toLowerCase()
          return ''
        })
        const mcpTotalPages = Math.max(1, Math.ceil(sorted.length / mcpPageSize))
        const safeMcpPage = Math.min(mcpPage, mcpTotalPages - 1)
        const pagedMcp = sorted.slice(safeMcpPage * mcpPageSize, (safeMcpPage + 1) * mcpPageSize)

        return (
          <div className="space-y-4">
            <p className="text-xs text-gray-500 dark:text-gray-400">
              MCP tool activity is shown in{' '}
              <Link to="/ai-gateway?tab=unity" className="text-db-red hover:underline">Unity Gateway › Usage</Link>.
            </p>
            {mcpLoading ? (
              <div className="flex items-center justify-center h-32 text-gray-400 dark:text-gray-500">Loading…</div>
            ) : filteredMcp.length === 0 ? (
              <Card>
                <CardContent className="py-12 text-center text-gray-400">
                  {q ? 'No MCP servers match your search.' : 'No MCP servers discovered. Click refresh to scan UC connections and Apps.'}
                </CardContent>
              </Card>
            ) : (
              <Card>
                <CardContent className="pt-4">
                  <div className="overflow-x-auto">
                    <table className="w-full text-sm">
                      <thead>
                        <tr className="border-b dark:border-gray-700 text-left text-gray-500 dark:text-gray-400">
                          <SortableHeader label="Name" sortKey="name" current={mcpSort.sort} onToggle={mcpSort.toggle} />
                          <SortableHeader label="Type" sortKey="type" current={mcpSort.sort} onToggle={mcpSort.toggle} />
                          <SortableHeader label="URL / Host" sortKey="url" current={mcpSort.sort} onToggle={mcpSort.toggle} />
                          <SortableHeader label="Owner" sortKey="owner" current={mcpSort.sort} onToggle={mcpSort.toggle} />
                          <SortableHeader label="Status" sortKey="status" current={mcpSort.sort} onToggle={mcpSort.toggle} />
                        </tr>
                      </thead>
                      <tbody>
                        {pagedMcp.map((srv: any) => {
                          const url = srv.config?.url || srv.endpoint_name || ''
                          const owner = srv.config?.owner || srv.config?.creator || ''
                          const isApp = srv.sub_type === 'custom_app'
                          return (
                            <tr key={srv.tool_id} className="border-b border-gray-100 dark:border-gray-700 hover:bg-gray-50 dark:hover:bg-gray-800/50">
                              <td className="py-2.5">
                                <div className="flex items-center gap-2">
                                  <Server className="w-4 h-4 text-gray-400" />
                                  <span className="font-medium">{srv.name}</span>
                                </div>
                              </td>
                              <td className="py-2.5">
                                <Badge variant={isApp ? 'info' : 'default'} className="text-xs">
                                  {isApp ? 'Custom (App)' : 'Managed'}
                                </Badge>
                              </td>
                              <td className="py-2.5 max-w-xs">
                                {url ? (
                                  <span className="text-xs font-mono text-gray-500 dark:text-gray-400 truncate block" title={url}>
                                    {url.length > 50 ? url.slice(0, 50) + '…' : url}
                                  </span>
                                ) : (
                                  <span className="text-gray-400 text-xs">—</span>
                                )}
                              </td>
                              <td className="py-2.5 text-xs text-gray-600 dark:text-gray-400">{owner || '—'}</td>
                              <td className="py-2.5">
                                <Badge variant={srv.status === 'ACTIVE' ? 'default' : 'info'} className="text-xs">
                                  {srv.status || '—'}
                                </Badge>
                              </td>
                            </tr>
                          )
                        })}
                      </tbody>
                    </table>
                  </div>
                  <TablePagination page={safeMcpPage} totalItems={filteredMcp.length} pageSize={mcpPageSize} onPageChange={setMcpPage} onPageSizeChange={setMcpPageSize} />
                </CardContent>
              </Card>
            )}
          </div>
        )
      })()}

      {/* TAB: UC Functions */}
      {tab === 'functions' && (() => {
        const sorted = sortRows(filteredFn, fnSort.sort, (r: any, k) => {
          if (k === 'name') return (r.name || '').toLowerCase()
          if (k === 'catalog') return (r.catalog_name || '').toLowerCase()
          if (k === 'schema') return (r.schema_name || '').toLowerCase()
          if (k === 'type') return (r.sub_type || '').toLowerCase()
          if (k === 'description') return (r.description || '').toLowerCase()
          return ''
        })
        const fnTotalPages = Math.max(1, Math.ceil(sorted.length / fnPageSize))
        const safeFnPage = Math.min(fnPage, fnTotalPages - 1)
        const pagedFn = sorted.slice(safeFnPage * fnPageSize, (safeFnPage + 1) * fnPageSize)

        return (
          <div className="space-y-4">
            {fnLoading ? (
              <div className="flex items-center justify-center h-32 text-gray-400 dark:text-gray-500">Loading…</div>
            ) : filteredFn.length === 0 ? (
              <Card>
                <CardContent className="py-12 text-center text-gray-400">
                  {q ? 'No UC functions match your search.' : 'No UC functions discovered. Click refresh to scan catalogs.'}
                </CardContent>
              </Card>
            ) : (
              <Card>
                <CardContent className="pt-4">
                  <div className="overflow-x-auto">
                    <table className="w-full text-sm">
                      <thead>
                        <tr className="border-b dark:border-gray-700 text-left text-gray-500 dark:text-gray-400">
                          <SortableHeader label="Function Name" sortKey="name" current={fnSort.sort} onToggle={fnSort.toggle} />
                          <SortableHeader label="Catalog" sortKey="catalog" current={fnSort.sort} onToggle={fnSort.toggle} />
                          <SortableHeader label="Schema" sortKey="schema" current={fnSort.sort} onToggle={fnSort.toggle} />
                          <SortableHeader label="Type" sortKey="type" current={fnSort.sort} onToggle={fnSort.toggle} />
                          <SortableHeader label="Description" sortKey="description" current={fnSort.sort} onToggle={fnSort.toggle} />
                          <th className="py-2 font-medium">Access</th>
                        </tr>
                      </thead>
                      <tbody>
                        {pagedFn.map((fn: any) => {
                          const fullName = `${fn.catalog_name}.${fn.schema_name}.${fn.name}`
                          const open = fnAccess === fullName
                          return (
                          <Fragment key={fn.tool_id}>
                          <tr className="border-b border-gray-100 dark:border-gray-700 hover:bg-gray-50 dark:hover:bg-gray-800/50">
                            <td className="py-2.5">
                              <div className="flex items-center gap-2">
                                <Code2 className="w-4 h-4 text-purple-500" />
                                <span className="font-medium">{fn.name}</span>
                              </div>
                            </td>
                            <td className="py-2.5 font-mono text-xs">{fn.catalog_name}</td>
                            <td className="py-2.5 font-mono text-xs">{fn.schema_name}</td>
                            <td className="py-2.5">
                              <Badge variant="default" className="text-xs">{fn.sub_type || 'FUNCTION'}</Badge>
                            </td>
                            <td className="py-2.5 text-xs text-gray-500 dark:text-gray-400 max-w-xs truncate">{fn.description || '—'}</td>
                            <td className="py-2.5 text-right">
                              <AccessToggle open={open} onToggle={() => setFnAccess(open ? null : fullName)} />
                            </td>
                          </tr>
                          {open && (
                            <tr className="border-b border-gray-100 dark:border-gray-700 bg-gray-50 dark:bg-gray-800/50">
                              <td colSpan={6} className="px-4 py-3"><AccessPanel kind="function" name={fullName} /></td>
                            </tr>
                          )}
                          </Fragment>
                          )
                        })}
                      </tbody>
                    </table>
                  </div>
                  <TablePagination page={safeFnPage} totalItems={filteredFn.length} pageSize={fnPageSize} onPageChange={setFnPage} onPageSizeChange={setFnPageSize} />
                </CardContent>
              </Card>
            )}
          </div>
        )
      })()}

      {tab === 'skills' && <SkillsSection query={q} />}

    </div>
  )
}

const SKILL_STATUS_LABEL: Record<string, string> = {
  used: 'Used · registered', not_listed: 'Used · not listed', unused: 'Registered · unused',
}
/** Used = loaded in the last 30 days; not listed = loaded but outside what discovery can see. */
const skillStatus = (r: SkillUsageRow) =>
  (r.registered === false ? 'not_listed' : Number(r.loads || 0) > 0 ? 'used' : 'unused')

/* Skills (Unity Gateway): loads / bundle fetches / adopting users from the audit log
 * (service aiGatewaySkills). Skills are UC securables used by coding agents. */
function SkillsSection({ query }: { query: string }) {
  const { data, isLoading } = useGatewaySkills()
  // The page's search box filters skills too (shared with the MCP / function tabs).
  const skills = useMemo(() => (data?.skills ?? []).filter((s) => !query
    || `${s.skill_name} ${s.bundle_name || ''} ${s.description || ''} ${s.owner || ''}`.toLowerCase().includes(query)),
    [data, query])
  if (isLoading) return <div className="py-12 text-center text-gray-400 dark:text-gray-500">Loading…</div>
  if (data?.restricted) {
    return <Card><CardContent className="py-12 text-center text-gray-400 dark:text-gray-500">
      Skill activity is account-wide, so it's only shown to account admins.
    </CardContent></Card>
  }
  const all = data?.skills ?? []
  if (all.length === 0) {
    return <Card><CardContent className="py-12 text-center text-gray-400 dark:text-gray-500">
      No skills registered or loaded in the last 30 days. Skills are Unity Catalog securables that coding agents load through Unity Gateway.
    </CardContent></Card>
  }
  const users = data?.users ?? []
  const inv = data?.inventory_available === true
  const used = all.filter((s) => Number(s.loads || 0) > 0).length
  return (
    <div className="space-y-6">
      <div className="grid grid-cols-2 md:grid-cols-3 lg:grid-cols-6 gap-3">
        <KpiCard title="Registered Skills" value={inv ? (data?.registered ?? 0) : '—'} format={inv ? 'number' : undefined} />
        <KpiCard title="Used (30d)" value={used} format="number" />
        <KpiCard title="Unused (30d)" value={inv ? (data?.unused ?? 0) : '—'} format={inv ? 'number' : undefined} />
        <KpiCard title="Loads" value={all.reduce((t, s) => t + Number(s.loads || 0), 0)} format="number" />
        <KpiCard title="Bundle Fetches" value={all.reduce((t, s) => t + Number(s.bundle_fetches || 0), 0)} format="number" />
        <KpiCard title="Adopting Users" value={users.length} format="number" />
      </div>
      <div>
        <Card>
          <CardHeader>
            <CardTitle className="text-base">Skills</CardTitle>
            <p className="text-[11px] text-gray-400 dark:text-gray-500">
              Registered skills from Unity Catalog{inv ? '' : ' (not synced yet)'}, with loads from the audit log
              (service <code>aiGatewaySkills</code>) over the last 30 days. “Not listed” skills are loaded but sit in a
              schema the discovery identity can't see.
            </p>
          </CardHeader>
          <CardContent>
            <SortablePagedTable rows={skills} defaultSort="loads" rowKey={(r) => r.skill_name}
              empty={query ? 'No skills match the search.' : 'No skills.'}
              filter={inv ? { value: skillStatus, labels: SKILL_STATUS_LABEL } : undefined}
              columns={[
                { key: 'skill_name', label: 'Skill', className: 'font-mono text-xs truncate max-w-[340px]',
                  render: (r) => <span title={r.description ? `${r.skill_name}\n${r.description}` : r.skill_name}>{r.skill_name}</span> },
                ...(inv ? [{ key: 'status', label: 'Status', sortValue: skillStatus, className: 'whitespace-nowrap',
                  render: (r: SkillUsageRow) => (
                    <span className="inline-flex items-center gap-1">
                      <Badge variant={skillStatus(r) === 'unused' ? 'warning' : 'default'} className="text-[10px]">{SKILL_STATUS_LABEL[skillStatus(r)]}</Badge>
                      {r.delta_shared && <Badge variant="info" className="text-[10px]">shared</Badge>}
                    </span>) }] : []),
                { key: 'owner', label: 'Owner', className: 'text-xs text-gray-500 dark:text-gray-400 truncate max-w-[200px]',
                  render: (r) => r.owner || '—' },
                { key: 'loads', label: 'Loads', align: 'right', sortValue: (r) => Number(r.loads || 0) },
                { key: 'bundle_fetches', label: 'Bundle Fetches', align: 'right', sortValue: (r) => Number(r.bundle_fetches || 0) },
                { key: 'users', label: 'Users', align: 'right', sortValue: (r) => Number(r.users || 0) },
                { key: 'last_used', label: 'Last Used', className: 'text-xs text-gray-500 dark:text-gray-400',
                  render: (r) => (r.last_used ? formatAsOf(r.last_used) : '—') },
              ]} />
          </CardContent>
        </Card>
      </div>
    </div>
  )
}

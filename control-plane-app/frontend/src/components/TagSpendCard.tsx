import { useEffect, useMemo, useRef, useState } from 'react'
import { ChevronDown, Search, Tag, X } from 'lucide-react'
import { Card, CardContent, CardHeader, CardTitle } from '@/components/ui/card'
import { BarChart } from '@/components/charts/BarChart'
import { useTagSpend, useWorkspaceDirectory, type RangeParams, type TagOption } from '@/api/hooks'
import { workspaceOption } from '@/components/WorkspaceSelect'
import { bucketLabel, type Grain } from '@/lib/timeRange'
import { DB_CHART } from '@/lib/brand'

const fmtCost = (v: number) => {
  if (!v) return '$0'
  if (v >= 1e6) return `$${(v / 1e6).toFixed(2)}M`
  if (v >= 1000) return `$${(v / 1000).toFixed(1)}k`
  if (v >= 1) return `$${v.toFixed(2)}`
  return `$${v.toFixed(4)}`
}

interface Choice { key: string; value: string | null; services: number; cost: number }

/** Searchable picker over tag keys ("team — every value") and key = value pairs. */
function TagPicker({ options, selected, onSelect }: {
  options: TagOption[]
  selected: { key: string; value: string | null } | null
  onSelect: (c: { key: string; value: string | null } | null) => void
}) {
  const [open, setOpen] = useState(false)
  const [q, setQ] = useState('')
  const [hi, setHi] = useState(0)
  const ref = useRef<HTMLDivElement>(null)
  const inputRef = useRef<HTMLInputElement>(null)

  const choices = useMemo<Choice[]>(() => {
    const byKey = new Map<string, Choice>()
    const pairs: Choice[] = []
    for (const o of options) {
      const k = byKey.get(o.tag_key) || { key: o.tag_key, value: null, services: 0, cost: 0 }
      k.services += o.services
      k.cost += o.cost_usd
      byKey.set(o.tag_key, k)
      pairs.push({ key: o.tag_key, value: o.tag_value ?? '', services: o.services, cost: o.cost_usd })
    }
    const keys = Array.from(byKey.values()).sort((a, b) => b.cost - a.cost)
    return [...keys, ...pairs.sort((a, b) => b.cost - a.cost)]
  }, [options])
  // Without a search: the 15 biggest keys, then the biggest key = value pairs.
  const initial = useMemo(() => {
    const keys = choices.filter((c) => c.value === null).slice(0, 15)
    const pairs = choices.filter((c) => c.value !== null).slice(0, 60)
    return [...keys, ...pairs]
  }, [choices])

  const filtered = useMemo(() => {
    const n = q.trim().toLowerCase()
    if (!n) return initial
    return choices.filter((c) => `${c.key} ${c.value ?? ''}`.toLowerCase().includes(n)).slice(0, 200)
  }, [choices, initial, q])

  useEffect(() => { setHi(0) }, [q, open])
  useEffect(() => {
    if (!open) return
    const onDown = (e: MouseEvent) => { if (ref.current && !ref.current.contains(e.target as Node)) setOpen(false) }
    document.addEventListener('mousedown', onDown)
    return () => document.removeEventListener('mousedown', onDown)
  }, [open])

  const choose = (c: Choice) => { onSelect({ key: c.key, value: c.value }); setOpen(false); setQ('') }
  const onKey = (e: React.KeyboardEvent) => {
    if (e.key === 'ArrowDown') { e.preventDefault(); setOpen(true); setHi((h) => Math.min(h + 1, filtered.length - 1)) }
    else if (e.key === 'ArrowUp') { e.preventDefault(); setHi((h) => Math.max(h - 1, 0)) }
    else if (e.key === 'Enter' && filtered[hi]) { e.preventDefault(); choose(filtered[hi]) }
    else if (e.key === 'Escape') setOpen(false)
  }
  const label = selected ? (selected.value === null ? `${selected.key} — every value` : `${selected.key} = ${selected.value || '(empty)'}`) : ''

  return (
    <div className="relative w-full max-w-md" ref={ref}>
      <div className="flex h-9 items-center gap-2 rounded-lg border border-gray-200 dark:border-gray-600 bg-white dark:bg-gray-700 px-2.5">
        <Search className="w-3.5 h-3.5 text-gray-400 shrink-0" />
        <input
          ref={inputRef} role="combobox" aria-expanded={open} aria-controls="tag-picker-list" aria-autocomplete="list"
          placeholder={label || 'Search tags, e.g. team or team = search'} value={q}
          onChange={(e) => { setQ(e.target.value); setOpen(true) }} onFocus={() => setOpen(true)} onKeyDown={onKey}
          className={`flex-1 min-w-0 bg-transparent text-sm outline-none ${label && !q ? 'placeholder:text-gray-800 dark:placeholder:text-gray-100' : ''}`}
        />
        {selected && (
          <button type="button" aria-label="Clear tag" onClick={() => { onSelect(null); setQ('') }} className="text-gray-400 hover:text-gray-600">
            <X className="w-3.5 h-3.5" />
          </button>
        )}
        <ChevronDown className="w-3.5 h-3.5 text-gray-400 shrink-0" />
      </div>
      {open && (
        <ul id="tag-picker-list" role="listbox"
            className="absolute z-50 mt-1 max-h-80 w-full overflow-auto rounded-lg border border-gray-200 bg-white py-1 shadow-lg dark:border-gray-700 dark:bg-gray-800">
          {filtered.length === 0 && <li className="px-3 py-2 text-xs text-gray-400">No tags match</li>}
          {filtered.map((c, i) => (
            <li key={`${c.key}|${c.value ?? '*'}`} role="option" aria-selected={i === hi}
                onMouseEnter={() => setHi(i)} onMouseDown={(e) => { e.preventDefault(); choose(c) }}
                className={`flex cursor-pointer items-center justify-between gap-3 px-3 py-1.5 text-sm ${i === hi ? 'bg-gray-100 dark:bg-gray-700' : ''}`}>
              <span className="min-w-0 truncate">
                {c.value === null
                  ? <><span className="font-medium">{c.key}</span> <span className="text-xs text-gray-400">— every value</span></>
                  : <><span className="text-gray-500 dark:text-gray-400">{c.key} =</span> {c.value || '(empty)'}</>}
              </span>
              <span className="shrink-0 text-xs tabular-nums text-gray-500 dark:text-gray-400">
                {fmtCost(c.cost)} · {c.services} svc
              </span>
            </li>
          ))}
        </ul>
      )}
    </div>
  )
}

function BarList({ title, rows, label }: { title: string; rows: Array<{ name: string; cost: number }>; label?: (n: string) => string }) {
  const max = Math.max(1e-9, ...rows.map((r) => r.cost))
  return (
    <div>
      <div className="text-xs font-medium text-gray-500 dark:text-gray-400 mb-2">{title}</div>
      {rows.length === 0 ? <div className="text-xs text-gray-400">None</div> : (
        <ul className="space-y-1.5">
          {rows.slice(0, 10).map((r) => (
            <li key={r.name} className="text-xs">
              <div className="flex justify-between gap-2">
                <span className="truncate" title={r.name}>{label ? label(r.name) : r.name}</span>
                <span className="tabular-nums shrink-0">{fmtCost(r.cost)}</span>
              </div>
              <div className="h-1.5 mt-0.5 rounded-sm bg-gray-100 dark:bg-gray-700/60">
                <div className="h-1.5 rounded-sm bg-db-red/80" style={{ width: `${Math.max((r.cost / max) * 100, 1)}%` }} />
              </div>
            </li>
          ))}
        </ul>
      )}
    </div>
  )
}

/**
 * Billed model spend by Unity Gateway service tag, for the page's date range and
 * workspaces. Pick a key to compare its values, or key = value for that tag's total,
 * trend and spend by service, workspace and user.
 */
export function TagSpendCard({ range, workspaceIds }: { range: RangeParams & { grain: Grain }; workspaceIds: string[] }) {
  const [sel, setSel] = useState<{ key: string; value: string | null } | null>(null)
  const { data, isLoading, isFetching } = useTagSpend(range, workspaceIds, sel?.key, sel?.value ?? undefined)
  const { data: wsDir } = useWorkspaceDirectory()
  const options = data?.options ?? []

  const topTags = useMemo(() => [...options].sort((a, b) => b.cost_usd - a.cost_usd).slice(0, 10), [options])
  if (isLoading && !data) return null
  if (!options.length) return null

  const d = data?.detail
  const trend = (d?.trend ?? []).map((t) => ({ name: bucketLabel(t.period, range.grain), value: t.cost_usd }))
  return (
    <Card>
      <CardHeader className="space-y-2">
        <CardTitle className="text-base flex items-center gap-2">
          <Tag className="w-4 h-4 text-db-red" /> Spend by Service Tag
          {isFetching && <span className="text-[10px] font-normal text-gray-400">updating…</span>}
        </CardTitle>
        <p className="text-[11px] text-gray-400 dark:text-gray-500">
          Billed model spend of Unity Gateway services, by the tags on the service (team, project, budget…), for the
          selected dates and workspaces. <code>ai.*</code> tags are set by Databricks on <code>system.ai</code> models. A
          service with several values of a key counts under each.
        </p>
        <TagPicker options={options} selected={sel} onSelect={setSel} />
      </CardHeader>
      <CardContent>
        {!sel && (
          <div>
            <div className="text-xs font-medium text-gray-500 dark:text-gray-400 mb-2">Top tags by spend — click one for its breakdown</div>
            <ul className="space-y-1.5">
              {topTags.map((t) => {
                const max = topTags[0]?.cost_usd || 1
                return (
                  <li key={`${t.tag_key}=${t.tag_value}`}>
                    <button type="button" onClick={() => setSel({ key: t.tag_key, value: t.tag_value ?? '' })}
                      className="w-full text-left text-sm rounded-md px-1 py-0.5 hover:bg-gray-50 dark:hover:bg-gray-800/60">
                      <div className="flex justify-between gap-2">
                        <span className="truncate"><span className="text-gray-500 dark:text-gray-400">{t.tag_key} =</span> {t.tag_value || '(empty)'}
                          <span className="text-xs text-gray-400"> · {t.services} service{t.services === 1 ? '' : 's'}</span></span>
                        <span className="tabular-nums">{fmtCost(t.cost_usd)}</span>
                      </div>
                      <div className="h-1.5 rounded bg-gray-100 dark:bg-gray-800 mt-0.5">
                        <div className="h-1.5 rounded bg-db-red/70" style={{ width: `${Math.max((t.cost_usd / max) * 100, 1)}%` }} />
                      </div>
                    </button>
                  </li>
                )
              })}
            </ul>
          </div>
        )}

        {sel && sel.value === null && (
          <BarList title={`Spend by value of “${sel.key}”`}
            rows={(data?.values ?? []).map((v) => ({ name: v.tag_value || '(empty)', cost: v.cost_usd }))} />
        )}

        {sel && sel.value !== null && d && (
          <div className="space-y-5">
            <dl className="grid grid-cols-3 gap-3 text-xs">
              {[['Spend', fmtCost(d.total_cost_usd)], ['Services', d.services.toLocaleString()], ['Users', d.users.toLocaleString()]].map(([k, v]) => (
                <div key={k} className="rounded-md bg-gray-50 dark:bg-gray-800/60 px-3 py-2">
                  <dt className="text-gray-500 dark:text-gray-400">{k}</dt>
                  <dd className="text-sm font-semibold tabular-nums mt-0.5">{v}</dd>
                </div>
              ))}
            </dl>
            {trend.length > 0 && (
              <div>
                <div className="text-xs font-medium text-gray-500 dark:text-gray-400 mb-1">Spend per {range.grain}</div>
                <BarChart data={trend} dataKey="value" nameKey="name" color={DB_CHART.primary} height={200}
                          seriesName="Spend" legend={false} valueFormatter={(v) => fmtCost(Number(v))} />
              </div>
            )}
            <div className="grid grid-cols-1 md:grid-cols-3 gap-6">
              <BarList title="By service" rows={d.by_service.map((r) => ({ name: r.service_name, cost: r.cost_usd }))} />
              <BarList title="By workspace" rows={d.by_workspace.map((r) => ({ name: r.workspace_id, cost: r.cost_usd }))}
                       label={(id) => workspaceOption(id, wsDir).label} />
              <BarList title="By user" rows={d.by_user.map((r) => ({ name: r.user, cost: r.cost_usd }))} />
            </div>
          </div>
        )}
      </CardContent>
    </Card>
  )
}

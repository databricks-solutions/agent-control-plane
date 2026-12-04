import { useState, useRef, useEffect, useMemo } from 'react'
import { Globe, Search, ChevronDown, Check } from 'lucide-react'

export interface WorkspaceOption {
  /** The workspace_id (or sentinel) passed back through onChange. */
  value: string
  /** Human-readable label shown in the list, e.g. "WS 123 · 4 endpoints". */
  label: string
  /** Optional extra text (name, counts) that search should also match against. */
  keywords?: string
}

/** Metadata shape from useWorkspaceDirectory (subset used for labelling). */
export interface WorkspaceDirMeta { name?: string; deployment_name?: string }

/**
 * Build a WorkspaceOption for a workspace id, leading with its human-readable
 * name (falling back to deployment name, then "WS <id>"). `suffix` appends a
 * per-page detail (e.g. "4 endpoints"). The id and deployment name are folded
 * into `keywords` so the picker still matches when a user types the numeric id.
 */
export function workspaceOption(
  id: string,
  dir?: Record<string, WorkspaceDirMeta>,
  suffix?: string,
): WorkspaceOption {
  const meta = (dir && dir[id]) || {}
  const name = (meta.name || meta.deployment_name || '').trim()
  const base = name || `WS ${id}`
  return {
    value: id,
    label: suffix ? `${base} · ${suffix}` : base,
    // Always searchable by id; include the deployment name and, when we lead with
    // a name, the "WS <id>" form too, so every prior search term still matches.
    keywords: `${id} ${meta.deployment_name || ''} ${name ? `WS ${id}` : ''}`.trim(),
  }
}

interface WorkspaceSelectProps {
  /** Single-select value (default mode). Ignored when `multiple`. */
  value?: string
  /** Single-select change handler (default mode). */
  onChange?: (value: string) => void
  /** Multi-select: the selected workspace ids ([] means "all"). Enables multi mode. */
  multiple?: boolean
  values?: string[]
  onChangeMulti?: (values: string[]) => void
  options: WorkspaceOption[]
  /** Sentinel value meaning "no filter"; rendered as the first option. */
  allValue: string
  allLabel?: string
  disabled?: boolean
  /** Extra classes for the trigger button so each page keeps its own sizing. */
  className?: string
  placeholder?: string
  showIcon?: boolean
  /** Multi-select: show a Select all / Clear all toggle above the list (default on). */
  selectAllToggle?: boolean
}

/**
 * Searchable workspace picker (single- or multi-select).
 *
 * Replaces a plain <select> of workspaces: the trigger opens a panel with a
 * search box so a workspace can be found by typing its id/name instead of
 * scrolling a long list.
 *
 * Single-select (default): Enter selects the first match; picking closes.
 * Multi-select (`multiple`): options are checkboxes; picking toggles and keeps the
 * panel open; the "All Workspaces" row clears the selection (= all); Enter toggles
 * the first match. `values` is the selected id list ([] = all) via `onChangeMulti`.
 */
/** Widest the panel gets (matches max-w below), used to decide which way it opens. */
const PANEL_MAX_WIDTH = 360
/** Most rows rendered at once; the search box reaches the rest. */
const MAX_ROWS = 300

export function WorkspaceSelect({
  value,
  onChange,
  multiple = false,
  values,
  onChangeMulti,
  options,
  allValue,
  allLabel = 'All Workspaces',
  disabled = false,
  className = 'border rounded-lg px-3 py-2 text-sm min-w-[220px] dark:bg-gray-700 dark:border-gray-600 dark:text-gray-200',
  placeholder = 'Search workspace id or name…',
  showIcon = true,
  selectAllToggle = true,
}: WorkspaceSelectProps) {
  const [isOpen, setIsOpen] = useState(false)
  const [alignRight, setAlignRight] = useState(false)
  const [query, setQuery] = useState('')
  const containerRef = useRef<HTMLDivElement>(null)
  const inputRef = useRef<HTMLInputElement>(null)

  const allOption: WorkspaceOption = { value: allValue, label: allLabel }
  const everything = useMemo(() => [allOption, ...options], [options, allValue, allLabel])

  const selectedSet = useMemo(() => new Set(values || []), [values])

  const filtered = useMemo(() => {
    const q = query.trim().toLowerCase()
    if (!q) return everything
    return everything.filter((o) =>
      o.value.toLowerCase().includes(q) ||
      o.label.toLowerCase().includes(q) ||
      (o.keywords || '').toLowerCase().includes(q),
    )
  }, [everything, query])


  // Select all / Clear all (multi mode): acts on the options matching the search. When
  // every one of them is ticked the same button clears the selection (back to the
  // "all" / default meaning of an empty list).
  const matching = useMemo(() => filtered.filter((o) => o.value !== allValue), [filtered, allValue])
  const allTicked = matching.length > 0 && matching.every((o) => selectedSet.has(o.value))
  const toggleAll = () => {
    if (allTicked) {
      const drop = new Set(matching.map((o) => o.value))
      onChangeMulti?.(Array.from(selectedSet).filter((v) => !drop.has(v)))
    } else {
      onChangeMulti?.(Array.from(new Set([...Array.from(selectedSet), ...matching.map((o) => o.value)])))
    }
  }

  // Whether a given option row shows as selected (the "All" row is selected when
  // nothing else is, in both modes).
  const isSelected = (v: string): boolean => {
    if (multiple) return v === allValue ? selectedSet.size === 0 : selectedSet.has(v)
    return v === value
  }

  // Rendering thousands of rows makes the panel slow to open; search still covers all
  // of them. Selected rows beyond the cap stay visible so they can be unticked.
  const visible = useMemo(() => {
    if (filtered.length <= MAX_ROWS) return filtered
    return [...filtered.slice(0, MAX_ROWS), ...filtered.slice(MAX_ROWS).filter((o) => isSelected(o.value))]
    // isSelected reads selectedSet / value.
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [filtered, selectedSet, value])

  const triggerLabel = (): string => {
    if (multiple) {
      if (selectedSet.size === 0) return allLabel
      if (selectedSet.size === 1) {
        const only = Array.from(selectedSet)[0]
        return everything.find((o) => o.value === only)?.label ?? '1 workspace'
      }
      return `${selectedSet.size} workspaces`
    }
    return everything.find((o) => o.value === value)?.label ?? allLabel
  }

  // Close on outside click.
  useEffect(() => {
    const handleClick = (e: MouseEvent) => {
      if (containerRef.current && !containerRef.current.contains(e.target as Node)) {
        setIsOpen(false)
      }
    }
    document.addEventListener('mousedown', handleClick)
    return () => document.removeEventListener('mousedown', handleClick)
  }, [])

  // Focus the search box when the panel opens.
  useEffect(() => {
    if (isOpen) {
      setQuery('')
      // Defer so the input exists in the DOM.
      const t = setTimeout(() => inputRef.current?.focus(), 0)
      return () => clearTimeout(t)
    }
  }, [isOpen])

  const pick = (v: string) => {
    if (multiple) {
      if (v === allValue) {
        // "All Workspaces" resets the multi-selection (empty = all) and closes.
        onChangeMulti?.([])
        setIsOpen(false)
        setQuery('')
        return
      }
      const next = new Set(selectedSet)
      if (next.has(v)) next.delete(v)
      else next.add(v)
      onChangeMulti?.(Array.from(next))
      // Keep the panel open so more workspaces can be toggled.
    } else {
      onChange?.(v)
      setIsOpen(false)
      setQuery('')
    }
  }

  return (
    <div ref={containerRef} className="relative">
      <button
        type="button"
        data-testid="workspace-select"
        data-value={multiple ? (values || []).join(',') : (value ?? '')}
        disabled={disabled}
        onClick={() => {
          // Open toward the left when the panel would run past the window's right
          // edge (e.g. a picker at the right of a card header) — otherwise the page
          // grows a horizontal scrollbar.
          const rect = containerRef.current?.getBoundingClientRect()
          if (rect) setAlignRight(rect.left + PANEL_MAX_WIDTH > window.innerWidth - 8)
          setIsOpen((o) => !o)
        }}
        className={`flex items-center gap-2 ${className} ${disabled ? 'opacity-60 cursor-not-allowed' : 'cursor-pointer'}`}
      >
        {showIcon && <Globe className="w-4 h-4 text-gray-400 dark:text-gray-500 flex-shrink-0" />}
        <span className="truncate flex-1 text-left">{triggerLabel()}</span>
        <ChevronDown className="w-4 h-4 text-gray-400 dark:text-gray-500 flex-shrink-0" />
      </button>

      {isOpen && (
        <div className={`absolute z-50 mt-1 ${alignRight ? 'right-0' : 'left-0'} min-w-full w-max max-w-[min(90vw,360px)] bg-white dark:bg-gray-800 border dark:border-gray-600 rounded-lg shadow-lg`}>
          <div className="p-2 border-b dark:border-gray-700">
            <div className="relative">
              <Search className="w-3.5 h-3.5 text-gray-400 absolute left-2 top-1/2 -translate-y-1/2" />
              <input
                ref={inputRef}
                type="text"
                data-testid="workspace-search"
                value={query}
                onChange={(e) => setQuery(e.target.value)}
                onKeyDown={(e) => {
                  if (e.key === 'Enter' && filtered.length > 0) {
                    e.preventDefault()
                    pick(filtered[0].value)
                  } else if (e.key === 'Escape') {
                    setIsOpen(false)
                  }
                }}
                placeholder={placeholder}
                className="w-full pl-7 pr-2 py-1.5 text-xs border rounded dark:bg-gray-700 dark:border-gray-600 dark:text-gray-200 focus:ring-2 focus:ring-db-red/30 focus:border-db-red"
              />
            </div>
          </div>
          {multiple && selectAllToggle && matching.length > 1 && (
            <div className="flex items-center justify-between gap-3 px-3 py-1.5 border-b dark:border-gray-700 text-xs">
              <span className="text-gray-400 dark:text-gray-500">
                {selectedSet.size ? `${selectedSet.size.toLocaleString()} selected` : 'None selected'}
              </span>
              <button type="button" data-testid="workspace-select-all" onClick={toggleAll}
                className="font-medium text-db-red hover:underline">
                {allTicked ? 'Clear all' : `Select all${query ? ' matching' : ''} (${matching.length.toLocaleString()})`}
              </button>
            </div>
          )}
          <div className="max-h-64 overflow-y-auto py-1">
            {filtered.length === 0 ? (
              <div className="px-3 py-2 text-xs text-gray-400">No matching workspace</div>
            ) : (
              visible.map((o) => {
                const sel = isSelected(o.value)
                return (
                  <button
                    key={o.value}
                    type="button"
                    data-testid="workspace-option"
                    data-value={o.value}
                    data-selected={sel ? 'true' : 'false'}
                    onClick={() => pick(o.value)}
                    className="w-full text-left px-3 py-1.5 text-sm hover:bg-gray-100 dark:hover:bg-gray-700 flex items-center gap-2 dark:text-gray-200"
                  >
                    {multiple && o.value !== allValue ? (
                      // Checkbox affordance for multi-select rows.
                      <span
                        className={`w-3.5 h-3.5 flex-shrink-0 rounded border flex items-center justify-center ${
                          sel ? 'bg-db-red border-db-red' : 'border-gray-300 dark:border-gray-500'
                        }`}
                      >
                        {sel && <Check className="w-3 h-3 text-white" />}
                      </span>
                    ) : (
                      <Check className={`w-3.5 h-3.5 flex-shrink-0 ${sel ? 'text-db-red' : 'text-transparent'}`} />
                    )}
                    <span className="truncate">{o.label}</span>
                  </button>
                )
              })
            )}
            {filtered.length > visible.length && (
              <div className="px-3 py-1.5 text-[11px] text-gray-400 dark:text-gray-500">
                Showing {MAX_ROWS.toLocaleString()} of {filtered.length.toLocaleString()} — type to narrow the list.
              </div>
            )}
          </div>
        </div>
      )}
    </div>
  )
}

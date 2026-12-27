// ImportWizard.jsx — import broker transactions: choose source → preview → confirm.
import { useState, useMemo } from 'react'
import { useQuery, useMutation, useQueryClient } from '@tanstack/react-query'
import { Upload, Download, Save, RefreshCw } from 'lucide-react'
import { clsx } from 'clsx'
import toast from 'react-hot-toast'
import { importApi, fileToBase64 } from '../lib/api'
import { qk } from '../lib/queryClient'
import { fmt } from '../lib/utils'
import { ErrorMsg, Spinner } from './ui'

const SOURCES = [
  { kind: 'auto', label: 'Detect automatically' },
  { kind: 'trade_republic', label: 'Trade Republic (CSV export)' },
  { kind: 'equateplus', label: 'EquatePlus (PortfolioDetails .xlsx)' },
  { kind: 'scalable_paste', label: 'Scalable Capital (copy & paste)' },
  { kind: 'template', label: 'Vestis template (CSV)' },
  { kind: 'generic_csv', label: 'Other CSV (map the columns)' },
]
const FIELDS = ['date', 'isin', 'symbol', 'type', 'quantity', 'price', 'amount', 'fees', 'reference']
const SELECTABLE = ['new', 'replaces_plan', 'corrects_date', 'possible_duplicate']
const DEFAULT_ON = ['new', 'replaces_plan', 'corrects_date']
const ROUTE_LABEL = { history: 'from history', rule: 'saved', target: 'default', manual: 'chosen' }
const STATUS = {
  new: ['badge-green', 'new'],
  replaces_plan: ['badge-blue', 'replaces plan estimate'],
  corrects_date: ['badge-blue', 'corrects date'],
  duplicate: ['bg-surface-3 text-gray-400 badge', 'already recorded'],
  possible_duplicate: ['badge-yellow', 'possible duplicate'],
  unresolved: ['badge-red', 'security?'],
  unsupported: ['bg-surface-3 text-gray-500 badge', 'skipped'],
  error: ['badge-red', 'error'],
}

export function defaultSelection(rows) {
  return new Set(rows.filter(r => DEFAULT_ON.includes(r.status)).map(r => r.idx))
}

function MappingEditor({ suggestion, config, setConfig }) {
  const cols = suggestion.columns
  const set = (f, v) => setConfig(c => ({ ...c, columns: { ...c.columns, [f]: v || null } }))
  const setType = (v, t) => setConfig(c => ({ ...c, type_values: { ...c.type_values, [v]: t || undefined } }))
  return (
    <div className="space-y-3 border border-surface-3 rounded-lg p-3">
      <p className="text-xs text-gray-500">Which column holds what? Map at least date, quantity, ISIN or symbol, and price or amount.</p>
      <div className="grid grid-cols-3 md:grid-cols-5 gap-2">
        {FIELDS.map(f => (
          <div key={f}>
            <label className="label">{f}</label>
            <select className="select" value={config.columns?.[f] || ''} onChange={e => set(f, e.target.value)}>
              <option value="">—</option>
              {cols.map(c => <option key={c} value={c}>{c}</option>)}
            </select>
          </div>
        ))}
      </div>
      {suggestion.type_column_values?.length > 0 && (
        <div>
          <label className="label">Transaction types in this file</label>
          <div className="flex flex-wrap gap-2">
            {suggestion.type_column_values.map(v => (
              <div key={v} className="flex items-center gap-1 text-xs">
                <span className="text-gray-300">{v}</span>
                <select className="select w-24" value={config.type_values?.[v] || ''} onChange={e => setType(v, e.target.value)}>
                  <option value="">skip</option><option value="buy">buy</option><option value="sell">sell</option>
                </select>
              </div>
            ))}
          </div>
        </div>
      )}
      <div className="flex gap-4 text-xs text-gray-400">
        <label className="flex items-center gap-1">Decimal separator
          <select className="select w-20 ml-1" value={config.decimal || 'auto'} onChange={e => setConfig(c => ({ ...c, decimal: e.target.value }))}>
            <option value="auto">auto</option><option value=",">,</option><option value=".">.</option>
          </select>
        </label>
        <label className="flex items-center gap-1">
          <input type="checkbox" checked={config.amount_includes_fees !== false}
            onChange={e => setConfig(c => ({ ...c, amount_includes_fees: e.target.checked }))} />
          amount includes fees
        </label>
      </div>
    </div>
  )
}

// portfolios: where this person's imports can go; allPortfolios: every portfolio
// (one broker account can hold shares that belong to someone else).
export default function ImportWizard({ portfolios, allPortfolios = portfolios, securities }) {
  const qc = useQueryClient()
  const [kind, setKind] = useState('auto')
  const [file, setFile] = useState(null)          // { name, b64 }
  const [text, setText] = useState('')
  const [portfolioId, setPortfolioId] = useState('')
  const [config, setConfig] = useState({ contribution_eur: 1000, order_fee: 0.99 })
  const [routes, setRoutes] = useState({})        // isin → portfolio id
  const [overrides, setOverrides] = useState({})  // row idx → security id
  const [rowPortfolios, setRowPortfolios] = useState({})  // row idx → portfolio id
  const [positions, setPositions] = useState({})  // "pf:sid" → broker quantity
  const [suggestion, setSuggestion] = useState(null)
  const [preview, setPreview] = useState(null)
  const [selected, setSelected] = useState(new Set())
  const [showSkipped, setShowSkipped] = useState(false)
  const [profileName, setProfileName] = useState('')
  const [newSec, setNewSec] = useState({ idx: null, symbol: '', isin: '' })

  const { data: profiles = [] } = useQuery({ queryKey: qk.importProfiles(), queryFn: importApi.profiles })
  const pfName = useMemo(() => Object.fromEntries(allPortfolios.map(p => [p.id, p.name])), [allPortfolios])
  const isPaste = kind === 'scalable_paste'

  const body = (extra = {}) => ({
    kind, filename: file?.name || '',
    ...(isPaste || (!file && text) ? { text } : { content_b64: file?.b64 }),
    options: { portfolio_id: portfolioId ? Number(portfolioId) : null, routes, security_overrides: overrides,
               row_portfolios: rowPortfolios,
               positions, config: { ...config, profile_name: profileName || undefined }, ...extra },
  })

  const previewMut = useMutation({
    mutationFn: (opts) => importApi.preview({ ...body(), ...(opts || {}) }),
    onSuccess: res => {
      setPreview(res)
      setSelected(defaultSelection(res.rows))
      if (kind === 'auto') setKind(res.kind)
    },
    onError: e => toast.error(e.message),
  })
  const commitMut = useMutation({
    mutationFn: () => importApi.commit(preview.kind, preview.rows.filter(r => selected.has(r.idx)), rememberBody()),
    onSuccess: r => {
      toast.success(`Imported ${r.inserted} transaction(s)` + (r.replaced ? `, updated ${r.replaced}` : '')
        + (r.profile ? ` — settings saved as “${r.profile}”` : ''))
      qc.invalidateQueries({ queryKey: qk.importProfiles() })
      ;['transactions', 'holdings', 'recurring', 'analytics', 'planning'].forEach(k => qc.invalidateQueries({ queryKey: [k] }))
      setPreview(null); setFile(null); setText(''); setOverrides({}); setPositions({}); setRowPortfolios({})
    },
    onError: e => toast.error(e.message),
  })
  const rememberBody = () => ({
    portfolio_id: portfolioId ? Number(portfolioId) : null, parser_config: preview?.parser_config || config,
    routing: preview?.routing || [], profile_name: profileName.trim() || preview?.profile || null,
  })
  const saveProfileMut = useMutation({
    mutationFn: () => importApi.remember({ kind: preview?.kind || kind, ...rememberBody() }),
    onSuccess: r => { qc.invalidateQueries({ queryKey: qk.importProfiles() }); toast.success(`Settings saved as “${r.profile}”`) },
    onError: e => toast.error(e.message),
  })
  const createSecMut = useMutation({
    mutationFn: () => importApi.createSecurity(newSec.symbol.trim(), newSec.isin.trim() || null),
    onSuccess: r => {
      const o = { ...overrides, [newSec.idx]: r.security_id }
      setOverrides(o); setNewSec({ idx: null, symbol: '', isin: '' })
      qc.invalidateQueries({ queryKey: qk.securities() })
      previewMut.mutate({ options: { ...body().options, security_overrides: o } })
    },
    onError: e => toast.error(e.message),
  })

  // Picking saved settings just sets source + portfolio; the server applies the rest
  // (routing, options) for that pair on every preview.
  const applyProfile = (id) => {
    const p = profiles.find(x => String(x.id) === id)
    if (!p) return
    setKind(p.kind)
    setPortfolioId(p.config.portfolio_id ?? '')
    setRoutes({}); setConfig({ contribution_eur: 1000, order_fee: 0.99, ...(p.config.parser || {}) })
    setPreview(null)
  }

  const suggest = async (f) => {
    try {
      const s = await importApi.suggestMapping({ content_b64: f.b64, filename: f.name })
      setSuggestion(s)
      setConfig(c => ({ ...c, columns: c.columns || s.mapping, type_values: c.type_values || s.type_values }))
    } catch (e) { toast.error(e.message) }
  }
  const onFile = async (f) => {
    if (!f) return
    const loaded = { name: f.name, b64: await fileToBase64(f) }
    setFile(loaded)
    setPreview(null)
    if (kind === 'generic_csv') suggest(loaded)
  }
  const onKind = (k) => {
    setKind(k)
    setPreview(null)
    if (k === 'generic_csv' && file && !suggestion) suggest(file)
  }

  const rerun = (patch) => previewMut.mutate({ options: { ...body().options, ...patch } })
  const setRoute = (sid, pid) => { const r = { ...routes, [`sec:${sid}`]: pid ? Number(pid) : undefined }; setRoutes(r); rerun({ routes: r }) }
  const setOverride = (idx, sid) => { const o = { ...overrides, [idx]: Number(sid) }; setOverrides(o); rerun({ security_overrides: o }) }
  const setRowPortfolio = (idx, pid) => { const m = { ...rowPortfolios, [idx]: Number(pid) }; setRowPortfolios(m); rerun({ row_portfolios: m }) }

  const rows = preview?.rows || []
  const visible = rows.filter(r => showSkipped || !['duplicate', 'unsupported'].includes(r.status))
  const toggle = (idx) => setSelected(s => { const n = new Set(s); n.has(idx) ? n.delete(idx) : n.add(idx); return n })
  const canPreview = (file || text.trim()) && portfolioId && !previewMut.isPending

  return (
    <div className="space-y-4">
      <div className="flex items-start justify-between gap-3">
        <p className="text-xs text-gray-500">
          Nothing is written until you confirm. Rows already in Vestis are recognised (broker reference, or same day,
          security and quantity), savings-plan estimates are replaced by the real fills, and dividends, transfers and
          taxes are skipped.
        </p>
        <a className="btn-ghost text-xs shrink-0" href={importApi.templateUrl} download><Download size={12} /> Template</a>
      </div>

      <div className="grid md:grid-cols-4 gap-3">
        <div>
          <label className="label" htmlFor="imp-profile">Saved settings</label>
          <select id="imp-profile" className="select" value="" onChange={e => applyProfile(e.target.value)}>
            <option value="">— choose —</option>
            {profiles.map(p => <option key={p.id} value={p.id}>{p.name}</option>)}
          </select>
        </div>
        <div>
          <label className="label" htmlFor="imp-source">Source</label>
          <select id="imp-source" className="select" value={kind} onChange={e => onKind(e.target.value)}>
            {SOURCES.map(s => <option key={s.kind} value={s.kind}>{s.label}</option>)}
          </select>
        </div>
        <div>
          <label className="label" htmlFor="imp-portfolio">Into portfolio</label>
          <select id="imp-portfolio" className="select" value={portfolioId} onChange={e => setPortfolioId(e.target.value)}>
            <option value="">— choose —</option>
            {portfolios.map(p => <option key={p.id} value={p.id}>{p.name}</option>)}
          </select>
        </div>
        <div>
          <label className="label">{isPaste ? 'Order fee per Kauf/Verkauf (€)' : kind === 'equateplus' ? 'Your contribution per allocation (€)' : ' '}</label>
          {isPaste && <input className="input" type="number" step="any" value={config.order_fee ?? 0.99}
            onChange={e => setConfig(c => ({ ...c, order_fee: Number(e.target.value) }))} />}
          {kind === 'equateplus' && <input className="input" type="number" step="any" value={config.contribution_eur ?? 1000}
            onChange={e => setConfig(c => ({ ...c, contribution_eur: Number(e.target.value) }))} />}
        </div>
      </div>

      {kind === 'equateplus' && (
        <div className="grid md:grid-cols-4 gap-3">
          <div>
            <label className="label">Plan share ISIN</label>
            <input className="input font-mono" placeholder="empty = the share the portfolio holds" value={config.isin || ''}
              onChange={e => setConfig(c => ({ ...c, isin: e.target.value.toUpperCase() }))} />
          </div>
          <p className="md:col-span-3 text-xs text-gray-500 self-end">
            Purchase + free matching shares are booked as one buy at contribution ÷ shares. The file's own price is
            dividend-adjusted for older allocations and isn't used.
          </p>
        </div>
      )}

      {isPaste ? (
        <div>
          <label className="label">Paste from Scalable → Transactions (select the list, copy, paste here)</label>
          <textarea className="input font-mono text-xs h-40" value={text} onChange={e => { setText(e.target.value); setPreview(null) }}
            placeholder={'Montag, 21 Dezember 2026\n    Sparplan\n    iShares Core MSCI World (Acc)\n    2,47 Stk.\n    -250,00 €'} />
        </div>
      ) : (
        <label className="flex items-center gap-2 border border-dashed border-surface-3 rounded-lg px-4 py-3 cursor-pointer text-sm text-gray-400 hover:border-accent">
          <Upload size={14} />
          {file ? file.name : 'Choose a CSV or .xlsx file'}
          <input type="file" accept=".csv,.txt,.xlsx" className="hidden" onChange={e => onFile(e.target.files?.[0])} />
        </label>
      )}

      {kind === 'generic_csv' && suggestion && <MappingEditor suggestion={suggestion} config={config} setConfig={setConfig} />}

      <div className="flex items-center gap-2">
        <button className="btn-primary" disabled={!canPreview} onClick={() => previewMut.mutate()}>
          {previewMut.isPending ? <Spinner size={14} /> : <RefreshCw size={14} />} Preview
        </button>
        {!portfolioId && <span className="text-xs text-gray-500">Choose a portfolio first.</span>}
      </div>

      {previewMut.error && <ErrorMsg error={previewMut.error} label="Couldn't read the file" />}

      {preview && (
        <div className="space-y-3">
          <div className="flex flex-wrap items-center gap-2 text-xs">
            <span className="text-gray-300 font-medium">{preview.label}</span>
            {Object.entries(preview.counts).map(([s, n]) => (
              <span key={s} className={STATUS[s]?.[0] || 'badge'}>{n} {STATUS[s]?.[1] || s}</span>
            ))}
            {preview.info.map(i => <span key={i} className="text-gray-500">· {i}</span>)}
          </div>

          {preview.profile && (
            <p className="text-xs text-gray-500">Using saved settings “{preview.profile}”.</p>
          )}

          {preview.routing?.length > 1 && (
            <details className="text-xs" open={preview.routing.some(r => r.route !== 'target')}>
              <summary className="cursor-pointer text-gray-400">Portfolio per security (e.g. one ETF in this account belongs to someone else)</summary>
              <div className="grid md:grid-cols-2 gap-1 mt-2">
                {preview.routing.map(r => (
                  <div key={r.security_id} className="flex items-center gap-2">
                    <span className="flex-1 truncate">{r.symbol} <span className="text-gray-500">{r.name || r.isin}</span></span>
                    <span className="text-gray-500 w-20 text-right">{ROUTE_LABEL[r.route] || r.route}</span>
                    <select className="select w-40" value={r.portfolio_id || ''} onChange={e => setRoute(r.security_id, e.target.value)}>
                      {allPortfolios.map(p => <option key={p.id} value={p.id}>{p.name}</option>)}
                    </select>
                  </div>
                ))}
              </div>
            </details>
          )}

          {preview.positions?.some(p => p.truncated_rows > 0) && (
            <div className="border border-surface-3 rounded-lg p-3 text-xs space-y-2">
              <p className="text-gray-400">
                Scalable cuts quantities to 2 decimals. Enter the current position from Scalable's portfolio view
                (all decimals) and the difference is spread over the cut-off rows.
              </p>
              {preview.positions.filter(p => p.truncated_rows > 0).map(p => (
                <div key={p.key} className="flex items-center gap-2">
                  <span className="w-56 truncate">{p.symbol} · {pfName[p.portfolio_id]}</span>
                  <input className="input w-36 font-mono" type="number" step="any" placeholder="e.g. 123.456789"
                    value={positions[p.key] ?? ''} onChange={e => setPositions(s => ({ ...s, [p.key]: e.target.value }))} />
                  <span className="text-gray-500">Vestis now: {fmt.num(p.vestis_quantity, 6)}</span>
                </div>
              ))}
              <button className="btn-ghost text-xs" onClick={() => rerun({ positions })}>Apply positions</button>
            </div>
          )}

          <label className="flex items-center gap-2 text-xs text-gray-400">
            <input type="checkbox" checked={showSkipped} onChange={e => setShowSkipped(e.target.checked)} />
            show already-recorded and skipped rows
          </label>

          <div className="overflow-x-auto max-h-[28rem] overflow-y-auto">
            <table className="w-full text-xs">
              <thead className="sticky top-0 bg-surface-1">
                <tr className="text-gray-500 text-left">
                  <th className="py-1 pr-2" /><th className="pr-2">Status</th><th className="pr-2">Date</th><th className="pr-2">Type</th>
                  <th className="pr-2">Security</th><th className="pr-2 text-right">Qty</th><th className="pr-2 text-right">Price €</th>
                  <th className="pr-2 text-right">Fees</th><th className="pr-2">Portfolio</th><th>Notes</th>
                </tr>
              </thead>
              <tbody>
                {visible.map(r => (
                  <tr key={r.idx} className={clsx('border-t border-surface-3', !selected.has(r.idx) && 'text-gray-500')}>
                    <td className="py-1 pr-2">
                      <input type="checkbox" aria-label={`import row ${r.line}`} checked={selected.has(r.idx)}
                        disabled={!SELECTABLE.includes(r.status)} onChange={() => toggle(r.idx)} />
                    </td>
                    <td className="pr-2 whitespace-nowrap"><span className={STATUS[r.status]?.[0]}>{STATUS[r.status]?.[1] || r.status}</span></td>
                    <td className="pr-2 whitespace-nowrap">{r.date}</td>
                    <td className="pr-2">{r.type}</td>
                    <td className="pr-2">
                      {r.status === 'unresolved' ? (
                        <div className="space-y-1">
                          <div className="text-gray-300">{r.name || r.isin || r.symbol}</div>
                          <select className="select" value="" onChange={e => e.target.value === 'new'
                            ? setNewSec({ idx: r.idx, symbol: '', isin: r.isin || '' }) : setOverride(r.idx, e.target.value)}>
                            <option value="">— pick the security —</option>
                            {(r.candidates || []).map(c => <option key={c.security_id} value={c.security_id}>{c.symbol} · {c.name}</option>)}
                            <option disabled>──────────</option>
                            {securities.map(s => <option key={s.id} value={s.id}>{s.symbol}{s.name ? ` · ${s.name}` : ''}</option>)}
                            <option value="new">+ add a new security…</option>
                          </select>
                          {newSec.idx === r.idx && (
                            <div className="flex gap-1">
                              <input className="input font-mono w-28" placeholder="Yahoo symbol" value={newSec.symbol}
                                onChange={e => setNewSec(s => ({ ...s, symbol: e.target.value }))} />
                              <input className="input font-mono w-36" placeholder="ISIN" value={newSec.isin}
                                onChange={e => setNewSec(s => ({ ...s, isin: e.target.value.toUpperCase() }))} />
                              <button className="btn-ghost text-xs" disabled={!newSec.symbol.trim() || createSecMut.isPending}
                                onClick={() => createSecMut.mutate()}>Add</button>
                            </div>
                          )}
                        </div>
                      ) : (
                        <span>
                          <span className="font-mono text-gray-200">{r.symbol || r.isin || '—'}</span>
                          {r.name && <span className="ml-1 text-gray-500">{r.name}</span>}
                          {r.match === 'name' && <span className="ml-1 badge-yellow" title={`matched by name to ${r.match_name}`}>by name</span>}
                        </span>
                      )}
                    </td>
                    <td className="pr-2 text-right font-mono">{r.quantity != null ? fmt.num(r.quantity, 6) : ''}</td>
                    <td className="pr-2 text-right font-mono">{r.price != null ? fmt.num(r.price, 4) : ''}</td>
                    <td className="pr-2 text-right font-mono">{r.fees ? fmt.num(r.fees, 2) : ''}</td>
                    <td className="pr-2">
                      {SELECTABLE.includes(r.status) || r.status === 'duplicate' ? (
                        <select className="select w-32 text-xs" aria-label={`portfolio of row ${r.idx}`} value={r.portfolio_id || ''}
                          title="One security can belong to several portfolios — choose per row"
                          onChange={e => setRowPortfolio(r.idx, e.target.value)}>
                          {allPortfolios.map(p => <option key={p.id} value={p.id}>{p.name}</option>)}
                        </select>
                      ) : (pfName[r.portfolio_id] || '')}
                    </td>
                    <td className="text-gray-500">{[r.reason, ...(r.warnings || [])].filter(Boolean).join(' · ')}</td>
                  </tr>
                ))}
              </tbody>
            </table>
          </div>

          <div className="flex flex-wrap items-center gap-2">
            <button className="btn-primary" disabled={!selected.size || commitMut.isPending} onClick={() => commitMut.mutate()}>
              Import {selected.size} row{selected.size === 1 ? '' : 's'}
            </button>
            <span className="flex-1" />
            <input className="input w-56" placeholder={preview.profile || 'Name for these settings (optional)'} value={profileName}
              onChange={e => setProfileName(e.target.value)} />
            <button className="btn-ghost text-xs" disabled={!portfolioId || saveProfileMut.isPending}
              onClick={() => saveProfileMut.mutate()}><Save size={12} /> Save settings</button>
          </div>
        </div>
      )}
    </div>
  )
}

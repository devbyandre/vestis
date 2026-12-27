// TabSources.jsx — where each security's prices come from, and whether they look right.
import { useState, useMemo } from 'react'
import { useQuery, useMutation, useQueryClient } from '@tanstack/react-query'
import { Search, AlertTriangle, CheckCircle2 } from 'lucide-react'
import { clsx } from 'clsx'
import toast from 'react-hot-toast'
import { dataSourcesApi } from '../lib/api'
import { qk } from '../lib/queryClient'
import { fmt } from '../lib/utils'
import { LoadingOverlay, ErrorMsg, SectionHeader, Modal, ConfirmModal, SortableTable, Spinner } from '../components/ui'

const STALE_DAYS = 7

// Why a row needs a look — empty when it's fine.
export function sourceIssues(row) {
  const issues = []
  if (!row.last_price_date) issues.push('no prices')
  else if (row.held && row.price_age_days > STALE_DAYS) issues.push(`prices ${row.price_age_days} days old`)
  if (!row.currency) issues.push('no currency')
  if (row.held && ['mismatch', 'minor_unit', 'no_prices'].includes(row.sanity_status)) issues.push(row.sanity_message)
  if (row.held && !row.isin && row.symbol && !row.symbol.endsWith('-EUR')) issues.push('no ISIN')
  return issues
}

function SanityBadge({ row }) {
  const s = row.sanity_status
  if (s === 'ok') return <span className="badge-green" title={row.sanity_message}>ok</span>
  if (s === 'n/a' || !s) return <span className="text-gray-600 text-xs" title={row.sanity_message}>—</span>
  return <span className="badge-red" title={row.sanity_message}>{s === 'minor_unit' ? '×100?' : s === 'mismatch' ? `×${row.sanity_ratio}` : 'no prices'}</span>
}

function CandidateTable({ result, selected, onSelect }) {
  if (!result.candidates?.length) return <p className="text-sm text-gray-500">No candidate listings found.</p>
  return (
    <div className="overflow-x-auto max-h-80 overflow-y-auto">
      <table className="w-full text-xs">
        <thead>
          <tr className="text-gray-500 text-left">
            <th className="py-1 pr-2" /><th className="pr-2">Symbol</th><th className="pr-2">Exchange</th>
            <th className="pr-2">Ccy</th><th className="pr-2 text-right">Last (€)</th>
            <th className="pr-2 text-right">Turnover/day</th><th className="pr-2 text-right">Score</th><th>Notes</th>
          </tr>
        </thead>
        <tbody>
          {result.candidates.map(c => {
            const usable = c.score != null
            return (
              <tr key={c.symbol}
                className={clsx('border-t border-surface-3', usable ? 'cursor-pointer hover:bg-surface-2' : 'opacity-40',
                  selected === c.symbol && 'bg-surface-2')}
                onClick={() => usable && onSelect(c)}>
                <td className="py-1 pr-2">
                  <input type="radio" readOnly checked={selected === c.symbol} disabled={!usable} />
                </td>
                <td className="pr-2 font-mono text-gray-200">
                  {c.symbol}
                  {result.recommended === c.symbol && <span className="badge-green ml-1">best</span>}
                </td>
                <td className="pr-2 text-gray-400">{c.exchange_name || c.exchange || '—'}</td>
                <td className="pr-2">{c.currency || '—'}</td>
                <td className="pr-2 text-right">{fmt.num(c.last_close_eur)}</td>
                <td className="pr-2 text-right">{fmt.currency(c.turnover_eur)}</td>
                <td className="pr-2 text-right">{c.score ?? '—'}</td>
                <td className="text-gray-500">
                  {(c.warnings || []).map(w => <div key={w} className="text-warning">⚠ {w}</div>)}
                  {usable && (c.reasons || []).join(' · ')}
                </td>
              </tr>
            )
          })}
        </tbody>
      </table>
    </div>
  )
}

function ListingDialog({ row, onClose }) {
  const qc = useQueryClient()
  const [isin, setIsin] = useState(row.isin || '')
  const [searchIsin, setSearchIsin] = useState(null)   // set on "Search" → runs the query
  const [choice, setChoice] = useState(null)
  const [currency, setCurrency] = useState('')
  const [confirm, setConfirm] = useState(false)

  const candQ = useQuery({
    queryKey: qk.listingCandidates(row.security_id, searchIsin),
    queryFn: () => dataSourcesApi.candidates(row.security_id, searchIsin),
    enabled: searchIsin !== null,
    staleTime: 10 * 60 * 1000,
    retry: false,
  })

  const done = (msg) => {
    qc.invalidateQueries({ queryKey: qk.dataSources() })
    toast.success(msg)
    onClose()
  }
  const isinMut = useMutation({
    mutationFn: () => dataSourcesApi.setIsin(row.security_id, isin.trim()),
    onSuccess: () => { qc.invalidateQueries({ queryKey: qk.dataSources() }); toast.success('ISIN saved') },
    onError: e => toast.error(e.message),
  })
  const setMut = useMutation({
    mutationFn: () => dataSourcesApi.set(row.security_id, {
      provider_symbol: choice.symbol,
      quote_currency: currency.trim() || null,
      isin: isin.trim() || null,
    }),
    onSuccess: r => done(r.refetch_started
      ? `Switched to ${r.provider_symbol} — ${r.deleted_prices} old prices removed, refetching history…`
      : `Confirmed ${r.provider_symbol} (${r.quote_currency})`),
    onError: e => toast.error(e.message),
  })
  const resetMut = useMutation({
    mutationFn: () => dataSourcesApi.reset(row.security_id),
    onSuccess: () => done('Back to the default listing — refetching'),
    onError: e => toast.error(e.message),
  })

  const select = (c) => { setChoice(c); setCurrency(c.currency || '') }
  const changesListing = choice && choice.symbol !== row.fetch_symbol
  const changesCurrency = choice && (currency.trim() || choice.currency) !== row.currency
  const replacesPrices = (changesListing || changesCurrency) && row.n_prices > 0

  return (
    <Modal open onClose={onClose} title={`Price listing — ${row.name || row.symbol}`} wide>
      <div className="space-y-4">
        <div className="text-xs text-gray-400">
          Now fetching <span className="font-mono text-gray-200">{row.fetch_provider}:{row.fetch_symbol}</span>
          {' '}in {row.currency || 'unknown currency'}
          {row.confirmed_at ? ' (confirmed)' : ' (default, not confirmed)'} · {row.n_prices || 0} stored prices
        </div>

        <div className="flex items-end gap-2">
          <div className="flex-1">
            <label className="label">ISIN</label>
            <input className="input font-mono" value={isin} placeholder="e.g. DE0007164600"
              onChange={e => setIsin(e.target.value.toUpperCase())} />
          </div>
          <button className="btn-ghost text-xs" disabled={isinMut.isPending || isin.trim() === (row.isin || '')}
            onClick={() => isinMut.mutate()}>Save ISIN</button>
          <button className="btn-primary text-xs flex items-center gap-1" disabled={candQ.isFetching}
            onClick={() => { setChoice(null); setSearchIsin(isin.trim()) }}>
            {candQ.isFetching ? <Spinner size={12} /> : <Search size={12} />} Find listings
          </button>
        </div>

        {candQ.isFetching && <p className="text-xs text-gray-500">Checking every listing on Yahoo — this can take a minute…</p>}
        {candQ.error && <ErrorMsg error={candQ.error} label="Search failed" />}
        {candQ.data && !candQ.isFetching && (
          <>
            {candQ.data.reference_name && (
              <p className="text-xs text-gray-500">
                {candQ.data.reference_name} · {candQ.data.openfigi_listings} listings known to OpenFIGI
              </p>
            )}
            <CandidateTable result={candQ.data} selected={choice?.symbol} onSelect={select} />
          </>
        )}

        {choice && (
          <div className="flex items-end gap-2 border-t border-surface-3 pt-3">
            <div className="w-32">
              <label className="label">Quote currency</label>
              <input className="input font-mono" value={currency} onChange={e => setCurrency(e.target.value)}
                placeholder="EUR" />
            </div>
            <p className="flex-1 text-xs text-gray-500">
              The currency {choice.symbol}'s prices are quoted in. Keep Yahoo's value unless it's wrong
              (London quotes in GBp = pence).
            </p>
            <button className="btn-primary" disabled={setMut.isPending}
              onClick={() => replacesPrices ? setConfirm(true) : setMut.mutate()}>
              Use {choice.symbol}
            </button>
          </div>
        )}

        {row.confirmed_at && (
          <button className="btn-ghost text-xs" disabled={resetMut.isPending} onClick={() => resetMut.mutate()}>
            Reset to default ({row.symbol}, Yahoo's currency)
          </button>
        )}
      </div>

      <ConfirmModal open={confirm} onClose={() => setConfirm(false)} onConfirm={() => setMut.mutate()} danger
        title="Replace price history?"
        message={`This deletes the ${row.n_prices} stored prices of ${row.symbol} (from ${row.fetch_symbol}, ${row.currency || 'no currency'}) and refetches the full history from ${choice?.symbol} in ${currency.trim() || choice?.currency}. Holdings values are recalculated afterwards. Your transactions are not touched.`} />
    </Modal>
  )
}

export default function TabSources() {
  const [heldOnly, setHeldOnly] = useState(true)
  const [attentionOnly, setAttentionOnly] = useState(false)
  const [editing, setEditing] = useState(null)

  const { data = [], isLoading, error } = useQuery({ queryKey: qk.dataSources(), queryFn: dataSourcesApi.list })

  const rows = useMemo(() => data
    .map(r => ({ ...r, issues: sourceIssues(r) }))
    .filter(r => (!heldOnly || r.held) && (!attentionOnly || r.issues.length)), [data, heldOnly, attentionOnly])
  const needAttention = useMemo(() => data.filter(r => r.held && sourceIssues(r).length).length, [data])

  if (isLoading) return <LoadingOverlay />
  if (error) return <ErrorMsg error={error} />

  const columns = [
    { key: 'name', label: 'Security', render: (v, r) => (
      <div><div className="text-gray-200">{v || '—'}</div><div className="text-xs text-gray-500 font-mono">{r.symbol}</div></div>) },
    { key: 'isin', label: 'ISIN', render: v => <span className="font-mono text-xs">{v || '—'}</span> },
    { key: 'fetch_symbol', label: 'Prices from', render: (v, r) => (
      <span className="font-mono text-xs">
        {r.fetch_provider}:{v}{r.confirmed_at && <CheckCircle2 size={11} className="inline ml-1 text-success" />}
      </span>) },
    { key: 'currency', label: 'Ccy', render: (v, r) => v
      ? <span title={r.currency_confirmed ? 'confirmed' : 'as reported by Yahoo'}>{v}{r.currency_confirmed ? ' ✓' : ''}</span>
      : <span className="badge-red">?</span> },
    { key: 'last_price_date', label: 'Last price', render: (v, r) => (
      <span className={clsx(r.held && r.price_age_days > STALE_DAYS && 'text-danger')}>{fmt.date(v)}</span>) },
    { key: 'sanity_status', label: 'vs. paid', render: (_, r) => <SanityBadge row={r} /> },
    { key: 'issues', label: '', render: (v) => v?.length
      ? <span className="text-xs text-warning" title={v.join('\n')}><AlertTriangle size={12} className="inline mr-1" />{v[0]}{v.length > 1 ? ` +${v.length - 1}` : ''}</span>
      : null },
    { key: 'security_id', label: '', render: (_, r) => (
      <button className="btn-ghost text-xs" onClick={() => setEditing(r)}>Listing…</button>) },
  ]

  return (
    <div className="space-y-4">
      <SectionHeader title="Price sources"
        subtitle="Which listing each security is priced from. Stored prices are checked against what you paid on your last buy." />
      <div className="flex items-center gap-4 text-sm text-gray-300">
        <label className="flex items-center gap-2 cursor-pointer">
          <input type="checkbox" checked={heldOnly} onChange={e => setHeldOnly(e.target.checked)} /> Held only
        </label>
        <label className="flex items-center gap-2 cursor-pointer">
          <input type="checkbox" checked={attentionOnly} onChange={e => setAttentionOnly(e.target.checked)} />
          Needs attention ({needAttention})
        </label>
      </div>
      <div className="card">
        <SortableTable columns={columns} data={rows} defaultSort={{ key: 'name', asc: true }}
          searchable searchKeys={['name', 'symbol', 'isin', 'fetch_symbol']} />
      </div>
      {editing && <ListingDialog row={editing} onClose={() => setEditing(null)} />}
    </div>
  )
}

// SavingsPlans.jsx — recurring buys, booked automatically at the execution day's close.
import { useState } from 'react'
import { useQuery, useMutation, useQueryClient } from '@tanstack/react-query'
import { Plus, Pause, Play, Trash2 } from 'lucide-react'
import toast from 'react-hot-toast'
import { recurringApi } from '../lib/api'
import { qk } from '../lib/queryClient'
import { fmt } from '../lib/utils'
import { Modal, ConfirmModal, Input, Select, ErrorMsg } from './ui'

const FREQ = [{ value: 'monthly', label: 'Monthly' }, { value: 'quarterly', label: 'Quarterly' }, { value: 'yearly', label: 'Yearly' }]
const EMPTY = { portfolio_id: '', symbol: '', budget: '', fees: '0', start_date: '', frequency: 'monthly', note: '' }

export default function SavingsPlans({ portfolios, symbols }) {
  const qc = useQueryClient()
  const [form, setForm] = useState(null)
  const [backfill, setBackfill] = useState(false)
  const [deletePlan, setDeletePlan] = useState(null)
  const { data: plans = [], error } = useQuery({ queryKey: qk.recurring(), queryFn: recurringApi.list })

  const refresh = () => {
    qc.invalidateQueries({ queryKey: qk.recurring() })
    qc.invalidateQueries({ queryKey: ['transactions'] })
    qc.invalidateQueries({ queryKey: ['holdings'] })
  }
  const createMut = useMutation({
    mutationFn: () => recurringApi.create({
      ...form, portfolio_id: Number(form.portfolio_id), budget: Number(form.budget),
      fees: Number(form.fees || 0), note: form.note || null, backfill,
    }),
    onSuccess: () => { refresh(); setForm(null); setBackfill(false); toast.success('Savings plan created') },
    onError: e => toast.error(e.message),
  })
  const toggleMut = useMutation({
    mutationFn: (p) => recurringApi.update(p.id, { active: !p.active }),
    onSuccess: refresh, onError: e => toast.error(e.message),
  })
  const deleteMut = useMutation({
    mutationFn: (p) => recurringApi.delete(p.id),
    onSuccess: () => { refresh(); toast.success('Plan removed — booked transactions stay') },
    onError: e => toast.error(e.message),
  })
  const bookMut = useMutation({
    mutationFn: recurringApi.bookNow,
    onSuccess: r => { refresh(); toast.success(r.booked.length ? `Booked ${r.booked.length} execution(s)` : 'Nothing due') },
    onError: e => toast.error(e.message),
  })

  const set = k => v => setForm(f => ({ ...f, [k]: v }))
  const pastStart = form?.start_date && form.start_date < new Date().toISOString().slice(0, 10)

  return (
    <div className="space-y-3">
      <div className="flex items-center justify-between gap-3">
        <p className="text-xs text-gray-500">
          Each execution is booked as a buy at the closing price of the first trading day on or after the
          scheduled day, once that price is in. Your broker's actual execution price differs slightly —
          importing the broker's transactions later replaces these estimates.
        </p>
        <div className="flex gap-2 shrink-0">
          <button className="btn-ghost text-xs" onClick={() => bookMut.mutate()} disabled={bookMut.isPending}>Book due now</button>
          <button className="btn-ghost text-xs" onClick={() => setForm({ ...EMPTY, portfolio_id: portfolios[0]?.id ?? '' })}>
            <Plus size={12} /> New plan
          </button>
        </div>
      </div>
      {error && <ErrorMsg error={error} />}
      {plans.length === 0 ? <p className="text-sm text-gray-500">No savings plans yet.</p> : (
        <table className="w-full text-sm">
          <thead><tr className="text-xs text-gray-500 text-left">
            <th className="py-1">Security</th><th>Portfolio</th><th className="text-right">Amount</th>
            <th>Every</th><th>Next</th><th className="text-right">Booked</th><th />
          </tr></thead>
          <tbody>
            {plans.map(p => (
              <tr key={p.id} className="border-t border-surface-3">
                <td className="py-1.5 text-gray-200">{p.name || p.symbol}<span className="ml-1 text-xs text-gray-500 font-mono">{p.symbol}</span></td>
                <td className="text-gray-400">{p.portfolio}</td>
                <td className="text-right">{fmt.currency(p.budget, 2)}</td>
                <td className="text-gray-400">{p.frequency}, day {Number(String(p.start_date).slice(8, 10))}</td>
                <td>{p.active ? fmt.date(p.next_execution) : <span className="badge-yellow">paused</span>}</td>
                <td className="text-right text-gray-400">{p.executions_booked}</td>
                <td className="text-right whitespace-nowrap">
                  <button className="text-gray-500 hover:text-accent mr-2" title={p.active ? 'Pause' : 'Resume'}
                    aria-label={p.active ? 'Pause plan' : 'Resume plan'} onClick={() => toggleMut.mutate(p)}>
                    {p.active ? <Pause size={12} /> : <Play size={12} />}
                  </button>
                  <button className="text-gray-500 hover:text-danger" title="Delete" aria-label="Delete plan"
                    onClick={() => setDeletePlan(p)}><Trash2 size={12} /></button>
                </td>
              </tr>
            ))}
          </tbody>
        </table>
      )}

      <Modal open={!!form} onClose={() => setForm(null)} title="New savings plan">
        {form && (
          <div className="space-y-3">
            <Select label="Portfolio" value={form.portfolio_id} onChange={set('portfolio_id')}
              options={portfolios.map(p => ({ value: p.id, label: p.name }))} />
            <Select label="Security" value={form.symbol} onChange={set('symbol')}
              options={[{ value: '', label: '— choose —' }, ...symbols.map(s => ({ value: s, label: s }))]} />
            <div className="grid grid-cols-2 gap-3">
              <Input label="Amount per execution (€)" type="number" value={form.budget} onChange={set('budget')} min={0} step="any" />
              <Input label="Fees (€)" type="number" value={form.fees} onChange={set('fees')} min={0} step="any" />
              <Select label="Every" value={form.frequency} onChange={set('frequency')} options={FREQ} />
              <Input label="First execution" type="date" value={form.start_date} onChange={set('start_date')} />
            </div>
            <Input label="Note (optional)" value={form.note} onChange={set('note')} placeholder="e.g. Scalable Sparplan" />
            {pastStart && (
              <label className="flex items-start gap-2 text-xs text-warning cursor-pointer">
                <input type="checkbox" checked={backfill} onChange={e => setBackfill(e.target.checked)} className="mt-0.5" />
                The first execution is in the past — book all past executions too. Leave unchecked if they're
                already recorded, or they'll be counted twice.
              </label>
            )}
            <div className="flex justify-end gap-2">
              <button className="btn-ghost" onClick={() => setForm(null)}>Cancel</button>
              <button className="btn-primary" onClick={() => createMut.mutate()}
                disabled={createMut.isPending || !form.symbol || !form.budget || !form.start_date || (pastStart && !backfill)}>
                Create
              </button>
            </div>
          </div>
        )}
      </Modal>
      <ConfirmModal open={!!deletePlan} onClose={() => setDeletePlan(null)} danger title="Delete savings plan?"
        message={`Stops ${deletePlan?.symbol}'s plan. The ${deletePlan?.executions_booked ?? 0} transactions it already booked stay.`}
        onConfirm={() => deleteMut.mutate(deletePlan)} />
    </div>
  )
}

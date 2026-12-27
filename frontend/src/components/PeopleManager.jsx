// PeopleManager.jsx — the people whose money Vestis tracks, and who owns which portfolio.
import { useState } from 'react'
import { useMutation, useQueryClient } from '@tanstack/react-query'
import { Plus, Trash2 } from 'lucide-react'
import toast from 'react-hot-toast'
import { peopleApi, portfolioApi } from '../lib/api'
import { qk } from '../lib/queryClient'
import { usePerson } from '../lib/person'
import { ConfirmModal } from './ui'

export default function PeopleManager() {
  const qc = useQueryClient()
  const { people, allPortfolios } = usePerson()
  const [newName, setNewName] = useState('')
  const [drafts, setDrafts] = useState({})        // person id → { name, tax_allowance }
  const [deleting, setDeleting] = useState(null)

  const refresh = () => {
    qc.invalidateQueries({ queryKey: qk.people() })
    qc.invalidateQueries({ queryKey: qk.portfoliosAll() })
    qc.invalidateQueries({ queryKey: qk.portfolios() })
  }
  const onError = e => toast.error(e.message)
  const createMut = useMutation({ mutationFn: () => peopleApi.create(newName.trim()),
    onSuccess: () => { setNewName(''); refresh(); toast.success('Person added') }, onError })
  const updateMut = useMutation({ mutationFn: ({ id, fields }) => peopleApi.update(id, fields),
    onSuccess: (_, { id }) => { setDrafts(d => { const n = { ...d }; delete n[id]; return n }); refresh() }, onError })
  const deleteMut = useMutation({ mutationFn: (id) => peopleApi.delete(id), onSuccess: refresh, onError })
  const ownerMut = useMutation({ mutationFn: ({ pid, person }) => portfolioApi.setPerson(pid, person),
    onSuccess: refresh, onError })

  const draft = (p) => drafts[p.id] || { name: p.name, tax_allowance: p.tax_allowance ?? '' }
  const setDraft = (p, k, v) => setDrafts(d => ({ ...d, [p.id]: { ...draft(p), [k]: v } }))
  const save = (p) => {
    const d = draft(p)
    updateMut.mutate({ id: p.id, fields: { name: d.name, tax_allowance: d.tax_allowance === '' ? null : Number(d.tax_allowance) } })
  }

  return (
    <div className="space-y-4">
      <p className="text-xs text-gray-500">
        Everyone whose money you manage. The person picker at the top switches all tabs to that person's portfolios;
        "Household" shows everyone. Tax allowance empty = the global setting below. Filing jointly shares one allowance.
      </p>
      <table className="w-full text-sm">
        <thead><tr className="text-xs text-gray-500 text-left">
          <th className="py-1">Name</th><th>Tax-free allowance (€)</th><th>Files jointly with</th><th>Portfolios</th><th />
        </tr></thead>
        <tbody>
          {people.map(p => {
            const d = draft(p)
            const dirty = !!drafts[p.id]
            return (
              <tr key={p.id} className="border-t border-surface-3">
                <td className="py-1.5 pr-2"><input className="input" aria-label={`name of ${p.name}`} value={d.name}
                  onChange={e => setDraft(p, 'name', e.target.value)} /></td>
                <td className="pr-2"><input className="input w-28" type="number" step="any" placeholder="global"
                  aria-label={`allowance of ${p.name}`} value={d.tax_allowance} onChange={e => setDraft(p, 'tax_allowance', e.target.value)} /></td>
                <td className="pr-2">
                  <select className="select" aria-label={`joint filing of ${p.name}`} value={p.joint_with ?? ''}
                    onChange={e => updateMut.mutate({ id: p.id, fields: { joint_with: e.target.value ? Number(e.target.value) : null } })}>
                    <option value="">—</option>
                    {people.filter(o => o.id !== p.id).map(o => <option key={o.id} value={o.id}>{o.name}</option>)}
                  </select>
                </td>
                <td className="text-gray-400">{p.portfolios}</td>
                <td className="text-right whitespace-nowrap">
                  {dirty && <button className="btn-primary text-xs mr-2" onClick={() => save(p)}>Save</button>}
                  <button className="text-gray-500 hover:text-danger" aria-label={`delete ${p.name}`}
                    disabled={p.portfolios > 0 || people.length < 2}
                    title={p.portfolios > 0 ? 'Move their portfolios to someone else first' : 'Delete'}
                    onClick={() => setDeleting(p)}><Trash2 size={12} /></button>
                </td>
              </tr>
            )
          })}
        </tbody>
      </table>
      <div className="flex gap-2">
        <input className="input w-56" placeholder="Name, e.g. a child or your partner" value={newName}
          onChange={e => setNewName(e.target.value)} />
        <button className="btn-ghost text-xs" disabled={!newName.trim() || createMut.isPending}
          onClick={() => createMut.mutate()}><Plus size={12} /> Add person</button>
      </div>

      <div>
        <h4 className="text-xs font-semibold text-gray-400 mb-2">Who owns which portfolio</h4>
        <div className="grid md:grid-cols-2 gap-1.5">
          {(allPortfolios || []).map(pf => (
            <div key={pf.id} className="flex items-center gap-2 px-3 py-1.5 rounded-lg bg-surface-2 text-sm">
              <span className="flex-1 text-gray-200">{pf.name}</span>
              <select className="select w-40" aria-label={`owner of ${pf.name}`} value={pf.person_id ?? ''}
                onChange={e => ownerMut.mutate({ pid: pf.id, person: Number(e.target.value) })}>
                {people.map(p => <option key={p.id} value={p.id}>{p.name}</option>)}
              </select>
            </div>
          ))}
        </div>
      </div>

      <ConfirmModal open={!!deleting} onClose={() => setDeleting(null)} danger title="Delete person?"
        message={`Remove ${deleting?.name}? They own no portfolios, so no data is lost.`}
        onConfirm={() => deleteMut.mutate(deleting.id)} />
    </div>
  )
}

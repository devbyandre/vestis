// person.jsx — which person's money the UI shows (or the whole household).
import { createContext, useContext, useEffect, useMemo, useRef } from 'react'
import { useQuery, useQueryClient } from '@tanstack/react-query'
import { peopleApi, portfolioApi, setPortfolioScope } from './api'
import { qk } from './queryClient'
import { useUrlParam } from './urlState'

const STORE_KEY = 'vestis.person'
export const HOUSEHOLD = 'all'

const PersonContext = createContext(null)

function stored() {
  try { return window.localStorage.getItem(STORE_KEY) } catch { return null }
}

export function scopeFor(active, portfolios) {
  if (!active || active === HOUSEHOLD) return null
  return portfolios.filter(p => String(p.person_id) === String(active)).map(p => p.id)
}

export function PersonProvider({ children, fallback = null }) {
  const qc = useQueryClient()
  const people = useQuery({ queryKey: qk.people(), queryFn: peopleApi.list })
  const portfolios = useQuery({ queryKey: qk.portfoliosAll(), queryFn: portfolioApi.listAll })
  const [urlPerson, setUrlPerson] = useUrlParam('person', '')
  const list = people.data || []
  const all = portfolios.data || []
  const active = urlPerson || stored() || (list[0] ? String(list[0].id) : HOUSEHOLD)
  const valid = active === HOUSEHOLD || list.some(p => String(p.id) === String(active))
  const current = valid ? active : (list[0] ? String(list[0].id) : HOUSEHOLD)
  const scope = useMemo(() => scopeFor(current, all), [current, all])

  // Set the scope before children render their queries, then refetch on change.
  setPortfolioScope(scope)
  const key = JSON.stringify(scope)
  const prev = useRef(key)
  useEffect(() => {
    if (prev.current !== key) {
      prev.current = key
      qc.invalidateQueries({ predicate: q => !['people', 'portfolios-all'].includes(q.queryKey[0]) })
    }
  }, [key, qc])

  const setActive = (id) => {
    try { window.localStorage.setItem(STORE_KEY, String(id)) } catch { /* private mode */ }
    setUrlPerson(String(id))
  }

  if (people.isLoading || portfolios.isLoading) return fallback
  const value = {
    people: list, allPortfolios: all, active: current, setActive,
    person: list.find(p => String(p.id) === String(current)) || null,
    personPortfolios: scope ? all.filter(p => scope.includes(p.id)) : all,
  }
  return <PersonContext.Provider value={value}>{children}</PersonContext.Provider>
}

// Outside a provider (tests, isolated components) behaves like the household view.
export function usePerson() {
  return useContext(PersonContext) || {
    people: [], allPortfolios: null, active: HOUSEHOLD, setActive: () => {}, person: null, personPortfolios: null,
  }
}

export function PersonSwitcher() {
  const { people, active, setActive } = usePerson()
  if (people.length < 2) return null
  return (
    <select aria-label="Person" className="select text-xs w-auto" value={active} onChange={e => setActive(e.target.value)}>
      {people.map(p => <option key={p.id} value={p.id}>{p.name}</option>)}
      <option value={HOUSEHOLD}>Household (everyone)</option>
    </select>
  )
}

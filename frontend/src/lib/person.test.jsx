import { describe, it, expect, afterEach } from 'vitest'
import { screen, fireEvent, waitFor } from '@testing-library/react'
import { useQuery } from '@tanstack/react-query'
import { http, HttpResponse } from 'msw'
import { server } from '../test/mswServer'
import { renderWithProviders } from '../test/renderWithProviders'
import { PersonProvider, PersonSwitcher, scopeFor, HOUSEHOLD } from './person'
import { portfolioApi, setPortfolioScope } from './api'

const PEOPLE = [{ id: 1, name: 'Me', portfolios: 2 }, { id: 2, name: 'Kid A', portfolios: 1 }]
const PORTFOLIOS = [{ id: 1, name: 'Broker', person_id: 1 }, { id: 3, name: 'Plan', person_id: 1 },
                    { id: 5, name: 'Kid depot', person_id: 2 }]

function Probe() {
  // a tab asking for "all portfolios" — the scope decides what that means
  const { data = [] } = useQuery({ queryKey: ['portfolios'], queryFn: portfolioApi.list })
  return <div data-testid="seen">{data.map(p => p.name).join(',')}</div>
}

afterEach(() => { setPortfolioScope(null); window.history.replaceState(null, '', '/'); localStorage.clear() })

describe('scopeFor', () => {
  it('returns the person’s portfolio ids, null for the household', () => {
    expect(scopeFor('1', PORTFOLIOS)).toEqual([1, 3])
    expect(scopeFor('2', PORTFOLIOS)).toEqual([5])
    expect(scopeFor(HOUSEHOLD, PORTFOLIOS)).toBeNull()
  })
})

describe('PersonProvider', () => {
  it('scopes "all portfolios" requests to the selected person and refetches on switch', async () => {
    const seenParams = []
    server.use(
      http.get('/api/people', () => HttpResponse.json(PEOPLE)),
      http.get('/api/portfolios', ({ request }) => {
        const ids = new URL(request.url).searchParams.get('portfolio_ids')
        seenParams.push(ids)
        return HttpResponse.json(ids ? PORTFOLIOS.filter(p => ids.split(',').includes(String(p.id))) : PORTFOLIOS)
      }),
    )
    renderWithProviders(<PersonProvider><PersonSwitcher /><Probe /></PersonProvider>)
    await waitFor(() => expect(screen.getByTestId('seen').textContent).toBe('Broker,Plan'))   // default: first person
    fireEvent.change(screen.getByLabelText('Person'), { target: { value: '2' } })
    await waitFor(() => expect(screen.getByTestId('seen').textContent).toBe('Kid depot'))
    fireEvent.change(screen.getByLabelText('Person'), { target: { value: HOUSEHOLD } })
    await waitFor(() => expect(screen.getByTestId('seen').textContent).toBe('Broker,Plan,Kid depot'))
    expect(seenParams).toContain('1,3')
    expect(seenParams).toContain('5')
  })
})

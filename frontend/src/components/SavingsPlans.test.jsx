import { describe, it, expect } from 'vitest'
import { screen, fireEvent } from '@testing-library/react'
import { http, HttpResponse } from 'msw'
import { server } from '../test/mswServer'
import { renderWithProviders } from '../test/renderWithProviders'
import SavingsPlans from './SavingsPlans'

const portfolios = [{ id: 1, name: 'Default' }, { id: 2, name: 'Kid A' }]

describe('SavingsPlans', () => {
  it('lists plans with next execution and paused state', async () => {
    server.use(http.get('/api/recurring', () => HttpResponse.json([
      { id: 1, symbol: 'EUNL.DE', name: 'iShares Core MSCI World', portfolio: 'Default', budget: 250,
        frequency: 'monthly', start_date: '2027-01-19', active: 1, next_execution: '2027-01-19', executions_booked: 0 },
      { id: 2, symbol: 'VHYL.DE', name: 'Vanguard High Dividend', portfolio: 'Kid A', budget: 25,
        frequency: 'monthly', start_date: '2027-01-16', active: 0, next_execution: null, executions_booked: 3 },
    ])))
    renderWithProviders(<SavingsPlans portfolios={portfolios} symbols={['EUNL.DE', 'VHYL.DE']} />)
    expect(await screen.findByText('iShares Core MSCI World')).toBeInTheDocument()
    expect(screen.getByText('monthly, day 19')).toBeInTheDocument()
    expect(screen.getByText('paused')).toBeInTheDocument()
  })

  it('requires confirming back-booking for a past first execution', async () => {
    renderWithProviders(<SavingsPlans portfolios={portfolios} symbols={['EUNL.DE']} />)
    fireEvent.click(await screen.findByText('New plan'))
    const date = document.querySelector('input[type="date"]')
    fireEvent.change(date, { target: { value: '2020-01-19' } })
    expect(screen.getByText(/book all past executions too/)).toBeInTheDocument()
  })
})

import { describe, it, expect } from 'vitest'
import { screen } from '@testing-library/react'
import userEvent from '@testing-library/user-event'
import { http, HttpResponse } from 'msw'
import { server } from '../test/mswServer'
import { renderWithProviders } from '../test/renderWithProviders'
import { Toaster } from 'react-hot-toast'
import TabAlerts from './TabAlerts'

describe('TabAlerts — type-specific form', () => {
  it('builds typed params for a new RSI alert and shows a plain-language preview', async () => {
    let posted = null
    server.use(
      http.get('/api/securities', () => HttpResponse.json([{ id: 7, symbol: 'TSM', name: 'TSMC' }])),
      http.post('/api/alerts', async ({ request }) => { posted = await request.json(); return HttpResponse.json({ id: 1 }) }),
    )
    const user = userEvent.setup()
    renderWithProviders(<><Toaster /><TabAlerts /></>)

    await user.click(await screen.findByRole('button', { name: /New Alert/i }))
    await screen.findByText(/You will be notified when/)
    await user.selectOptions(await screen.findByRole('option', { name: /TSM/ }).then(o => o.closest('select')), '7')
    await user.selectOptions(screen.getByDisplayValue('Price'), 'rsi')
    await user.selectOptions(screen.getByDisplayValue(/Overbought/), 'below')

    expect(screen.getByDisplayValue('30')).toBeInTheDocument()   // default level follows the zone
    expect(screen.getByText('RSI falls below 30')).toBeInTheDocument()

    await user.click(screen.getByRole('button', { name: 'Save' }))
    await screen.findByText('Alert created')
    expect(posted).toMatchObject({ security_id: 7, alert_type: 'rsi', params: { threshold: 30, direction: 'below' } })
  })

  it('offers a price threshold vs average cost and the RSI rebound', async () => {
    let posted = null
    server.use(
      http.get('/api/securities', () => HttpResponse.json([{ id: 7, symbol: 'TSM', name: 'TSMC' }])),
      http.post('/api/alerts', async ({ request }) => { posted = await request.json(); return HttpResponse.json({ id: 1 }) }),
    )
    const user = userEvent.setup()
    renderWithProviders(<><Toaster /><TabAlerts /></>)
    await user.click(await screen.findByRole('button', { name: /New Alert/i }))
    await user.selectOptions(await screen.findByRole('option', { name: /TSM/ }).then(o => o.closest('select')), '7')

    await user.selectOptions(screen.getByDisplayValue('Price'), 'rsi')
    await user.selectOptions(screen.getByDisplayValue(/Overbought/), 'recover')
    expect(screen.getByDisplayValue('30')).toBeInTheDocument()
    expect(screen.getByText('RSI back above 30 after oversold')).toBeInTheDocument()

    await user.selectOptions(screen.getByDisplayValue('RSI'), 'price')
    await user.selectOptions(screen.getByDisplayValue('EUR price'), 'cost')
    await user.type(screen.getByText('% vs average cost').parentElement.querySelector('input'), '-10')
    expect(screen.getByText('Price rises above -10% vs your average cost')).toBeInTheDocument()
    await user.click(screen.getByRole('button', { name: 'Save' }))
    await screen.findAllByText('Alert created')
    expect(posted.params).toMatchObject({ basis: 'cost', threshold: -10 })
  })

  it('blocks submission with a readable error instead of sending bad params', async () => {
    let called = false
    server.use(
      http.get('/api/securities', () => HttpResponse.json([{ id: 7, symbol: 'TSM', name: 'TSMC' }])),
      http.post('/api/alerts', () => { called = true; return HttpResponse.json({ id: 1 }) }),
    )
    const user = userEvent.setup()
    renderWithProviders(<><Toaster /><TabAlerts /></>)
    await user.click(await screen.findByRole('button', { name: /New Alert/i }))
    await user.selectOptions(await screen.findByRole('option', { name: /TSM/ }).then(o => o.closest('select')), '7')
    await user.click(screen.getByRole('button', { name: 'Save' }))   // price threshold is empty
    expect(await screen.findByText('Price (EUR) is required')).toBeInTheDocument()
    expect(called).toBe(false)
  })
})

describe('TabAlerts — automatic rules', () => {
  const rules = {
    unusual_move: { enabled: true, k: 2.5, min_impact_pct: 0.1 },
    breakeven: { enabled: true, depth: 10 },
    market_day: { enabled: true, breadth: 75, min_move: 1.5 },
  }
  const alerts = [
    { id: 1, security_id: 3, symbol: 'SAP.DE', security_name: 'SAP SE', alert_type: 'unusual_move', params: '{}', active: 1, auto_managed: 1, state: '{}' },
    { id: 2, security_id: 4, symbol: 'TSLA', alert_type: 'unusual_move', params: '{}', active: 0, auto_managed: 1, state: '{"auto_off": "not_held"}' },
    { id: 3, security_id: 3, symbol: 'SAP.DE', alert_type: 'pct_change', params: '{}', active: 0, auto_managed: 1, state: '{"retired": "2026-12-09"}' },
    { id: 4, security_id: 3, symbol: 'SAP.DE', security_name: 'SAP SE', alert_type: 'rsi', params: '{"threshold": 30, "direction": "below"}', active: 1, auto_managed: 0 },
  ]

  it('shows rules with their securities, mutes one and saves settings', async () => {
    let edited = null, saved = null
    server.use(
      http.get('/api/alerts', () => HttpResponse.json(alerts)),
      http.get('/api/alerts/rules', () => HttpResponse.json({ rules, meta: {} })),
      http.put('/api/alerts/rules', async ({ request }) => { saved = await request.json(); return HttpResponse.json({ rules }) }),
      http.put('/api/alerts/:id', async ({ request, params }) => { edited = [params.id, await request.json()]; return HttpResponse.json({ ok: true }) }),
    )
    const user = userEvent.setup()
    renderWithProviders(<><Toaster /><TabAlerts /></>)

    expect(await screen.findByText('Unusual drop')).toBeInTheDocument()
    expect(screen.queryByText('TSLA')).not.toBeInTheDocument()               // switched off by the system: hidden
    expect(screen.getByText(/1 older automatic alerts were retired/)).toBeInTheDocument()

    await user.click(screen.getByRole('button', { name: 'SAP (SAP.DE)' }))     // short name, symbol in brackets
    expect(edited).toEqual(['1', { active: false }])

    await user.click(screen.getByLabelText('Back to break-even enabled'))
    await user.click(screen.getByRole('button', { name: 'Save rules' }))
    await screen.findByText('Rules saved')
    expect(saved.rules.breakeven.enabled).toBe(false)

    await user.click(screen.getByRole('button', { name: 'My alerts' }))
    expect(await screen.findByText('1 alerts')).toBeInTheDocument()            // manual alerts only
    expect(screen.getByRole('button', { name: 'SAP (SAP.DE)' })).toBeInTheDocument()
  })
})

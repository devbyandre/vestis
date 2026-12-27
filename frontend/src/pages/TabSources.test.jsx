import { describe, it, expect } from 'vitest'
import { screen } from '@testing-library/react'
import { http, HttpResponse } from 'msw'
import { server } from '../test/mswServer'
import { renderWithProviders } from '../test/renderWithProviders'
import TabSources, { sourceIssues } from './TabSources'

const row = (o = {}) => ({
  security_id: 1, symbol: 'SAP.DE', isin: 'DE0007164600', name: 'SAP SE', held: true,
  fetch_provider: 'yahoo', fetch_symbol: 'SAP.DE', currency: 'EUR', n_prices: 100,
  last_price_date: '2026-12-23', price_age_days: 1, sanity_status: 'ok', ...o,
})

describe('sourceIssues', () => {
  it('is empty for a healthy held row', () => {
    expect(sourceIssues(row())).toEqual([])
  })
  it('flags stale prices, missing currency, failed sanity check and missing ISIN', () => {
    const issues = sourceIssues(row({
      price_age_days: 30, currency: null, isin: null,
      sanity_status: 'minor_unit', sanity_message: 'stored price is 100× what you paid',
    }))
    expect(issues).toEqual(['prices 30 days old', 'no currency', 'stored price is 100× what you paid', 'no ISIN'])
  })
  it("doesn't nag about ISINs for crypto", () => {
    expect(sourceIssues(row({ symbol: 'BTC-EUR', isin: null }))).toEqual([])
  })
})

describe('TabSources', () => {
  it('lists held securities and counts the ones needing attention', async () => {
    server.use(http.get('/api/data-sources', () => HttpResponse.json([
      row(),
      row({ security_id: 2, symbol: 'UNVB.DE', name: null, isin: null, currency: null,
            last_price_date: null, price_age_days: null, n_prices: 0, sanity_status: 'no_prices' }),
      row({ security_id: 3, symbol: 'OLD', name: 'Sold Co', held: false }),
    ])))
    renderWithProviders(<TabSources />)
    expect(await screen.findByText('SAP SE')).toBeInTheDocument()
    expect(screen.getByText('UNVB.DE')).toBeInTheDocument()
    expect(screen.queryByText('Sold Co')).not.toBeInTheDocument()
    expect(screen.getByText('Needs attention (1)')).toBeInTheDocument()
  })
})

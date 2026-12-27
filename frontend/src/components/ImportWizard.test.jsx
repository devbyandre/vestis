import { describe, it, expect } from 'vitest'
import { screen, fireEvent, waitFor } from '@testing-library/react'
import { http, HttpResponse } from 'msw'
import { server } from '../test/mswServer'
import { renderWithProviders } from '../test/renderWithProviders'
import ImportWizard, { defaultSelection } from './ImportWizard'

const portfolios = [{ id: 1, name: 'Scalable Capital' }, { id: 5, name: 'Kid A' }]
const securities = [{ id: 70, symbol: 'EUNL.DE', name: 'iShares Core MSCI World' }, { id: 65, symbol: 'BRK-B', name: 'Berkshire' }]
const row = (o) => ({ line: 2, date: '2026-12-21', type: 'buy', quantity: 1, price: 100, fees: 0, warnings: [], flags: [],
  portfolio_id: 1, symbol: 'EUNL.DE', security_id: 70, isin: 'IE00B4L5Y983', ...o })

const PREVIEW = {
  kind: 'scalable_paste', label: 'Scalable Capital (copy & paste)',
  counts: { new: 1, duplicate: 1, possible_duplicate: 1, unresolved: 1 }, info: ['50 cash rows skipped'],
  profile: 'Scalable Capital → Scalable Capital', parser_config: { order_fee: 0.99 },
  routing: [{ security_id: 70, symbol: 'EUNL.DE', portfolio_id: 1, route: 'target' },
            { security_id: 74, symbol: 'IQQ0.DE', portfolio_id: 5, route: 'history' }],
  positions: [{ key: '1:70', portfolio_id: 1, security_id: 70, symbol: 'EUNL.DE', truncated_rows: 1, vestis_quantity: 455.9 }],
  rows: [
    row({ idx: 0, status: 'new', quantity: 2.47, flags: ['qty_truncated'] }),
    row({ idx: 1, status: 'duplicate', reason: 'already recorded on this day', date: '2026-11-19' }),
    row({ idx: 2, status: 'possible_duplicate', reason: 'similar buy on 2026-10-18', date: '2026-10-19' }),
    row({ idx: 3, status: 'unresolved', name: 'Berkshire Hathaway B', symbol: null, security_id: null, isin: null,
          candidates: [{ security_id: 65, symbol: 'BRK-B', name: 'Berkshire Hathaway Inc.', score: 0.67 }] }),
  ],
}

describe('defaultSelection', () => {
  it('selects new rows, plan replacements and date corrections, never duplicates', () => {
    const sel = defaultSelection([{ idx: 0, status: 'new' }, { idx: 1, status: 'replaces_plan' },
      { idx: 2, status: 'duplicate' }, { idx: 3, status: 'possible_duplicate' }, { idx: 4, status: 'unresolved' },
      { idx: 5, status: 'corrects_date' }])
    expect([...sel]).toEqual([0, 1, 5])
  })
})

describe('ImportWizard', () => {
  it('previews a Scalable paste, hides duplicates, and imports only the selected rows', async () => {
    let committed = null
    server.use(
      http.post('/api/import/preview', () => HttpResponse.json(PREVIEW)),
      http.post('/api/import/commit', async ({ request }) => {
        committed = await request.json()
        return HttpResponse.json({ ok: true, inserted: 1, replaced: 0, skipped: 0 })
      }),
    )
    renderWithProviders(<ImportWizard portfolios={portfolios} securities={securities} />)
    fireEvent.change(screen.getByLabelText('Source'), { target: { value: 'scalable_paste' } })
    fireEvent.change(screen.getByLabelText('Into portfolio'), { target: { value: '1' } })
    fireEvent.change(screen.getByPlaceholderText(/Montag/), { target: { value: 'Montag, 21 Dezember 2026\nSparplan' } })
    fireEvent.click(screen.getByText('Preview'))

    expect(await screen.findByText('Berkshire Hathaway B')).toBeInTheDocument()
    expect(screen.queryByText('2026-11-19')).not.toBeInTheDocument()          // duplicate hidden
    expect(screen.getByText(/Scalable cuts quantities/)).toBeInTheDocument()   // position check offered
    expect(screen.getByText(/Using saved settings/)).toBeInTheDocument()
    expect(screen.getByText('from history')).toBeInTheDocument()

    fireEvent.click(screen.getByText('Import 1 row'))
    await waitFor(() => expect(committed).not.toBeNull())
    expect(committed.kind).toBe('scalable_paste')
    expect(committed.rows.map(r => r.idx)).toEqual([0])
    expect(committed.portfolio_id).toBe(1)                                    // settings remembered
    expect(committed.routing).toHaveLength(2)
  })
})

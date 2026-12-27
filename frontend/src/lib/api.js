import axios from 'axios'

const BASE = '/api'

export const api = axios.create({ baseURL: BASE, timeout: 30000 })

// Show the server's reason (FastAPI "detail") instead of "Request failed with status code 422".
api.interceptors.response.use(r => r, err => {
  const detail = err.response?.data?.detail
  if (typeof detail === 'string') err.message = detail
  else if (Array.isArray(detail)) err.message = detail.map(d => `${(d.loc || []).slice(1).join('.') || 'request'}: ${d.msg}`).join('; ')
  return Promise.reject(err)
})

// ── Person scope ─────────────────────────────────────────────────────────────
// When a person is selected (see lib/person.jsx), every GET that doesn't name
// its portfolios gets that person's portfolio ids — so "All" in any tab means
// "all of this person's portfolios". null = household view, no filter.
let portfolioScope = null
export const setPortfolioScope = (ids) => { portfolioScope = ids }
export const getPortfolioScope = () => portfolioScope

api.interceptors.request.use(config => {
  if (portfolioScope && (config.method || 'get') === 'get' && !config.unscoped) {
    const given = config.params?.portfolio_ids
    if (given === undefined || given === null || given === '') {
      // an empty scope must still filter: -1 matches nothing
      config.params = { ...(config.params || {}), portfolio_ids: portfolioScope.length ? portfolioScope.join(',') : '-1' }
    }
  }
  return config
})

// ── Generic helpers ──────────────────────────────────────────────────────────

const get = (url, params) => api.get(url, { params }).then(r => r.data)
const post = (url, data) => api.post(url, data).then(r => r.data)
const put = (url, data) => api.put(url, data).then(r => r.data)
const del = (url, data) => api.delete(url, { data }).then(r => r.data)

// ── Portfolios ────────────────────────────────────────────────────────────────
export const portfolioApi = {
  list: () => get('/portfolios'),
  // every portfolio regardless of the selected person (switcher, routing, transfers)
  listAll: () => api.get('/portfolios', { unscoped: true }).then(r => r.data),
  create: (name, person_id) => post('/portfolios', { name, person_id }),
  setPerson: (id, person_id) => put(`/portfolios/${id}/person`, { person_id }),
  rename: (old_name, new_name) => put('/portfolios/rename', { old_name, new_name }),
  delete: (name, reassign_to) => del('/portfolios', { name, reassign_to }),
}

// ── Securities ────────────────────────────────────────────────────────────────
export const securitiesApi = {
  list: () => get('/securities'),
  all: () => get('/securities/all'),
  symbols: () => get('/securities/symbols'),
  get: (symbol) => get(`/securities/${symbol}`),
  getBasic: (symbol) => get(`/securities/${symbol}/basic`),
  latestPrice: (symbol) => get(`/securities/${symbol}/price/latest`),
  priceSeries: (symbol, start, end) => get(`/securities/${symbol}/price/series`, { start, end }),
}

// ── Holdings ──────────────────────────────────────────────────────────────────
export const holdingsApi = {
  snapshot: (portfolio_ids, aggregate = true) =>
    get('/holdings/snapshot', {
      portfolio_ids: portfolio_ids?.join(','),
      aggregate,
    }),
  timeseries: (opts = {}) =>
    get('/holdings/timeseries', {
      portfolio_ids: opts.portfolio_ids?.join(','),
      sectors: opts.sectors?.join(','),
      security_types: opts.security_types?.join(','),
      aggregate: opts.aggregate ?? true,
    }),
  riskTimeseries: (portfolio_ids) =>
    get('/holdings/risk-timeseries', { portfolio_ids: portfolio_ids?.join(',') }),
  metrics: (portfolio_ids) =>
    get('/holdings/metrics', { portfolio_ids: portfolio_ids?.join(',') }),
  performance: (portfolio_ids) =>
    get('/holdings/performance', { portfolio_ids: portfolio_ids?.join(',') }),
}

// ── Transactions ──────────────────────────────────────────────────────────────
export const transactionsApi = {
  list: (portfolio_ids) =>
    get('/transactions', { portfolio_ids: portfolio_ids?.join(',') }),
  summary: (portfolio_ids) =>
    get('/transactions/summary', { portfolio_ids: portfolio_ids?.join(',') }),
  add: (tx) => post('/transactions', tx),
  edit: (tx_id, tx) => put(`/transactions/${tx_id}`, tx),
  delete: (tx_id) => del(`/transactions/${tx_id}`),
  addSplit: (split) => post('/transactions/split', split),
}

// ── Analytics ─────────────────────────────────────────────────────────────────
export const analyticsApi = {
  capitalGains: (portfolio_ids, year) =>
    get('/analytics/capital-gains', { portfolio_ids: portfolio_ids?.join(','), year }),
  dividends: (portfolio_ids, year) =>
    get('/analytics/dividends', { portfolio_ids: portfolio_ids?.join(','), year }),
  rebalancing: (portfolio_ids) =>
    get('/analytics/rebalancing', { portfolio_ids: portfolio_ids?.join(',') }),
  indicators: (symbol, opts = {}) =>
    get(`/analytics/indicators/${symbol}`, opts),
  revenuesSummary: (portfolio_ids, year) =>
    get('/analytics/revenues-summary', { portfolio_ids: portfolio_ids?.join(','), year }),
  crossovers: (symbol, short, long_) =>
    get(`/analytics/crossovers/${symbol}`, { short, long_ }),
  localExtrema: (symbol, lookback_days) =>
    get(`/analytics/local-extrema/${symbol}`, { lookback_days }),
}

// ── Watchlist ─────────────────────────────────────────────────────────────────
export const watchlistApi = {
  list: () => get('/watchlist'),
  symbols: () => get('/watchlist/symbols'),
  add: (symbol, name, isin) => post('/watchlist', { symbol, name, isin }),
  remove: (symbol) => del('/watchlist', { symbol }),
}

// ── News ──────────────────────────────────────────────────────────────────────
export const newsApi = {
  feed: ({ scope = 'all', symbol, days = 7 } = {}) => get('/news', { scope, symbol: symbol || undefined, days }),
  refresh: (symbol) => post('/news/refresh', symbol ? { symbol } : {}),
}

// ── Alerts ────────────────────────────────────────────────────────────────────
export const alertsApi = {
  list: (active_only = false) => get('/alerts', { active_only }),
  history: (limit = 200) => get('/alerts/history', { limit }),
  create: (alert) => post('/alerts', alert),
  edit: (id, data) => put(`/alerts/${id}`, data),
  delete: (id) => del(`/alerts/${id}`),
  rules: () => get('/alerts/rules'),
  updateRules: (rules) => put('/alerts/rules', { rules }),
}

// ── Planning ──────────────────────────────────────────────────────────────────
export const planningApi = {
  kpis: (portfolio_ids) =>
    get('/planning/kpis', { portfolio_ids: portfolio_ids?.join(',') }),
  taxonomy: () => get('/planning/taxonomy'),
  taxSales: (portfolio_ids, target_amount) =>
    get('/planning/tax-sales', { portfolio_ids: portfolio_ids?.join(','), target_amount: target_amount || undefined }),
  portfolioSymbols: (portfolio_ids) =>
    get('/planning/portfolio-symbols', { portfolio_ids: portfolio_ids?.join(',') }),
  rebalancing: (portfolio_ids, retirement_year) =>
    get('/analytics/rebalancing', { portfolio_ids: portfolio_ids?.join(','), retirement_year }),
  allocationOverTime: (portfolio_ids, group_by = 'security_type') =>
    get('/planning/allocation-over-time', { portfolio_ids: portfolio_ids?.join(','), group_by }),
  allocationOverTimeAll: (portfolio_ids) =>
    get('/planning/allocation-over-time-all', { portfolio_ids: portfolio_ids?.join(',') }),
  riskBreakdown: (portfolio_ids, current_only, types) =>
    get('/planning/risk-breakdown', { portfolio_ids: portfolio_ids?.join(','), current_only, types: types?.length ? types.join(',') : undefined }),
  riskOverTime: (portfolio_ids, aggregate = true) =>
    get('/planning/risk-over-time', { portfolio_ids: portfolio_ids?.join(','), aggregate }),
}

// ── Settings ──────────────────────────────────────────────────────────────────
export const settingsApi = {
  get: () => get('/settings'),
  update: (settings) => put('/settings', { settings }),
  telegramTest: () => post('/settings/telegram-test'),
}

// ── Price sources ────────────────────────────────────────────────────────────
export const dataSourcesApi = {
  list: () => get('/data-sources'),
  // Probes Yahoo + OpenFIGI for every candidate listing — can take a minute.
  candidates: (securityId, isin) =>
    api.get(`/data-sources/${securityId}/candidates`, { params: { isin: isin || undefined }, timeout: 180000 })
      .then(r => r.data),
  set: (securityId, body) => put(`/data-sources/${securityId}`, body),
  reset: (securityId) => del(`/data-sources/${securityId}`),
  setIsin: (securityId, isin) => put(`/data-sources/${securityId}/isin`, { isin }),
}

// ── Savings plans ────────────────────────────────────────────────────────────
export const recurringApi = {
  list: () => get('/recurring'),
  create: (plan) => post('/recurring', plan),
  update: (id, fields) => put(`/recurring/${id}`, fields),
  delete: (id) => del(`/recurring/${id}`),
  bookNow: () => post('/recurring/book'),
}

// ── Batch import ─────────────────────────────────────────────────────────────
// Files go as base64 inside JSON (small broker exports; no multipart needed).
export const fileToBase64 = (file) => new Promise((resolve, reject) => {
  const r = new FileReader()
  r.onload = () => resolve(String(r.result).split(',')[1] || '')
  r.onerror = () => reject(r.error)
  r.readAsDataURL(file)
})

export const importApi = {
  sources: () => get('/import/sources'),
  profiles: () => get('/import/profiles'),
  saveProfile: (profile) => put('/import/profiles', profile),
  deleteProfile: (id) => del(`/import/profiles/${id}`),
  suggestMapping: (file) => post('/import/suggest-mapping', file),
  preview: (body) => api.post('/import/preview', body, { timeout: 120000 }).then(r => r.data),
  // portfolio_id/parser_config/routing → the settings are remembered for this source + portfolio
  commit: (kind, rows, remember = {}) =>
    api.post('/import/commit', { kind, rows, ...remember }, { timeout: 120000 }).then(r => r.data),
  remember: (body) => post('/import/remember', body),
  createSecurity: (symbol, isin) => post('/import/security', { symbol, isin }),
  templateUrl: '/api/import/template',
}

// ── People ───────────────────────────────────────────────────────────────────
export const peopleApi = {
  list: () => api.get('/people', { unscoped: true }).then(r => r.data),
  create: (name, tax_allowance) => post('/people', { name, tax_allowance }),
  update: (id, fields) => put(`/people/${id}`, fields),
  delete: (id) => del(`/people/${id}`),
}

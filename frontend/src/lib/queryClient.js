import { QueryClient } from '@tanstack/react-query'

export const queryClient = new QueryClient({
  defaultOptions: {
    queries: {
      staleTime: 5 * 60 * 1000,      // 5 min — data considered fresh
      gcTime: 30 * 60 * 1000,         // 30 min — keep in cache
      retry: 1,
      refetchOnWindowFocus: false,
    },
    mutations: {
      onError: (err) => {
        console.error('Mutation error:', err)
      },
    },
  },
})

// Structured query keys — invalidate by scope
export const qk = {
  portfolios: () => ['portfolios'],
  portfoliosAll: () => ['portfolios-all'],
  people: () => ['people'],
  securities: () => ['securities'],
  security: (symbol) => ['securities', symbol],
  snapshot: (ids) => ['holdings', 'snapshot', ids],
  timeseries: (opts) => ['holdings', 'timeseries', opts],
  riskTs: (ids) => ['holdings', 'risk', ids],
  transactions: (ids) => ['transactions', ids],
  txSummary: (ids) => ['transactions', 'summary', ids],
  holdingsMetrics: (ids) => ['holdings', 'metrics', ids],
  holdingsPerformance: (ids) => ['holdings', 'performance', ids],
  revenuesSummary: (ids, year) => ['analytics', 'revenues-summary', ids, year],
  rebalancing: (ids, ry) => ['planning', 'rebalancing', ids, ry],
  allocationOverTime: (ids, groupBy = 'security_type') => ['planning', 'allocation-over-time', ids, groupBy],
  allocationOverTimeAll: (ids) => ['planning', 'allocation-over-time-all', ids],
  riskOverTime: (ids, aggregate = true) => ['planning', 'risk-over-time', ids, aggregate],
  riskBreakdown: (ids, currentOnly, types) => ['planning', 'risk-breakdown', ids, currentOnly, types],
  taxonomy: () => ['planning', 'taxonomy'],
  capitalGains: (ids, year) => ['analytics', 'capital-gains', ids, year],
  dividends: (ids, year) => ['analytics', 'dividends', ids, year],
  indicators: (symbol, opts) => ['analytics', 'indicators', symbol, opts],
  watchlist: () => ['watchlist'],
  news: (scope, days, symbol) => ['news', scope, days, symbol],
  alerts: () => ['alerts'],
  alertHistory: () => ['alerts', 'history'],
  alertRules: () => ['alerts', 'rules'],
  kpis: (ids) => ['planning', 'kpis', ids],
  taxSales: (ids, target) => ['planning', 'tax-sales', ids, target],
  settings: () => ['settings'],
  dataSources: () => ['data-sources'],
  recurring: () => ['recurring'],
  importProfiles: () => ['import', 'profiles'],
  listingCandidates: (id, isin) => ['data-sources', 'candidates', id, isin],
}

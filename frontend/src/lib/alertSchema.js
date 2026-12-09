// Per-type alert definitions: drive the form fields, defaults, validation and
// the human-readable description. Param names match app/middleware/alerts.py.
// `scale` converts a displayed value to the stored one (mos: 25 % -> 0.25).

const DIRECTION_PRICE = [['above', 'rises above'], ['below', 'falls below']]

export const ALERT_SCHEMAS = {
  price: {
    label: 'Price',
    help: 'Fires when the price crosses the threshold, and again after it has crossed back. In the listing currency, exchange-rate moves alone can’t trigger it; "% vs my average cost" follows your position (e.g. 20 or -10).',
    fields: [
      { key: 'basis', label: 'Compare', type: 'select', default: 'eur',
        options: [['eur', 'EUR price'], ['native', 'Price in listing currency'], ['cost', '% vs my average cost']] },
      { key: 'direction', label: 'Alert when price', type: 'select', options: DIRECTION_PRICE, default: 'above' },
      { key: 'threshold', type: 'number', step: 'any', required: true,
        label: v => v.basis === 'cost' ? '% vs average cost' : v.basis === 'native' ? 'Price (listing currency)' : 'Price (EUR)' },
    ],
    describe: p => {
      if (p.mode === 'relative') return `Price ${(p.threshold * 100).toFixed(1)}% vs. last price (automatic)`
      const verb = p.direction === 'below' ? 'falls below' : 'rises above'
      if (p.basis === 'cost') return `Price ${verb} ${p.threshold ?? '?'}% vs your average cost`
      return `Price ${verb} ${p.threshold ?? '?'}${p.basis === 'native' ? ' (listing currency)' : ''}`
    },
  },
  rsi: {
    label: 'RSI',
    help: 'Daily RSI(14). Entering a zone fires once until RSI has left it by 5 points. "Back above / below" fires on the turn instead — after oversold or overbought — rather than while a stock may still be falling.',
    fields: [
      { key: 'direction', label: 'Zone', type: 'select', default: 'above',
        options: [['above', 'Overbought — RSI rises above'], ['below', 'Oversold — RSI falls below'],
                  ['recover', 'Rebound — RSI back above (after oversold)'], ['fade', 'Fade — RSI back below (after overbought)']] },
      { key: 'threshold', label: 'RSI level', type: 'number', min: 1, max: 99, default: 70, required: true },
    ],
    describe: p => {
      const lvl = p.threshold ?? (['below', 'recover'].includes(p.direction) ? 30 : 70)
      return {
        below: `RSI falls below ${lvl}`, recover: `RSI back above ${lvl} after oversold`,
        fade: `RSI back below ${lvl} after overbought`,
      }[p.direction] || `RSI rises above ${lvl}`
    },
  },
  ma_crossover: {
    label: 'Moving-average cross',
    help: 'Golden cross: fast average crosses above the slow one. Death cross: the reverse. Needs a 0.5 % gap to count.',
    fields: [
      { key: 'crossover_type', label: 'Cross', type: 'select', default: 'golden',
        options: [['golden', 'Golden cross (bullish)'], ['death', 'Death cross (bearish)']] },
      { key: 'short', label: 'Fast average (days)', type: 'number', min: 2, default: 50, required: true },
      { key: 'long', label: 'Slow average (days)', type: 'number', min: 3, default: 200, required: true },
      { key: 'ma_type', label: 'Average', type: 'select', default: 'SMA', options: [['SMA', 'Simple (SMA)'], ['EMA', 'Exponential (EMA)']] },
    ],
    validate: p => (Number(p.short) >= Number(p.long) ? 'Fast average must be shorter than the slow average' : null),
    describe: p => {
      const t = p.ma_type === 'EMA' ? 'EMA' : 'SMA'
      return `${p.crossover_type === 'death' ? 'Death' : 'Golden'} cross ${t}${p.short ?? 50}/${t}${p.long ?? 200}`
    },
  },
  '52w': {
    label: '52-week high / low',
    help: 'Fires on the first new 52-week extreme after a quiet spell, so a stock in a trend doesn’t alert on every new high. 0 quiet days = every new extreme.',
    fields: [
      { key: 'type', label: 'Extreme', type: 'select', default: 'high', options: [['high', 'New 52-week high'], ['low', 'New 52-week low']] },
      { key: 'quiet_days', label: 'After (trading days without one)', type: 'number', min: 0, max: 250, default: 20, required: true },
    ],
    describe: p => `New 52-week ${p.type === 'low' ? 'low' : 'high'}${Number(p.quiet_days ?? 20) > 0 ? ` (first in ${p.quiet_days ?? 20} days)` : ''}`,
  },
  volume_spike: {
    label: 'Volume spike',
    help: 'Fires when the latest day’s volume is a multiple of the recent average. Heavy volume on a down day is the more telling signal.',
    fields: [
      { key: 'direction', label: 'On', type: 'select', default: 'any', options: [['any', 'Any day'], ['down', 'Down days only'], ['up', 'Up days only']] },
      { key: 'multiplier', label: 'Times the average', type: 'number', step: 'any', min: 1.1, default: 2, required: true },
      { key: 'lookback', label: 'Average over (days)', type: 'number', min: 5, max: 250, default: 20, required: true },
    ],
    describe: p => `Volume ≥ ${p.multiplier ?? 2}× the ${p.lookback ?? 20}-day average${{ down: ' on a down day', up: ' on an up day' }[p.direction] || ''}`,
  },
  pct_change: {
    label: 'Price move (%)',
    help: 'Fires when the close moved by at least this much over N trading days (once per day).',
    fields: [
      { key: 'direction', label: 'Direction', type: 'select', default: 'down', options: [['down', 'Drop'], ['up', 'Rise']] },
      { key: 'pct', label: 'Move of at least (%)', type: 'number', step: 'any', min: 0.1, max: 100, default: 5, required: true },
      { key: 'days', label: 'Over (trading days)', type: 'number', min: 1, max: 60, default: 1, required: true },
      { key: 'relative_to', label: 'Measured', type: 'select', default: 'none',
        options: [['none', 'As is'], ['market', 'On top of the market']] },
    ],
    describe: p => {
      const d = Number(p.days || 1)
      const vs = p.relative_to === 'market' ? ' beyond the market' : ''
      return `${p.direction === 'up' ? 'Rise' : 'Drop'} of ≥${p.pct ?? 5}%${vs} over ${d} trading day${d > 1 ? 's' : ''}`
    },
  },
  earnings_soon: {
    label: 'Earnings coming up',
    help: 'Fires once per earnings date, N days ahead (0 = on the day).',
    fields: [{ key: 'days', label: 'Days ahead', type: 'number', min: 0, max: 60, default: 3, required: true }],
    describe: p => `Earnings within ${p.days ?? 3} days`,
  },
  dividend_soon: {
    label: 'Ex-dividend date',
    help: 'Fires N days before the ex-dividend date (hold through the day before to receive the dividend), with the expected amount. Dates come from Yahoo once announced.',
    fields: [{ key: 'days', label: 'Days ahead', type: 'number', min: 0, max: 30, default: 2, required: true }],
    describe: p => `Ex-dividend within ${p.days ?? 2} days`,
  },
  mos: {
    label: 'Margin of safety',
    help: 'Fires when the price is this far below the estimated fair value; re-arms 5 points lower.',
    fields: [{ key: 'threshold_pct', label: 'Margin of safety (%)', type: 'number', step: 'any', min: 1, max: 100,
               default: 25, scale: 0.01, required: true }],
    describe: p => `Margin of safety ≥ ${Math.round((p.threshold_pct ?? 0.25) * 100)}%`,
  },
  unusual_move: {
    label: 'Unusual move',
    help: 'Fires when the day’s move is a multiple of this stock’s usual daily move, measured on top of what the market did (once per day).',
    fields: [
      { key: 'direction', label: 'Direction', type: 'select', default: 'down',
        options: [['down', 'Drop'], ['up', 'Rise'], ['both', 'Either way']] },
      { key: 'k', label: 'Times its usual daily move', type: 'number', step: 'any', min: 1, max: 10, default: 3, required: true },
    ],
    describe: p => `${{ up: 'Rise', both: 'Move' }[p.direction] || 'Drop'} beyond ${p.k ?? 3}× its usual daily move`,
  },
  decline_streak: {
    label: 'Losing streak',
    help: 'Fires when the close fell N days in a row and the total drop is at least this much (and large for this stock).',
    fields: [
      { key: 'days', label: 'Lower closes in a row', type: 'number', min: 2, max: 30, default: 5, required: true },
      { key: 'pct', label: 'Total drop of at least (%)', type: 'number', step: 'any', min: 0.1, max: 100, default: 10, required: true },
    ],
    describe: p => `${p.days ?? 5}+ lower closes in a row, ≥${p.pct ?? 10}% in total`,
  },
  peak_break: {
    label: 'Gain protection',
    help: 'A trailing stop that follows volatility: fires when the close falls this many average daily ranges (and at least this far) below its recent peak, while that peak was a gain over your cost. Again only after a peak 10 % higher.',
    fields: [
      { key: 'mult', label: 'Average daily ranges below peak', type: 'number', step: 'any', min: 0.5, max: 20, default: 3, required: true },
      { key: 'min_drawdown', label: 'And at least (% below peak)', type: 'number', step: 'any', min: 0, max: 90, default: 15, required: true },
      { key: 'lookback', label: 'Peak within (trading days)', type: 'number', min: 20, max: 500, default: 120, required: true },
    ],
    describe: p => `Falls ${p.mult ?? 3}× its daily range and ≥${p.min_drawdown ?? 15}% below the ${p.lookback ?? 120}-day peak`,
  },
  breakeven: {
    label: 'Back to break-even',
    help: 'For a position under water: fires when the price gets back to your average cost after having been this far below it.',
    fields: [
      { key: 'depth', label: 'After being under water by (%)', type: 'number', step: 'any', min: 1, max: 99, default: 10, required: true },
    ],
    describe: p => `Back at average cost after being ${p.depth ?? 10}% under water`,
  },
  buy_setup: {
    label: 'Buy setup',
    help: 'Fires when several buy conditions hold at once: margin of safety, RSI rebound from oversold, a pullback within an uptrend, a 50/200 golden cross.',
    fields: [
      { key: 'min_conditions', label: 'Conditions needed', type: 'number', min: 1, max: 4, default: 2, required: true },
      { key: 'mos_min', label: 'Margin of safety from (%)', type: 'number', step: 'any', min: 1, max: 100, default: 25, required: true },
      { key: 'pullback', label: 'Pullback from 52w high (%)', type: 'number', step: 'any', min: 1, max: 90, default: 15, required: true },
    ],
    describe: p => `${p.min_conditions ?? 2}+ buy conditions at once`,
  },
}

export const ALERT_TYPES = Object.keys(ALERT_SCHEMAS)

// Automatic relative-price alerts store fractions the form can't represent.
export const isEditable = a => !!ALERT_SCHEMAS[a.alert_type] && !String(a.params).includes('"relative"')

const parse = p => {
  if (!p) return {}
  if (typeof p === 'object') return p
  try { return JSON.parse(p) } catch { return {} }
}

const round = x => Math.round(x * 1e8) / 1e8

// Stored params -> form strings (applies defaults for missing keys)
export function toFormValues(type, params) {
  const p = parse(params)
  const out = {}
  for (const f of ALERT_SCHEMAS[type]?.fields ?? []) {
    const stored = p[f.key]
    const v = stored != null ? (f.scale ? round(Number(stored) / f.scale) : stored) : (f.default ?? '')
    out[f.key] = String(v)
  }
  return out
}

// Form strings -> params to send. Keys the form doesn't know (mode,
// rearm_gap, ...) are carried over from `base` so editing never drops them.
export function toParams(type, values, base = {}) {
  const out = { ...parse(base) }
  for (const f of ALERT_SCHEMAS[type].fields) {
    const raw = values[f.key]
    out[f.key] = f.type === 'number' ? round(Number(raw) * (f.scale ?? 1)) : raw
  }
  return out
}

// Returns an error message, or null when the values are valid.
// Labels may depend on other values (price: EUR / listing currency / % vs cost)
export const fieldLabel = (f, values) => (typeof f.label === 'function' ? f.label(values) : f.label)

export function validateForm(type, values) {
  const schema = ALERT_SCHEMAS[type]
  for (const f of schema.fields) {
    if (f.type !== 'number') continue
    const label = fieldLabel(f, values)
    const raw = values[f.key]
    if (raw === '' || raw == null) return `${label} is required`
    const n = Number(raw)
    if (!Number.isFinite(n)) return `${label} must be a number`
    if (f.min != null && n < f.min) return `${label} must be at least ${f.min}`
    if (f.max != null && n > f.max) return `${label} must be at most ${f.max}`
  }
  return schema.validate?.(values) ?? null
}

export function describeAlert(type, params) {
  const schema = ALERT_SCHEMAS[type]
  if (!schema) return type
  return schema.describe(parse(params))
}

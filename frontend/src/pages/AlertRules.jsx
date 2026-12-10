// AlertRules.jsx — automatic alert rules: one card per rule with its switch,
// its settings and the securities it currently covers (click one to mute it there).
import { useState } from 'react'
import { useQuery, useMutation, useQueryClient } from '@tanstack/react-query'
import toast from 'react-hot-toast'
import { clsx } from 'clsx'
import { alertsApi } from '../lib/api'
import { qk } from '../lib/queryClient'
import { LoadingOverlay, ErrorMsg, Input } from '../components/ui'
import { secLabel } from '../lib/utils'

const errMsg = e => e.response?.data?.detail || e.message

export const RULE_UI = {
  unusual_move: {
    title: 'Unusual drop', group: 'sell',
    text: 'A holding falls far more than it usually does, on top of what the market did. Small positions are skipped. The message carries the news that may explain it.',
    fields: [['k', 'Times its usual daily move'], ['min_impact_pct', 'Min. impact (% of portfolio)']],
  },
  decline_streak: {
    title: 'Losing streak', group: 'sell',
    text: 'Lower closes several days in a row that add up to a real drop for this stock.',
    fields: [['days', 'Lower closes in a row'], ['pct', 'Total drop of at least (%)']],
  },
  peak_break: {
    title: 'Gain protection', group: 'sell',
    text: 'A trailing stop that follows volatility: the close falls several average daily ranges below its recent peak, while that peak was a gain over your cost. Again only after a peak 10 % higher.',
    fields: [['mult', 'Average daily ranges below peak'], ['min_drawdown', 'And at least (% below peak)'],
             ['min_gain', 'Peak at least (% over cost)']],
  },
  breakeven: {
    title: 'Back to break-even', group: 'exit',
    text: 'A position that was under water gets back to your average cost: a chance to get out without a loss.',
    fields: [['depth', 'After being under water by (%)']],
  },
  buy_setup: {
    title: 'Buy setup', group: 'buy',
    text: 'Several buy conditions at once: margin of safety, RSI rebound from oversold, a pullback within an uptrend, a 50/200 golden cross. On the watchlist and — to add to or rebuy — on holdings.',
    fields: [['min_conditions', 'Conditions needed'], ['mos_min', 'Margin of safety from (%)'], ['pullback', 'Pullback from 52w high (%)']],
    switches: [['watchlist', 'Watchlist'], ['holdings', 'Holdings (add / rebuy)']],
  },
  earnings_soon: {
    title: 'Earnings', group: 'event',
    text: 'A reminder before a company reports — for holdings and the watchlist. The daily digest also lists earnings and dividend dates of the next days.',
    fields: [['days', 'Days ahead (0 = on the day)']],
    switches: [['holdings', 'Holdings'], ['watchlist', 'Watchlist']],
  },
  dividend_soon: {
    title: 'Ex-dividend date', group: 'event',
    text: 'Before the ex-dividend date of a holding, with the expected amount: selling before it forgoes the dividend. Dates come from Yahoo once announced.',
    fields: [['days', 'Days ahead (0 = on the day)']],
  },
  market_day: {
    title: 'Market-wide day', group: 'market',
    text: 'One message when most holdings move together, instead of one per holding. Single-holding alerts then only come for stocks that moved unusually even for that day.',
    fields: [['breadth', 'Holdings moving together (%)'], ['min_move', 'Median move of at least (%)']],
  },
}

const GROUPS = [['sell', 'Sell / risk'], ['exit', 'Exit'], ['buy', 'Buy'], ['event', 'Events'], ['market', 'Market']]

const parse = s => { try { return typeof s === 'string' ? JSON.parse(s) : (s || {}) } catch { return {} } }

// An automatic alert switched off by the system (position sold, rule off) is not shown;
// one switched off by you is shown as muted.
const covered = (alerts, type) => alerts
  .filter(a => a.auto_managed && a.alert_type === type && (a.active || !parse(a.state).auto_off))
  .sort((a, b) => secLabel(a.security_name, a.symbol).localeCompare(secLabel(b.security_name, b.symbol)))

function RuleCard({ type, values, onChange, rows, onToggle }) {
  const ui = RULE_UI[type]
  const set = (k, v) => onChange({ ...values, [k]: v })
  return (
    <div className={clsx('card space-y-3', !values.enabled && 'opacity-60')}>
      <label className="flex items-center gap-2 cursor-pointer">
        <input type="checkbox" checked={!!values.enabled} onChange={e => set('enabled', e.target.checked)}
          className="rounded border-surface-3 bg-surface-2" aria-label={`${ui.title} enabled`} />
        <span className="font-medium text-sm text-gray-200">{ui.title}</span>
      </label>
      <p className="text-xs text-gray-500">{ui.text}</p>
      <div className="grid grid-cols-2 gap-3">
        {ui.fields.map(([k, label]) => (
          <Input key={k} label={label} type="number" step="any" value={values[k] ?? ''} onChange={v => set(k, v)} />
        ))}
      </div>
      <div className="flex flex-wrap gap-4 text-xs text-gray-400">
        {(ui.switches || []).map(([k, label]) => (
          <label key={k} className="flex items-center gap-1.5 cursor-pointer">
            <input type="checkbox" checked={values[k] !== false} onChange={e => set(k, e.target.checked)}
              className="rounded border-surface-3 bg-surface-2" /> {label}
          </label>
        ))}
        {type !== 'market_day' && (
          <label className="flex items-center gap-1.5 cursor-pointer" title="Off: collected in the daily digest instead">
            <input type="checkbox" checked={values.push !== false} onChange={e => set('push', e.target.checked)}
              className="rounded border-surface-3 bg-surface-2" aria-label={`${ui.title} push`} /> Push right away
          </label>
        )}
      </div>
      {rows && rows.length > 0 && (
        <div className="flex flex-wrap gap-1">
          {rows.map(r => (
            <button key={r.id} onClick={() => onToggle(r)}
              title={r.active ? 'Click to mute this rule for this security' : 'Muted — click to switch back on'}
              className={clsx('badge text-xs cursor-pointer', r.active ? 'badge-green' : 'bg-surface-3 text-gray-600 line-through')}>
              {secLabel(r.security_name, r.symbol)}
            </button>
          ))}
        </div>
      )}
    </div>
  )
}

function RulesForm({ initial, alerts }) {
  const qc = useQueryClient()
  const [form, setForm] = useState(initial)
  const saveMut = useMutation({
    mutationFn: alertsApi.updateRules,
    onSuccess: () => { qc.invalidateQueries({ queryKey: qk.alerts() }); toast.success('Rules saved') },
    onError: e => toast.error(errMsg(e)),
  })
  const toggleMut = useMutation({
    mutationFn: ({ id, active }) => alertsApi.edit(id, { active }),
    onSuccess: () => qc.invalidateQueries({ queryKey: qk.alerts() }),
  })
  const retired = alerts.filter(a => a.auto_managed && !RULE_UI[a.alert_type] && a.alert_type !== 'split_pending')

  return (
    <div className="space-y-4">
      <p className="text-xs text-gray-500">
        Vestis sets these up by itself for your holdings and watchlist. Each fires once per event and tells you why;
        what fires for one security on one run comes as one message with the news that may explain it.
        Manual alerts are under <span className="text-gray-300">My alerts</span>.
      </p>
      {GROUPS.map(([group, label]) => {
        const types = Object.keys(RULE_UI).filter(t => RULE_UI[t].group === group && form[t])
        if (!types.length) return null
        return (
          <div key={group} className="space-y-2">
            <h3 className="text-xs uppercase tracking-wide text-gray-500">{label}</h3>
            <div className="grid grid-cols-1 lg:grid-cols-2 gap-3">
              {types.map(t => (
                <RuleCard key={t} type={t} values={form[t]} onChange={v => setForm(f => ({ ...f, [t]: v }))}
                  rows={t === 'market_day' ? null : covered(alerts, t)}
                  onToggle={r => toggleMut.mutate({ id: r.id, active: !r.active })} />
              ))}
            </div>
          </div>
        )
      })}
      <div className="flex items-center justify-between">
        <span className="text-xs text-gray-600">
          {retired.length > 0 && `${retired.length} older automatic alerts were retired; their history is kept.`}
        </span>
        <button className="btn-primary" disabled={saveMut.isPending} onClick={() => saveMut.mutate(form)}>Save rules</button>
      </div>
    </div>
  )
}

export default function AlertRules({ alerts }) {
  const { data, isLoading, error } = useQuery({ queryKey: qk.alertRules(), queryFn: alertsApi.rules })
  if (isLoading) return <LoadingOverlay />
  if (error) return <ErrorMsg error={error} />
  return <RulesForm initial={data.rules} alerts={alerts} />
}

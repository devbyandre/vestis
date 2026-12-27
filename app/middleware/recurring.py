"""
Savings plans: book each due execution as a buy at that day's closing price.

A plan invests `budget` EUR (minus `fees`) every month/quarter/year on the
day of month of its start_date. The execution day is the first trading day
with a stored price on or after the scheduled day — weekends and exchange
holidays roll forward the way brokers execute them. An execution is booked
once prices for that day exist; until then it simply waits for a later run.

Booked rows carry external_ref "plan:<id>:<scheduled date>", so re-running
never double-books, and a broker import can later replace the estimate
(closing price) with the actual execution.
"""
import logging
from typing import List, Optional

import pandas as pd

import db_utils as db
from .transactions import add_transaction

FREQUENCIES = {"monthly": 1, "quarterly": 3, "yearly": 12}


class PlanError(ValueError):
    pass


def _ref(plan_id: int, scheduled: str) -> str:
    return f"plan:{plan_id}:{scheduled}"


def scheduled_dates(start_date: str, frequency: str, until: str,
                    end_date: Optional[str] = None) -> List[str]:
    """Scheduled days from start_date up to until (inclusive), same day of month
    each period (clamped to month end: a plan on the 31st runs on Feb 28)."""
    step = FREQUENCIES[frequency]
    start = pd.Timestamp(start_date)
    last = min(pd.Timestamp(until), pd.Timestamp(end_date)) if end_date else pd.Timestamp(until)
    out, i = [], 0
    while True:
        month = start + pd.DateOffset(months=i * step)   # DateOffset clamps day to month end
        if month > last:
            return out
        out.append(month.strftime("%Y-%m-%d"))
        i += 1


def validate_plan(budget: float, fees: float, frequency: str, start_date: str,
                  end_date: Optional[str]) -> None:
    if frequency not in FREQUENCIES:
        raise PlanError(f"frequency must be one of {', '.join(FREQUENCIES)}")
    if budget is None or budget <= 0:
        raise PlanError("budget must be positive")
    if fees is None or fees < 0 or fees >= budget:
        raise PlanError("fees must be ≥ 0 and smaller than the budget")
    try:
        start = pd.Timestamp(start_date)
    except Exception:
        raise PlanError(f"invalid start date '{start_date}'")
    if end_date and pd.Timestamp(end_date) < start:
        raise PlanError("end date is before the start date")


def list_plans() -> pd.DataFrame:
    df = db.list_recurring()
    if df.empty:
        return df
    today = pd.Timestamp.utcnow().tz_localize(None).normalize()
    booked = db.get_external_refs("plan:")
    nxt, n_booked = [], []
    for r in df.itertuples(index=False):
        horizon = max(today, pd.Timestamp(r.start_date)) + pd.DateOffset(years=1)
        dates = scheduled_dates(r.start_date, r.frequency, horizon.strftime("%Y-%m-%d"), r.end_date)
        n_booked.append(sum(1 for d in dates if _ref(r.id, d) in booked))
        upcoming = [d for d in dates if _ref(r.id, d) not in booked]
        nxt.append(upcoming[0] if upcoming and r.active else None)
    return df.assign(next_execution=nxt, executions_booked=n_booked)


def create_plan(portfolio_id: int, symbol: str, budget: float, start_date: str,
                frequency: str = "monthly", fees: float = 0.0, end_date: Optional[str] = None,
                note: Optional[str] = None, backfill: bool = False) -> int:
    """backfill=False refuses a start date in the past: past executions are
    usually already recorded, and booking them again would double-count."""
    validate_plan(budget, fees, frequency, start_date, end_date)
    today = pd.Timestamp.utcnow().tz_localize(None).normalize()
    if pd.Timestamp(start_date) < today and not backfill:
        raise PlanError("start date is in the past — those executions would be booked now. "
                        "Start at the next execution, or confirm back-booking.")
    sec_id = db.get_security_id(symbol)
    if sec_id is None:
        raise PlanError(f"Unknown security {symbol} — add a transaction for it first")
    return db.insert_recurring(portfolio_id, sec_id, budget, fees, str(start_date)[:10],
                               str(end_date)[:10] if end_date else None, frequency, True, note)


def update_plan(plan_id: int, **fields) -> None:
    plan = db.get_recurring(plan_id)
    if not plan:
        raise PlanError(f"Savings plan {plan_id} not found")
    merged = {**plan, **{k: v for k, v in fields.items() if v is not None or k == "end_date"}}
    validate_plan(merged["budget"], merged["fees"] or 0.0, merged["frequency"],
                  merged["start_date"], merged.get("end_date"))
    db.update_recurring(plan_id, **fields)


def book_due(today: Optional[str] = None) -> List[dict]:
    """Book every due, not-yet-booked execution of every active plan. Idempotent."""
    today = pd.Timestamp(today) if today else pd.Timestamp.utcnow().tz_localize(None).normalize()
    plans = db.list_recurring()
    if plans.empty:
        return []
    booked = db.get_external_refs("plan:")
    done = []
    for p in plans.itertuples(index=False):
        if not p.active or not p.symbol:
            continue
        currency = None
        touched = False
        for scheduled in scheduled_dates(p.start_date, p.frequency, today.strftime("%Y-%m-%d"), p.end_date):
            ref = _ref(p.id, scheduled)
            if ref in booked:
                continue
            bar = db.first_bar_on_or_after(p.security_id, scheduled)
            if bar is None or pd.Timestamp(bar["date"]) > today:
                logging.info("Plan %s: no price yet for %s (scheduled %s) — will book later",
                             p.id, p.symbol, scheduled)
                break   # later executions can't be booked before this one
            if currency is None:
                cache = db.get_security_cache(p.security_id)
                currency = (cache.iloc[0].get("currency") if cache is not None and not cache.empty else None) or "EUR"
            fx = float(db.get_fx_series(currency, bar["date"], bar["date"]).iloc[-1])
            price_eur = bar["close"] * fx
            fees = float(p.fees or 0.0)
            qty = round((float(p.budget) - fees) / price_eur, 6)
            add_transaction(int(p.portfolio_id), p.symbol, bar["date"], "buy", qty,
                            round(price_eur, 4), fees, external_ref=ref, recompute=False)
            touched = True
            done.append({"plan_id": p.id, "symbol": p.symbol, "scheduled": scheduled,
                         "date": bar["date"], "quantity": qty, "price": round(price_eur, 4)})
            logging.info("Plan %s: booked %s %.6f @ %.4f EUR on %s", p.id, p.symbol, qty, price_eur, bar["date"])
        if touched:
            db.recompute_holdings_timeseries(int(p.portfolio_id), int(p.security_id))
    return done

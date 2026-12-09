"""Statistics behind the smarter alert rules (pure, no DB).

Everything works on a stock's own daily closes, so "unusual" means unusual for
that stock: a 4 % day is noise for a small-cap and an event for a world ETF.
Inputs are trading-day price Series (oldest first) unless noted otherwise.
"""
from typing import Dict, List, Optional

import numpy as np
import pandas as pd

from .indicators import rsi

MIN_HISTORY = 20          # returns needed before a typical move means anything


def typical_move(rets: pd.Series, window: int = 60) -> Optional[float]:
    """Standard deviation of daily returns over the `window` days before the last one."""
    hist = rets.iloc[-1 - window:-1].dropna()
    if len(hist) < MIN_HISTORY:
        return None
    sd = float(hist.std())
    return sd if sd > 0 else None


def market_returns(prices: Dict[str, pd.Series], min_names: int = 3) -> pd.Series:
    """Median daily return across securities (Series indexed by date).

    Used as the "market" for a portfolio: what everything tracked did that day.
    Dates with fewer than `min_names` securities are left out.
    """
    rets = [p.pct_change() for p in prices.values() if p is not None and len(p) > 1]
    if not rets:
        return pd.Series(dtype=float)
    frame = pd.concat(rets, axis=1)
    med = frame.median(axis=1, skipna=True)
    return med[frame.notna().sum(axis=1) >= min_names].dropna()


def unusual_move(price: pd.Series, market: Optional[pd.Series] = None, k: float = 3.0,
                 direction: str = "down", window: int = 60) -> Optional[dict]:
    """Last day's move compared with the stock's typical daily move.

    With `market` (daily returns by date, `price` indexed by date too) the move
    is measured on top of what the market did, so a broad sell-off doesn't make
    every holding look unusual. Returns None without enough history.
    """
    rets = price.pct_change().dropna()
    if market is not None and not market.empty:
        excess = rets - market.reindex(rets.index).fillna(0.0)
    else:
        excess = rets
    sd = typical_move(excess, window)
    if sd is None:
        return None
    change, ex = float(rets.iloc[-1]), float(excess.iloc[-1])
    z = ex / sd
    hit = z <= -k if direction == "down" else z >= k if direction == "up" else abs(z) >= k
    return {"change": change, "excess": ex, "market": change - ex, "sigma": sd, "z": z, "hit": hit}


def decline_streak(price: pd.Series, days: int = 5, pct: float = 10.0, k: float = 2.5,
                   window: int = 60) -> Optional[dict]:
    """Consecutive lower closes ending on the last bar.

    Hits when the streak is at least `days` long and the total drop is at least
    `pct` % and at least `k` typical moves scaled to the streak length, so a calm
    stock drifting 0.3 % a day for a week doesn't count.
    """
    p = price.dropna()
    if len(p) < days + 1:
        return None
    down = (p.diff() < 0).to_numpy()[1:]
    n = 0
    for d in down[::-1]:
        if not d:
            break
        n += 1
    if n == 0:
        return {"days": 0, "change": 0.0, "start": None, "hit": False}
    start = p.index[-1 - n]
    change = float(p.iloc[-1] / p.iloc[-1 - n] - 1)
    sd = typical_move(p.pct_change().dropna(), window) or 0.0
    need = max(pct / 100.0, k * sd * np.sqrt(n))
    return {"days": n, "change": change, "start": start, "need": need,
            "hit": n >= days and change <= -need}


def average_range(bars: pd.DataFrame, window: int = 14) -> Optional[float]:
    """Average true range from high/low/close; falls back to close-to-close moves
    when the feed has no usable highs and lows."""
    close = bars["price"]
    high = bars["high"].where(bars["high"] > 0) if "high" in bars else None
    low = bars["low"].where(bars["low"] > 0) if "low" in bars else None
    prev = close.shift(1)
    if high is not None and low is not None and high.iloc[-window:].notna().all() and low.iloc[-window:].notna().all():
        tr = pd.concat([high - low, (high - prev).abs(), (low - prev).abs()], axis=1).max(axis=1)
    else:
        tr = (close - prev).abs()
    tr = tr.iloc[-window:].dropna()
    return float(tr.mean()) if len(tr) >= window // 2 else None


def peak_break(bars: pd.DataFrame, lookback: int = 120, mult: float = 3.0) -> Optional[dict]:
    """Close fell more than `mult` average daily ranges below its recent peak
    (a trailing stop whose width follows the stock's volatility)."""
    if len(bars) < 30:
        return None
    recent = bars.iloc[-lookback:]
    i = int(recent["price"].to_numpy().argmax())
    peak = float(recent["price"].iloc[i])
    rng = average_range(bars)
    if rng is None:
        return None
    level = peak - mult * rng
    close = float(bars["price"].iloc[-1])
    return {"peak": peak, "peak_date": recent["date"].iloc[i], "level": level, "close": close,
            "from_peak": close / peak - 1, "hit": close < level}


def _crossed_up(fast: pd.Series, slow: pd.Series, within: int, band: float = 0.005) -> bool:
    spread = (fast / slow - 1).dropna()
    if len(spread) <= within:
        return False
    tail = spread.iloc[-within - 1:]
    return bool(tail.iloc[0] < -band or (tail.iloc[:-1] < 0).any()) and float(tail.iloc[-1]) > band


def buy_conditions(price: pd.Series, mos: Optional[float] = None, mos_min: float = 0.25,
                   pullback: float = 0.15) -> List[tuple]:
    """Which buy conditions hold right now: [(key, description)].

    - value:     margin of safety (DCF) at least `mos_min`
    - rebound:   RSI(14) came back above 30 within the last 3 days after being oversold
    - pullback:  long-term uptrend (SMA50 > SMA200) but `pullback` or more below the 52w high
    - golden:    SMA50 crossed above SMA200 within the last 5 days
    """
    out = []
    p = price.dropna().reset_index(drop=True)
    if mos is not None and mos >= mos_min:
        out.append(("value", f"margin of safety {mos * 100:.0f}%"))
    if len(p) >= 30:
        r = rsi(p, window=14)
        last = r.iloc[-4:]
        if float(last.iloc[-1]) > 30 and (last.iloc[:-1] <= 30).any():
            out.append(("rebound", f"RSI back above 30 ({float(last.iloc[-1]):.0f}) after oversold"))
    if len(p) >= 205:
        sma50, sma200 = p.rolling(50).mean(), p.rolling(200).mean()
        high = float(p.iloc[-252:].max())
        off = float(p.iloc[-1]) / high - 1
        if sma50.iloc[-1] > sma200.iloc[-1] and off <= -pullback:
            out.append(("pullback", f"{off * 100:.0f}% below 52w high in an uptrend"))
        if _crossed_up(sma50, sma200, within=5):
            out.append(("golden", "golden cross SMA50/200"))
    return out

import json
import logging
from typing import Optional, Dict, List
import pandas as pd

import db_utils as db
from .indicators import rsi
from .security_cache import get_security_cache_row, earnings_date, cache_date
from .valuation import compute_dcf_cached
from . import signals


def get_alerts() -> pd.DataFrame:
    """Return ACTIVE alerts only — used by telegram worker for evaluation."""
    df = db.get_all_alerts(active_only=True)
    if df.empty:
        return pd.DataFrame(columns=[
            "id", "security_id", "alert_type", "params",
            "active", "notify_mode", "cooldown_seconds",
            "last_evaluated", "last_triggered", "note", "auto_managed"
        ])
    return df


def get_all_alerts_for_ui() -> pd.DataFrame:
    """Return ALL alerts including inactive — used by the UI management page."""
    df = db.get_all_alerts(active_only=False)
    if df.empty:
        return pd.DataFrame(columns=[
            "id", "security_id", "alert_type", "params",
            "active", "notify_mode", "cooldown_seconds",
            "last_evaluated", "last_triggered", "note", "auto_managed"
        ])
    return df

def get_automatic_alerts(include_inactive: bool = False) -> pd.DataFrame:
    """Return only alerts that are automatically managed."""
    df = get_all_alerts_for_ui() if include_inactive else get_alerts()
    if 'auto_managed' not in df.columns:
        return pd.DataFrame(columns=df.columns)  # no automatic alerts if column missing
    return df[df['auto_managed'].isin([1, True])]

def create_alert(security_id: int, alert_type: str, params: dict,
                 notify_mode: str = "immediate", cooldown_seconds: int = 3600,
                 active: bool = True, note: str | None = None,
                 automatic: bool = False) -> int:
    """Create a new alert, optionally marking it as automatic."""
    params_json = json.dumps(params)
    return db.create_alert(
        security_id=security_id,
        alert_type=alert_type,
        params_json=params_json,
        notify_mode=notify_mode,
        cooldown_seconds=cooldown_seconds,
        active=active,
        note=note,
        auto_managed=automatic
    )


def edit_alert(alert_id: int, alert_type: str = None, params: dict = None,
               notify_mode: str = None, cooldown_seconds: int = None,
               active: bool = None, note: str = None, automatic=None) -> None:
    """
    Middleware function to update an alert. `automatic` None keeps whether the
    alert is automatic, so muting an automatic alert in the UI keeps it one.
    """
    db.update_alert(
        alert_id=alert_id,
        alert_type=alert_type,
        params=params,
        notify_mode=notify_mode,
        cooldown_seconds=cooldown_seconds,
        active=active,
        note=note,
        automatic=automatic
    )

def toggle_alert(alert_id: int, active: bool) -> None:
    """Activate or deactivate an alert."""
    db.toggle_alert_active(alert_id, active)


def delete_alert(alert_id: int) -> None:
    """Delete an alert."""
    db.delete_alert(alert_id)


def dedupe_auto_alerts(types=None) -> int:
    return db.dedupe_auto_alerts(types)


def log_trigger(alert_id: int, payload: Dict) -> None:
    """Log alert trigger."""
    db.log_alert_trigger(alert_id, payload)


def last_trigger(alert_id: int) -> Optional[pd.Timestamp]:
    """Return last trigger time."""
    return db.last_trigger_time(alert_id)


def get_alert_log_entries(since_ts: str, notify_mode: str) -> List[Dict]:
    """Alerts logged since since_ts for a given notify_mode (used by digests)."""
    return db.get_alerts_for_digest(since_ts, notify_mode)



def get_alert_history(limit: int = 200, alert_id: Optional[int] = None) -> List[Dict]:
    """Recent triggers for the UI; payload JSON unpacked into delivery/detail."""
    df = db.get_alert_history(limit=limit, alert_id=alert_id)
    rows = []
    for r in df.to_dict("records"):
        try:
            payload = json.loads(r.pop("payload") or "{}")
        except Exception:
            payload = {}
        note = str(payload.get("note") or "")
        r["delivery"] = ("digest" if note.startswith("digest")
                         else "held" if note == "held" else "immediate")
        r["detail"] = payload.get("detail")
        rows.append(r)
    return rows


def fetch_symbol_data(symbol: str) -> dict:
    """
    Gather latest market data and indicators for a symbol.
    Returns a dict, or {} if no data available.

    Ensures all datetime values are tz-naive to avoid tz-aware/tz-naive comparison errors.
    """
    try:
        prices = db.get_price_history(symbol, lookback_days=400)
        if prices is None or prices.empty:
            logging.warning("fetch_symbol_data: no price history for %s", symbol)
            return {}

        # --- Ensure date column is timezone-naive (robust) ---
        prices = prices.copy()
        prices['date'] = pd.to_datetime(prices['date'], errors='coerce')

        # convert each Timestamp to a tz-naive python datetime to be 100% safe
        def _to_naive(ts):
            if pd.isna(ts):
                return pd.NaT
            # pd.Timestamp -> to_pydatetime, remove tzinfo
            try:
                py = pd.Timestamp(ts).to_pydatetime()
                return py.replace(tzinfo=None)
            except Exception:
                return pd.NaT

        prices['date'] = prices['date'].apply(_to_naive)
        prices = prices.sort_values('date').reset_index(drop=True)

        # --- last price & last volume ---
        last_row = prices.iloc[-1]
        last_price = None
        # prefer adj_close -> close
        for col in ('adj_close', 'close'):
            if col in last_row and pd.notna(last_row[col]):
                try:
                    last_price = float(last_row[col])
                    break
                except Exception:
                    pass
        if last_price is None:
            logging.warning("fetch_symbol_data: last price missing for %s", symbol)
            return {}

        last_vol = 0.0
        if 'volume' in last_row and pd.notna(last_row['volume']):
            try:
                last_vol = float(last_row['volume'])
            except Exception:
                last_vol = 0.0

        # --- 52-week high / low (use tz-naive cutoff) ---
        cutoff = pd.Timestamp(pd.Timestamp.utcnow().to_pydatetime().replace(tzinfo=None)) - pd.Timedelta(days=365)
        last_52w = prices[prices['date'] >= cutoff]
        high_52w = None
        low_52w = None
        if not last_52w.empty and 'adj_close' in last_52w.columns:
            adj_52 = pd.to_numeric(last_52w['adj_close'], errors='coerce').dropna()
            if not adj_52.empty:
                high_52w = float(adj_52.max())
                low_52w = float(adj_52.min())

        # --- Prepare adj_close series for indicators ---
        if 'adj_close' in prices.columns:
            adj = pd.to_numeric(prices['adj_close'], errors='coerce')
        elif 'close' in prices.columns:
            adj = pd.to_numeric(prices['close'], errors='coerce')
        else:
            adj = pd.Series(dtype=float)

        adj = adj.ffill().bfill()  # best-effort fill


        # --- SMA / EMA ---
        sma = {}
        ema = {}
        for win in (5, 10, 50, 100, 200):
            if len(adj) >= win:
                try:
                    sma_val = adj.rolling(window=win).mean().iloc[-1]
                    ema_val = adj.ewm(span=win, adjust=False).mean().iloc[-1]
                    sma[win] = float(sma_val) if pd.notna(sma_val) else None
                    ema[win] = float(ema_val) if pd.notna(ema_val) else None
                except Exception:
                    sma[win] = None
                    ema[win] = None
            else:
                sma[win] = None
                ema[win] = None

        # --- RSI (uses rsi() defined elsewhere in middleware) ---
        rsi_val = None
        try:
            if len(adj) >= 15:  # need at least window+1 for a meaningful RSI
                rsi_series = rsi(adj, window=14)
                if not rsi_series.empty and pd.notna(rsi_series.iloc[-1]):
                    rsi_val = float(rsi_series.iloc[-1])
        except Exception:
            logging.exception("fetch_symbol_data: RSI failed for %s", symbol)
            rsi_val = None

        # --- Volume averages ---
        avg_volume = {}
        if 'volume' in prices.columns:
            vol = pd.to_numeric(prices['volume'], errors='coerce').fillna(0.0)
            for look in (10, 20, 50):
                if len(vol) >= look:
                    try:
                        v = vol.rolling(window=look).mean().iloc[-1]
                        avg_volume[look] = float(v) if pd.notna(v) else None
                    except Exception:
                        avg_volume[look] = None
                else:
                    avg_volume[look] = None

        # --- Margin of safety (DCF-derived) if available ---
        mos_val = None
        try:
            dcf = compute_dcf_cached(symbol)
            mos_val = dcf.get("margin_of_safety")
        except Exception:
            logging.exception("fetch_symbol_data: DCF/mos lookup failed for %s", symbol)

        return {
            "last_price": last_price,
            "rsi": rsi_val,
            "sma": sma,
            "ema": ema,
            "52w_high": high_52w,
            "52w_low": low_52w,
            "volume": last_vol,
            "avg_volume": avg_volume,
            "mos": mos_val
        }

    except Exception:
        logging.exception("fetch_symbol_data failed for %s", symbol)
        return {}




# ── Alert evaluation ────────────────────────────────────────────────────────
#
# Every alert is edge-triggered: it fires when a condition *starts* (a cross,
# a new move on a new trading day), not on every run while the condition
# holds. Per-alert state lives in alerts.state (JSON) and is returned to the
# caller as alert["_state"] for persisting; alert["_detail"] carries the
# actual values that triggered it, for the notification text.
#
# Technical signals (RSI, MA cross, % move, 52w, volume) are computed on raw
# trading-day bars in the security's native currency (db.get_price_bars).
# Price-threshold alerts stay on the EUR series, since thresholds like
# trailing stops and buy-price recovery are set in EUR.

_BARS_CACHE: Dict[str, tuple] = {}
REARM_PEAK = 1.10          # peak_break: a new peak must be 10 % above the one that fired
_BARS_TTL_SEC = 120


def _bars(symbol: str) -> pd.DataFrame:
    """Native-currency trading-day bars, cached briefly so one worker run
    reads each symbol once no matter how many alerts it has."""
    now = pd.Timestamp.utcnow()
    hit = _BARS_CACHE.get(symbol)
    if hit and (now - hit[0]).total_seconds() < _BARS_TTL_SEC:
        return hit[1]
    df = db.get_price_bars(symbol, lookback_days=550)
    if df is None:
        df = pd.DataFrame()
    _BARS_CACHE[symbol] = (now, df)
    return df


# One worker run evaluates many alerts against the same portfolio picture:
# the market's daily moves (median of everything tracked) and each position's
# size and average cost. Built once and cached briefly, like _bars.
_CONTEXT_CACHE: Dict[str, tuple] = {}


def _context() -> dict:
    now = pd.Timestamp.utcnow()
    hit = _CONTEXT_CACHE.get("ctx")
    if hit and (now - hit[0]).total_seconds() < _BARS_TTL_SEC:
        return hit[1]
    from .holdings import get_holdings
    from .watchlist import get_watchlist_symbols
    positions, total = {}, 0.0
    try:
        holdings = get_holdings()
        for _, r in holdings.iterrows():
            qty, mv = float(r.get("quantity") or 0), float(r.get("market_value") or 0)
            cost = float(r.get("cost_basis") or 0)
            if qty > 0:
                positions[int(r["security_id"])] = {"symbol": r.get("symbol"), "name": r.get("name"),
                                                    "quantity": qty, "value": mv,
                                                    "cost_basis": cost, "avg_cost": cost / qty if cost else None}
                total += mv
    except Exception:
        logging.exception("alert context: holdings unavailable")
    symbols = {p["symbol"] for p in positions.values() if p.get("symbol")}
    try:
        symbols |= set(get_watchlist_symbols())
    except Exception:
        logging.exception("alert context: watchlist unavailable")
    closes = {}
    for sym in symbols:
        b = _bars(sym)
        if not b.empty:
            closes[sym] = b.set_index("date")["price"]
    ctx = {"positions": positions, "total": total,
           "market": signals.market_returns(closes) if len(closes) >= 5 else pd.Series(dtype=float)}
    _CONTEXT_CACHE["ctx"] = (now, ctx)
    return ctx


def position(security_id) -> Optional[dict]:
    """The open position in a security (value, quantity, avg_cost in EUR), or None."""
    try:
        return _context()["positions"].get(int(security_id))
    except (TypeError, ValueError):
        return None


def holding_moves(k: float = 2.0) -> List[dict]:
    """Each holding's move on its latest bar, sized against its typical move on
    top of the market: [{security_id, symbol, value, change, market, z, unusual, date}]."""
    ctx = _context()
    out = []
    for sid, pos in ctx["positions"].items():
        if not pos.get("symbol"):
            continue
        bars = _bars(pos["symbol"])
        if len(bars) < 2:
            continue
        m = signals.unusual_move(bars.set_index("date")["price"], ctx["market"], k=k, direction="both")
        change = float(bars["price"].iloc[-1] / bars["price"].iloc[-2] - 1)
        out.append({"security_id": sid, "symbol": pos["symbol"], "name": pos.get("name"), "value": pos["value"],
                    "change": change, "market": m["market"] if m else None, "z": m["z"] if m else None,
                    "unusual": bool(m and m["hit"]), "date": bars["date"].iloc[-1]})
    return out


def _load_state(alert: dict) -> dict:
    raw = alert.get("state")
    if isinstance(raw, dict):
        return dict(raw)
    if isinstance(raw, str) and raw.strip():
        try:
            v = json.loads(raw)
            return v if isinstance(v, dict) else {}
        except Exception:
            return {}
    return {}


def _currency(alert: dict) -> str:
    try:
        cache = get_security_cache_row(alert.get("security_id"))
        return str(cache.get("currency") or "")
    except Exception:
        return ""


def _hysteresis_regimes(spread: pd.Series, band: float) -> List[Optional[str]]:
    """'above'/'below' regime per bar; only changes once spread clears ±band,
    so MAs hugging each other don't flip the regime back and forth."""
    out, reg = [], None
    for v in spread:
        if pd.notna(v):
            if v >= band:
                reg = "above"
            elif v <= -band:
                reg = "below"
        out.append(reg)
    return out


def evaluate_alert(alert: dict) -> bool:
    symbol = alert["symbol"]
    a_type = alert["alert_type"]
    params = json.loads(alert.get("params") or "{}")
    state = _load_state(alert)
    new_state = dict(state)
    detail = ""
    result = False

    try:
        if a_type in ("price", "mos", "breakeven"):
            data = fetch_symbol_data(symbol)
            if not data:
                logging.info("evaluate_alert: %s (%s) — skipped (no data)", symbol, a_type)
                return False
        else:
            bars = _bars(symbol)
            if bars.empty:
                logging.info("evaluate_alert: %s (%s) — skipped (no bars)", symbol, a_type)
                return False
            price = bars["price"].reset_index(drop=True)
            bar_dates = bars["date"].dt.strftime("%Y-%m-%d").reset_index(drop=True)
            last_bar = bar_dates.iloc[-1]
            ccy = _currency(alert)

        # Price threshold — fires on the transition to the alert side.
        # basis: "eur" (default, the EUR price), "native" (the listing currency,
        # so FX moves alone can't trigger it) or "cost" (threshold = % vs your average cost).
        if a_type == "price":
            lp = data.get("last_price")
            basis = params.get("basis", "eur")
            if basis == "native":
                native = _bars(symbol)
                lp = float(native["price"].iloc[-1]) if not native.empty else None
            avg_cost = (position(alert.get("security_id")) or {}).get("avg_cost") if basis == "cost" else None
            if basis == "cost" and not avg_cost:
                lp = None                                  # no open position: nothing to compare with
            if lp is not None:
                threshold = float(params.get("threshold"))
                mode = params.get("mode", "absolute")
                direction = params.get("direction", "above")
                if basis == "cost":
                    target = avg_cost * (1 + threshold / 100.0)
                else:
                    target = threshold if mode == "absolute" else lp * (1 + threshold)
                curr_side = "above" if lp > target else "below"
                prev_side = state.get("side")
                if prev_side is None:
                    # Alerts from before alerts.state existed kept their side in the log
                    last_log = db.get_last_alert_log(alert.get("id"))
                    prev_side = last_log.get("side") if last_log else None
                # Only an actual crossing counts: on the first look we just
                # record the side, so an alert that starts out beyond its
                # threshold doesn't fire as if it had just crossed.
                result = prev_side is not None and curr_side == direction and prev_side != direction
                new_state["side"] = curr_side
                alert["_curr_side"] = curr_side
                if basis == "native":
                    detail = f"price {lp:.2f} {_currency(alert)} vs threshold {target:.2f}".replace("  ", " ")
                else:
                    detail = f"price €{lp:.2f} vs threshold €{target:.2f}"
                if basis == "cost":
                    detail += f" ({threshold:+g}% vs your average cost €{avg_cost:.2f})"

        # RSI — "above"/"below" fire on entering the zone and re-arm after leaving
        # it by `rearm_gap`; "recover"/"fade" fire on leaving the zone again (back
        # above 30 after oversold, back below 70 after overbought) — the turn,
        # rather than a stock that may keep falling.
        elif a_type == "rsi":
            if len(price) >= 30:
                rsi_val = float(rsi(price, window=14).iloc[-1])
                thr = float(params.get("threshold", 70))
                gap = float(params.get("rearm_gap", 5))
                direction = params.get("direction", "above")
                if direction in ("recover", "fade"):
                    inside = rsi_val < thr if direction == "recover" else rsi_val > thr
                    left = rsi_val > thr if direction == "recover" else rsi_val < thr
                    armed = state.get("armed", False)
                    if inside:
                        armed = True
                    elif armed and left:
                        result, armed = True, False
                    new_state["armed"] = armed
                    in_zone = rearm = False
                elif direction == "above":
                    in_zone, rearm = rsi_val > thr, rsi_val < thr - gap
                else:
                    in_zone, rearm = rsi_val < thr, rsi_val > thr + gap
                if direction not in ("recover", "fade"):
                    armed = state.get("armed", True)
                    if armed and in_zone:
                        result, armed = True, False
                    elif not armed and rearm:
                        armed = True
                    new_state["armed"] = armed
                detail = f"RSI(14) {rsi_val:.1f} (threshold {thr:g})"

        # MA crossover — regime change with a min spread, each cross reported once.
        elif a_type == "ma_crossover":
            short = int(params.get("short", 50))
            long_ = int(params.get("long", 200))
            crossover_type = params.get("crossover_type", params.get("direction", "golden"))
            lookback = int(params.get("lookback_bars", 3))
            band = float(params.get("min_spread_pct", 0.5)) / 100.0
            if len(price) > long_ + lookback:
                ma_type = str(params.get("ma_type", "SMA")).upper()
                if ma_type == "EMA":
                    fast = price.ewm(span=short, adjust=False).mean()
                    slow = price.ewm(span=long_, adjust=False).mean()
                else:
                    ma_type = "SMA"
                    fast = price.rolling(short).mean()
                    slow = price.rolling(long_).mean()
                spread = fast / slow - 1
                regimes = _hysteresis_regimes(spread, band)
                want, other = ("above", "below") if crossover_type == "golden" else ("below", "above")
                event = None
                for i in range(len(regimes) - lookback, len(regimes)):
                    if regimes[i] == want and regimes[i - 1] == other:
                        event = bar_dates.iloc[i]
                if event and state.get("last_event") != event:
                    result = True
                    new_state["last_event"] = event
                detail = (f"{ma_type}{short} {fast.iloc[-1]:.2f} vs {ma_type}{long_} {slow.iloc[-1]:.2f} {ccy}"
                          f" (spread {spread.iloc[-1] * 100:+.2f}%)").replace("  ", " ")

        # 52-week high/low — the first new extreme after `quiet_days` trading days
        # without one, so a stock in a trend doesn't alert on every new high.
        elif a_type == "52w":
            typ = params.get("type", "high")
            quiet_days = int(params.get("quiet_days", 20))

            def new_extreme(i):
                # an earlier day counts only if it strictly beat its prior 52 weeks
                prior = price.iloc[max(0, i - 252):i]
                if len(prior) < 50:
                    return False
                return price.iloc[i] > prior.max() if typ == "high" else price.iloc[i] < prior.min()

            window = price.iloc[-253:-1]
            if len(window) >= 50:
                curr = float(price.iloc[-1])
                last = len(price) - 1
                is_new = curr >= window.max() if typ == "high" else curr <= window.min()
                hit = is_new and not any(new_extreme(i) for i in range(max(1, last - quiet_days), last))
                if hit and state.get("last_event") != last_bar:
                    result = True
                    new_state["last_event"] = last_bar
                ref = window.max() if typ == "high" else window.min()
                detail = f"{curr:.2f} {ccy} vs prior 52w {typ} {ref:.2f}".replace("  ", " ")

        # Volume spike — latest bar vs average of the preceding bars, once per bar.
        elif a_type == "volume_spike":
            mult = float(params.get("multiplier", 2.0))
            look = int(params.get("lookback", 20))
            direction = params.get("direction", "any")
            vol = bars["volume"].reset_index(drop=True)
            if len(vol) > look and len(price) > 1:
                avg = float(vol.iloc[-1 - look:-1].mean())
                curr = float(vol.iloc[-1])
                change = float(price.iloc[-1] / price.iloc[-2] - 1)
                way = direction == "any" or (change < 0 if direction == "down" else change > 0)
                if avg > 0 and curr >= mult * avg and way and state.get("last_event") != last_bar:
                    result = True
                    new_state["last_event"] = last_bar
                if avg > 0:
                    detail = f"volume {curr / avg:.1f}× the {look}-day average, price {change * 100:+.1f}% on the day"

        # % move over `days` trading days — once per trading day.
        elif a_type == "pct_change":
            pct = float(params.get("pct", 5)) / 100.0
            days = int(params.get("days", 1))
            direction = params.get("direction", "down")
            relative = params.get("relative_to", "none") == "market"
            if len(price) > days:
                curr = float(price.iloc[-1])
                ref = float(price.iloc[-1 - days])
                change = (curr - ref) / ref
                market_change = 0.0
                if relative:
                    mkt = _context()["market"].reindex(bars["date"].iloc[-days:]).fillna(0.0)
                    market_change = float((1 + mkt).prod() - 1)
                move = change - market_change
                hit = move <= -pct if direction == "down" else move >= pct
                if hit and state.get("last_event") != last_bar:
                    result = True
                    new_state["last_event"] = last_bar
                detail = (f"{change * 100:+.1f}% ({ref:.2f} → {curr:.2f} {ccy}, "
                          f"bar {last_bar})").replace(" ,", ",")
                if relative:
                    detail += f", {move * 100:+.1f}% vs the market"

        # Earnings within `days` — once per earnings date.
        elif a_type == "earnings_soon":
            days = int(params.get("days", 3))
            earnings_dt = earnings_date(get_security_cache_row(alert.get("security_id")))
            if earnings_dt is not None:
                now = pd.Timestamp.utcnow().replace(tzinfo=None)
                diff = (earnings_dt.normalize() - now.normalize()).days
                event = earnings_dt.strftime("%Y-%m-%d")
                if 0 <= diff <= days and state.get("last_event") != event:
                    result = True
                    new_state["last_event"] = event
                when = "today" if diff == 0 else "tomorrow" if diff == 1 else earnings_dt.strftime("%a %d %b")
                detail = f"earnings {when} ({event})"
                if not position(alert.get("security_id")):
                    detail += " — on your watchlist"

        # Dividend — `days` before the ex-dividend date: hold through the day
        # before it to receive the dividend. Once per ex-date.
        elif a_type == "dividend_soon":
            days = int(params.get("days", 2))
            cache = get_security_cache_row(alert.get("security_id"))
            ex_dt = cache_date(cache, "exDividendDate")
            if ex_dt is not None:
                now = pd.Timestamp.utcnow().replace(tzinfo=None)
                diff = (ex_dt.normalize() - now.normalize()).days
                event = ex_dt.strftime("%Y-%m-%d")
                if 0 <= diff <= days and state.get("last_event") != event:
                    result = True
                    new_state["last_event"] = event
                when = "today" if diff == 0 else "tomorrow" if diff == 1 else ex_dt.strftime("%a %d %b")
                detail = f"ex-dividend {when} ({event}) — hold through the day before to receive it"
                per_share = cache.get("lastDividendValue")
                pos = position(alert.get("security_id"))
                if per_share:
                    detail += f"; last dividend €{float(per_share):.2f}/share"
                    if pos and pos.get("quantity"):
                        detail += f" ≈ €{float(per_share) * pos['quantity']:,.2f} on your {pos['quantity']:g} shares"
                pay = cache_date(cache, "dividendDate")
                if pay is not None and pay >= ex_dt:
                    detail += f"; paid {pay.strftime('%d %b')}"

        # Margin of safety — fires on reaching the threshold, re-arms 5pp below it.
        elif a_type == "mos":
            mos_val = data.get("mos")
            thr = float(params.get("threshold_pct", 0.25))
            if mos_val is not None:
                armed = state.get("armed", True)
                if armed and mos_val >= thr:
                    result, armed = True, False
                elif not armed and mos_val < thr - 0.05:
                    armed = True
                new_state["armed"] = armed
                detail = f"margin of safety {mos_val * 100:.0f}%"

        # Unusual move — beyond k typical daily moves on top of the market, once per bar.
        elif a_type == "unusual_move":
            k = float(params.get("k", 3))
            ctx = _context()
            series = bars.set_index("date")["price"]
            m = signals.unusual_move(series, ctx["market"], k=k, direction=params.get("direction", "down"))
            if m:
                pos = position(alert.get("security_id"))
                impact = abs(m["change"]) * pos["value"] if pos else None
                min_impact = float(params.get("min_impact_pct", 0)) / 100.0
                big_enough = not min_impact or (impact is not None and ctx["total"] > 0
                                                and impact >= min_impact * ctx["total"])
                if m["hit"] and big_enough and state.get("last_event") != last_bar:
                    result = True
                    new_state["last_event"] = last_bar
                detail = (f"{m['change'] * 100:+.1f}% today, {abs(m['z']):.1f}× its usual daily move"
                          f" (market {m['market'] * 100:+.1f}%)")
                vol = bars["volume"].reset_index(drop=True)
                if len(vol) > 21 and vol.iloc[-21:-1].mean() > 0:
                    detail += f", volume {vol.iloc[-1] / vol.iloc[-21:-1].mean():.1f}× average"
                if impact:
                    detail += f", ≈ €{impact:,.0f} on your position"

        # Losing streak — N lower closes in a row adding up to a real drop, once per streak.
        elif a_type == "decline_streak":
            m = signals.decline_streak(price, days=int(params.get("days", 5)), pct=float(params.get("pct", 10)))
            if m and m["days"]:
                event = bar_dates.iloc[-1 - m["days"]]
                if m["hit"] and state.get("last_event") != event:
                    result = True
                    new_state["last_event"] = event
                detail = f"{m['days']} lower closes in a row, {m['change'] * 100:+.1f}% since {event}"

        # Gain protection — close falls `mult` average daily ranges (and at least
        # `min_drawdown` %) below the recent peak, while that peak was a real gain
        # over your cost. Fires once, then again only after a peak REARM_PEAK higher
        # (the 120-day window drifting onto an older, lower peak is not a new one).
        elif a_type == "peak_break":
            m = signals.peak_break(bars, lookback=int(params.get("lookback", 120)), mult=float(params.get("mult", 3)))
            if m:
                pos = position(alert.get("security_id"))
                avg_cost = params.get("cost") or (pos or {}).get("avg_cost")
                gained = True
                if avg_cost and pos and pos.get("quantity"):
                    # peak in EUR: scale by today's EUR/native ratio of the position
                    fx = pos["value"] / pos["quantity"] / m["close"] if m["close"] else 1.0
                    gained = m["peak"] * fx >= float(avg_cost) * (1 + float(params.get("min_gain", 5)) / 100.0)
                event = m["peak_date"].strftime("%Y-%m-%d")
                deep = m["from_peak"] <= -float(params.get("min_drawdown", 15)) / 100.0
                last_peak = state.get("last_peak")
                fresh = last_peak is None or m["peak"] >= float(last_peak) * REARM_PEAK
                if m["hit"] and deep and gained and fresh:
                    result = True
                    new_state["last_peak"] = m["peak"]
                detail = (f"{m['close']:.2f} {ccy}".strip() + f", {m['from_peak'] * 100:.1f}% below the {event} peak"
                          f" {m['peak']:.2f} (stop {m['level']:.2f})")

        # Back to break-even — an underwater position recovers to its average cost.
        # Arms once it is `depth` % under water, fires on getting back to cost.
        elif a_type == "breakeven":
            lp = data.get("last_price")
            pos = position(alert.get("security_id"))
            avg_cost = params.get("cost") or (pos or {}).get("avg_cost")
            if lp is not None and avg_cost:
                avg_cost = float(avg_cost)
                depth = float(params.get("depth", 10)) / 100.0
                armed = state.get("armed", False)
                if lp <= avg_cost * (1 - depth):
                    armed = True
                elif armed and lp >= avg_cost:
                    result, armed = True, False
                new_state["armed"] = armed
                detail = f"price €{lp:.2f} vs your average cost €{avg_cost:.2f} ({(lp / avg_cost - 1) * 100:+.1f}%)"

        # Buy setup — at least `min_conditions` buy conditions at once; re-arms once none hold.
        elif a_type == "buy_setup":
            mos_val = None
            try:
                mos_val = compute_dcf_cached(symbol).get("margin_of_safety")
            except Exception:
                logging.debug("buy_setup: no DCF for %s", symbol)
            met = signals.buy_conditions(price, mos=mos_val,
                                         mos_min=float(params.get("mos_min", 25)) / 100.0,
                                         pullback=float(params.get("pullback", 15)) / 100.0)
            armed = state.get("armed", True)
            if armed and len(met) >= int(params.get("min_conditions", 2)):
                result, armed = True, False
            elif not met:
                armed = True
            new_state["armed"] = armed
            detail = "; ".join(d for _, d in met) or "no buy condition met"
            pos = position(alert.get("security_id"))
            if pos and pos.get("avg_cost") and pos.get("quantity"):
                eur = pos["value"] / pos["quantity"]
                detail += f" — you hold it, {(eur / pos['avg_cost'] - 1) * 100:+.1f}% vs your cost"

        alert["_state"] = new_state
        alert["_detail"] = detail
        logging.info("evaluate_alert: %s (%s) => %s [%s] [params=%s]",
                     symbol, a_type, result, detail, params)
        return result

    except Exception:
        logging.exception("evaluate_alert: error for %s (%s)", symbol, a_type)
        return False


def save_alert_state(alert: dict) -> None:
    """Persist the state evaluate_alert computed (no-op if it didn't run)."""
    if alert.get("id") is not None and alert.get("_state") is not None:
        db.set_alert_state(int(alert["id"]), alert["_state"])

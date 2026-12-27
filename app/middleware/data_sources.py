"""
Price-source management: which listing each security is priced from, a
sanity check of stored prices against what was actually paid, and switching
a security to another listing (which replaces its price history).
"""
import logging
import threading
from typing import Optional

import pandas as pd

import db_utils as db
from listing_resolver import isin_is_valid, normalize_isin, recommend
from price_providers import get_provider, PROVIDERS


def _val(v):
    """None for NaN/empty — pandas rows carry NaN where SQL had NULL."""
    return None if v is None or (isinstance(v, float) and v != v) or v == "" else v


class SourceError(ValueError):
    """A requested source change was rejected (bad ISIN, listing without data, ...)."""


# Stored EUR close vs. the price actually paid on that day. Intraday moves,
# spreads and FX timing easily explain ±25%; beyond that something's off.
_SANITY_OK = (0.75, 1.33)


def _split_factor_after(security_id: int, date: str) -> float:
    df = db._read_sql(
        "SELECT quantity FROM transactions WHERE security_id=? AND LOWER(type)='split' AND date > ?",
        (security_id, str(date)[:10]),
    )
    factor = 1.0
    for q in df["quantity"].tolist():
        if q and q > 0:
            factor *= float(q)
    return factor


def check_price_sanity(security_id: int, currency: Optional[str]) -> dict:
    """Compare the stored price on the last buy date (converted to EUR) with the
    EUR price paid. Catches wrong listings, wrong currencies and pence-vs-pounds."""
    buy = db.get_last_buy(security_id)
    if not buy:
        return {"status": "n/a", "message": "no buy to compare against"}
    close = db.get_close_on_or_before(security_id, buy["date"])
    if not close:
        return {"status": "no_prices", "message": "no stored price on or before the last buy"}

    day = str(buy["date"])[:10]
    fx = db.get_fx_series(currency or "EUR", day, day)
    stored_eur = close["close"] * float(fx.iloc[-1])
    # Yahoo's closes are split-adjusted; the recorded buy price isn't.
    paid = float(buy["price"]) / _split_factor_after(security_id, day)
    ratio = stored_eur / paid if paid else None
    result = {"buy_date": day, "paid_eur": round(paid, 4), "stored_eur": round(stored_eur, 4),
              "ratio": round(ratio, 4) if ratio else None}
    if ratio is None:
        return {**result, "status": "n/a", "message": "buy price is 0"}
    if _SANITY_OK[0] <= ratio <= _SANITY_OK[1]:
        return {**result, "status": "ok", "message": "stored price matches what you paid"}
    if 70 <= ratio <= 140 or 1 / 140 <= ratio <= 1 / 70:
        return {**result, "status": "minor_unit",
                "message": f"stored price is {ratio:.0f}× what you paid — pence/cents vs. pounds/euros?"}
    return {**result, "status": "mismatch",
            "message": f"stored price is {ratio:.2f}× what you paid — wrong listing or currency?"}


def list_data_sources() -> pd.DataFrame:
    df = db.list_data_sources()
    if df.empty:
        return df
    held = {sid for (_, sid), q in db.get_net_quantities().items() if q > 1e-9}
    today = pd.Timestamp.utcnow().tz_localize(None).normalize()
    rows = []
    for r in df.to_dict(orient="records"):
        sid = int(r["security_id"])
        r = {k: _val(v) for k, v in r.items()}
        r["held"] = sid in held
        r["fetch_provider"] = r.get("provider") or "yahoo"
        r["fetch_symbol"] = r.get("provider_symbol") or r["symbol"]
        r["currency_confirmed"] = bool(r.get("quote_currency"))
        last = r.get("last_price_date")
        r["price_age_days"] = int((today - pd.Timestamp(last)).days) if last else None
        sanity = check_price_sanity(sid, r.get("currency")) if r["held"] else {"status": "n/a", "message": "not held"}
        r["sanity_status"] = sanity["status"]
        r["sanity_message"] = sanity["message"]
        r["sanity_ratio"] = sanity.get("ratio")
        rows.append(r)
    return pd.DataFrame(rows)


def recommend_for_security(security_id: int, isin: Optional[str] = None) -> dict:
    sec = db.get_security_by_id(security_id)
    if not sec:
        raise SourceError(f"Security {security_id} not found")
    isin = normalize_isin(isin or _val(sec.get("isin")))
    if isin and not isin_is_valid(isin):
        raise SourceError(f"'{isin}' is not a valid ISIN")
    cache = db.get_security_cache(security_id)
    ref_name = None
    if cache is not None and not cache.empty:
        ref_name = _val(cache.iloc[0].get("longName")) or _val(cache.iloc[0].get("shortName"))
    src = db.get_source(security_id)
    current = (src or {}).get("provider_symbol") or sec["symbol"]
    return {"security_id": security_id, **recommend(isin=isin, current_symbol=current, ref_name=ref_name)}


def _refetch(symbol: str) -> None:
    # data_fetcher imports middleware — import lazily (same pattern as securities.py).
    import data_fetcher
    try:
        throttler = data_fetcher.Throttler()
        data_fetcher.update_symbols([symbol], throttler, force=True)
        data_fetcher.fetch_missing_fx_rates(throttler=throttler)
    except BaseException:  # sys.exit on rate limit must not kill the API worker thread silently
        logging.exception("Refetch after source change failed for %s", symbol)


def set_isin(security_id: int, isin: Optional[str]) -> Optional[str]:
    """Validate and store a security's ISIN ("" / None clears it). Returns the stored value."""
    sec = db.get_security_by_id(security_id)
    if not sec:
        raise SourceError(f"Security {security_id} not found")
    isin = normalize_isin(isin) or None
    if isin and not isin_is_valid(isin):
        raise SourceError(f"'{isin}' is not a valid ISIN")
    other = db.get_security_id_by_isin(isin) if isin else None
    if other and other != security_id:
        other_sec = db.get_security_by_id(other)
        raise SourceError(f"ISIN {isin} already belongs to {other_sec['symbol'] if other_sec else other}")
    if isin != _val(sec.get("isin")):
        db.set_isin(security_id, isin)
    return isin


def set_source(security_id: int, provider_symbol: Optional[str] = None,
               quote_currency: Optional[str] = None, isin: Optional[str] = None,
               provider: str = "yahoo", refetch: bool = True) -> dict:
    """Confirm the listing a security is priced from. If the listing or its
    currency changes, the stored price history (from the old listing) is
    deleted and refetched — mixing two listings' prices would corrupt it."""
    sec = db.get_security_by_id(security_id)
    if not sec:
        raise SourceError(f"Security {security_id} not found")
    if provider not in PROVIDERS:
        raise SourceError(f"Unknown provider '{provider}'")

    if isin is not None:
        set_isin(security_id, isin)

    symbol = sec["symbol"]
    provider_symbol = (provider_symbol or "").strip() or symbol
    quote_currency = (quote_currency or "").strip() or None

    old = db.get_source(security_id) or {}
    old_target = (old.get("provider") or "yahoo", old.get("provider_symbol") or symbol)
    new_target = (provider, provider_symbol)
    listing_changed = old_target != new_target

    if listing_changed:
        hist = get_provider(provider).fetch_history([provider_symbol], period="1mo").get(provider_symbol)
        if hist is None or hist.empty:
            raise SourceError(f"{provider} has no recent prices for {provider_symbol}")
    if quote_currency is None:
        quote_currency = get_provider(provider).quote_currency(provider_symbol)
        if quote_currency is None:
            raise SourceError(f"{provider} reports no currency for {provider_symbol} — set it explicitly")

    cache = db.get_security_cache(security_id)
    old_ccy = None if cache is None or cache.empty else _val(cache.iloc[0].get("currency"))
    currency_changed = (old.get("quote_currency") or old_ccy) != quote_currency

    db.upsert_source(security_id, provider, provider_symbol, quote_currency)

    deleted = 0
    started = False
    if (listing_changed or currency_changed) and refetch:
        deleted = db.delete_prices(security_id)
        threading.Thread(target=_refetch, args=(symbol,), daemon=True).start()
        started = True
    elif currency_changed:
        # Same bars, different currency: holdings values change immediately.
        for pf in db.list_portfolios_holding_security(security_id):
            db.recompute_holdings_timeseries(pf, security_id)
    logging.info("Price source for %s → %s:%s (%s); deleted %d prices",
                 symbol, provider, provider_symbol, quote_currency, deleted)
    return {"ok": True, "listing_changed": listing_changed, "currency_changed": currency_changed,
            "deleted_prices": deleted, "refetch_started": started,
            "provider_symbol": provider_symbol, "quote_currency": quote_currency}


def reset_source(security_id: int, refetch: bool = True) -> dict:
    """Back to the default (Yahoo, own symbol, Yahoo's currency)."""
    sec = db.get_security_by_id(security_id)
    if not sec:
        raise SourceError(f"Security {security_id} not found")
    old = db.get_source(security_id)
    if not old:
        return {"ok": True, "deleted_prices": 0, "refetch_started": False}
    db.delete_source(security_id)
    deleted = 0
    if refetch and (old.get("provider_symbol") or sec["symbol"]) != sec["symbol"]:
        deleted = db.delete_prices(security_id)
    if refetch:
        threading.Thread(target=_refetch, args=(sec["symbol"],), daemon=True).start()
    return {"ok": True, "deleted_prices": deleted, "refetch_started": refetch}

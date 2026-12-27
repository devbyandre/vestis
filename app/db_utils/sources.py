"""
Per-security price sources: which listing (provider + symbol) prices are
fetched from, and the currency those prices are quoted in.

A security without a row here uses the defaults — Yahoo, its yahoo_ticker,
and whatever currency Yahoo reports. A row is only written once someone
confirms a listing, so the confirmed currency is authoritative: it's copied
into securities_cache.currency (which every price/dividend reader uses) and
re-applied after each Yahoo refresh so a refresh can't silently change it.
"""
from typing import Optional, Dict, List
import pandas as pd

from .core import get_conn, _adapt_sql, _read_sql, _IS_POSTGRES, to_iso_ts


def get_source(security_id: int) -> Optional[dict]:
    df = _read_sql("SELECT * FROM security_sources WHERE security_id=?", (security_id,))
    return df.iloc[0].to_dict() if not df.empty else None


def get_fetch_targets(symbols: List[str]) -> Dict[str, dict]:
    """{symbol: {"provider", "fetch_symbol"}} for each symbol; defaults to Yahoo + the symbol itself."""
    targets = {s: {"provider": "yahoo", "fetch_symbol": s} for s in symbols}
    if not symbols:
        return targets
    df = _read_sql("""
        SELECT s.yahoo_ticker AS symbol, ss.provider, ss.provider_symbol
        FROM security_sources ss JOIN securities s ON s.id = ss.security_id
    """)
    for r in df.itertuples(index=False):
        if r.symbol in targets and r.provider_symbol:
            targets[r.symbol] = {"provider": r.provider or "yahoo", "fetch_symbol": r.provider_symbol}
    return targets


def upsert_source(security_id: int, provider: str, provider_symbol: Optional[str],
                  quote_currency: Optional[str]) -> None:
    ts = to_iso_ts(pd.Timestamp.utcnow())
    if _IS_POSTGRES:
        sql = _adapt_sql("""
            INSERT INTO security_sources (security_id, provider, provider_symbol, quote_currency, confirmed_at)
            VALUES (?, ?, ?, ?, ?)
            ON CONFLICT (security_id) DO UPDATE SET
                provider = EXCLUDED.provider, provider_symbol = EXCLUDED.provider_symbol,
                quote_currency = EXCLUDED.quote_currency, confirmed_at = EXCLUDED.confirmed_at
        """)
    else:
        sql = """
            INSERT OR REPLACE INTO security_sources
                (security_id, provider, provider_symbol, quote_currency, confirmed_at)
            VALUES (?, ?, ?, ?, ?)
        """
    with get_conn() as conn:
        conn.cursor().execute(sql, (security_id, provider, provider_symbol, quote_currency, ts))
        conn.commit()
    apply_currency_override(security_id)


def delete_source(security_id: int) -> None:
    with get_conn() as conn:
        conn.cursor().execute(_adapt_sql("DELETE FROM security_sources WHERE security_id=?"), (security_id,))
        conn.commit()


def apply_currency_override(security_id: int) -> None:
    """Copy a confirmed quote currency into securities_cache (creating the row if needed)."""
    src = get_source(security_id)
    if not src or not src.get("quote_currency"):
        return
    ccy = src["quote_currency"]
    if _IS_POSTGRES:
        sql = _adapt_sql("""
            INSERT INTO securities_cache (security_id, currency) VALUES (?, ?)
            ON CONFLICT (security_id) DO UPDATE SET currency = EXCLUDED.currency
        """)
    else:
        sql = """
            INSERT INTO securities_cache (security_id, currency) VALUES (?, ?)
            ON CONFLICT(security_id) DO UPDATE SET currency = excluded.currency
        """
    with get_conn() as conn:
        conn.cursor().execute(sql, (security_id, ccy))
        conn.commit()


def delete_prices(security_id: int) -> int:
    """Drop a security's stored price history (before refetching it from another listing)."""
    with get_conn() as conn:
        cur = conn.cursor()
        cur.execute(_adapt_sql("DELETE FROM prices WHERE security_id=?"), (security_id,))
        n = cur.rowcount
        conn.commit()
    return n


def set_isin(security_id: int, isin: Optional[str]) -> None:
    with get_conn() as conn:
        conn.cursor().execute(_adapt_sql("UPDATE securities SET isin=? WHERE id=?"),
                              (isin or None, security_id))
        conn.commit()


def get_security_id_by_isin(isin: str) -> Optional[int]:
    df = _read_sql("SELECT id FROM securities WHERE isin=?", (isin,))
    return int(df.iloc[0]["id"]) if not df.empty else None


def list_data_sources() -> pd.DataFrame:
    """One row per security: identity, where prices come from, and the stored price range."""
    return _read_sql("""
        SELECT s.id AS security_id,
               s.yahoo_ticker AS symbol,
               s.isin,
               COALESCE(sc.longName, sc.shortName) AS name,
               sc.exchange,
               sc.currency,
               ss.provider,
               ss.provider_symbol,
               ss.quote_currency,
               ss.confirmed_at,
               p.n_prices,
               p.first_price_date,
               p.last_price_date
        FROM securities s
        LEFT JOIN securities_cache sc ON sc.security_id = s.id
        LEFT JOIN security_sources ss ON ss.security_id = s.id
        LEFT JOIN (
            SELECT security_id, COUNT(*) AS n_prices,
                   MIN(date) AS first_price_date, MAX(date) AS last_price_date
            FROM prices GROUP BY security_id
        ) p ON p.security_id = s.id
        ORDER BY s.yahoo_ticker
    """)


def get_last_buy(security_id: int) -> Optional[dict]:
    """Most recent buy (date, EUR price) across portfolios — the reference for price sanity checks."""
    df = _read_sql("""
        SELECT date, price FROM transactions
        WHERE security_id=? AND LOWER(type)='buy' AND price > 0
        ORDER BY date DESC LIMIT 1
    """, (security_id,))
    return df.iloc[0].to_dict() if not df.empty else None


def get_close_on_or_before(security_id: int, date: str) -> Optional[dict]:
    """Native-currency close on (or the last trading day before) date."""
    df = _read_sql("""
        SELECT date, close, adj_close FROM prices
        WHERE security_id=? AND date <= ? AND (close > 0 OR adj_close > 0)
        ORDER BY date DESC LIMIT 1
    """, (security_id, str(date)[:10]))
    if df.empty:
        return None
    r = df.iloc[0]
    close = r["close"] if pd.notna(r["close"]) and r["close"] else r["adj_close"]
    return {"date": str(r["date"])[:10], "close": float(close)}

"""
Price providers — where daily price history comes from.

Every provider returns the same shape, so the fetcher doesn't care which one
served a security: {fetch_symbol: DataFrame[date, open, high, low, close,
adj_close, volume]} with ISO date strings and prices in the listing's own
currency (conversion to EUR happens on read, see db_utils/fx.py).

Yahoo is the only provider today. Adding one means subclassing PriceProvider
and registering it in PROVIDERS; security_sources.provider picks it per security.
"""
import logging
import time
from typing import Dict, List, Optional

import pandas as pd

PRICE_COLUMNS = ["date", "open", "high", "low", "close", "adj_close", "volume"]


class RateLimited(Exception):
    """The provider refused further requests; stop the run instead of hammering it."""


class PriceProvider:
    name = ""

    def fetch_history(self, symbols: List[str], start: Optional[str] = None,
                      period: Optional[str] = None, max_retries: int = 3) -> Dict[str, pd.DataFrame]:
        raise NotImplementedError

    def quote_currency(self, symbol: str) -> Optional[str]:
        raise NotImplementedError


def normalize_history(raw: pd.DataFrame) -> pd.DataFrame:
    """Provider-agnostic cleanup: column names, ISO dates, adj_close fallback, no empty rows."""
    hist = raw.reset_index().rename(columns={
        "Date": "date", "Datetime": "date", "Open": "open", "High": "high", "Low": "low",
        "Close": "close", "Adj Close": "adj_close", "Volume": "volume",
    })
    for col in PRICE_COLUMNS:
        if col not in hist.columns:
            hist[col] = None
    hist["date"] = pd.to_datetime(hist["date"]).dt.strftime("%Y-%m-%d")
    # Cast to numeric first to avoid pandas object-downcast FutureWarning.
    hist["adj_close"] = pd.to_numeric(hist["adj_close"], errors="coerce")
    hist["close"] = pd.to_numeric(hist["close"], errors="coerce")
    hist["adj_close"] = hist["adj_close"].fillna(hist["close"])
    hist = hist.dropna(subset=["date"])
    hist = hist.loc[hist["adj_close"].notna() | hist["close"].notna()]
    return hist[PRICE_COLUMNS].reset_index(drop=True)


class YahooProvider(PriceProvider):
    name = "yahoo"

    def fetch_history(self, symbols, start=None, period=None, max_retries=3):
        import yfinance as yf
        if not symbols:
            return {}
        df = None
        for attempt in range(max_retries):
            try:
                df = yf.download(
                    tickers=list(symbols),
                    start=start,
                    period=None if start else period,
                    interval="1d",
                    group_by="ticker",
                    # Raw (split-adjusted) closes, so market values match what was
                    # actually traded; 'Adj Close' still carries dividend-adjusted prices.
                    auto_adjust=False,
                    threads=True,
                    progress=False,
                )
                break
            except Exception as e:
                msg = str(e).lower()
                if "rate limit" in msg or "too many requests" in msg:
                    raise RateLimited(str(e)) from e
                logging.warning("Yahoo download failed (attempt %d/%d): %s", attempt + 1, max_retries, e)
                time.sleep(2 ** (attempt + 1))
        if df is None:
            logging.error("Failed to fetch Yahoo prices after %d attempts: %s", max_retries, symbols)
            return {}

        out = {}
        for sym in symbols:
            if isinstance(df.columns, pd.MultiIndex):
                if sym not in df.columns.levels[0]:
                    continue
                raw = df[sym]
            elif len(symbols) == 1:
                raw = df
            else:
                continue
            hist = normalize_history(raw)
            if not hist.empty:
                out[sym] = hist
        return out

    def quote_currency(self, symbol):
        import yfinance as yf
        try:
            return yf.Ticker(symbol).fast_info.currency or None
        except Exception:
            logging.warning("No quote currency from Yahoo for %s", symbol)
            return None


PROVIDERS = {p.name: p for p in (YahooProvider(),)}


def get_provider(name: Optional[str]) -> PriceProvider:
    return PROVIDERS.get(name or "yahoo") or PROVIDERS["yahoo"]

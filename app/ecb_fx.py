"""
ECB euro reference rates — the fallback FX source when Yahoo has no rate.

The ECB publishes one rate per working day (~16:00 CET) for ~30 currencies,
quoted as "units of currency per 1 EUR". Vestis stores "EUR per 1 unit of
base currency", so the value is inverted. Free, no key.
"""
import io
import logging
from typing import Optional

import pandas as pd
import requests

ECB_URL = "https://data-api.ecb.europa.eu/service/data/EXR/D.{ccy}.EUR.SP00.A"

# Currencies the ECB publishes reference rates for. Asking for anything else
# doesn't 404 promptly — the request just hangs until the timeout.
ECB_CURRENCIES = {
    "USD", "JPY", "BGN", "CZK", "DKK", "GBP", "HUF", "PLN", "RON", "SEK", "CHF", "ISK", "NOK",
    "TRY", "AUD", "BRL", "CAD", "CNY", "HKD", "IDR", "ILS", "INR", "KRW", "MXN", "MYR", "NZD",
    "PHP", "SGD", "THB", "ZAR",
}


def parse_ecb_csv(text: str, base: str) -> pd.DataFrame:
    """ECB csvdata → DataFrame[date, base_currency, target_currency, rate] (rate = EUR per 1 base)."""
    cols = ["date", "base_currency", "target_currency", "rate"]
    if not text or not text.strip():
        return pd.DataFrame(columns=cols)
    raw = pd.read_csv(io.StringIO(text), usecols=["TIME_PERIOD", "OBS_VALUE"])
    raw["OBS_VALUE"] = pd.to_numeric(raw["OBS_VALUE"], errors="coerce")
    raw = raw[raw["OBS_VALUE"] > 0]
    return pd.DataFrame({
        "date": pd.to_datetime(raw["TIME_PERIOD"]).dt.strftime("%Y-%m-%d"),
        "base_currency": base,
        "target_currency": "EUR",
        "rate": 1.0 / raw["OBS_VALUE"],
    })[cols].reset_index(drop=True)


def fetch_ecb_rates(base: str, start: str, end: Optional[str] = None,
                    timeout: float = 20) -> pd.DataFrame:
    """Daily ECB rates for base→EUR between start and end (inclusive). Empty on failure
    or when the ECB doesn't publish that currency."""
    base = base.upper()
    if base not in ECB_CURRENCIES:
        return parse_ecb_csv("", base)
    params = {"startPeriod": start[:10], "format": "csvdata"}
    if end:
        params["endPeriod"] = end[:10]
    try:
        r = requests.get(ECB_URL.format(ccy=base), params=params, timeout=timeout)
        if r.status_code == 404:  # not an ECB reference currency, or no data in range
            return parse_ecb_csv("", base)
        r.raise_for_status()
        return parse_ecb_csv(r.text, base)
    except Exception as e:
        logging.warning("ECB FX fetch failed for %s: %s", base, e)
        return parse_ecb_csv("", base)

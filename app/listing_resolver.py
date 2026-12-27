"""
Listing resolver — find and rank the Yahoo listings a security trades under.

Candidates come from two places:
  * OpenFIGI (ISIN → every exchange listing), mapped to Yahoo suffixes. These
    are confirmed to be the same instrument.
  * The base symbol tried with common European suffixes. These are guesses —
    a bare "SAP" is the NYSE ADR, not the XETRA share — so they're flagged
    when an ISIN is known and OpenFIGI didn't list them.

Each candidate is probed on Yahoo (3 months of daily bars + quote metadata)
and scored. The score favours what makes price data trustworthy: real
trading turnover (no stale quotes on a sleepy regional exchange), fresh
bars, full fundamentals on Yahoo (primary listings carry them, secondary
ones often don't), and — as a tie-breaker — quoting in EUR.
"""
import difflib
import logging
import math
import os
import re
import time
from typing import Callable, Dict, List, Optional

import pandas as pd
import requests

from price_providers import get_provider

OPENFIGI_URL = "https://api.openfigi.com/v3/mapping"

# OpenFIGI exchange codes → Yahoo suffix ("" = US composite, no suffix).
# GR is the German composite — ETFs on XETRA often only appear under it.
EXCH_TO_YAHOO = {
    "US": "",
    "GY": ".DE", "GR": ".DE", "GF": ".F", "GM": ".MU", "GS": ".SG", "GD": ".DU", "GB": ".BE",
    "GH": ".HM", "GI": ".HA",
    "NA": ".AS", "FP": ".PA", "BB": ".BR", "PL": ".LS", "ID": ".IR", "IM": ".MI",
    "SM": ".MC", "SW": ".SW", "SE": ".SW", "VX": ".SW", "LN": ".L", "AV": ".VI",
    "DC": ".CO", "SS": ".ST", "NO": ".OL", "FH": ".HE",
    "CN": ".TO", "CT": ".TO", "JT": ".T", "HK": ".HK", "AT": ".AX", "AU": ".AX",
}

# Suffixes tried against the base symbol when there's no ISIN (or to widen the search).
GUESS_SUFFIXES = ["", ".DE", ".F", ".MU", ".SW", ".AS", ".PA", ".L", ".MI", ".VI"]
_KNOWN_SUFFIXES = {v for v in EXCH_TO_YAHOO.values() if v} | {s for s in GUESS_SUFFIXES if s}

_MINOR_UNITS = {"GBp": ("GBP", 100.0), "GBX": ("GBP", 100.0), "ZAc": ("ZAR", 100.0), "ILA": ("ILS", 100.0)}

_LEGAL_FORMS = re.compile(
    r"\b(se|ag|sa|nv|n\.v\.|plc|inc|corp|corporation|co|company|ltd|limited|holding|holdings|"
    r"group|kgaa|gmbh|asa|ab|oyj|spa|s\.p\.a\.|class [a-c]|cl [a-c]|reg|registered|shs|"
    r"the|ord|adr|vz|st|namens-aktien|inhaber-aktien|ucits|etf|acc|dist)\b"
)


# ── ISIN ─────────────────────────────────────────────────────────────────────

def normalize_isin(isin: Optional[str]) -> Optional[str]:
    return re.sub(r"\s+", "", isin).upper() if isin else None


def isin_is_valid(isin: Optional[str]) -> bool:
    """Format + check digit (Luhn over the letters-as-numbers expansion)."""
    isin = normalize_isin(isin)
    if not isin or not re.fullmatch(r"[A-Z]{2}[A-Z0-9]{9}[0-9]", isin):
        return False
    digits = "".join(str(int(c, 36)) for c in isin[:-1])
    total = 0
    for i, d in enumerate(reversed(digits)):
        n = int(d)
        if i % 2 == 0:
            n *= 2
            if n > 9:
                n -= 9
        total += n
    return (10 - total % 10) % 10 == int(isin[-1])


# ── OpenFIGI ─────────────────────────────────────────────────────────────────

def _openfigi_key() -> Optional[str]:
    key = os.environ.get("OPENFIGI_API_KEY", "").strip()
    if key:
        return key
    try:
        from config_utils import get_config
        return (get_config("openfigi_api_key") or "").strip() or None
    except Exception:
        return None


def openfigi_lookup(isins: List[str], api_key: Optional[str] = None,
                    timeout: float = 20) -> Dict[str, List[dict]]:
    """{isin: [{ticker, exchCode, name, securityType}, ...]} — all listings OpenFIGI knows.
    Works without a key at a lower rate limit (10 ISINs per request, 25 requests/min)."""
    api_key = api_key if api_key is not None else _openfigi_key()
    headers = {"Content-Type": "application/json"}
    if api_key:
        headers["X-OPENFIGI-APIKEY"] = api_key
    per_request = 100 if api_key else 10
    out: Dict[str, List[dict]] = {}
    isins = [normalize_isin(i) for i in isins if i]
    for i in range(0, len(isins), per_request):
        chunk = isins[i:i + per_request]
        jobs = [{"idType": "ID_ISIN", "idValue": isin} for isin in chunk]
        for attempt in range(3):
            try:
                r = requests.post(OPENFIGI_URL, json=jobs, headers=headers, timeout=timeout)
                if r.status_code == 429:
                    time.sleep(7 * (attempt + 1))
                    continue
                r.raise_for_status()
                for isin, res in zip(chunk, r.json()):
                    out[isin] = res.get("data") or []
                break
            except Exception as e:
                logging.warning("OpenFIGI lookup failed (%s): %s", ", ".join(chunk), e)
                time.sleep(2)
        if i + per_request < len(isins):
            time.sleep(0.3 if api_key else 2.5)
    return out


def yahoo_symbol_from_figi(ticker: str, exch_code: str) -> Optional[str]:
    suffix = EXCH_TO_YAHOO.get(exch_code)
    if suffix is None or not ticker:
        return None
    # OpenFIGI writes share classes with a slash ("BRK/B"); Yahoo uses a dash.
    t = ticker.strip().rstrip("/").replace("/", "-").replace(" ", "-")
    return f"{t}{suffix}"


# ── Candidates ───────────────────────────────────────────────────────────────

def base_symbol(symbol: str) -> str:
    for suf in sorted(_KNOWN_SUFFIXES, key=len, reverse=True):
        if symbol.upper().endswith(suf.upper()):
            return symbol[: -len(suf)]
    return symbol


def _ticker_key(symbol: str) -> str:
    """OpenFIGI and Yahoo spell share classes differently (NOVOB vs NOVO-B.CO)."""
    base = base_symbol(symbol)
    return re.sub(r"[-./ ]", "", base).upper() + symbol[len(base):].upper()


def yahoo_search_symbols(isin: str) -> List[dict]:
    """Yahoo's own ISIN lookup — its symbols are the same instrument by definition."""
    try:
        import yfinance as yf
        return [{"symbol": q["symbol"], "name": q.get("longname") or q.get("shortname")}
                for q in yf.Search(isin, max_results=10).quotes if q.get("symbol")]
    except Exception as e:
        logging.warning("Yahoo ISIN search failed for %s: %s", isin, e)
        return []


def candidate_symbols(current_symbol: Optional[str], figi_rows: List[dict],
                      yahoo_rows: Optional[List[dict]] = None) -> Dict[str, dict]:
    """{yahoo_symbol: {"isin_confirmed": bool, "figi_name": str|None, "exch_code": str|None}}"""
    cands: Dict[str, dict] = {}
    for row in figi_rows:
        sym = yahoo_symbol_from_figi(row.get("ticker"), row.get("exchCode"))
        if sym and sym not in cands:
            cands[sym] = {"isin_confirmed": True, "figi_name": row.get("name"),
                          "exch_code": row.get("exchCode")}
    for row in yahoo_rows or []:
        cands.setdefault(row["symbol"], {"isin_confirmed": True, "figi_name": row.get("name"),
                                         "exch_code": None})
    confirmed_keys = {_ticker_key(s) for s, c in cands.items() if c["isin_confirmed"]}
    if current_symbol:
        base = base_symbol(current_symbol)
        for sym in [current_symbol] + [f"{base}{s}" for s in GUESS_SUFFIXES]:
            cands.setdefault(sym, {"isin_confirmed": _ticker_key(sym) in confirmed_keys,
                                   "figi_name": None, "exch_code": None})
    return cands


# ── Probing & scoring ────────────────────────────────────────────────────────

def _norm_name(name: Optional[str]) -> str:
    n = (name or "").lower().replace("&", " and ")
    n = re.sub(r"[^a-z0-9 .]", " ", n)
    n = _LEGAL_FORMS.sub(" ", n)
    return " ".join(n.replace(".", " ").split())


def name_similarity(a: Optional[str], b: Optional[str]) -> Optional[float]:
    """0..1, None when either side is unknown."""
    a, b = _norm_name(a), _norm_name(b)
    if not a or not b:
        return None
    ta, tb = set(a.split()), set(b.split())
    overlap = len(ta & tb) / max(1, min(len(ta), len(tb)))
    return max(overlap, difflib.SequenceMatcher(None, a, b).ratio())


def _ecb_latest(ccy: str) -> Optional[float]:
    from ecb_fx import fetch_ecb_rates
    df = fetch_ecb_rates(ccy, (pd.Timestamp.utcnow() - pd.Timedelta(days=10)).strftime("%Y-%m-%d"))
    return float(df["rate"].iloc[-1]) if not df.empty else None


def default_fx_to_eur(currency: Optional[str]) -> Optional[float]:
    """EUR per 1 unit of currency (minor units like GBp handled). DB first, ECB as fallback."""
    if not currency:
        return None
    major, div = _MINOR_UNITS.get(currency, (currency.upper(), 1.0))
    if major == "EUR":
        return 1.0 / div
    rate = None
    try:
        import db_utils as db
        rate = db.get_latest_fx_rate_or_none(major)
    except Exception:
        pass
    if rate is None:
        rate = _ecb_latest(major)
    return rate / div if rate else None


def _yahoo_meta(symbol: str, full: bool) -> dict:
    import yfinance as yf
    t = yf.Ticker(symbol)
    meta = {}
    try:
        fi = t.fast_info
        meta["currency"] = fi.currency
        meta["exchange"] = fi.exchange
    except Exception:
        pass
    if full:
        try:
            info = t.info or {}
            meta.update({
                "name": info.get("longName") or info.get("shortName"),
                "quote_type": info.get("quoteType"),
                "has_fundamentals": bool(info.get("marketCap") or info.get("sector")
                                         or info.get("totalAssets")),
                "exchange_name": info.get("fullExchangeName") or info.get("exchange"),
            })
            meta["currency"] = meta.get("currency") or info.get("currency")
        except Exception:
            pass
    return meta


def score_candidate(c: dict, ref_name: Optional[str], current_symbol: Optional[str],
                    isin_known: bool, today: Optional[pd.Timestamp] = None) -> dict:
    """Adds score/reasons/warnings to a probed candidate dict (mutates and returns it)."""
    today = today or pd.Timestamp.utcnow().tz_localize(None).normalize()
    reasons, warnings = [], []
    if not c.get("n_bars"):
        c.update(score=None, reasons=[], warnings=["no price data on Yahoo"])
        return c

    score = 0.0
    turnover = c.get("turnover_eur")
    if turnover is not None and turnover > 0:
        pts = max(0.0, min(100.0, 10 * math.log10(turnover)))
        score += pts
        reasons.append(f"median daily turnover ≈ €{turnover:,.0f}")
    elif turnover == 0:
        warnings.append("no reported trading volume — quotes may be stale")
    else:
        warnings.append("turnover unknown (currency not reported)")
        score += 30

    age = (today - pd.Timestamp(c["last_date"])).days
    if age > 7:
        score -= 40
        warnings.append(f"last price is {age} days old")

    if c.get("volume_days_ratio") is not None and c["volume_days_ratio"] < 0.5:
        score -= 15
        warnings.append(f"traded on only {c['volume_days_ratio']:.0%} of days")

    if c.get("has_fundamentals"):
        score += 10
        reasons.append("full fundamentals on Yahoo")

    ccy = c.get("currency")
    if ccy == "EUR":
        score += 5
        reasons.append("quoted in EUR (no FX conversion)")
    elif ccy in _MINOR_UNITS:
        warnings.append(f"quoted in minor units ({ccy}) — prices are /100 of the major currency")
    elif not ccy:
        score -= 10
        warnings.append("Yahoo reports no currency")

    if c.get("isin_confirmed"):
        score += 5
        reasons.append("same ISIN (OpenFIGI)")
    elif isin_known:
        score -= 15
        warnings.append("not confirmed for this ISIN — could be an ADR or another share class")

    sim = name_similarity(ref_name, c.get("name") or c.get("figi_name"))
    c["name_similarity"] = sim
    # Only for guesses: a listing confirmed by ISIN is the instrument, whatever
    # abbreviation a data source uses for its name ("VANG FTSE HDY USDD").
    if sim is not None and sim < 0.5 and not c.get("isin_confirmed"):
        score -= 50
        warnings.append(f"name “{c.get('name')}” doesn't match “{ref_name}”")

    if current_symbol and c["symbol"] == current_symbol:
        score += 3
        reasons.append("current listing")

    c.update(score=round(score, 1), reasons=reasons, warnings=warnings)
    return c


def probe_candidates(cands: Dict[str, dict],
                     fx_to_eur: Callable[[Optional[str]], Optional[float]] = default_fx_to_eur,
                     full_info_top: int = 5) -> List[dict]:
    """Fetch 3 months of bars for every candidate (one batch request) and quote
    metadata for those that have data."""
    symbols = list(cands)
    hists = get_provider("yahoo").fetch_history(symbols, period="3mo") if symbols else {}
    probed = []
    for sym in symbols:
        c = {"symbol": sym, **cands[sym], "n_bars": 0}
        h = hists.get(sym)
        if h is not None and not h.empty:
            close = h["close"].fillna(h["adj_close"])
            vol = pd.to_numeric(h["volume"], errors="coerce").fillna(0)
            c.update(
                n_bars=int(len(h)),
                last_date=str(h["date"].iloc[-1]),
                last_close=float(close.iloc[-1]),
                median_turnover_native=float((close * vol).median()),
                volume_days_ratio=float((vol > 0).mean()),
            )
        probed.append(c)

    with_data = [c for c in probed if c["n_bars"]]
    for c in with_data:
        c.update(_yahoo_meta(c["symbol"], full=False))
        rate = fx_to_eur(c.get("currency"))
        c["last_close_eur"] = c["last_close"] * rate if rate else None
        c["turnover_eur"] = c["median_turnover_native"] * rate if rate else None
        time.sleep(0.2)
    # Full info is the slow/rate-limited call: only for the most liquid few.
    for c in sorted(with_data, key=lambda c: c.get("turnover_eur") or 0, reverse=True)[:full_info_top]:
        c.update({k: v for k, v in _yahoo_meta(c["symbol"], full=True).items() if v is not None})
        time.sleep(0.3)
    return probed


def recommend(isin: Optional[str] = None, current_symbol: Optional[str] = None,
              ref_name: Optional[str] = None, figi_rows: Optional[List[dict]] = None,
              fx_to_eur: Callable = default_fx_to_eur, search_yahoo: bool = True) -> dict:
    """Rank the Yahoo listings for one security. Pass figi_rows to skip the
    OpenFIGI call (batch callers look up many ISINs at once)."""
    isin = normalize_isin(isin)
    if isin and figi_rows is None:
        figi_rows = openfigi_lookup([isin]).get(isin, [])
    figi_rows = figi_rows or []
    ref_name = ref_name or next((r.get("name") for r in figi_rows if r.get("name")), None)

    yahoo_rows = yahoo_search_symbols(isin) if isin and search_yahoo else []
    cands = candidate_symbols(current_symbol, figi_rows, yahoo_rows)
    probed = probe_candidates(cands, fx_to_eur=fx_to_eur)
    isin_known = bool(isin and (figi_rows or yahoo_rows))
    for c in probed:
        score_candidate(c, ref_name, current_symbol, isin_known)
    ranked = sorted(probed, key=lambda c: (c["score"] is not None, c["score"] or 0), reverse=True)
    best = ranked[0] if ranked and ranked[0]["score"] is not None else None
    # Switching listings means replacing the price history — only worth it when
    # the current listing has a problem, not for a few more points of liquidity.
    current = next((c for c in probed if c["symbol"] == current_symbol), None)
    alternative = None
    if best and current is not None and current_is_healthy(current) and best is not current:
        alternative, best = best["symbol"], current
    return {
        "isin": isin,
        "current_symbol": current_symbol,
        "reference_name": ref_name,
        "openfigi_listings": len(figi_rows),
        "recommended": best["symbol"] if best else None,
        "alternative": alternative,
        "candidates": ranked,
    }


HEALTHY_MIN_TURNOVER_EUR = 100_000


def current_is_healthy(c: dict) -> bool:
    """Fresh data, no warnings (stale, gaps, wrong currency, unconfirmed ISIN …)
    and real trading — good enough that a switch wouldn't improve the data."""
    return (c.get("score") is not None and not c.get("warnings")
            and (c.get("turnover_eur") or 0) >= HEALTHY_MIN_TURNOVER_EUR)

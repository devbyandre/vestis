"""Message text helpers shared by the alert engine and the digest (pure, no DB)."""
import json
import re
from typing import Optional
from urllib.parse import urlencode

import telegram_client as tg


def md(text: str) -> str:
    return tg.md_escape(text)


_LEGAL_FORM = re.compile(r"[,.]?\s+(inc|corp|corporation|co|company|ag|se|sa|nv|plc|ltd|limited|holding|holdings|"
                         r"group|kgaa|& co|aktiengesellschaft|a/s|asa|ab)\.?$", re.I)


def short_name(name: Optional[str], symbol: str) -> str:
    """Company name without legal form or bracketed parts ("Microsoft Corporation" -> "Microsoft")."""
    if not name or not isinstance(name, str):
        return symbol
    n = re.sub(r"\s*\(.*?\)", "", name).strip()
    for _ in range(4):
        m = _LEGAL_FORM.sub("", n).strip(" ,.-")
        if m == n:
            break
        n = m
    return n or symbol


def sec_label(name: Optional[str], symbol: Optional[str]) -> str:
    """How messages name a security: *Short name* (SYMBOL), escaped for Telegram."""
    symbol = symbol or "?"
    short = short_name(name, symbol)
    return f"*{md(symbol)}*" if short == symbol else f"*{md(short)}* ({md(symbol)})"


def vestis_link(label: str = "🔎 Open in Vestis", **params) -> tuple | None:
    """(label, url) for the 'open Vestis' button, or None if no URL is configured.
    params become the UI's query string, e.g. tab="technical", symbol="TSM"."""
    url = tg.get_vestis_url()
    if not url:
        return None
    query = urlencode({k: v for k, v in params.items() if v})
    return (label, f"{url}/?{query}" if query else url)


def describe_alert(alert_type: str, params) -> str:
    try:
        p = params if isinstance(params, dict) else json.loads(params or "{}")
    except Exception:
        p = {}
    if alert_type == "price":
        direction = p.get("direction", "")
        threshold = p.get("threshold")
        mode = p.get("mode", "absolute")
        arrow = "above" if direction == "above" else "below"
        icon = "📈" if direction == "above" else "📉"
        if threshold is not None and p.get("basis") == "cost":
            return f"{icon} Price crossed {arrow} {float(threshold):+g}% vs your average cost"
        if threshold and mode == "absolute" and p.get("basis") == "native":
            return f"{icon} Price crossed {arrow} {float(threshold):.2f} (listing currency)"
        if threshold and mode == "absolute":
            return f"{icon} Price crossed {arrow} {float(threshold):.2f}"
        elif threshold and mode == "relative":
            return f"{icon} Price crossed {arrow} {float(threshold)*100:.1f}% threshold"
        return "Price crossing alert"
    if alert_type == "pct_change":
        pct = p.get("pct", 5)
        days = p.get("days", 1)
        direction = p.get("direction", "down")
        icon = "📉" if direction == "down" else "📈"
        period = f"over {days} trading days" if int(days) > 1 else "vs previous close"
        verb = "drop" if direction == "down" else "rise"
        vs = " beyond the market" if p.get("relative_to") == "market" else ""
        return f"{icon} Sudden {verb} >{pct}%{vs} {period}"
    if alert_type == "earnings_soon":
        days = int(p.get("days", 3))
        return "📅 Earnings today" if days == 0 else "📅 Earnings tomorrow" if days == 1 else f"📅 Earnings in ≤{days} days"
    if alert_type == "dividend_soon":
        return "💶 Ex-dividend date coming up"
    if alert_type == "rsi":
        if "direction" in p:
            direction = p.get("direction", "above")
            thr = p.get("threshold", 70)
            if direction == "recover":
                return f"🔄 RSI back above {thr} after oversold"
            if direction == "fade":
                return f"🔄 RSI back below {thr} after overbought"
            if direction == "above":
                return f"📈 RSI overbought — crossed above {thr}"
            else:
                return f"📉 RSI oversold — crossed below {thr}"
        # Legacy combined format
        ob = p.get("overbought", 70)
        os_ = p.get("underbought", 30)
        return f"RSI zone crossed (overbought >{ob} / oversold <{os_})"
    if alert_type in ("ma_crossover", "golden_cross", "death_cross"):
        short = p.get("short", 50)
        long_ = p.get("long", 200)
        ct = p.get("crossover_type", "golden")
        icon = "☀️" if ct == "golden" else "💀"
        return f"{icon} {ct.capitalize()} cross ({short}/{long_} {p.get('ma_type', 'SMA')})"
    if alert_type == "52w":
        typ = p.get("type", "high")
        return "🏔️ New 52-week high" if typ == "high" else "🕳️ New 52-week low"
    if alert_type == "volume_spike":
        mult = p.get("multiplier", 2)
        on = {"down": " on a down day", "up": " on an up day"}.get(p.get("direction"), "")
        return f"📊 Volume spike >{mult}x average{on}"
    if alert_type == "unusual_move":
        direction = p.get("direction", "down")
        icon = "📉" if direction == "down" else "📈" if direction == "up" else "↕️"
        word = {"down": "drop", "up": "rise"}.get(direction, "move")
        return f"{icon} Unusual {word} (>{float(p.get('k', 3)):g}× its usual daily move)"
    if alert_type == "decline_streak":
        return f"📉 Losing streak ({p.get('days', 5)}+ lower closes, ≥{float(p.get('pct', 10)):g}%)"
    if alert_type == "peak_break":
        return f"🛡️ Gain protection — fell {float(p.get('mult', 3)):g}× its daily range below the peak"
    if alert_type == "breakeven":
        return "🔁 Back to break-even — exit without a loss?"
    if alert_type == "buy_setup":
        return f"🛒 Buy setup ({p.get('min_conditions', 2)}+ buy conditions met)"
    if alert_type == "split_pending":
        split_date = p.get("split_date", "?")
        ratio = p.get("ratio", "?")
        return f"🔀 Unrecorded stock split: ratio {ratio} on {split_date} — please add a split transaction in Vestis"
    return alert_type.replace("_", " ").title()

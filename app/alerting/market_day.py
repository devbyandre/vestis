"""Market-wide day: one message when most holdings move together.

On such a day the single-holding rules stay quiet by design (unusual_move
measures each stock on top of the market), so this one message is the whole
story. Sent at most once per trading day.
"""
import logging
from typing import Callable, Optional

import pandas as pd

import middleware as mw
from config_utils import get_config, set_config
from .messages import vestis_link, sec_label
from .quiet_hours import quiet_hours_active
from .rules import rule_settings

Notify = Callable[[str, Optional[tuple]], bool]
MIN_HOLDINGS = 5
KEY = "last_market_day"


def assess(moves: list, breadth: float, min_move: float) -> Optional[dict]:
    """The market-day verdict for a list of holding moves, or None."""
    moves = [m for m in moves if m.get("change") is not None]
    if len(moves) < MIN_HOLDINGS:
        return None
    latest = max(m["date"] for m in moves)
    moves = [m for m in moves if m["date"] == latest]     # skip stale bars (e.g. closed exchanges)
    if len(moves) < MIN_HOLDINGS:
        return None
    changes = pd.Series([m["change"] for m in moves])
    median = float(changes.median())
    sign = 1 if median >= 0 else -1
    along = int((changes * sign > 0).sum())
    if abs(median) < min_move / 100.0 or along / len(moves) < breadth / 100.0:
        return None
    value = sum(m["value"] for m in moves)
    pnl = sum(m["value"] * m["change"] / (1 + m["change"]) for m in moves)
    standouts = sorted((m for m in moves if m["unusual"]), key=lambda m: m["z"] or 0)
    return {"date": latest, "median": median, "along": along, "count": len(moves),
            "pnl": pnl, "pnl_pct": pnl / (value - pnl) if value - pnl else 0.0, "standouts": standouts}


def message(v: dict) -> str:
    word = "down" if v["median"] < 0 else "up"
    icon = "🌧️" if v["median"] < 0 else "☀️"
    lines = [f"{icon} *Broad market move* — {v['along']} of {v['count']} holdings {word}, "
             f"median {v['median'] * 100:+.1f}%",
             f"Portfolio ≈ €{v['pnl']:+,.0f} ({v['pnl_pct'] * 100:+.1f}%) today."]
    if v["standouts"]:
        lines.append("Moved unusually even for this day:")
        for m in v["standouts"][:5]:
            lines.append(f"  • {sec_label(m.get('name'), m['symbol'])} {m['change'] * 100:+.1f}%")
    else:
        lines.append("_No holding stands out — nothing company-specific to act on._")
    return "\n".join(lines)


def send_market_day(notify: Notify) -> bool:
    s = rule_settings()["market_day"]
    if not s.get("enabled", True) or quiet_hours_active():
        return False
    try:
        v = assess(mw.holding_moves(), float(s.get("breadth", 75)), float(s.get("min_move", 1.5)))
    except Exception:
        logging.exception("Market-day check failed")
        return False
    if not v:
        return False
    day = pd.Timestamp(v["date"]).strftime("%Y-%m-%d")
    if get_config(KEY) == day:
        return False
    if notify(message(v), vestis_link("📊 Open portfolio", tab="portfolio")):
        set_config(KEY, day)
        return True
    return False

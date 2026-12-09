"""Automatic alert rules: what each one is for, where it applies and its settings.

Settings live in config `auto_rules` ({rule: {enabled, ...params}}) and are
edited on the Alerts page; anything missing falls back to DEFAULTS. The
defaults were tuned on a year of real portfolio prices: unusual drops at 3×
with the 0.1 % impact floor fired ~25×/year across 38 holdings, losing streaks
at 5 days/10 % ~9×/year, gain protection at 3× and 15 % ~26×/year (the old
flat 5 % daily-drop rule alone: 85×).
"""
import copy

from config_utils import get_config, safe_json_load

# Alert types the automatic rules create (one row per rule and security).
# scope: "holdings" = open positions, "watchlist" = watchlist entries.
RULES = {
    "unusual_move": {
        "intent": "sell", "scope": ("holdings",), "notify_mode": "immediate", "cooldown": 14400,
        "note": "Unusual drop for this stock — check the news, sell or hold?",
        "params": ("k", "min_impact_pct"), "fixed": {"direction": "down"},
    },
    "decline_streak": {
        "intent": "sell", "scope": ("holdings",), "notify_mode": "immediate", "cooldown": 86400,
        "note": "Steady decline — is the thesis still intact?",
        "params": ("days", "pct"),
    },
    "peak_break": {
        "intent": "sell", "scope": ("holdings",), "notify_mode": "immediate", "cooldown": 86400,
        "note": "Gains slipping away — take profit?",
        "params": ("mult", "min_drawdown", "min_gain"),
    },
    "breakeven": {
        "intent": "exit", "scope": ("holdings",), "notify_mode": "immediate", "cooldown": 86400,
        "note": "Back at your cost — a chance to exit without a loss",
        "params": ("depth",),
    },
    "buy_setup": {
        "intent": "buy", "scope": ("holdings", "watchlist"), "notify_mode": "immediate", "cooldown": 7 * 86400,
        "note": "Buy setup — worth a look",
        "params": ("min_conditions", "mos_min", "pullback"),
    },
    "earnings_soon": {
        "intent": "event", "scope": ("holdings", "watchlist"), "notify_mode": "immediate", "cooldown": 86400,
        "note": "Earnings coming up",
        "params": ("days",),
    },
    "dividend_soon": {
        "intent": "event", "scope": ("holdings",), "notify_mode": "immediate", "cooldown": 86400,
        "note": "Ex-dividend date coming up — selling before it forgoes the dividend",
        "params": ("days",),
    },
}
RULE_TYPES = tuple(RULES)

DEFAULTS = {
    "unusual_move":   {"enabled": True, "k": 3, "min_impact_pct": 0.1},
    "decline_streak": {"enabled": True, "days": 5, "pct": 10},
    "peak_break":     {"enabled": True, "mult": 3, "min_drawdown": 15, "min_gain": 5},
    "breakeven":      {"enabled": True, "depth": 10},
    "buy_setup":      {"enabled": True, "holdings": True, "watchlist": True,
                       "min_conditions": 2, "mos_min": 25, "pullback": 15},
    "earnings_soon":  {"enabled": True, "holdings": True, "watchlist": True, "days": 1},
    "dividend_soon":  {"enabled": True, "days": 2},
    "market_day":     {"enabled": True, "breadth": 75, "min_move": 1.5},
}
# Every rule can go to the daily digest instead of a push ("push": false).


def rule_settings() -> dict:
    """DEFAULTS overlaid with what's saved in config `auto_rules`."""
    saved = safe_json_load(get_config("auto_rules"), {}) or {}
    out = copy.deepcopy(DEFAULTS)
    for rule, values in saved.items():
        if rule in out and isinstance(values, dict):
            out[rule].update(values)
    return out


def params_for(rule: str, settings: dict) -> dict:
    spec = RULES[rule]
    p = {k: settings[rule][k] for k in spec["params"]}
    p.update(spec.get("fixed", {}))
    return p


def notify_mode(rule: str, settings: dict) -> str:
    return RULES[rule]["notify_mode"] if settings[rule].get("push", True) else "digest_daily"


def applies(rule: str, settings: dict, held: bool, watched: bool) -> bool:
    s = settings[rule]
    if not s.get("enabled", True):
        return False
    scope = RULES[rule]["scope"]
    return ((held and "holdings" in scope and s.get("holdings", True))
            or (watched and "watchlist" in scope and s.get("watchlist", True)))

"""Validation of user-supplied alert parameters (pure, no DB access)."""

_DIRECTIONS = {
    "price": ("above", "below"),
    "rsi": ("above", "below", "recover", "fade"),
    "pct_change": ("up", "down"),
    "unusual_move": ("down", "up", "both"),
}


def _num(params, key, default, lo=None, hi=None, integer=False, lo_open=False):
    raw = params.get(key, default)
    if raw is None or raw == "":
        raise ValueError(f"'{key}' is required")
    try:
        val = float(raw)
    except (TypeError, ValueError):
        raise ValueError(f"'{key}' must be a number")
    if integer:
        if val != int(val):
            raise ValueError(f"'{key}' must be a whole number")
        val = int(val)
    if lo is not None and (val <= lo if lo_open else val < lo):
        raise ValueError(f"'{key}' must be {'>' if lo_open else '>='} {lo:g}")
    if hi is not None and val > hi:
        raise ValueError(f"'{key}' must be <= {hi:g}")
    return val


def _choice(params, key, default, options):
    val = params.get(key, default)
    if val not in options:
        raise ValueError(f"'{key}' must be one of: {', '.join(options)}")
    return val


ALERT_TYPES = ("price", "rsi", "ma_crossover", "52w", "volume_spike",
               "pct_change", "earnings_soon", "mos",
               "unusual_move", "decline_streak", "peak_break", "breakeven", "buy_setup", "dividend_soon")


def validate_alert_params(alert_type: str, params: dict) -> dict:
    """Return params with known keys type-checked and coerced.

    Unknown keys are kept (advanced settings such as rearm_gap).
    Raises ValueError with a user-readable message.
    """
    if alert_type not in ALERT_TYPES:
        raise ValueError(f"Unknown alert type '{alert_type}'")
    p = dict(params or {})

    if alert_type == "price":
        p["basis"] = _choice(p, "basis", "eur", ("eur", "native", "cost"))
        if p["basis"] == "cost":            # % vs average cost, e.g. +20 or -10
            p["threshold"] = _num(p, "threshold", None, lo=-100, hi=10000, lo_open=True)
        elif p.get("mode", "absolute") == "absolute":
            p["threshold"] = _num(p, "threshold", None, lo=0, lo_open=True)
        else:
            p["threshold"] = _num(p, "threshold", None)
        p["direction"] = _choice(p, "direction", "above", _DIRECTIONS["price"])
    elif alert_type == "rsi":
        p["threshold"] = _num(p, "threshold", 70, lo=1, hi=99)
        p["direction"] = _choice(p, "direction", "above", _DIRECTIONS["rsi"])
    elif alert_type == "ma_crossover":
        p["short"] = _num(p, "short", 50, lo=2, integer=True)
        p["long"] = _num(p, "long", 200, lo=3, integer=True)
        if p["short"] >= p["long"]:
            raise ValueError("'short' must be smaller than 'long'")
        p["crossover_type"] = _choice(p, "crossover_type", "golden", ("golden", "death"))
        p["ma_type"] = _choice(p, "ma_type", "SMA", ("SMA", "EMA"))
    elif alert_type == "52w":
        p["type"] = _choice(p, "type", "high", ("high", "low"))
        p["quiet_days"] = _num(p, "quiet_days", 20, lo=0, hi=250, integer=True)
    elif alert_type == "volume_spike":
        p["multiplier"] = _num(p, "multiplier", 2.0, lo=1, lo_open=True)
        p["lookback"] = _num(p, "lookback", 20, lo=5, hi=250, integer=True)
        p["direction"] = _choice(p, "direction", "any", ("any", "down", "up"))
    elif alert_type == "pct_change":
        p["pct"] = _num(p, "pct", 5, lo=0, hi=100, lo_open=True)
        p["direction"] = _choice(p, "direction", "down", _DIRECTIONS["pct_change"])
        p["days"] = _num(p, "days", 1, lo=1, hi=60, integer=True)
        p["relative_to"] = _choice(p, "relative_to", "none", ("none", "market"))
    elif alert_type == "earnings_soon":
        p["days"] = _num(p, "days", 3, lo=0, hi=60, integer=True)
    elif alert_type == "dividend_soon":
        p["days"] = _num(p, "days", 2, lo=0, hi=30, integer=True)
    elif alert_type == "mos":
        p["threshold_pct"] = _num(p, "threshold_pct", 0.25, lo=0, hi=1, lo_open=True)
    elif alert_type == "unusual_move":
        p["k"] = _num(p, "k", 3, lo=1, hi=10)
        p["direction"] = _choice(p, "direction", "down", _DIRECTIONS["unusual_move"])
        p["min_impact_pct"] = _num(p, "min_impact_pct", 0, lo=0, hi=100)
    elif alert_type == "decline_streak":
        p["days"] = _num(p, "days", 5, lo=2, hi=30, integer=True)
        p["pct"] = _num(p, "pct", 10, lo=0, hi=100, lo_open=True)
    elif alert_type == "peak_break":
        p["mult"] = _num(p, "mult", 3, lo=0.5, hi=20)
        p["lookback"] = _num(p, "lookback", 120, lo=20, hi=500, integer=True)
        p["min_gain"] = _num(p, "min_gain", 5, lo=0, hi=1000)
        p["min_drawdown"] = _num(p, "min_drawdown", 15, lo=0, hi=90)
    elif alert_type == "breakeven":
        p["depth"] = _num(p, "depth", 10, lo=0, hi=100, lo_open=True)
        if p.get("cost") not in (None, ""):
            p["cost"] = _num(p, "cost", None, lo=0, lo_open=True)
        else:
            p.pop("cost", None)        # use the position's average cost
    elif alert_type == "buy_setup":
        p["min_conditions"] = _num(p, "min_conditions", 2, lo=1, hi=4, integer=True)
        p["mos_min"] = _num(p, "mos_min", 25, lo=0, hi=100, lo_open=True)
        p["pullback"] = _num(p, "pullback", 15, lo=0, hi=90, lo_open=True)
    return p

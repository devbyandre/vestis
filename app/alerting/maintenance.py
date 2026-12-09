"""Automatic alerts: one row per rule (see rules.py) and security.

Rows are kept rather than recreated, so switching one off in the UI sticks: an
inactive automatic row is left alone unless this module switched it off itself
(position sold, rule disabled), which it marks with AUTO_OFF in the row's state
and undoes when the reason goes away.

Automatic alerts of the older kinds (95 % trailing stops, recovery to buy
price, 5 % daily drop, watchlist SMA20/50 crosses) are retired: switched off
once, with their trigger history kept. Older "Earnings in 3 days" rows are
taken over by the earnings rule.
"""
import json
import logging

import pandas as pd

import middleware as mw
from .rules import RULES, RULE_TYPES, rule_settings, params_for, applies, notify_mode

AUTO_OFF = "auto_off"
RETIRED = "retired"
LEGACY_TYPES = ("price", "pct_change", "ma_crossover")
# Rows the old maintenance switched off without a marker (e.g. after a sale):
# not muted by you, so the rules may switch them back on.
LEGACY_NOTES = {"Earnings in 3 days"}


def _state(row) -> dict:
    raw = row.get("state")
    if isinstance(raw, dict):
        return raw
    try:
        return json.loads(raw) if isinstance(raw, str) and raw else {}
    except ValueError:
        return {}


def _params(row) -> dict:
    try:
        return json.loads(row.get("params") or "{}")
    except ValueError:
        return {}


def _switch_off(row, marker: dict) -> None:
    mw.toggle_alert(int(row["id"]), False)
    mw.db.set_alert_state(int(row["id"]), marker)


def retire_legacy(autos: pd.DataFrame) -> int:
    """Switch off active automatic alerts of the older kinds; history stays."""
    if autos.empty:
        return 0
    old = autos[autos["alert_type"].isin(LEGACY_TYPES) & (autos["active"].astype(int) == 1)]
    stamp = pd.Timestamp.utcnow().strftime("%Y-%m-%d")
    for _, row in old.iterrows():
        _switch_off(row, {RETIRED: stamp})
    if len(old):
        logging.info("Retired %d automatic alerts of the older kinds", len(old))
    return len(old)


def maintain_alerts():
    try:
        holdings = mw.get_holdings()
    except Exception:
        logging.exception("Could not load holdings for maintain_alerts")
        return
    settings = rule_settings()
    held = {int(x) for x in holdings["security_id"]} if not holdings.empty else set()
    watched = set()
    try:
        for symbol in mw.get_watchlist_symbols():
            sec = mw.get_security(symbol)
            if sec:
                watched.add(int(sec["id"]))
    except Exception:
        logging.exception("Could not load the watchlist for maintain_alerts")

    autos = mw.get_automatic_alerts(include_inactive=True)
    try:
        retire_legacy(autos)
    except Exception:
        logging.exception("Could not retire older automatic alerts")

    desired = {}
    for sid in held | watched:
        for rule in RULE_TYPES:
            if applies(rule, settings, sid in held, sid in watched):
                desired[(sid, rule)] = (params_for(rule, settings), notify_mode(rule, settings))

    current = {}
    if not autos.empty:
        rows = autos[autos["alert_type"].isin(RULE_TYPES)].copy()
        rows["active"] = rows["active"].fillna(0).astype(int)
        for _, row in rows.sort_values(["active", "id"]).iterrows():
            current[(int(row["security_id"]), row["alert_type"])] = row   # active/newest wins

    for (sid, rule), (params, mode) in desired.items():
        spec = RULES[rule]
        row = current.get((sid, rule))
        if row is None:
            mw.create_alert(security_id=sid, alert_type=rule, params=params, note=spec["note"],
                            notify_mode=mode, cooldown_seconds=spec["cooldown"], automatic=True)
            continue
        state = _state(row)
        if not int(row["active"]):
            if AUTO_OFF not in state and (row.get("note") or "") not in LEGACY_NOTES:
                continue                          # switched off by you: stays off
            mw.toggle_alert(int(row["id"]), True)
            mw.db.set_alert_state(int(row["id"]), {})
        elif AUTO_OFF in state:
            mw.db.set_alert_state(int(row["id"]), {k: v for k, v in state.items() if k != AUTO_OFF})
        if (_params(row) != params or (row.get("note") or "") != spec["note"]
                or row.get("notify_mode") != mode or int(row.get("cooldown_seconds") or 0) != spec["cooldown"]):
            mw.edit_alert(alert_id=int(row["id"]), params=params, note=spec["note"], notify_mode=mode,
                          cooldown_seconds=spec["cooldown"], automatic=True)

    for key, row in current.items():
        if key not in desired and int(row["active"]):
            reason = "rule_off" if not settings[key[1]].get("enabled", True) else "not_held"
            _switch_off(row, {AUTO_OFF: reason})

    try:
        removed = mw.dedupe_auto_alerts(RULE_TYPES)
        if removed:
            logging.info("Removed %d duplicate automatic alerts", removed)
    except Exception:
        logging.exception("Could not remove duplicate automatic alerts")

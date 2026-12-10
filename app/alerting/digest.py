"""Daily/weekly portfolio digest — only what changed or needs a decision.

Daily: value and today's change, holdings that moved unusually (with the news
that may explain it), earnings (holdings and watchlist) and dividend dates
today/tomorrow, news that matters, alerts sent to the digest. On a quiet day that's a few lines.
Weekly adds the slower-moving picture: best/worst positions since purchase,
earnings in the coming week and, from October, what's left to do for this
year's taxes (allowance, loss harvesting); the calendar covers the next 7 days.
"""
import json
import logging
from typing import Callable, Optional

import pandas as pd

import middleware as mw
from config_utils import get_config, set_config
from .messages import md, vestis_link, describe_alert, sec_label, short_name
from .news_updates import news_digest_lines, likely_causes

Notify = Callable[[str, Optional[tuple]], bool]
TAX_SEASON_FROM_MONTH = 10


def _label(r) -> str:
    """Plain "Short name (SYMBOL)" for a holdings row (escape with md())."""
    symbol = r.get("symbol") or "?"
    short = short_name(r.get("name"), symbol)
    return symbol if short == symbol else f"{short} ({symbol})"


def _moves_lines(snap: pd.DataFrame) -> list:
    """Today's portfolio change and the holdings that moved unusually for them."""
    moves = mw.holding_moves()
    if not moves:
        return []
    value = sum(m["value"] for m in moves)
    pnl = sum(m["value"] * m["change"] / (1 + m["change"]) for m in moves)
    icon = "📈" if pnl >= 0 else "📉"
    lines = [f"{icon} Today: *€{pnl:+,.0f}* ({pnl / (value - pnl) * 100 if value - pnl else 0:+.1f}%)", ""]
    names = dict(zip(snap["security_id"].astype(int), snap["name"])) if not snap.empty else {}
    unusual = sorted((m for m in moves if m["unusual"]), key=lambda m: m["z"])
    if not unusual:
        return lines + ["😴 _Quiet day — no holding moved unusually for it._", ""]
    lines.append("⚡ *Unusual moves today:*")
    for m in unusual[:6]:
        lines.append(f"  • {sec_label(names.get(m['security_id']), m['symbol'])} {m['change'] * 100:+.1f}% "
                     f"({abs(m['z']):.1f}× its usual move, market {(m['market'] or 0) * 100:+.1f}%)")
        try:
            cause, _keys = likely_causes(m["security_id"], limit=1)
        except Exception:
            cause = []
        lines += cause
    return lines + [""]


def _performers_lines(snap: pd.DataFrame) -> list:
    snap = snap.copy()
    snap["pnl_pct"] = (snap["market_value"] - snap["cost_basis"]) / snap["cost_basis"].replace(0, float("nan")) * 100
    snap = snap.dropna(subset=["pnl_pct"])
    if snap.empty:
        return []
    lines = ["🏆 *Best since purchase:*"]
    for _, r in snap.nlargest(3, "pnl_pct").iterrows():
        lines.append(f"  • {md(_label(r))}: {r['pnl_pct']:+.1f}% (€{float(r['market_value']):,.0f})")
    lines.append("⚠️ *Worst since purchase:*")
    for _, r in snap.nsmallest(3, "pnl_pct").iterrows():
        lines.append(f"  • {md(_label(r))}: {r['pnl_pct']:+.1f}% (€{float(r['market_value']):,.0f})")
    return lines + [""]


def _calendar_lines(snap: pd.DataFrame, now: pd.Timestamp, days: int) -> list:
    """Earnings (holdings and watchlist) and dividend dates (holdings) in the
    next `days` days."""
    items = []
    held = {int(r["security_id"]): (_label(r), float(r.get("quantity") or 0)) for _, r in snap.iterrows()
            if r.get("security_id")}
    watched = {}
    for symbol in mw.get_watchlist_symbols():
        sec = mw.get_security(symbol)
        if sec and int(sec["id"]) not in held:
            watched[int(sec["id"])] = symbol

    def within(ts):
        if ts is None:
            return None
        diff = (ts.normalize() - now.normalize()).days
        return diff if 0 <= diff <= days else None

    def when(diff, ts):
        return "today" if diff == 0 else "tomorrow" if diff == 1 else ts.strftime("%a %d %b")

    for sid in list(held) + list(watched):
        cache = mw.get_security_cache_row(sid)
        if sid in held:
            name = held[sid][0]
        else:
            short = short_name(cache.get("longName") or cache.get("shortName"), watched[sid])
            name = watched[sid] if short == watched[sid] else f"{short} ({watched[sid]})"
        tag = "" if sid in held else " 👀"
        edt = mw.earnings_date(cache)
        d = within(edt)
        if d is not None:
            items.append((d, f"  • {md(name)}{tag}: earnings {when(d, edt)}"))
        if sid not in held:
            continue
        per_share, qty = cache.get("lastDividendValue"), held[sid][1]
        amount = f" (≈ €{float(per_share) * qty:,.2f})" if per_share and qty else ""
        ex = mw.cache_date(cache, "exDividendDate")
        d = within(ex)
        if d is not None:
            items.append((d, f"  • {md(name)}: ex-dividend {when(d, ex)}{amount} — keep it through the day before"))
        pay = mw.cache_date(cache, "dividendDate")
        d = within(pay)
        if d is not None and (ex is None or pay >= ex):
            items.append((d, f"  • {md(name)}: dividend paid {when(d, pay)}{amount}"))
    if not items:
        return []
    return ["📅 *Coming up:*"] + [line for _, line in sorted(items, key=lambda x: x[0])] + [""]


def _tax_lines(now: pd.Timestamp) -> list:
    """Year-end tax to-dos from the tax planner: allowance left, losses to harvest."""
    if now.month < TAX_SEASON_FROM_MONTH:
        return []
    from middleware.tax_planning import plan
    p = plan(today=now.date())
    left = p["status"]["allowance_left"]
    lines = []
    if p.get("allowance_plan") and left > 1:
        ap = p["allowance_plan"]
        lines.append(f"  • €{left:,.0f} of this year's allowance is unused — selling and rebuying "
                     f"{len(ap['sells'])} position(s) realises €{ap['gain']:,.0f} gains tax-free")
    if p.get("loss_plan"):
        lp = p["loss_plan"]
        lines.append(f"  • Harvesting €{abs(lp['loss']):,.0f} of losses would save ≈ €{lp['tax_saved']:,.0f} tax this year")
    if not lines:
        return []
    return ["🧾 *Before 31 Dec:*"] + lines + [""]


def _alert_lines(since_ts: pd.Timestamp, freq: str) -> list:
    rows = mw.get_alert_log_entries(since_ts.isoformat(), f"digest_{freq}")
    if not rows:
        return []
    lines = ["🔔 *Alerts since last digest:*"]
    by_security = {}
    for r in rows:
        by_security.setdefault(r.get("security_id"), []).append(r)
    for sid, items in by_security.items():
        try:
            sec = mw.db.get_security_by_id(int(sid)) or {}
            basic = mw.get_security_basic(sec.get("symbol")) if sec.get("symbol") else {}
            label = sec_label(basic.get("longName") or basic.get("shortName"), sec.get("symbol"))
        except Exception:
            label = "*?*"
        lines.append(label)
        lines += [_alert_line(r) for r in items]
    return lines + [""]


def _alert_line(r) -> str:
    line = f"  • {describe_alert(r.get('alert_type', ''), r.get('params', '{}'))}"
    try:
        detail = json.loads(r.get("payload") or "{}").get("detail")
    except Exception:
        detail = None
    if detail:
        line += f" ({md(detail)})"
    if r.get("note"):
        line += f" — {md(r['note'])}"
    return line


def _section(parts: list, name: str, build) -> None:
    try:
        parts.extend(build())
    except Exception:
        logging.exception("Digest: %s section failed", name)


def send_digest(notify: Notify, freq: str = "daily") -> None:
    now = pd.Timestamp.utcnow().replace(tzinfo=None)
    weekly = freq == "weekly"
    key = f"last_digest_sent_{freq}"
    last_sent_raw = get_config(key)
    if last_sent_raw:
        since_ts = pd.Timestamp(last_sent_raw)
        if since_ts.tzinfo is not None:
            since_ts = since_ts.tz_convert("UTC").tz_localize(None)
    else:
        since_ts = now - pd.Timedelta(days=7 if weekly else 1)

    parts = [f"📊 *{'Weekly' if weekly else 'Daily'} Portfolio Digest*", f"_{now.strftime('%A, %d %b %Y')}_", ""]
    snap = pd.DataFrame()
    try:
        snap = mw.get_latest_holdings_snapshot(aggregate=True)
    except Exception:
        logging.exception("Digest: holdings snapshot failed")
    if not snap.empty:
        total_mv, total_cost = snap["market_value"].sum(), snap["cost_basis"].sum()
        pnl = total_mv - total_cost
        parts.append(f"💰 *€{total_mv:,.0f}* · P&L €{pnl:+,.0f} ({(pnl / total_cost * 100) if total_cost else 0:+.1f}%)")
        if not weekly:
            _section(parts, "moves", lambda: _moves_lines(snap))
        else:
            parts.append("")
            _section(parts, "performers", lambda: _performers_lines(snap))
        _section(parts, "calendar", lambda: _calendar_lines(snap, now, 7 if weekly else 1))
    _section(parts, "news", lambda: news_digest_lines(since_ts))
    _section(parts, "alerts", lambda: _alert_lines(since_ts, freq))
    if weekly:
        _section(parts, "tax", lambda: _tax_lines(now))

    parts.append(f"_Generated {now.strftime('%Y-%m-%d %H:%M UTC')}_")
    if notify("\n".join(parts), vestis_link("🔔 Alert history in Vestis", tab="alerts", mode="history")):
        set_config(key, now.isoformat())
        logging.info("Digest (%s) sent", freq)

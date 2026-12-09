"""News on Telegram: as the likely cause next to price alerts, as instant
alerts for critical company events, and as a short digest section.

News on its own is mostly noise; it matters when it explains a move or is
itself the event. So:
- likely_causes(): the headlines behind a price alert on a holding — material
  events first (profit warning, guidance, earnings, takeover, ...; see
  sentiment.material_event), then the strongest-worded ones. The alert engine
  puts them into the alert message.
- send_news_alerts() (opt-in, setting news_alerts): only CRITICAL events —
  profit warning, insolvency, fraud, trading halt, takeover — about the holding
  itself. Each holding at most once a day per event, all in one message, and not
  again when the event already went out with a price alert.
- news_digest_lines(): holdings with a material event or negative coverage from
  COVERAGE_SOURCES publishers, one line per story; everything else is only in
  the News tab.
Roundups ("Disney, Netflix, Visa and more") never count.
"""
import json
import logging
import re
from typing import Callable, List, Optional

import pandas as pd

import db_utils as db
from config_utils import get_config, set_config
from .messages import md, vestis_link
from .quiet_hours import quiet_hours_active
from sentiment import material_event

Notify = Callable[[str, Optional[tuple]], bool]

DIGEST_MAX_SECURITIES = 5
ALERT_MAX_SECURITIES = 5
HEADLINES_PER_SECURITY = 2
LABEL_MIN = 0.2              # a headline counts as positive/negative from here (as label_for)
CAUSE_MIN = 0.3              # a headline without an event must be at least this strong to explain a move
CAUSE_HOURS = 36
COVERAGE_SOURCES = 3
COVERAGE_THRESHOLD = 0.5
COOLDOWN_HOURS = 24
CRITICAL = {"profit_warning", "insolvency", "fraud", "halt", "takeover"}
# Lists and market wraps that merely name a holding among others.
_ROUNDUP = re.compile(
    r"\band more\b|final trades|stocks making|biggest (?:moves|movers)|(?:pre-?market|midday|after-?hours) movers|"
    r"by market cap|stocks? to (?:buy|watch|own|target)|\b(?:top|best|\d+) (?:[\w-]+ ){0,3}(?:stocks|companies|picks|names|etfs)\b|"
    r"\b[A-Z][\w.&'’-]+(?:, [A-Z][\w.&'’-]+){2,}", re.I)
_SHORT = re.compile(r"[,.]?\s+(inc|corp|corporation|co|company|ag|se|sa|nv|plc|ltd|limited|holding|holdings|"
                    r"group|kgaa|& co|aktiengesellschaft|a/s|asa|ab)\.?$", re.I)


def _short(name: Optional[str], symbol: str) -> str:
    if not name:
        return symbol
    n = re.sub(r"\s*\(.*?\)", "", name).strip()
    for _ in range(4):
        m = _SHORT.sub("", n).strip(" ,.-")
        if m == n:
            break
        n = m
    return n or symbol


def _holdings() -> pd.DataFrame:
    targets = db.list_news_targets()
    return targets[targets["scope"] == "holdings"] if not targets.empty else targets


def is_roundup(title: str) -> bool:
    return bool(_ROUNDUP.search(str(title or "")))


_OTHER_PARTY = r"(?:partners?|suppliers?|rivals?|peers?|customers?|competitors?|clients?|vendors?)"


def _names_holding(title: str, name: str, symbol: str) -> bool:
    """The headline is about the holding itself, not its partner, supplier or rival."""
    keys = [re.escape(k) for k in {name, re.sub(r"[.\-].*$", "", symbol)} if len(k) >= 2]
    rx = "(?:%s)" % "|".join(keys)
    if not re.search(rf"(?<![\w$]){rx}(?!\w)", title, re.I):
        return False
    return not re.search(rf"(?<!\w){rx}(?:['’]s)? {_OTHER_PARTY}\b|\b{_OTHER_PARTY} (?:of|to) {rx}(?!\w)", title, re.I)


def _verdict(scores: pd.Series) -> tuple:
    """(rank, icon, word) for a security's headline scores; lower rank = more urgent."""
    avg = float(scores.mean())
    pos, neg = int((scores >= LABEL_MIN).sum()), int((scores <= -LABEL_MIN).sum())
    if avg <= -0.4 or int((scores <= -0.5).sum()) >= 2:
        return 0, "🔴", "critical"
    if avg <= -0.15:
        return 1, "🟠", "negative"
    if pos and neg and abs(avg) < 0.15:
        return 2, "⚪", "mixed"
    if avg >= 0.15:
        return 3, "🟢", "positive"
    return 4, "⚪", "neutral"


def _grouped(news: pd.DataFrame, holdings: pd.DataFrame) -> List[dict]:
    """One entry per security: verdict, mix of its headlines and the strongest ones."""
    if news.empty:
        return []
    news = news.dropna(subset=["sentiment"])
    news = news[~news["title"].map(is_roundup)].copy()
    if news.empty:
        return []
    names = dict(zip(holdings["security_id"].astype(int), holdings["name"]))
    news["key"] = news["title"].str.lower().str.replace(r"[^a-z0-9]+", "", regex=True).str[:80]
    news["strength"] = news["sentiment"].abs()
    news["event"] = news["title"].map(material_event)
    groups = []
    for sid, g in news.drop_duplicates(["security_id", "key"]).groupby("security_id"):
        scores = g["sentiment"].astype(float)
        rank, icon, word = _verdict(scores)
        top = g.sort_values("strength", ascending=False)
        groups.append({
            "security_id": int(sid), "symbol": g["symbol"].iloc[0],
            "name": _short(names.get(int(sid)), g["symbol"].iloc[0]),
            "rank": rank, "icon": icon, "verdict": word, "avg": float(scores.mean()),
            "pos": int((scores >= LABEL_MIN).sum()), "neg": int((scores <= -LABEL_MIN).sum()),
            "neutral": int((scores.abs() < LABEL_MIN).sum()), "count": len(g),
            "headlines": top[(top["strength"] >= LABEL_MIN) | top["event"].notna()].to_dict("records"),
        })
    groups.sort(key=lambda x: (x["rank"], x["avg"] if x["rank"] < 2 else -x["avg"], -x["count"]))
    return groups


def _headline(item: dict) -> str:
    event = item.get("event")
    direction = event["direction"] if event else item["sentiment"]
    icon = "📈" if direction > 0 else "📉" if direction < 0 else "•"
    title = md(str(item["title"]).replace("]", ")"))
    url = str(item.get("url") or "")
    head = f"[{title}]({url.replace(')', '%29')})" if url.startswith(("http://", "https://")) else title
    publisher = f" — _{md(item['publisher'])}_" if item.get("publisher") else ""
    tag = f" · *{event['label']}*" if event else ""
    return f"     • {icon} {head}{publisher}{tag}"


def _material(g: dict, urgent_only: bool = False) -> List[dict]:
    """A holding's headlines that report a material event about the holding itself.
    An event worded against its own direction ("avoids insolvency") doesn't count."""
    return [h for h in g["headlines"] if h["event"] and h["event"]["direction"] * h["sentiment"] > -LABEL_MIN
            and (h["event"]["urgent"] or not urgent_only) and _names_holding(h["title"], g["name"], g["symbol"])]


def _negative_coverage(g: dict, threshold: float = COVERAGE_THRESHOLD) -> List[dict]:
    neg = [h for h in g["headlines"] if h["sentiment"] <= -threshold]
    sources = {str(h.get("publisher") or h.get("url")) for h in neg}
    return neg if len(sources) >= COVERAGE_SOURCES else []


def news_digest_lines(since: pd.Timestamp) -> List[str]:
    """Digest section: holdings with a material event or broad negative coverage
    since `since` (UTC), one line per holding plus its key headlines. Everything
    else is only in the News tab."""
    holdings = _holdings()
    if holdings.empty:
        return []
    news = db.get_news(since.strftime("%Y-%m-%dT%H:%M:%S"), [int(i) for i in holdings["security_id"]])
    notable = []
    for g in _grouped(news, holdings):
        events, coverage = _material(g, urgent_only=True), _negative_coverage(g)
        if not events and not coverage:
            continue
        why = sorted({h["event"]["label"] for h in events})
        if coverage:
            why.append(f"negative coverage from {len({str(h.get('publisher') or h.get('url')) for h in coverage})} sources")
        shown = events + [h for h in coverage if h not in events]
        bad = any(h["event"]["direction"] < 0 for h in events) or bool(coverage)
        notable.append((not bad, g, why, shown))
    if not notable:
        return []
    notable.sort(key=lambda x: (x[0], x[1]["avg"]))
    lines = ["📰 *News that matters:*"]
    for good, g, why, shown in notable[:DIGEST_MAX_SECURITIES]:
        icon = "🟢" if good else "🔴"
        lines.append(f"{icon} *{md(g['name'])}* ({md(g['symbol'])}) — {md(', '.join(why))}")
        lines += [_headline(h) for h in shown[:HEADLINES_PER_SECURITY]]
    if len(notable) > DIGEST_MAX_SECURITIES:
        lines.append(f"  _+{len(notable) - DIGEST_MAX_SECURITIES} more in Vestis_")
    return lines + [""]


def likely_causes(security_id: int, now: Optional[pd.Timestamp] = None,
                  hours: int = CAUSE_HOURS, limit: int = HEADLINES_PER_SECURITY) -> tuple:
    """Headlines that may explain a move in a security: (lines, event keys).

    Material events about the security come first, then headlines worded at
    least CAUSE_MIN either way. Empty when there's nothing that fits — which is
    itself informative (a market or sector move rather than company news).
    """
    now = now if now is not None else pd.Timestamp.utcnow().replace(tzinfo=None)
    targets = db.list_news_targets()
    if targets.empty:
        return [], set()
    targets = targets[targets["security_id"].astype(int) == int(security_id)].drop_duplicates("security_id")
    if targets.empty:
        return [], set()
    news = db.get_news(_iso(now - pd.Timedelta(hours=hours)), [int(security_id)])
    groups = _grouped(news, targets)
    if not groups:
        return [], set()
    g = groups[0]
    events = _material(g)
    rest = [h for h in g["headlines"] if h not in events and abs(h["sentiment"]) >= CAUSE_MIN
            and _names_holding(h["title"], g["name"], g["symbol"])]
    picked = (events + rest)[:limit]
    return [_headline(h) for h in picked], {h["event"]["key"] for h in picked if h["event"]}


def _enabled() -> bool:
    return str(get_config("news_alerts") or "false").lower() in ("1", "true", "yes")


def _iso(ts: pd.Timestamp) -> str:
    return ts.strftime("%Y-%m-%dT%H:%M:%S")


def _state() -> dict:
    raw = get_config("news_alert_state")
    try:
        state = json.loads(raw) if isinstance(raw, str) else (raw or {})
    except ValueError:
        state = {}
    return {"cooldown": dict(state.get("cooldown") or {})}


def _urgent(new: pd.DataFrame, holdings: pd.DataFrame, cooldown: dict, now: pd.Timestamp) -> List[dict]:
    """Holdings with a new critical event among the `new` headlines: one entry
    each with its reasons [(key, label, direction)] and the headlines behind them."""
    since = _iso(now - pd.Timedelta(hours=COOLDOWN_HOURS))
    out = []
    for g in _grouped(new, holdings):
        sid = g["security_id"]
        reasons, headlines = [], []
        for h in _material(g):
            ev = h["event"]
            if ev["key"] not in CRITICAL or cooldown.get(f"{sid}:{ev['key']}", "") >= since:
                continue
            if ev["key"] not in [r[0] for r in reasons]:
                reasons.append((ev["key"], ev["label"], ev["direction"]))
            headlines.append(h)
        if reasons:
            out.append({**g, "reasons": reasons, "urgent_headlines": headlines})
    out.sort(key=lambda u: (min(r[2] for r in u["reasons"]), u["avg"]))   # bad news first
    return out


def mark_shown(security_id: int, keys, now: Optional[pd.Timestamp] = None) -> None:
    """Record events that already went out (e.g. with a price alert) so the
    news alert doesn't repeat them."""
    if not keys:
        return
    stamp = _iso(now if now is not None else pd.Timestamp.utcnow().replace(tzinfo=None))
    state = _state()
    for key in keys:
        state["cooldown"][f"{int(security_id)}:{key}"] = stamp
    set_config("news_alert_state", json.dumps(state))


def _urgent_lines(u: dict) -> List[str]:
    icon = "🔴" if any(r[2] < 0 for r in u["reasons"]) else "🟢"
    why = ", ".join(r[1] for r in u["reasons"])
    return ([f"{icon} *{md(u['name'])}* ({md(u['symbol'])}) — {md(why)}"]
            + [_headline(h) for h in u["urgent_headlines"][:HEADLINES_PER_SECURITY]])


def send_news_alerts(notify: Notify, now: Optional[pd.Timestamp] = None) -> int:
    """Send critical events on holdings fetched since the last run, bundled into
    one message. Returns how many headlines went out."""
    if not _enabled():
        return 0
    now = now if now is not None else pd.Timestamp.utcnow().replace(tzinfo=None)
    mark = get_config("news_alerts_sent_until")
    if not mark:
        # First run after switching on: start from now instead of sending the backlog.
        set_config("news_alerts_sent_until", _iso(now))
        return 0
    if quiet_hours_active():
        return 0   # keep the mark; they go out after quiet hours
    holdings = _holdings()
    if holdings.empty:
        return 0
    new = db.get_news_fetched_since(str(mark), [int(i) for i in holdings["security_id"]])
    if new.empty:
        return 0
    new_mark = str(new["fetched_at"].max())
    state = _state()
    urgent = _urgent(new, holdings, state["cooldown"], now)
    day_ago = _iso(now - pd.Timedelta(hours=24))
    sent = 0
    if urgent:
        lines = ["🚨 *Critical news on your holdings*"]
        for u in urgent[:ALERT_MAX_SECURITIES]:
            lines += _urgent_lines(u)
        if len(urgent) > ALERT_MAX_SECURITIES:
            lines.append(f"  _+{len(urgent) - ALERT_MAX_SECURITIES} more holdings in Vestis_")
        lines.append("_Other news comes with price alerts or in the daily digest._")
        if not notify("\n".join(lines), vestis_link("📰 Open News", tab="news")):
            logging.warning("News alert could not be sent; will retry next run")
            return 0
        stamp = _iso(now)
        for u in urgent:
            for key, _label, _dir in u["reasons"]:
                state["cooldown"][f"{u['security_id']}:{key}"] = stamp
        sent = sum(len(u["urgent_headlines"][:HEADLINES_PER_SECURITY]) for u in urgent[:ALERT_MAX_SECURITIES])
    state["cooldown"] = {k: v for k, v in state["cooldown"].items() if v >= day_ago}
    set_config("news_alert_state", json.dumps(state))
    set_config("news_alerts_sent_until", new_mark)
    return sent

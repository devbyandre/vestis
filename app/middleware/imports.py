"""
Batch import: parse a broker file, match rows to securities and portfolios,
detect what's already recorded, and write the confirmed rows through the
same insert path as manual entry.

preview() never writes. It returns every row with a status:
    new                  will be imported (selected by default)
    replaces_plan        the broker's actual fill for a savings-plan estimate —
                         the estimate is updated in place (selected)
    duplicate            already recorded (same ref, or same day/security/type
                         and quantity in the target portfolio) — skipped
    possible_duplicate   similar trade within a few days or in another
                         portfolio — not selected, user decides
    unresolved           security not found — pick one or create it first
    unsupported          dividends, transfers, taxes, corporate actions — skipped
    error                unreadable row
commit() takes the rows the user confirmed and writes them.
"""
import logging
from collections import defaultdict
from typing import Dict, List, Optional

import pandas as pd

import db_utils as db
import importers
from listing_resolver import normalize_isin, _norm_name
from .transactions import add_transaction, validate_transaction, TransactionError
from .securities import add_security

NAME_MATCH_MIN = 0.85
PLAN_WINDOW_DAYS = 5
PLAN_AMOUNT_TOL = 0.03
NEAR_DAYS = 3
QTY_TOL = 1e-4


class ImportError_(ValueError):
    pass


# ── security matching ────────────────────────────────────────────────────────

def name_score(broker_name: Optional[str], security_name: Optional[str]) -> float:
    """How well a broker's display name fits a security name: share of the broker
    name's words found in the security name, minus a little per extra word.
    "iShares Core MSCI World (Acc)" vs "iShares Core MSCI World UCITS ETF USD (Acc)"
    → 0.98, vs "MSCI Inc." → 0.25 (a plain word overlap would call that 1.0)."""
    a, b = set(_norm_name(broker_name).split()), set(_norm_name(security_name).split())
    if not a or not b:
        return 0.0
    return max(0.0, len(a & b) / len(a) - 0.02 * len(b - a))

def _match_security(r: dict, ids: pd.DataFrame, aliases: dict, traded: Optional[set] = None) -> dict:
    """Sets security_id/symbol/match on the row, or candidates when unresolved."""
    isin = normalize_isin(r.get("isin"))
    if isin:
        hit = ids[ids["isin"] == isin]
        if len(hit):
            return {"security_id": int(hit.iloc[0]["security_id"]), "symbol": hit.iloc[0]["symbol"], "match": "isin"}
    sym = (r.get("symbol") or "").strip()
    if sym:
        hit = ids[ids["symbol"].fillna("").str.upper() == sym.upper()]
        if len(hit):
            return {"security_id": int(hit.iloc[0]["security_id"]), "symbol": hit.iloc[0]["symbol"], "match": "symbol"}
    name = (r.get("name") or "").strip()
    if name and name in aliases:
        hit = ids[ids["security_id"] == aliases[name]]
        if len(hit):
            return {"security_id": aliases[name], "symbol": hit.iloc[0]["symbol"], "match": "alias"}
    if name:
        scored = []
        for s in ids.itertuples(index=False):
            best = max(name_score(name, s.long_name), name_score(name, s.short_name))
            if best:
                scored.append((best, int(s.security_id), s.symbol, s.long_name or s.short_name))
        scored.sort(reverse=True)
        top = [c for c in scored if scored[0][0] - c[0] < 0.05] if scored else []
        if len(top) > 1 and traded is not None:
            # the same fund on two exchanges (one from the watchlist): take the one you trade
            mine = [c for c in top if c[1] in traded]
            top = mine if len(mine) == 1 else top
        if top and top[0][0] >= NAME_MATCH_MIN and len(top) == 1:
            return {"security_id": top[0][1], "symbol": top[0][2], "match": "name", "match_name": top[0][3]}
        return {"security_id": None, "symbol": None, "match": None,
                "candidates": [{"security_id": c[1], "symbol": c[2], "name": c[3], "score": round(c[0], 2)}
                               for c in scored[:5] if c[0] >= 0.4]}
    return {"security_id": None, "symbol": None, "match": None, "candidates": []}


# ── prices for rows whose amount can't be trusted ────────────────────────────

def _close_eur(symbol: str, date: str) -> Optional[float]:
    try:
        df = db.get_price_series(symbol, (pd.Timestamp(date) - pd.Timedelta(days=7)).strftime("%Y-%m-%d"), date)
    except Exception:
        return None
    if df is None or df.empty:
        return None
    df = df[df["date"] <= pd.Timestamp(date)]
    return float(df["price"].iloc[-1]) if len(df) else None


# ── duplicate detection ──────────────────────────────────────────────────────

def _classify(rows: List[dict]) -> None:
    """Sets status/duplicate_of on importable, resolved rows."""
    todo = [r for r in rows if r["status"] == "new"]
    if not todo:
        return
    dates = [r["date"] for r in todo]
    lo = (pd.Timestamp(min(dates)) - pd.Timedelta(days=PLAN_WINDOW_DAYS + 1)).strftime("%Y-%m-%d")
    hi = (pd.Timestamp(max(dates)) + pd.Timedelta(days=PLAN_WINDOW_DAYS + 1)).strftime("%Y-%m-%d")
    existing = db.transactions_between(lo, hi)
    refs = set(existing["external_ref"].dropna())
    used = set()   # existing tx ids already claimed by an import row

    # 1. broker reference
    for r in todo:
        if r.get("external_ref") and r["external_ref"] in refs:
            r.update(status="duplicate", reason="same broker reference already imported")

    # 2. same day / security / type: compare quantity sums in the target portfolio.
    #    Grouping copes with a broker splitting one order into partial fills that
    #    were entered as one row (or the other way round).
    groups = defaultdict(list)
    for r in todo:
        if r["status"] == "new":
            groups[(r["date"], r["security_id"], r["type"], r["portfolio_id"])].append(r)
    for (d, sid, t, pid), grp in groups.items():
        same = existing[(existing["date"] == d) & (existing["security_id"] == sid) & (existing["type"] == t)]
        mine = same[same["portfolio_id"] == pid]
        qty_import = sum(r["quantity"] for r in grp)
        plan_rows = mine[mine["external_ref"].fillna("").str.startswith("plan:")]
        real = mine[~mine.index.isin(plan_rows.index)]
        n_trunc = sum("qty_truncated" in r["flags"] for r in grp)

        def same_qty(recorded):
            # Truncated quantities (Scalable shows 2.68 for 2.684) can be up to 0.01/row low.
            return abs(recorded - qty_import) < QTY_TOL * max(1, len(grp)) or (
                n_trunc and -QTY_TOL <= recorded - qty_import < 0.01 * n_trunc)

        # all rows count here — a plan estimate already replaced by this fill matches exactly
        if len(mine) and same_qty(float(mine["quantity"].astype(float).sum())):
            for r in grp:
                r.update(status="duplicate", reason="already recorded on this day")
            used.update(mine["id"].tolist())
        elif len(real):
            for r in grp:
                r.update(status="possible_duplicate",
                         reason=f"this day already has {float(real['quantity'].astype(float).sum()):g} shares recorded "
                                f"vs {qty_import:g} in the file — check before importing")
            used.update(real["id"].tolist())
        else:
            other = same[same["portfolio_id"] != pid]
            if len(other) and abs(other["quantity"].astype(float).sum() - qty_import) < QTY_TOL * max(1, len(grp)):
                for r in grp:
                    r.update(status="possible_duplicate",
                             reason=f"the same trade is recorded in portfolio '{other.iloc[0]['portfolio']}'")

    # 3. savings-plan estimates: same security & portfolio, buy, within a few days, similar amount
    for r in todo:
        if r["status"] != "new" or r["type"] != "buy":
            continue
        amount = r["quantity"] * r["price"] + (r.get("fees") or 0)
        cand = existing[(existing["security_id"] == r["security_id"]) & (existing["portfolio_id"] == r["portfolio_id"])
                        & (existing["type"] == "buy") & existing["external_ref"].fillna("").str.startswith("plan:")
                        & ~existing["id"].isin(used)]
        for e in cand.itertuples(index=False):
            days = abs((pd.Timestamp(e.date) - pd.Timestamp(r["date"])).days)
            est = float(e.quantity) * float(e.price) + float(e.fees or 0)
            if days <= PLAN_WINDOW_DAYS and est and abs(amount / est - 1) <= PLAN_AMOUNT_TOL:
                r.update(status="replaces_plan", plan_tx_id=int(e.id),
                         reason=f"replaces the savings-plan estimate of {e.date} "
                                f"({float(e.quantity):.4f} @ €{float(e.price):.2f})")
                used.add(int(e.id))
                break

    # 4. near-date matches (a date typo, or broker booking vs trade date)
    for r in todo:
        if r["status"] != "new":
            continue
        near = existing[(existing["security_id"] == r["security_id"]) & (existing["type"] == r["type"])
                        & ~existing["id"].isin(used)]
        for e in near.itertuples(index=False):
            days = abs((pd.Timestamp(e.date) - pd.Timestamp(r["date"])).days)
            if 0 < days <= NEAR_DAYS and abs(float(e.quantity) - r["quantity"]) < max(QTY_TOL, 0.01 * r["quantity"]):
                exact = abs(float(e.quantity) - r["quantity"]) < QTY_TOL or (
                    "qty_truncated" in r["flags"] and 0 <= float(e.quantity) - r["quantity"] < 0.01)
                if exact and int(e.portfolio_id) == int(r["portfolio_id"]) and not str(e.external_ref or "").startswith("plan:"):
                    # same trade, recorded a few days off: the broker's date wins
                    r.update(status="corrects_date", fix_tx_id=int(e.id),
                             quantity=float(e.quantity) if "qty_truncated" in r["flags"] else r["quantity"],
                             reason=f"corrects the recorded date {e.date} → {r['date']}")
                else:
                    r.update(status="possible_duplicate",
                             reason=f"a similar {r['type']} is recorded on {e.date} in '{e.portfolio}'")
                used.add(int(e.id))
                break


# ── truncated quantities (Scalable) ──────────────────────────────────────────

def _position(portfolio_id: int, security_id: int) -> float:
    df = db._read_sql("""
        SELECT COALESCE(SUM(CASE WHEN LOWER(type)='buy' THEN quantity
                                 WHEN LOWER(type)='sell' THEN -quantity ELSE 0 END), 0) AS q
        FROM transactions WHERE portfolio_id=? AND security_id=?""", (portfolio_id, security_id))
    return float(df.iloc[0]["q"] or 0)


def _apply_positions(rows: List[dict], positions: Dict[str, float]) -> List[str]:
    """Spread the gap between the broker's position and Vestis' over this import's
    truncated quantities (each may grow by < 0.01 shares, the truncation width)."""
    notes = []
    for key, broker_qty in (positions or {}).items():
        if broker_qty in (None, ""):
            continue
        pid, sid = (int(x) for x in key.split(":"))
        broker_qty = float(broker_qty)
        mine = [r for r in rows if r.get("portfolio_id") == pid and r.get("security_id") == sid
                and r["status"] in ("new", "replaces_plan")]
        current = _position(pid, sid)
        for r in rows:
            if r.get("status") == "replaces_plan" and r.get("security_id") == sid and r.get("portfolio_id") == pid:
                e = db.get_transaction_by_id(r["plan_tx_id"])
                current -= float(e["quantity"]) if e else 0.0
        after = current + sum(r["quantity"] if r["type"] == "buy" else -r["quantity"] for r in mine)
        gap = broker_qty - after
        trunc = [r for r in mine if "qty_truncated" in r["flags"]]
        if abs(gap) < 1e-6:
            continue
        if not trunc or gap < 0 or gap >= 0.01 * len(trunc) - 1e-6:
            notes.append(f"position {broker_qty:g} vs {after:.6f} in Vestis after import — "
                         f"difference {gap:+.6f} can't be explained by rounding; check the rows")
            continue
        for r in trunc:
            amount = r["quantity"] * r["price"]
            r["quantity"] = round(r["quantity"] + gap / len(trunc), 6)
            r["price"] = round(amount / r["quantity"], 6)
            r["warnings"].append(f"quantity corrected by {gap / len(trunc):+.6f} to match the position of {broker_qty:g}")
        notes.append(f"{len(trunc)} truncated quantities adjusted by {gap:+.6f} in total to match {broker_qty:g} shares")
    return notes


# ── routing & saved settings ─────────────────────────────────────────────────

def _route_from_history(rows: List[dict], target: Optional[int]) -> None:
    """A security whose earlier trades from this file are recorded in another
    portfolio goes there (one broker account, two owners: your ETF vs your
    child's). Only once the file is known in the target portfolio — otherwise
    a first import for one child could match a sibling's identical plan."""
    todo = [r for r in rows if r.get("route") == "target" and r.get("security_id") and target]
    if not todo:
        return
    lo = min(r["date"] for r in todo)
    hi = max(r["date"] for r in todo)
    existing = db.transactions_between(lo, hi)
    if existing.empty:
        return

    # Compare per day/security/type against each portfolio's TOTAL — one order may be
    # two partial fills in the file but one recorded row (or the other way round).
    groups = defaultdict(list)
    for r in todo:
        groups[(r["date"], r["security_id"], r["type"])].append(r)
    hits = {}
    for (d, sid, t), grp in groups.items():
        same = existing[(existing["date"] == d) & (existing["security_id"] == sid) & (existing["type"] == t)]
        qty = sum(r["quantity"] for r in grp)
        tol = 0.01 * sum("qty_truncated" in r["flags"] for r in grp) + QTY_TOL
        found = {int(pid) for pid, q in same.groupby("portfolio_id")["quantity"].sum().items()
                 if -QTY_TOL * len(grp) <= float(q) - qty < tol}
        refs = {r.get("external_ref") for r in grp if r.get("external_ref")}
        found |= {int(e.portfolio_id) for e in same.itertuples(index=False) if e.external_ref in refs}
        for r in grp:
            hits[id(r)] = found

    if not any(target in h for h in hits.values()):
        return                                    # file not known in the target portfolio yet
    per_sec = defaultdict(lambda: defaultdict(int))
    for r in todo:
        for pid in hits[id(r)]:
            per_sec[r["security_id"]][pid] += 1
    for r in todo:
        votes = per_sec.get(r["security_id"])
        if not votes or target in votes:
            continue
        if len(votes) == 1:
            pid = next(iter(votes))
            r.update(portfolio_id=pid, route="history")


def _saved_profile(kind: str, portfolio_id: Optional[int]) -> Optional[dict]:
    """Settings remembered for this source + target portfolio."""
    if not portfolio_id:
        return None
    for p in db.list_import_profiles():
        if p["kind"] == kind and p["config"].get("portfolio_id") == portfolio_id:
            return p
    return None


def _only_security(portfolio_id: Optional[int]) -> Optional[dict]:
    """The single security a portfolio holds (an employee-plan portfolio) — or None."""
    if not portfolio_id:
        return None
    held = {sid for (pid, sid), q in db.get_net_quantities().items() if pid == portfolio_id and q > 1e-9}
    if len(held) != 1:
        return None
    sec = db.get_security_by_id(next(iter(held)))
    isin = sec.get("isin") if sec and isinstance(sec.get("isin"), str) else None
    return {"symbol": sec["symbol"], "isin": isin} if sec else None


def remember_settings(kind: str, portfolio_id: int, routing: List[dict], parser_config: dict,
                      name: Optional[str] = None) -> str:
    """Store target, per-security routing and parser options for next time
    (keyed by source + target portfolio, e.g. "Scalable Capital → Kid B")."""
    routes = {f"sec:{int(r['security_id'])}": int(r["portfolio_id"]) for r in routing or []
              if r.get("security_id") and r.get("portfolio_id") and int(r["portfolio_id"]) != int(portfolio_id)}
    keep = {k: v for k, v in (parser_config or {}).items() if k not in ("profile_name",) and v not in (None, "")}
    pf = db.list_portfolios()
    pf_name = pf.loc[pf["id"] == portfolio_id, "name"].iloc[0] if (pf["id"] == portfolio_id).any() else portfolio_id
    existing = _saved_profile(kind, portfolio_id)
    name = name or (existing["name"] if existing else f"{importers.LABELS.get(kind, kind).split(' (')[0]} → {pf_name}")
    old_routes = (existing or {}).get("config", {}).get("routes") or {}
    db.save_import_profile(name, kind, {"portfolio_id": int(portfolio_id), "routes": {**old_routes, **routes},
                                        "parser": keep})
    return name


# ── public API ───────────────────────────────────────────────────────────────

def preview(kind: str, content: bytes, filename: str = "", options: Optional[dict] = None) -> dict:
    options = options or {}
    if kind in (None, "", "auto"):
        kind = importers.detect_kind(content, filename)

    default_pf = int(options["portfolio_id"]) if options.get("portfolio_id") else None
    saved = _saved_profile(kind, default_pf) if options.get("use_saved", True) else None
    if saved:
        sc = saved["config"]
        options = {**options, "routes": {**(sc.get("routes") or {}), **(options.get("routes") or {})},
                   "config": {**(sc.get("parser") or {}), **(options.get("config") or {})}}
    if kind == "equateplus" and not (options.get("config") or {}).get("isin"):
        only = _only_security(default_pf)
        if only:
            options = {**options, "config": {**(options.get("config") or {}), "isin": only["isin"], "symbol": only["symbol"]}}
    try:
        parsed = importers.parse(kind, content, options.get("config") or {})
    except ValueError as e:
        raise ImportError_(str(e))
    explicit = {str(k): int(v) for k, v in (options.get("routes") or {}).items() if v}
    overrides = {int(k): int(v) for k, v in (options.get("security_overrides") or {}).items() if v}
    row_pf = {int(k): int(v) for k, v in (options.get("row_portfolios") or {}).items() if v}

    ids = db.list_security_identities()
    aliases = db.get_import_aliases(kind)
    traded = {sid for (_, sid) in db.get_net_quantities()}
    rows = []
    for i, r in enumerate(parsed["rows"]):
        r = {**r, "idx": i, "warnings": list(r.get("warnings") or []), "flags": list(r.get("flags") or [])}
        if r["type"] not in importers.IMPORTABLE:
            r["status"] = "error" if r["type"] in ("error", "unmapped") else "unsupported"
            rows.append(r)
            continue
        if i in overrides:
            hit = ids[ids["security_id"] == overrides[i]]
            r.update(security_id=overrides[i], symbol=hit.iloc[0]["symbol"] if len(hit) else None, match="manual")
        else:
            r.update(_match_security(r, ids, aliases, traded))
        rule = explicit.get(f"sec:{r.get('security_id')}") or explicit.get(normalize_isin(r.get("isin")) or "")
        r["portfolio_id"], r["route"] = (rule, "rule") if rule else (default_pf, "target")
        if i in row_pf:   # one security can belong to several portfolios: per-row choice wins
            r["portfolio_id"], r["route"] = row_pf[i], "manual"
        if not r.get("security_id"):
            r["status"] = "unresolved"
        elif not r["portfolio_id"]:
            r["status"] = "error"
            r["warnings"].append("choose a target portfolio")
        else:
            try:
                if "price_estimated" in r["flags"]:
                    close = _close_eur(r["symbol"], r["date"])
                    if close:
                        r["price"] = round(close, 6)
                validate_transaction(r["type"], r["quantity"], r["price"], r["fees"], r["date"])
                r["status"] = "new"
            except TransactionError as e:
                r["status"] = "error"
                r["warnings"].append(str(e))
        rows.append(r)

    _route_from_history(rows, default_pf)
    _classify(rows)
    notes = _apply_positions(rows, options.get("positions") or {})

    # positions touched by this import — the preview offers a broker-position check for truncated ones
    pos = {}
    for r in rows:
        if r.get("security_id") and r.get("portfolio_id") and r["status"] in ("new", "replaces_plan"):
            key = f"{r['portfolio_id']}:{r['security_id']}"
            p = pos.setdefault(key, {"key": key, "portfolio_id": r["portfolio_id"], "security_id": r["security_id"],
                                     "symbol": r["symbol"], "name": r.get("name"), "truncated_rows": 0})
            p["truncated_rows"] += "qty_truncated" in r["flags"]
    for p in pos.values():
        p["vestis_quantity"] = _position(p["portfolio_id"], p["security_id"])

    routing = {}
    for r in rows:
        if r.get("security_id") and r.get("portfolio_id") and r.get("route") != "manual":
            routing.setdefault(r["security_id"], {"security_id": r["security_id"], "symbol": r["symbol"],
                                                  "isin": r.get("isin"), "name": r.get("name"),
                                                  "portfolio_id": r["portfolio_id"], "route": r["route"]})
    counts = defaultdict(int)
    for r in rows:
        counts[r["status"]] += 1
    info = parsed.get("info", []) + notes
    if kind == "equateplus" and (options.get("config") or {}).get("symbol") and not (saved and (saved["config"].get("parser") or {}).get("isin")):
        info.append(f"plan share taken from the portfolio: {options['config']['symbol']}")
    return {"kind": kind, "label": importers.LABELS.get(kind, kind), "rows": rows, "counts": dict(counts),
            "info": info, "positions": list(pos.values()), "routing": list(routing.values()),
            "profile": saved["name"] if saved else None, "parser_config": options.get("config") or {}}


def commit(kind: str, rows: List[dict], portfolio_id: Optional[int] = None,
           parser_config: Optional[dict] = None, profile_name: Optional[str] = None,
           routing: Optional[List[dict]] = None) -> dict:
    """Write the confirmed rows. Each row: date, type, security_id, portfolio_id,
    quantity, price, fees, external_ref, status ('new' | 'replaces_plan'),
    plan_tx_id, and name/match for learning aliases."""
    # validate everything before writing anything
    clean = []
    for r in rows:
        if r.get("status") not in ("new", "replaces_plan", "possible_duplicate", "corrects_date"):
            continue
        sec = db.get_security_by_id(int(r["security_id"])) if r.get("security_id") else None
        if not sec:
            raise ImportError_(f"row {r.get('line')}: security not found")
        if not r.get("portfolio_id"):
            raise ImportError_(f"row {r.get('line')}: no portfolio")
        try:
            t = validate_transaction(r["type"], r["quantity"], r["price"], r.get("fees") or 0, r["date"])
        except TransactionError as e:
            raise ImportError_(f"row {r.get('line')}: {e}")
        clean.append({**r, "type": t, "symbol": sec["symbol"]})
    refs = set(db.transactions_between("1900-01-01", "2999-12-31")["external_ref"].dropna())
    inserted = replaced = skipped = 0
    touched = set()
    for r in clean:
        if r["status"] in ("replaces_plan", "corrects_date") and (r.get("plan_tx_id") or r.get("fix_tx_id")):
            db.update_transaction_fill(int(r.get("plan_tx_id") or r["fix_tx_id"]), r["date"], float(r["quantity"]),
                                       float(r["price"]), float(r.get("fees") or 0))
            replaced += 1
        else:
            if r.get("external_ref") and r["external_ref"] in refs:
                skipped += 1
                continue
            add_transaction(int(r["portfolio_id"]), r["symbol"], r["date"], r["type"], float(r["quantity"]),
                            float(r["price"]), float(r.get("fees") or 0), external_ref=r.get("external_ref"),
                            recompute=False)
            if r.get("external_ref"):
                refs.add(r["external_ref"])
            inserted += 1
        touched.add((int(r["portfolio_id"]), int(r["security_id"])))
        if r.get("name") and r.get("match") in ("name", "manual"):
            db.save_import_alias(kind, r["name"], int(r["security_id"]))
    for pid, sid in touched:
        db.recompute_holdings_timeseries(pid, sid)
    logging.info("Import %s: %d inserted, %d replaced/corrected, %d skipped", kind, inserted, replaced, skipped)
    out = {"inserted": inserted, "replaced": replaced, "skipped": skipped}
    if portfolio_id:
        out["profile"] = remember_settings(kind, int(portfolio_id), routing or rows, parser_config or {}, profile_name)
    return out


def create_security(symbol: str, isin: Optional[str] = None) -> int:
    """For unresolved rows: add the listing chosen via the resolver (or an
    existing symbol) and attach the ISIN so the next import matches directly."""
    from .data_sources import set_isin, SourceError
    symbol = (symbol or "").strip()
    if not symbol:
        raise ImportError_("symbol is required")
    sid = db.get_security_id(symbol) or add_security(symbol)
    if isin:
        try:
            set_isin(sid, isin)
        except SourceError as e:
            raise ImportError_(str(e))
    return sid

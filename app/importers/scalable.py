"""
Scalable Capital — text copied from the web app's transactions page (the free
broker has no CSV export). Select the list, copy, paste.

What the paste does and doesn't carry, and how the importer copes:
  * Names, not ISINs ("iShares Core MSCI World (Acc)") → matched to securities
    by learned aliases first, then by name similarity; confirmed matches are
    remembered for next time.
  * Quantities truncated to 2 decimals ("2,47 Stk." can be 2.4799). Rows are
    flagged qty_truncated; the preview can spread the difference to the
    current position size (from the portfolio view) over them.
  * Amounts include the order fee (Kauf/Verkauf) and, for sales, are AFTER
    withheld tax — sale prices are flagged price_estimated and replaced by
    the day's close in the preview.
  * Depot transfers (Ein-/Auslieferung), dividends, taxes, interest and cash
    are reported as unsupported; Aus-/Einbuchung pairs as a possible split.
"""
import re

from .common import row

KIND = "scalable_paste"
LABEL = "Scalable Capital (copy & paste)"

TYPES = {"Sparplan", "Kauf", "Verkauf", "Ausschüttung", "Einzahlung", "Auszahlung", "Einlieferung",
         "Auslieferung", "Ausbuchung", "Einbuchung", "Steuern", "Zinsen", "Vorabpauschale"}
MONTHS = {m: i for i, m in enumerate(["Januar", "Februar", "März", "April", "Mai", "Juni", "Juli", "August",
                                      "September", "Oktober", "November", "Dezember"], 1)}
_DATE = re.compile(r"^(?:\w+,\s*)?(\d{1,2})\.?\s+(\w+)\s+(\d{4})$")
_QTY = re.compile(r"^([\d.]+(?:,\d+)?)\s*Stk\.?$")
_AMT = re.compile(r"^(-?[\d.]+,\d{2})\s*€$")
_UNSUPPORTED = {
    "Einlieferung": ("transfer_in", "securities delivered into the depot — a transfer, not a trade"),
    "Auslieferung": ("transfer_out", "securities delivered out of the depot — a transfer, not a trade"),
    "Ausschüttung": ("dividend", "dividends aren't imported (Vestis derives them from holdings)"),
    "Steuern": ("tax", "taxes aren't imported"),
    "Vorabpauschale": ("tax", "taxes aren't imported"),
}
_CASH = {"Einzahlung", "Auszahlung", "Zinsen"}


def _de(s: str) -> float:
    return float(s.replace(".", "").replace(",", "."))


def detect(content: bytes, filename: str = "") -> bool:
    text = content.decode("utf-8", errors="ignore")
    return sum(1 for l in text.splitlines() if l.strip() in TYPES) >= 1 and bool(
        re.search(r"\d+\s+(Januar|Februar|März|April|Mai|Juni|Juli|August|September|Oktober|November|Dezember)\s+\d{4}", text))


def split_blocks(text: str) -> list:
    """Paste → raw entries {date, type, name, qty, amount, status, line}."""
    entries, date, cur = [], None, None
    for n, raw in enumerate(text.splitlines(), start=1):
        line = raw.strip()
        if not line:
            continue
        m = _DATE.match(line)
        if m and m.group(2) in MONTHS:
            date = f"{m.group(3)}-{MONTHS[m.group(2)]:02d}-{int(m.group(1)):02d}"
            continue
        if line in TYPES:
            cur = {"date": date, "type": line, "name": None, "qty": None, "amount": None, "status": "ok", "line": n}
            entries.append(cur)
        elif cur is None:
            continue
        elif (q := _QTY.match(line)):
            cur["qty"] = _de(q.group(1))
        elif (a := _AMT.match(line)):
            cur["amount"] = _de(a.group(1))
        elif line in ("Storniert", "Abgelehnt", "Ausstehend"):
            cur["status"] = line.lower()
        elif cur["name"] is None:
            cur["name"] = line
    return entries


def parse(content: bytes, config: dict) -> dict:
    text = content.decode("utf-8", errors="replace")
    entries = split_blocks(text)
    if not entries:
        raise ValueError("No Scalable transactions found — copy the list from the Transactions page "
                         "(dates like 'Montag, 21 Dezember 2026' followed by Sparplan/Kauf/… entries)")
    order_fee = float(config.get("order_fee", 0.99))
    rows, cash, cancelled = [], 0, 0
    # Aus-/Einbuchung of the same security on the same day = split or corporate action
    bookings = {}
    for e in entries:
        if e["type"] in ("Ausbuchung", "Einbuchung"):
            bookings.setdefault((e["date"], e["name"]), {})[e["type"]] = e
    for e in entries:
        if e["status"] != "ok":
            cancelled += 1
            continue
        t = e["type"]
        base = dict(line=e["line"], date=e["date"], name=e["name"], note=t)
        if t in _CASH:
            cash += 1
        elif t in ("Sparplan", "Kauf"):
            if not e["qty"] or e["amount"] is None:
                rows.append(row(type="error", warnings=["quantity or amount missing"], **base))
                continue
            fee = 0.0 if t == "Sparplan" else order_fee
            r = row(type="buy", quantity=e["qty"], price=round((abs(e["amount"]) - fee) / e["qty"], 6),
                    fees=fee, **base)
            if t == "Sparplan" or e["qty"] != round(e["qty"]):
                r["flags"].append("qty_truncated")
            rows.append(r)
        elif t == "Verkauf":
            r = row(type="sell", quantity=e["qty"], fees=order_fee,
                    price=round((abs(e["amount"] or 0) + order_fee) / e["qty"], 6) if e["qty"] else None, **base)
            r["flags"].append("price_estimated")
            r["warnings"].append("Scalable shows the amount after withheld tax — price set from the day's close")
            rows.append(r)
        elif t in ("Ausbuchung", "Einbuchung"):
            pair = bookings.get((e["date"], e["name"]), {})
            if t == "Einbuchung" and "Ausbuchung" in pair:
                continue   # reported once, on the Ausbuchung
            old, new = (pair.get("Ausbuchung") or {}).get("qty"), (pair.get("Einbuchung") or {}).get("qty")
            why = (f"looks like a {new / old:g}:1 split ({old:g} → {new:g} shares) — record it with "
                   "'Record Split'" if old and new else "corporate action — check and record manually")
            rows.append(row(type="corporate_action", quantity=e["qty"], warnings=[why], **base))
        elif t in _UNSUPPORTED:
            kind, why = _UNSUPPORTED[t]
            rows.append(row(type=kind, quantity=e["qty"], warnings=[why], **base))
    info = [f"{cash} cash rows (deposits, withdrawals, interest) skipped"]
    if cancelled:
        info.append(f"{cancelled} cancelled/rejected orders skipped")
    return {"rows": rows, "info": info}

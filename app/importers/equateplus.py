"""
EquatePlus (employee share plans) — the
"PortfolioDetails_*.xlsx" export.

Each allocation has a purchase row and a free matching-share row. They're
booked as ONE buy of all shares at the blended price contribution / total
shares — the employer match then shows as a lower cost basis instead of a
price-0 lot.

The file's "Kaufpreis" is NOT what was paid: older allocations are shown
dividend-adjusted (it can be ~25% below what was actually paid). The
contribution per allocation (default EUR 1,000) is the reliable number.
"""
import io
import re
import zipfile
import xml.etree.ElementTree as ET

import pandas as pd

from .common import row, parse_number

KIND = "equateplus"
LABEL = "EquatePlus (PortfolioDetails .xlsx)"

_NS = {"m": "http://schemas.openxmlformats.org/spreadsheetml/2006/main"}
_HEAD = {
    "date": ("allokationsdatum", "allocation date"),
    "kind": ("beitragsart", "contribution type"),
    "qty": ("zugewiesene menge", "allocated quantity"),
    "price": ("ausübungspreis oder kaufpreis", "strike price or purchase price"),
    "plan": ("plan",),
}
_PURCHASE = ("kauf", "purchase")


def read_xlsx(content: bytes) -> list:
    """First worksheet → list of rows (list of cell strings). Stdlib only."""
    z = zipfile.ZipFile(io.BytesIO(content))
    shared = []
    if "xl/sharedStrings.xml" in z.namelist():
        for si in ET.fromstring(z.read("xl/sharedStrings.xml")).findall("m:si", _NS):
            shared.append("".join(t.text or "" for t in si.iter(f"{{{_NS['m']}}}t")))
    sheet = sorted(n for n in z.namelist() if n.startswith("xl/worksheets/sheet"))[0]
    out = []
    for r in ET.fromstring(z.read(sheet)).iter(f"{{{_NS['m']}}}row"):
        cells = {}
        for c in r.findall("m:c", _NS):
            col = re.match(r"[A-Z]+", c.get("r")).group(0)
            idx = 0
            for ch in col:
                idx = idx * 26 + ord(ch) - 64
            v = c.find("m:v", _NS)
            if c.get("t") == "s" and v is not None:
                val = shared[int(v.text)]
            elif c.get("t") == "inlineStr":
                val = "".join(t.text or "" for t in c.iter(f"{{{_NS['m']}}}t"))
            else:
                val = v.text if v is not None else ""
            cells[idx - 1] = val
        out.append([cells.get(i, "") for i in range(max(cells) + 1)] if cells else [])
    return out


def _excel_date(v: str) -> str:
    n = parse_number(v, ".")
    if n is not None and n > 20000:
        return (pd.Timestamp("1899-12-30") + pd.Timedelta(days=int(n))).strftime("%Y-%m-%d")
    return pd.to_datetime(v, dayfirst=True).strftime("%Y-%m-%d")


def detect(content: bytes, filename: str = "") -> bool:
    try:
        return any(any(str(c).strip().lower() in _HEAD["date"] for c in r) for r in read_xlsx(content)[:15])
    except Exception:
        return False


def parse(content: bytes, config: dict) -> dict:
    rows = read_xlsx(content)
    head_i = next((i for i, r in enumerate(rows) if any(str(c).strip().lower() in _HEAD["date"] for c in r)), None)
    if head_i is None:
        raise ValueError("Not an EquatePlus portfolio export — no 'Allokationsdatum' column found")
    head = [str(c).strip().lower() for c in rows[head_i]]
    col = {k: next((head.index(n) for n in names if n in head), None) for k, names in _HEAD.items()}
    if None in (col["date"], col["kind"], col["qty"]):
        raise ValueError("EquatePlus export is missing allocation date, contribution type or quantity")

    isin = (config.get("isin") or "").strip().upper() or None
    symbol = (config.get("symbol") or "").strip() or None
    contribution = float(config.get("contribution_eur") or 1000.0)

    allocs = {}
    for i, r in enumerate(rows[head_i + 1:], start=head_i + 2):
        if len(r) <= max(c for c in col.values() if c is not None) or not str(r[col["date"]]).strip():
            continue
        d = _excel_date(r[col["date"]])
        a = allocs.setdefault(d, {"line": i, "bought": 0.0, "matched": 0.0, "listed": None})
        q = parse_number(r[col["qty"]], ".") or 0.0
        if str(r[col["kind"]]).strip().lower() in _PURCHASE:
            a["bought"] += q
            if col["price"] is not None:
                a["listed"] = parse_number(r[col["price"]], ".")
        else:
            a["matched"] += q

    out = []
    for d, a in sorted(allocs.items()):
        total = round(a["bought"] + a["matched"], 6)
        r = row(line=a["line"], date=d, type="buy", isin=isin, symbol=symbol, name="Employee share plan",
                quantity=total, price=round(contribution / total, 6) if total else None, fees=0.0,
                external_ref=f"equateplus:{d}",
                note=f"{a['bought']:g} bought + {a['matched']:g} matching shares, €{contribution:,.0f} contribution")
        paid = contribution / a["bought"] if a["bought"] else None
        if paid and a["listed"] and abs(a["listed"] / paid - 1) > 0.02:
            r["warnings"].append(f"file lists €{a['listed']:.2f}/share, contribution implies €{paid:.2f} "
                                 "— the file's price is dividend-adjusted; using the contribution")
        if not isin and not symbol:
            r["warnings"].append("set the plan's ISIN in the import options")
        out.append(r)
    return {"rows": out, "info": [f"{len(out)} allocations; matching shares booked together with the purchase"]}

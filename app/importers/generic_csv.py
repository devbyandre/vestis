"""
Any broker's CSV, via a column mapping the user picks once and saves as a
profile. Also reads the Vestis template (whose columns map onto themselves).

config = {
  "columns": {"date": "...", "isin": "...", "symbol": "...", "type": "...",
              "quantity": "...", "price": "...", "amount": "...", "fees": "...",
              "reference": "..."},          # header names; unused fields → None
  "type_values": {"Kauf": "buy", "Verkauf": "sell"},   # source value → buy/sell
  "decimal": "auto" | "," | ".",
  "amount_includes_fees": true,             # only used when price comes from amount
}
"""
import re

from .common import row, parse_number, parse_date, detect_decimal, read_csv_text, TEMPLATE_COLUMNS

KIND = "generic_csv"
LABEL = "Other CSV (map the columns)"
FIELDS = ["date", "isin", "symbol", "type", "quantity", "price", "amount", "fees", "reference"]

# header keywords → field, for suggesting a mapping
_HINTS = {
    "date": ("date", "datum", "buchungstag", "handelstag", "valuta", "ausführungstag", "trade date"),
    "isin": ("isin",),
    "symbol": ("symbol", "ticker", "wkn"),
    "type": ("type", "typ", "art", "transaktion", "geschäftsart", "buchungsart", "side", "action"),
    "quantity": ("quantity", "stück", "stk", "anzahl", "menge", "nominale", "shares", "units"),
    "price": ("price", "kurs", "preis", "ausführungskurs"),
    "amount": ("amount", "betrag", "kurswert", "total", "summe", "value"),
    "fees": ("fee", "fees", "gebühr", "gebühren", "provision", "kosten", "commission"),
    "reference": ("reference", "referenz", "id", "order", "auftrag", "transaction id"),
}
_TYPE_HINTS = {"buy": ("buy", "kauf", "sparplan", "purchase", "b"), "sell": ("sell", "verkauf", "sale", "s")}


def suggest(content: bytes) -> dict:
    """Headers, a few sample rows and a guessed mapping — for the mapping UI."""
    df = read_csv_text(content)
    cols = list(df.columns)
    mapping = {}
    for field, words in _HINTS.items():
        for c in cols:
            lc = c.strip().lower()
            if field not in mapping and any(lc == w or lc.startswith(w) or w in lc.split() for w in words):
                if c not in mapping.values():
                    mapping[field] = c
    type_values = {}
    if mapping.get("type"):
        for v in sorted(set(df[mapping["type"]].str.strip()))[:30]:
            lv = v.lower()
            for t, words in _TYPE_HINTS.items():
                if lv in words or any(lv.startswith(w) for w in words if len(w) > 1):
                    type_values[v] = t
    return {"columns": cols, "sample": df.head(5).to_dict(orient="records"),
            "mapping": {f: mapping.get(f) for f in FIELDS}, "type_values": type_values,
            "type_column_values": sorted(set(df[mapping["type"]].str.strip()))[:30] if mapping.get("type") else []}


def detect_template(content: bytes) -> bool:
    try:
        return [c.strip().lower() for c in read_csv_text(content).columns][:len(TEMPLATE_COLUMNS)] == TEMPLATE_COLUMNS
    except Exception:
        return False


TEMPLATE_CONFIG = {"columns": {"date": "date", "isin": "isin", "symbol": "symbol", "type": "type",
                               "quantity": "quantity", "price": "price", "amount": None, "fees": "fees",
                               "reference": "reference"},
                   "type_values": {"buy": "buy", "sell": "sell"}, "decimal": "."}


def parse(content: bytes, config: dict) -> dict:
    df = read_csv_text(content)
    m = {k: v for k, v in (config.get("columns") or {}).items() if v}
    missing = [c for c in m.values() if c not in df.columns]
    if missing:
        raise ValueError(f"Columns not in this file: {', '.join(missing)}")
    if "date" not in m or "quantity" not in m or not ({"isin", "symbol"} & set(m)):
        raise ValueError("Map at least date, quantity and ISIN or symbol")
    if "price" not in m and "amount" not in m:
        raise ValueError("Map a price or an amount column")
    tv = {str(k).strip().lower(): v for k, v in (config.get("type_values") or {}).items()}
    num_cols = [m[k] for k in ("quantity", "price", "amount", "fees") if k in m]
    dec = config.get("decimal") or "auto"
    if dec == "auto":
        dec = detect_decimal([v for c in num_cols for v in df[c].tolist()[:200]])
    incl_fees = config.get("amount_includes_fees", True)

    rows = []
    for i, r in enumerate(df.to_dict(orient="records"), start=2):
        get = lambda k: (r.get(m[k]) or "").strip() if k in m else ""
        raw_type = get("type")
        qty = parse_number(get("quantity"), dec)
        if "type" in m:
            typ = tv.get(raw_type.lower())
        else:
            typ = "buy" if (qty or 0) > 0 else "sell"   # signed quantities
        qty = abs(qty) if qty is not None else None
        fees = abs(parse_number(get("fees"), dec) or 0.0)
        price = parse_number(get("price"), dec) if "price" in m else None
        if not price and "amount" in m and qty:
            amount = abs(parse_number(get("amount"), dec) or 0.0)
            price = (amount - fees if typ == "buy" else amount + fees) / qty if incl_fees else amount / qty
        isin = get("isin").upper() or None
        out = row(line=i, date=parse_date(get("date")), type=typ or "unmapped", isin=isin if isin and re.match(
            r"^[A-Z]{2}[A-Z0-9]{9}\d$", isin) else None, symbol=get("symbol") or None,
            quantity=qty, price=price, fees=fees,
            external_ref=f"csv:{config.get('profile_name') or 'generic'}:{get('reference')}" if get("reference") else None,
            note=raw_type or None)
        if not typ:
            out["warnings"].append(f"type '{raw_type}' isn't mapped to buy/sell — skipped")
        if not out["date"]:
            out["warnings"].append(f"unreadable date '{get('date')}'")
        rows.append(out)
    return {"rows": rows, "info": [f"decimal separator: '{dec}'"]}

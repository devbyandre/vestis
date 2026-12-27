"""
Trade Republic — the CSV from "Transaktionen exportieren".

Every row has a transaction_id (used as dedup key "tr:<id>"), the ISIN in
`symbol` (crypto: the coin, e.g. BTC), exact share counts, and `amount`
in EUR excluding the order fee (which is in `fee`). Cash rows (deposits,
card payments, interest) aren't securities transactions and are skipped;
dividends, deliveries and tax rows are reported as unsupported.
"""
import re

from .common import row, parse_number, read_csv_text

KIND = "trade_republic"
LABEL = "Trade Republic (CSV export)"
REQUIRED = {"date", "category", "type", "symbol", "shares", "amount", "transaction_id"}

_ISIN = re.compile(r"^[A-Z]{2}[A-Z0-9]{9}\d$")
_UNSUPPORTED = {
    "FREE_RECEIPT": ("transfer_in", "securities delivered into the depot — a transfer, not a trade"),
    "FREE_DELIVERY": ("transfer_out", "securities delivered out of the depot — a transfer, not a trade"),
    "DIVIDEND": ("dividend", "dividends aren't imported (Vestis derives them from holdings)"),
    "EARNINGS": ("tax", "fund tax (Vorabpauschale) isn't imported"),
    "TAX_OPTIMIZATION": ("tax", "tax adjustment isn't imported"),
}


def detect(content: bytes, filename: str = "") -> bool:
    try:
        cols = set(read_csv_text(content).columns)
    except Exception:
        return False
    return REQUIRED <= cols


def parse(content: bytes, config: dict) -> dict:
    df = read_csv_text(content)
    missing = REQUIRED - set(df.columns)
    if missing:
        raise ValueError(f"Not a Trade Republic export — missing columns: {', '.join(sorted(missing))}")
    rows, skipped_cash = [], 0
    for i, r in enumerate(df.to_dict(orient="records"), start=2):
        typ = r["type"].strip().upper()
        sym = r["symbol"].strip()
        if not sym and typ not in ("BUY", "SELL"):
            skipped_cash += 1
            continue
        isin = sym if _ISIN.match(sym) else None
        symbol = None if isin else (f"{sym}-EUR" if r.get("asset_class") == "CRYPTO" else sym)
        qty = abs(parse_number(r["shares"], ".") or 0.0)
        amount = abs(parse_number(r["amount"], ".") or 0.0)
        fee = abs(parse_number(r.get("fee"), ".") or 0.0)
        base = dict(line=i, date=r["date"][:10], isin=isin, symbol=symbol, name=r.get("name") or None,
                    quantity=qty or None, fees=fee, external_ref=f"tr:{r['transaction_id']}",
                    note=typ.title())
        if typ in ("BUY", "SELL"):
            price = amount / qty if qty and amount else parse_number(r.get("price"), ".")
            out = row(type=typ.lower(), price=price, **base)
            if typ == "SELL" and parse_number(r.get("tax"), "."):
                out["warnings"].append("tax was withheld — price is the gross sale price")
            rows.append(out)
        elif typ in _UNSUPPORTED:
            kind, why = _UNSUPPORTED[typ]
            rows.append(row(type=kind, price=None, warnings=[why], **base))
        else:
            skipped_cash += 1
    return {"rows": rows, "info": [f"{skipped_cash} cash rows (deposits, interest, card payments) skipped"]}

"""
Shared pieces for broker importers: the canonical row every parser produces,
number/date parsing that copes with German and English formats, and the
downloadable Vestis template.

A parser turns a file into a list of rows (dicts) with these keys:

    line          source line/row number (for messages)
    date          ISO date of the trade
    type          "buy" / "sell" for importable rows; anything else
                  ("dividend", "transfer_in", "split?", ...) is reported as
                  unsupported and skipped
    isin, symbol, name   whatever the source has — at least one is needed
    quantity      shares (positive)
    price         EUR per share, fees excluded
    fees          EUR
    external_ref  the broker's unique id when there is one (dedup key)
    note          short human-readable origin ("Sparplan", "Kauf", ...)
    warnings      list of strings shown in the preview
    flags         machine-readable hints: "qty_truncated", "price_estimated"
"""
import csv
import io
import re
from typing import List, Optional

import pandas as pd

IMPORTABLE = ("buy", "sell")

TEMPLATE_COLUMNS = ["date", "isin", "symbol", "type", "quantity", "price", "fees", "currency", "reference"]
TEMPLATE_EXAMPLE = [
    ["2026-01-15", "IE00B4L5Y983", "EUNL.DE", "buy", "2.500000", "100.00", "0", "EUR", ""],
    ["2026-06-01", "US0378331005", "AAPL", "sell", "5", "180.00", "0.99", "EUR", "order-4711"],
]


def template_csv() -> str:
    buf = io.StringIO()
    w = csv.writer(buf)
    w.writerow(TEMPLATE_COLUMNS)
    w.writerows(TEMPLATE_EXAMPLE)
    return buf.getvalue()


def row(**kw) -> dict:
    base = {"line": None, "date": None, "type": None, "isin": None, "symbol": None, "name": None,
            "quantity": None, "price": None, "fees": 0.0, "external_ref": None, "note": None,
            "warnings": [], "flags": []}
    base.update(kw)
    return base


_DE_NUM = re.compile(r"^-?\d{1,3}(\.\d{3})*(,\d+)?$|^-?\d+,\d+$")


def parse_number(value, decimal: Optional[str] = None) -> Optional[float]:
    """'1.234,56' / '1,234.56' / '1234.56' / '-250,00 €' → float. decimal=',' or '.' forces a style."""
    if value is None:
        return None
    if isinstance(value, (int, float)):
        return None if value != value else float(value)
    s = str(value).strip().replace(" ", "").replace(" ", "")
    s = re.sub(r"[€$£%]|EUR|USD|Stk\.?", "", s, flags=re.I)
    if not s or s in ("-", "—"):
        return None
    if decimal is None:
        decimal = "," if _DE_NUM.match(s) or ("," in s and "." in s and s.rfind(",") > s.rfind(".")) else "."
    if decimal == ",":
        s = s.replace(".", "").replace(",", ".")
    else:
        s = s.replace(",", "")
    try:
        return float(s)
    except ValueError:
        return None


def detect_decimal(values: List[str]) -> str:
    """Guess the decimal separator of a numeric column from its values."""
    de = en = 0
    for v in values:
        s = str(v or "").strip()
        if re.search(r",\d{1,2}$|,\d{3,}$", s) and not re.search(r"\.\d+$", s):
            de += 1
        elif re.search(r"\.\d+$", s):
            en += 1
    return "," if de > en else "."


def parse_date(value, dayfirst: Optional[bool] = None) -> Optional[str]:
    if value is None or (isinstance(value, float) and value != value):
        return None
    s = str(value).strip()
    if not s:
        return None
    if re.match(r"^\d{4}-\d{2}-\d{2}", s):
        return s[:10]
    if dayfirst is None:
        dayfirst = bool(re.match(r"^\d{1,2}[./]\d{1,2}[./]\d{2,4}$", s))
    try:
        return pd.to_datetime(s, dayfirst=dayfirst).strftime("%Y-%m-%d")
    except Exception:
        return None


def read_csv_text(content: bytes) -> pd.DataFrame:
    """CSV bytes → DataFrame of strings; sniffs delimiter and encoding (UTF-8 / Windows-1252)."""
    for enc in ("utf-8-sig", "cp1252"):
        try:
            text = content.decode(enc)
            break
        except UnicodeDecodeError:
            continue
    sample = text[:5000]
    try:
        delim = csv.Sniffer().sniff(sample, delimiters=",;\t|").delimiter
    except csv.Error:
        delim = ";" if sample.count(";") > sample.count(",") else ","
    return pd.read_csv(io.StringIO(text), sep=delim, dtype=str, keep_default_na=False)

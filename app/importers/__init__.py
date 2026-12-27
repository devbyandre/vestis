"""
Broker importers: each turns a file (or pasted text) into canonical rows —
see common.py. Matching to securities, duplicate detection and writing are
done once for all of them in middleware/imports.py.
"""
from . import trade_republic, equateplus, scalable, generic_csv
from .common import template_csv, IMPORTABLE, TEMPLATE_COLUMNS

SOURCES = {
    trade_republic.KIND: trade_republic,
    equateplus.KIND: equateplus,
    scalable.KIND: scalable,
    generic_csv.KIND: generic_csv,
    "template": generic_csv,
}
LABELS = {
    trade_republic.KIND: trade_republic.LABEL,
    equateplus.KIND: equateplus.LABEL,
    scalable.KIND: scalable.LABEL,
    "template": "Vestis template (CSV)",
    generic_csv.KIND: generic_csv.LABEL,
}


def detect_kind(content: bytes, filename: str = "") -> str:
    name = (filename or "").lower()
    if name.endswith((".xlsx", ".xlsm")) and equateplus.detect(content, name):
        return equateplus.KIND
    if trade_republic.detect(content, name):
        return trade_republic.KIND
    if generic_csv.detect_template(content):
        return "template"
    if scalable.detect(content, name):
        return scalable.KIND
    return generic_csv.KIND


def parse(kind: str, content: bytes, config: dict) -> dict:
    if kind not in SOURCES:
        raise ValueError(f"Unknown import source '{kind}'")
    if kind == "template":
        config = {**generic_csv.TEMPLATE_CONFIG, "profile_name": "template"}
    return SOURCES[kind].parse(content, config or {})

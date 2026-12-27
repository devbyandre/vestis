"""Import profiles, learned security aliases, and the lookups duplicate detection needs."""
import json
from typing import Optional, List
import pandas as pd

from .core import get_conn, _adapt_sql, _read_sql, _IS_POSTGRES, to_iso_ts


def list_import_profiles() -> List[dict]:
    df = _read_sql("SELECT id, name, kind, config, updated_at FROM import_profiles ORDER BY name")
    out = []
    for r in df.to_dict(orient="records"):
        r["config"] = json.loads(r["config"]) if r.get("config") else {}
        r["updated_at"] = str(r["updated_at"]) if r.get("updated_at") is not None else None
        out.append(r)
    return out


def save_import_profile(name: str, kind: str, config: dict) -> None:
    ts = to_iso_ts(pd.Timestamp.utcnow())
    if _IS_POSTGRES:
        sql = _adapt_sql("""
            INSERT INTO import_profiles (name, kind, config, updated_at) VALUES (?, ?, ?, ?)
            ON CONFLICT (name) DO UPDATE SET kind=EXCLUDED.kind, config=EXCLUDED.config,
                                             updated_at=EXCLUDED.updated_at
        """)
    else:
        sql = """
            INSERT INTO import_profiles (name, kind, config, updated_at) VALUES (?, ?, ?, ?)
            ON CONFLICT(name) DO UPDATE SET kind=excluded.kind, config=excluded.config,
                                            updated_at=excluded.updated_at
        """
    with get_conn() as conn:
        conn.cursor().execute(sql, (name, kind, json.dumps(config), ts))
        conn.commit()


def delete_import_profile(profile_id: int) -> None:
    with get_conn() as conn:
        conn.cursor().execute(_adapt_sql("DELETE FROM import_profiles WHERE id=?"), (profile_id,))
        conn.commit()


def get_import_aliases(source: str) -> dict:
    df = _read_sql("SELECT alias, security_id FROM import_aliases WHERE source=?", (source,))
    return {r.alias: int(r.security_id) for r in df.itertuples(index=False)}


def save_import_alias(source: str, alias: str, security_id: int) -> None:
    if _IS_POSTGRES:
        sql = _adapt_sql("""INSERT INTO import_aliases (source, alias, security_id) VALUES (?, ?, ?)
                            ON CONFLICT (source, alias) DO UPDATE SET security_id=EXCLUDED.security_id""")
    else:
        sql = "INSERT OR REPLACE INTO import_aliases (source, alias, security_id) VALUES (?, ?, ?)"
    with get_conn() as conn:
        conn.cursor().execute(sql, (source, alias, security_id))
        conn.commit()


def list_security_identities() -> pd.DataFrame:
    """Everything a broker row can be matched on: ISIN, ticker, names, quote currency."""
    df = _read_sql("""
        SELECT s.id AS security_id, s.yahoo_ticker AS symbol, s.isin,
               sc.longName AS long_name, sc.shortName AS short_name, sc.currency
        FROM securities s LEFT JOIN securities_cache sc ON sc.security_id = s.id
    """)
    return df.astype(object).where(df.notna(), None)


def transactions_between(start: str, end: str) -> pd.DataFrame:
    """Buys/sells in [start, end] with their refs — the candidates for duplicate matching."""
    df = _read_sql("""
        SELECT t.id, t.portfolio_id, p.name AS portfolio, t.security_id, t.date, LOWER(t.type) AS type,
               t.quantity, t.price, t.fees, t.external_ref
        FROM transactions t LEFT JOIN portfolios p ON p.id = t.portfolio_id
        WHERE t.date >= ? AND t.date <= ? AND LOWER(t.type) IN ('buy', 'sell')
    """, (start, end))
    df["date"] = df["date"].astype(str).str[:10]
    return df.astype(object).where(df.notna(), None)


def update_transaction_fill(tx_id: int, tx_date: str, quantity: float, price: float, fees: float) -> None:
    """Replace a savings-plan estimate with the broker's actual fill (keeps its plan ref)."""
    with get_conn() as conn:
        conn.cursor().execute(_adapt_sql("UPDATE transactions SET date=?, quantity=?, price=?, fees=? WHERE id=?"),
                              (tx_date, quantity, price, fees, tx_id))
        conn.commit()

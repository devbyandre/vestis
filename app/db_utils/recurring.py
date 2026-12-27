"""Savings plans (recurring_transactions) and the price lookup used to book them."""
from typing import Optional
import pandas as pd

from .core import get_conn, _adapt_sql, _read_sql, _IS_POSTGRES


def list_recurring() -> pd.DataFrame:
    df = _read_sql("""
        SELECT r.id, r.portfolio_id, p.name AS portfolio, r.security_id,
               s.yahoo_ticker AS symbol, s.isin,
               COALESCE(sc.longName, sc.shortName) AS name,
               r.budget, r.fees, r.start_date, r.end_date, r.frequency,
               COALESCE(r.active, 1) AS active, r.note
        FROM recurring_transactions r
        LEFT JOIN portfolios p ON p.id = r.portfolio_id
        LEFT JOIN securities s ON s.id = r.security_id
        LEFT JOIN securities_cache sc ON sc.security_id = r.security_id
        ORDER BY p.name, s.yahoo_ticker
    """)
    # NULLs as None, not NaN — NaN is truthy and breaks "if end_date" checks.
    return df.astype(object).where(df.notna(), None)


def get_recurring(plan_id: int) -> Optional[dict]:
    df = list_recurring()
    df = df[df["id"] == plan_id]
    return df.iloc[0].to_dict() if not df.empty else None


def insert_recurring(portfolio_id: int, security_id: int, budget: float, fees: float,
                     start_date: str, end_date: Optional[str], frequency: str,
                     active: bool = True, note: Optional[str] = None) -> int:
    sql = _adapt_sql("""
        INSERT INTO recurring_transactions
            (portfolio_id, security_id, budget, fees, start_date, end_date, frequency, active, note)
        VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
    """) + (" RETURNING id" if _IS_POSTGRES else "")
    with get_conn() as conn:
        cur = conn.cursor()
        cur.execute(sql, (portfolio_id, security_id, budget, fees, start_date, end_date,
                          frequency, 1 if active else 0, note))
        new_id = cur.fetchone()[0] if _IS_POSTGRES else cur.lastrowid
        conn.commit()
    return int(new_id)


def update_recurring(plan_id: int, **fields) -> None:
    allowed = {"portfolio_id", "budget", "fees", "start_date", "end_date", "frequency", "active", "note"}
    sets = {k: v for k, v in fields.items() if k in allowed}
    if not sets:
        return
    if "active" in sets:
        sets["active"] = 1 if sets["active"] else 0
    sql = _adapt_sql("UPDATE recurring_transactions SET "
                     + ", ".join(f"{k}=?" for k in sets) + " WHERE id=?")
    with get_conn() as conn:
        conn.cursor().execute(sql, (*sets.values(), plan_id))
        conn.commit()


def delete_recurring(plan_id: int) -> None:
    with get_conn() as conn:
        conn.cursor().execute(_adapt_sql("DELETE FROM recurring_transactions WHERE id=?"), (plan_id,))
        conn.commit()


def first_bar_on_or_after(security_id: int, date: str, max_days: int = 10) -> Optional[dict]:
    """The first stored trading day on/after date (within max_days) with its native close —
    the execution day of a plan scheduled on date (weekends and holidays roll forward)."""
    end = (pd.Timestamp(date) + pd.Timedelta(days=max_days)).strftime("%Y-%m-%d")
    df = _read_sql("""
        SELECT date, close, adj_close FROM prices
        WHERE security_id=? AND date >= ? AND date <= ? AND (close > 0 OR adj_close > 0)
        ORDER BY date LIMIT 1
    """, (security_id, str(date)[:10], end))
    if df.empty:
        return None
    r = df.iloc[0]
    close = r["close"] if pd.notna(r["close"]) and r["close"] else r["adj_close"]
    return {"date": str(r["date"])[:10], "close": float(close)}

"""People whose portfolios Vestis tracks — one person per portfolio."""
from typing import Optional
import pandas as pd

from .core import get_conn, _adapt_sql, _read_sql, _IS_POSTGRES


def list_people() -> pd.DataFrame:
    df = _read_sql("""
        SELECT pe.id, pe.name, pe.tax_allowance, pe.joint_with, pe.sort_order,
               COUNT(p.id) AS portfolios
        FROM people pe LEFT JOIN portfolios p ON p.person_id = pe.id
        GROUP BY pe.id, pe.name, pe.tax_allowance, pe.joint_with, pe.sort_order
        ORDER BY pe.sort_order, pe.id
    """)
    return df.astype(object).where(df.notna(), None)


def get_person(person_id: int) -> Optional[dict]:
    df = list_people()
    df = df[df["id"] == person_id]
    return df.iloc[0].to_dict() if not df.empty else None


def insert_person(name: str, tax_allowance: Optional[float] = None) -> int:
    sql = _adapt_sql("INSERT INTO people (name, tax_allowance, sort_order) "
                     "VALUES (?, ?, (SELECT COALESCE(MAX(sort_order), 0) + 1 FROM people))")
    sql += " RETURNING id" if _IS_POSTGRES else ""
    with get_conn() as conn:
        cur = conn.cursor()
        cur.execute(sql, (name, tax_allowance))
        new_id = cur.fetchone()[0] if _IS_POSTGRES else cur.lastrowid
        conn.commit()
    return int(new_id)


def update_person(person_id: int, **fields) -> None:
    allowed = {"name", "tax_allowance", "joint_with", "sort_order"}
    sets = {k: v for k, v in fields.items() if k in allowed}
    if not sets:
        return
    sql = _adapt_sql("UPDATE people SET " + ", ".join(f"{k}=?" for k in sets) + " WHERE id=?")
    with get_conn() as conn:
        conn.cursor().execute(sql, (*sets.values(), person_id))
        conn.commit()


def delete_person(person_id: int) -> None:
    with get_conn() as conn:
        cur = conn.cursor()
        cur.execute(_adapt_sql("UPDATE people SET joint_with=NULL WHERE joint_with=?"), (person_id,))
        cur.execute(_adapt_sql("DELETE FROM people WHERE id=?"), (person_id,))
        conn.commit()


def portfolio_ids_of(person_id: int) -> list:
    df = _read_sql("SELECT id FROM portfolios WHERE person_id=? ORDER BY id", (person_id,))
    return [int(x) for x in df["id"].tolist()]

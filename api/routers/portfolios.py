from fastapi import APIRouter, Query
from pydantic import BaseModel
from typing import Optional

import middleware as mw

from ._helpers import _df

router = APIRouter(tags=["portfolios"])


@router.get("/portfolios")
def get_portfolios(portfolio_ids: Optional[str] = Query(None)):
    """All portfolios, or — when the UI is scoped to a person — just theirs."""
    df = mw.list_portfolios()
    if portfolio_ids:
        df = df[df["id"].isin([int(x) for x in portfolio_ids.split(",") if x.strip()])]
    return _df(df)


class PortfolioCreate(BaseModel):
    name: str
    person_id: Optional[int] = None

class PortfolioRename(BaseModel):
    old_name: str
    new_name: str

class PortfolioDelete(BaseModel):
    name: str
    reassign_to: Optional[str] = None

@router.post("/portfolios")
def create_portfolio(body: PortfolioCreate):
    pid = mw.create_portfolio(body.name, body.person_id)
    return {"id": pid, "name": body.name, "person_id": body.person_id}

@router.put("/portfolios/rename")
def rename_portfolio(body: PortfolioRename):
    mw.rename_portfolio(body.old_name, body.new_name)
    return {"ok": True}

@router.delete("/portfolios")
def delete_portfolio(body: PortfolioDelete):
    mw.delete_and_reassign_portfolio(body.name, body.reassign_to)
    return {"ok": True}

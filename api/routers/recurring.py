from fastapi import APIRouter, HTTPException
from pydantic import BaseModel
from typing import Optional

import middleware as mw

from ._helpers import _df

router = APIRouter(tags=["recurring"])


class PlanCreate(BaseModel):
    portfolio_id: int
    symbol: str
    budget: float
    start_date: str
    frequency: str = "monthly"
    fees: float = 0.0
    end_date: Optional[str] = None
    note: Optional[str] = None
    backfill: bool = False


class PlanUpdate(BaseModel):
    portfolio_id: Optional[int] = None
    budget: Optional[float] = None
    fees: Optional[float] = None
    start_date: Optional[str] = None
    end_date: Optional[str] = None      # send null explicitly to clear
    frequency: Optional[str] = None
    active: Optional[bool] = None
    note: Optional[str] = None


@router.get("/recurring")
def list_plans(portfolio_ids: Optional[str] = None):
    df = mw.list_plans()
    if portfolio_ids and not df.empty:
        df = df[df["portfolio_id"].isin([int(x) for x in portfolio_ids.split(",") if x.strip()])]
    return _df(df)


@router.post("/recurring")
def create_plan(body: PlanCreate):
    try:
        return {"ok": True, "id": mw.create_plan(**body.model_dump())}
    except mw.PlanError as e:
        raise HTTPException(422, str(e))


@router.put("/recurring/{plan_id}")
def update_plan(plan_id: int, body: PlanUpdate):
    try:
        mw.update_plan(plan_id, **body.model_dump(exclude_unset=True))
        return {"ok": True}
    except mw.PlanError as e:
        raise HTTPException(422, str(e))


@router.delete("/recurring/{plan_id}")
def delete_plan(plan_id: int):
    """Removes the plan only — transactions it already booked stay."""
    mw.db.delete_recurring(plan_id)
    return {"ok": True}


@router.post("/recurring/book")
def book_now():
    """Book due executions now instead of waiting for the next fetch run."""
    return {"ok": True, "booked": mw.book_due_plans()}

from fastapi import APIRouter, HTTPException
from pydantic import BaseModel
from typing import Optional

import middleware as mw

from ._helpers import _df

router = APIRouter(tags=["people"])


class PersonCreate(BaseModel):
    name: str
    tax_allowance: Optional[float] = None


class PersonUpdate(BaseModel):
    name: Optional[str] = None
    tax_allowance: Optional[float] = None   # send null explicitly to use the global setting
    joint_with: Optional[int] = None        # send null explicitly to unlink
    sort_order: Optional[int] = None


class PortfolioOwner(BaseModel):
    person_id: int


def _call(fn, *a, **kw):
    try:
        return fn(*a, **kw)
    except mw.PeopleError as e:
        raise HTTPException(422, str(e))


@router.get("/people")
def list_people():
    return _df(mw.list_people())


@router.post("/people")
def create_person(body: PersonCreate):
    return {"ok": True, "id": _call(mw.create_person, body.name, body.tax_allowance)}


@router.put("/people/{person_id}")
def update_person(person_id: int, body: PersonUpdate):
    _call(mw.update_person, person_id, **body.model_dump(exclude_unset=True))
    return {"ok": True}


@router.delete("/people/{person_id}")
def delete_person(person_id: int):
    _call(mw.delete_person, person_id)
    return {"ok": True}


@router.put("/portfolios/{portfolio_id}/person")
def assign_portfolio(portfolio_id: int, body: PortfolioOwner):
    _call(mw.assign_portfolio, portfolio_id, body.person_id)
    return {"ok": True}

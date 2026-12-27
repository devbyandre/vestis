from fastapi import APIRouter, HTTPException
from pydantic import BaseModel
from typing import Optional

import middleware as mw

from ._helpers import _df

router = APIRouter(tags=["data-sources"])


class SourceUpdate(BaseModel):
    provider: str = "yahoo"
    provider_symbol: Optional[str] = None   # None/"" = the security's own symbol
    quote_currency: Optional[str] = None    # None = ask the provider
    isin: Optional[str] = None              # None = leave unchanged, "" = clear
    refetch: bool = True


class IsinUpdate(BaseModel):
    isin: Optional[str] = None


@router.get("/data-sources")
def list_data_sources():
    return _df(mw.list_data_sources())


@router.get("/data-sources/{security_id}/candidates")
def get_candidates(security_id: int, isin: Optional[str] = None):
    """Rank the Yahoo listings for a security (slow: probes Yahoo and OpenFIGI)."""
    try:
        return mw.recommend_for_security(security_id, isin=isin)
    except mw.SourceError as e:
        raise HTTPException(422, str(e))


@router.put("/data-sources/{security_id}")
def set_source(security_id: int, body: SourceUpdate):
    try:
        return mw.set_source(security_id, provider_symbol=body.provider_symbol,
                             quote_currency=body.quote_currency, isin=body.isin,
                             provider=body.provider, refetch=body.refetch)
    except mw.SourceError as e:
        raise HTTPException(422, str(e))


@router.delete("/data-sources/{security_id}")
def reset_source(security_id: int):
    try:
        return mw.reset_source(security_id)
    except mw.SourceError as e:
        raise HTTPException(422, str(e))


@router.put("/data-sources/{security_id}/isin")
def set_isin(security_id: int, body: IsinUpdate):
    try:
        return {"ok": True, "isin": mw.set_isin(security_id, body.isin)}
    except mw.SourceError as e:
        raise HTTPException(422, str(e))

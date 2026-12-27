import base64
import json
from typing import List, Optional

from fastapi import APIRouter, HTTPException
from fastapi.responses import PlainTextResponse
from pydantic import BaseModel

import middleware as mw
import importers
from importers import generic_csv

router = APIRouter(tags=["import"])

# Files arrive base64-encoded in JSON (broker exports are small), so the API
# needs no multipart dependency.
MAX_BYTES = 5 * 1024 * 1024


def _decode(b64: Optional[str], text: Optional[str]) -> bytes:
    if text is not None:
        content = text.encode("utf-8")
    elif b64:
        try:
            content = base64.b64decode(b64)
        except Exception:
            raise HTTPException(422, "file content isn't valid base64")
    else:
        raise HTTPException(422, "send a file or pasted text")
    if len(content) > MAX_BYTES:
        raise HTTPException(413, "file too large (max 5 MB)")
    return content


class FileBody(BaseModel):
    content_b64: Optional[str] = None
    text: Optional[str] = None
    filename: str = ""


class PreviewBody(FileBody):
    kind: str = "auto"
    options: dict = {}


class CommitBody(BaseModel):
    kind: str
    rows: List[dict]
    portfolio_id: Optional[int] = None      # set → remember these settings for next time
    parser_config: dict = {}
    profile_name: Optional[str] = None
    routing: List[dict] = []


class RememberBody(BaseModel):
    kind: str
    portfolio_id: int
    routing: List[dict] = []
    parser_config: dict = {}
    profile_name: Optional[str] = None


class ProfileBody(BaseModel):
    name: str
    kind: str
    config: dict = {}


class SecurityBody(BaseModel):
    symbol: str
    isin: Optional[str] = None


@router.get("/import/sources")
def sources():
    return [{"kind": k, "label": v} for k, v in importers.LABELS.items()]


@router.get("/import/template", response_class=PlainTextResponse)
def template():
    return PlainTextResponse(importers.template_csv(), media_type="text/csv",
                             headers={"Content-Disposition": 'attachment; filename="vestis-import-template.csv"'})


@router.post("/import/suggest-mapping")
def suggest_mapping(body: FileBody):
    try:
        return generic_csv.suggest(_decode(body.content_b64, body.text))
    except Exception as e:
        raise HTTPException(422, f"couldn't read the CSV: {e}")


@router.post("/import/preview")
def preview(body: PreviewBody):
    try:
        return mw.import_preview(body.kind, _decode(body.content_b64, body.text), body.filename, body.options)
    except mw.ImportError_ as e:
        raise HTTPException(422, str(e))


@router.post("/import/commit")
def commit(body: CommitBody):
    try:
        return {"ok": True, **mw.import_commit(body.kind, body.rows, body.portfolio_id, body.parser_config,
                                               body.profile_name, body.routing)}
    except mw.ImportError_ as e:
        raise HTTPException(422, str(e))


@router.post("/import/remember")
def remember(body: RememberBody):
    """Save the current source + portfolio settings without importing anything."""
    name = mw.import_remember_settings(body.kind, body.portfolio_id, body.routing, body.parser_config,
                                       body.profile_name)
    return {"ok": True, "profile": name}


@router.post("/import/security")
def create_security(body: SecurityBody):
    try:
        return {"ok": True, "security_id": mw.import_create_security(body.symbol, body.isin)}
    except mw.ImportError_ as e:
        raise HTTPException(422, str(e))


@router.get("/import/profiles")
def list_profiles(portfolio_ids: Optional[str] = None):
    profiles = mw.db.list_import_profiles()
    if portfolio_ids:
        ids = {int(x) for x in portfolio_ids.split(",") if x.strip()}
        profiles = [p for p in profiles if p["config"].get("portfolio_id") in ids]
    return profiles


@router.put("/import/profiles")
def save_profile(body: ProfileBody):
    if not body.name.strip():
        raise HTTPException(422, "profile name is required")
    if body.kind not in importers.SOURCES:
        raise HTTPException(422, f"unknown source '{body.kind}'")
    mw.db.save_import_profile(body.name.strip(), body.kind, body.config)
    return {"ok": True}


@router.delete("/import/profiles/{profile_id}")
def delete_profile(profile_id: int):
    mw.db.delete_import_profile(profile_id)
    return {"ok": True}

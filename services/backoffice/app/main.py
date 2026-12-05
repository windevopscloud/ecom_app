"""Backoffice console for staff: complaints, returns and payment issues as tickets (MongoDB), and the admin UI.

  /api/backoffice/tickets   ticket API (staff token with int-api/backoffice.write)
  /ui                       the admin web page (static). It signs staff in with Cognito (authorization code + PKCE) and calls the
                            staff API (intsvc-ecom). The sign-in settings come from environment variables (see ui_config).
"""
import os
from datetime import datetime, timezone
from pathlib import Path

from fastapi import Depends, HTTPException
from fastapi.responses import FileResponse, JSONResponse
from pydantic import BaseModel, Field

from ecom_common import create_app
from ecom_common.auth import staff
from ecom_common.datastores import shared_mongo

app = create_app("backoffice")

UI_DIR = Path(__file__).parent / "ui"
who = staff("int-api/backoffice.write")
KINDS = {"complaint", "return", "payment_issue"}
STATES = {"open", "in_progress", "resolved"}


def _col():
    return shared_mongo()[os.getenv("MONGO_DB", "ecom_backoffice")]["tickets"]


def _view(d: dict) -> dict:
    return {
        "id": str(d["_id"]), "kind": d["kind"], "status": d["status"], "customer_id": d.get("customer_id"), "order_id": d.get("order_id"),
        "description": d["description"], "notes": d.get("notes", []), "created_at": (d["created_at"].replace(tzinfo=timezone.utc) if d["created_at"].tzinfo is None else d["created_at"]).isoformat(),  # Mongo returns UTC without a zone
    }


class NewTicket(BaseModel):
    kind: str
    customer_id: str | None = None
    order_id: int | None = None
    description: str = Field(min_length=1, max_length=2000)


class Change(BaseModel):
    status: str | None = None
    note: str | None = Field(default=None, max_length=2000)


@app.get("/api/backoffice")
def root() -> dict:
    return {"service": "backoffice", "status": "ok"}


@app.get("/api/backoffice/tickets")
def list_tickets(status: str | None = None, _: dict = Depends(who)) -> list[dict]:
    query = {"status": status} if status else {}
    return [_view(d) for d in _col().find(query).sort("created_at", -1).limit(100)]


@app.post("/api/backoffice/tickets", status_code=201)
def create_ticket(body: NewTicket, c: dict = Depends(who)) -> dict:
    if body.kind not in KINDS:
        raise HTTPException(status_code=400, detail=f"kind must be one of {sorted(KINDS)}")
    doc = {**body.model_dump(), "status": "open", "notes": [], "created_by": c["sub"], "created_at": datetime.now(timezone.utc)}
    doc["_id"] = _col().insert_one(doc).inserted_id
    return _view(doc)


@app.patch("/api/backoffice/tickets/{ticket_id}")
def change_ticket(ticket_id: str, body: Change, c: dict = Depends(who)) -> dict:
    from bson import ObjectId  # comes with pymongo, imported here so the tests need no database driver
    from bson.errors import InvalidId

    try:
        oid = ObjectId(ticket_id)
    except InvalidId:
        raise HTTPException(status_code=404, detail="ticket not found")
    update: dict = {}
    if body.status:
        if body.status not in STATES:
            raise HTTPException(status_code=400, detail=f"status must be one of {sorted(STATES)}")
        update["$set"] = {"status": body.status}
    if body.note:
        update["$push"] = {"notes": {"by": c["sub"], "at": datetime.now(timezone.utc).isoformat(), "text": body.note}}
    if not update:
        raise HTTPException(status_code=400, detail="nothing to change")
    doc = _col().find_one_and_update({"_id": oid}, update, return_document=True)
    if not doc:
        raise HTTPException(status_code=404, detail="ticket not found")
    return _view(doc)


# ---- admin UI ----

def _headers() -> dict:
    api = os.getenv("API_BASE", "")
    auth = f"https://{os.getenv('COGNITO_DOMAIN', '')}"
    return {
        "Cache-Control": "no-store",
        "Content-Security-Policy": f"default-src 'self'; script-src 'self' 'unsafe-inline'; style-src 'self' 'unsafe-inline'; connect-src 'self' {api} {auth}; frame-ancestors 'none'",
        "Referrer-Policy": "no-referrer",
        "X-Content-Type-Options": "nosniff",
    }


@app.get("/ui/config.json", include_in_schema=False)
def ui_config() -> JSONResponse:
    return JSONResponse(
        {
            "cognito_domain": os.getenv("COGNITO_DOMAIN", ""),  # intauth-ecom.windevopscloud.com
            "client_id": os.getenv("COGNITO_CLIENT_ID", ""),  # web client of the staff pool (set by the deploy workflow from SSM)
            "api_base": os.getenv("API_BASE", ""),  # https://intsvc-ecom.windevopscloud.com
            "scopes": os.getenv("COGNITO_SCOPES", "openid").split(),
        },
        headers=_headers(),
    )


@app.get("/ui", include_in_schema=False)
@app.get("/ui/{path:path}", include_in_schema=False)
def ui_page(path: str = "") -> FileResponse:
    # one page for every path (/, /callback): the page reads the address itself
    return FileResponse(UI_DIR / "index.html", headers=_headers(), media_type="text/html")

"""Backoffice console API: complaints, returns, payment issues (staff)."""
from ecom_common import create_app

app = create_app("backoffice")


@app.get("/api/backoffice")
def root() -> dict:
    # placeholder until the backoffice logic is built
    return {"service": "backoffice", "status": "ok"}

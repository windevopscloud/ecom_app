"""Payments with Stripe (test mode) and the Stripe webhook."""
from fastapi import HTTPException

from ecom_common import create_app

app = create_app("payment")


@app.get("/api/payment")
def root() -> dict:
    # placeholder until the payment logic is built
    return {"service": "payment", "status": "ok"}


@app.post("/webhooks/stripe", include_in_schema=False)
def stripe_webhook() -> dict:
    # Stripe sends events here with no Cognito token; the signature check (STRIPE_WEBHOOK_SECRET) is added with the payment logic
    raise HTTPException(status_code=501, detail="not implemented yet")

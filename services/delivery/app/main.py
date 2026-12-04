"""Delivery tracking for customers and staff."""
from ecom_common import create_app

app = create_app("delivery")


@app.get("/api/delivery")
def root() -> dict:
    # placeholder until the delivery logic is built
    return {"service": "delivery", "status": "ok"}

"""Delivery drivers and their locations (staff)."""
from ecom_common import create_app

app = create_app("driver")


@app.get("/api/driver")
def root() -> dict:
    # placeholder until the driver logic is built
    return {"service": "driver", "status": "ok"}

"""Stock levels (staff)."""
from ecom_common import create_app

app = create_app("inventory")


@app.get("/api/inventory")
def root() -> dict:
    # placeholder until the inventory logic is built
    return {"service": "inventory", "status": "ok"}

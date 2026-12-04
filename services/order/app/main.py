"""Orders: placed by customers, managed by staff."""
from ecom_common import create_app

app = create_app("order")


@app.get("/api/order")
def root() -> dict:
    # placeholder until the order logic is built
    return {"service": "order", "status": "ok"}

"""Shopping cart per customer."""
from ecom_common import create_app

app = create_app("cart")


@app.get("/api/cart")
def root() -> dict:
    # placeholder until the cart logic is built
    return {"service": "cart", "status": "ok"}

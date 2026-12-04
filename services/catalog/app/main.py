"""Products and categories shown in the storefront."""
from ecom_common import create_app

app = create_app("catalog")


@app.get("/api/catalog")
def root() -> dict:
    # placeholder until the catalog logic is built
    return {"service": "catalog", "status": "ok"}

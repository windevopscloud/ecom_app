"""Products and categories shown in the storefront."""
from ecom_common import create_app

app = create_app("catalog")


@app.get("/api/catalog")
def root() -> dict:
    # placeholder until the catalog logic is built
    return {"service": "catalog", "status": "ok"}


@app.get("/dbcheck", include_in_schema=False)
def dbcheck() -> dict:
    """Connection test (not under /api, so it is not routed from outside): ping, then write and read one document."""
    from app.mongo import get_db

    db = get_db()
    db.client.admin.command("ping")
    res = db["healthcheck"].insert_one({"check": "dbcheck"})
    found = db["healthcheck"].find_one({"_id": res.inserted_id})
    db["healthcheck"].delete_one({"_id": res.inserted_id})
    return {"mongo": "ok", "roundtrip": found is not None}

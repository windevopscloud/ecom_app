"""Products and categories shown in the storefront (MongoDB, with a short Redis cache for the list)."""
import json
import logging

from fastapi import HTTPException

from ecom_common import create_app
from ecom_common.datastores import shared_redis

from app.mongo import products, to_api

log = logging.getLogger("catalog")
app = create_app("catalog")

CACHE_SECONDS = 60


def _cache_get(key: str):
    try:
        raw = shared_redis().get(key)
        return json.loads(raw) if raw else None
    except Exception:  # the cache is optional
        log.warning("cache read failed", exc_info=True)
        return None


def _cache_set(key: str, value) -> None:
    try:
        shared_redis().setex(key, CACHE_SECONDS, json.dumps(value))
    except Exception:
        log.warning("cache write failed", exc_info=True)


@app.get("/api/catalog")
def root() -> dict:
    return {"service": "catalog", "status": "ok"}


@app.get("/api/catalog/categories")
def categories() -> list[str]:
    return sorted(products().distinct("category"))


@app.get("/api/catalog/products")
def list_products(category: str | None = None, q: str | None = None, limit: int = 50) -> list[dict]:
    limit = max(1, min(limit, 100))
    key = f"catalog:list:{category or '-'}:{(q or '-').lower()}:{limit}"
    cached = _cache_get(key)
    if cached is not None:
        return cached
    query: dict = {}
    if category:
        query["category"] = category
    if q:
        query["name"] = {"$regex": q, "$options": "i"}
    result = [to_api(d) for d in products().find(query).sort("_id", 1).limit(limit)]
    _cache_set(key, result)
    return result


@app.get("/api/catalog/products/{product_id}")
def get_product(product_id: str) -> dict:
    doc = products().find_one({"_id": product_id})
    if not doc:
        raise HTTPException(status_code=404, detail="product not found")
    return to_api(doc)

"""Shopping cart per customer, kept in Redis (hash cart:<customer id>, field = product id, value = JSON with name, price and quantity).
The price is read from the catalog service when an item is added, never taken from the client."""
import json
import logging
import os

import httpx
from fastapi import Depends, HTTPException
from pydantic import BaseModel, Field

from ecom_common import create_app
from ecom_common.auth import customer
from ecom_common.datastores import shared_redis

log = logging.getLogger("cart")
app = create_app("cart")

CATALOG_URL = os.getenv("CATALOG_URL", "http://catalog:8080")
CART_TTL_SECONDS = 7 * 24 * 3600
who = customer("ext-api/cart.write")


class Item(BaseModel):
    product_id: str = Field(min_length=1, max_length=64)
    quantity: int = Field(ge=1, le=99)


def _key(c: dict) -> str:
    return f"cart:{c['sub']}"


def _view(c: dict) -> dict:
    raw = shared_redis().hgetall(_key(c))
    items = []
    for pid, v in sorted(raw.items()):
        d = json.loads(v)
        items.append({"product_id": pid.decode() if isinstance(pid, bytes) else pid, **d, "line_cents": d["price_cents"] * d["quantity"]})
    return {"items": items, "total_cents": sum(i["line_cents"] for i in items), "currency": "usd"}


@app.get("/api/cart")
def get_cart(c: dict = Depends(who)) -> dict:
    return _view(c)


@app.put("/api/cart/items")
def put_item(item: Item, c: dict = Depends(who)) -> dict:
    """Set the quantity of a product (adds it when it is not in the cart yet)."""
    try:
        r = httpx.get(f"{CATALOG_URL}/api/catalog/products/{item.product_id}", timeout=5)
    except httpx.HTTPError as exc:
        log.warning("catalog unreachable: %s", exc)
        raise HTTPException(status_code=502, detail="catalog unavailable")
    if r.status_code == 404:
        raise HTTPException(status_code=404, detail="product not found")
    r.raise_for_status()
    p = r.json()
    redis = shared_redis()
    redis.hset(_key(c), item.product_id, json.dumps({"name": p["name"], "price_cents": p["price_cents"], "quantity": item.quantity}))
    redis.expire(_key(c), CART_TTL_SECONDS)
    return _view(c)


@app.delete("/api/cart/items/{product_id}")
def delete_item(product_id: str, c: dict = Depends(who)) -> dict:
    shared_redis().hdel(_key(c), product_id)
    return _view(c)


@app.delete("/api/cart")
def clear_cart(c: dict = Depends(who)) -> dict:
    shared_redis().delete(_key(c))
    return _view(c)

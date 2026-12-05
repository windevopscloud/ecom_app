"""Shopping cart per customer, kept in Redis (hash cart:<customer id>, field = product id, value = JSON with name, price and quantity;
string cart:<customer id>:coupon = coupon code). The price is read from the catalog service when an item is added, never taken from the
client. The cart view carries the price breakdown (subtotal, coupon discount, shipping, tax, total) from ecom_common.pricing."""
import json
import logging
import os

import httpx
from fastapi import Depends, HTTPException
from pydantic import BaseModel, Field

from ecom_common import create_app, pricing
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


def _coupon_key(c: dict) -> str:
    return f"cart:{c['sub']}:coupon"


def _text(v) -> str | None:
    return v.decode() if isinstance(v, bytes) else v


def _view(c: dict) -> dict:
    redis = shared_redis()
    raw = redis.hgetall(_key(c))
    items = []
    for pid, v in sorted(raw.items(), key=lambda kv: _text(kv[0])):
        d = json.loads(v)
        items.append({"product_id": _text(pid), **d, "line_cents": d["price_cents"] * d["quantity"]})
    subtotal = sum(i["line_cents"] for i in items)
    summary = pricing.summarize(subtotal, _text(redis.get(_coupon_key(c))))
    # total_cents stays what the customer pays; the breakdown is in summary
    return {"items": items, "total_cents": summary["total_cents"], "currency": "usd", "summary": summary}


def _wish_key(c: dict) -> str:
    return f"wish:{c['sub']}"


class Coupon(BaseModel):
    code: str = Field(min_length=1, max_length=40)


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
    redis.expire(_coupon_key(c), CART_TTL_SECONDS)
    return _view(c)


@app.delete("/api/cart/items/{product_id}")
def delete_item(product_id: str, c: dict = Depends(who)) -> dict:
    shared_redis().hdel(_key(c), product_id)
    return _view(c)


@app.put("/api/cart/coupon")
def apply_coupon(body: Coupon, c: dict = Depends(who)) -> dict:
    """Keeps the coupon with the cart. A code that is not valid, or whose minimum is not reached, is refused with the reason."""
    redis = shared_redis()
    subtotal = sum(json.loads(v)["price_cents"] * json.loads(v)["quantity"] for v in redis.hgetall(_key(c)).values())
    coupon, error = pricing.check_coupon(body.code, subtotal)
    if not coupon:
        raise HTTPException(status_code=400, detail=error or "This coupon code is not valid")
    redis.set(_coupon_key(c), pricing.normalize(body.code), ex=CART_TTL_SECONDS)
    return _view(c)


@app.delete("/api/cart/coupon")
def remove_coupon(c: dict = Depends(who)) -> dict:
    shared_redis().delete(_coupon_key(c))
    return _view(c)


@app.delete("/api/cart")
def clear_cart(c: dict = Depends(who)) -> dict:
    shared_redis().delete(_key(c), _coupon_key(c))
    return _view(c)


# ---- wishlist: the products a customer liked (Redis set wish:<customer id>) ----

@app.get("/api/cart/wishlist")
def get_wishlist(c: dict = Depends(who)) -> dict:
    return {"ids": sorted(_text(i) for i in shared_redis().smembers(_wish_key(c)))}


@app.put("/api/cart/wishlist/{product_id}")
def add_wish(product_id: str, c: dict = Depends(who)) -> dict:
    if not product_id or len(product_id) > 64:
        raise HTTPException(status_code=400, detail="bad product id")
    redis = shared_redis()
    if redis.scard(_wish_key(c)) >= 200:
        raise HTTPException(status_code=400, detail="the wishlist is full")
    redis.sadd(_wish_key(c), product_id)
    return get_wishlist(c)


@app.delete("/api/cart/wishlist/{product_id}")
def remove_wish(product_id: str, c: dict = Depends(who)) -> dict:
    shared_redis().srem(_wish_key(c), product_id)
    return get_wishlist(c)

"""Shopping cart per customer, kept in Redis (hash cart:<customer id>, field = product id, value = JSON with name, price and quantity;
string cart:<customer id>:coupon = coupon code). The price comes from the copy of the product that the catalog publishes on Kafka (kept in Redis as product:<id>),
never from the client. The cart view carries the price breakdown (subtotal, coupon discount, shipping, tax, total) from ecom_common.pricing."""
import json
import logging
import uuid
from typing import Literal

from fastapi import Depends, HTTPException
from pydantic import BaseModel, Field

from ecom_common import create_app, pricing
from ecom_common.auth import customer
from ecom_common.datastores import shared_redis
from ecom_common.kafka_events import CATALOG_TOPIC, start_event_consumer

log = logging.getLogger("cart")
app = create_app("cart")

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
    redis = shared_redis()
    raw = redis.get(f"product:{item.product_id}")  # the copy the cart keeps from the catalog events (Kafka)
    if not raw:
        if not redis.scard("product:ids"):
            raise HTTPException(status_code=503, detail="products are still loading, try again in a moment")
        raise HTTPException(status_code=404, detail="product not found")
    p = json.loads(raw)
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


# ---- delivery addresses (Redis hash addr:<customer id>, field = address id, value = JSON; string addr:<customer id>:default) ----
EMIRATES = Literal["Abu Dhabi", "Dubai", "Sharjah", "Ajman", "Umm Al Quwain", "Ras Al Khaimah", "Fujairah"]
MAX_ADDRESSES = 10


class Address(BaseModel):
    label: str = Field(default="Address", min_length=1, max_length=20)
    full_name: str = Field(min_length=2, max_length=80)
    mobile: str = Field(pattern=r"^5[024568]\d{7}$")  # the 9 digits after +971
    emirate: EMIRATES
    area: str = Field(min_length=1, max_length=80)
    street: str = Field(min_length=1, max_length=120)
    building: str = Field(min_length=1, max_length=80)  # building, villa or flat
    landmark: str | None = Field(default=None, max_length=120)


def _addr_key(c: dict) -> str:
    return f"addr:{c['sub']}"


def _addr_default_key(c: dict) -> str:
    return f"addr:{c['sub']}:default"


def _addresses(c: dict) -> dict:
    redis = shared_redis()
    default = _text(redis.get(_addr_default_key(c)))
    rows = [json.loads(v) for v in redis.hvals(_addr_key(c))]
    rows.sort(key=lambda a: (a["id"] != default, a.get("created", 0)))
    return {"addresses": [{**a, "is_default": a["id"] == default} for a in rows]}


@app.get("/api/cart/addresses")
def list_addresses(c: dict = Depends(who)) -> dict:
    return _addresses(c)


@app.post("/api/cart/addresses", status_code=201)
def add_address(a: Address, c: dict = Depends(who)) -> dict:
    redis = shared_redis()
    if redis.hlen(_addr_key(c)) >= MAX_ADDRESSES:
        raise HTTPException(status_code=400, detail=f"at most {MAX_ADDRESSES} addresses")
    aid = uuid.uuid4().hex[:8]
    import time

    redis.hset(_addr_key(c), aid, json.dumps({"id": aid, "created": int(time.time()), **a.model_dump()}))
    if not redis.get(_addr_default_key(c)):
        redis.set(_addr_default_key(c), aid)
    return _addresses(c)


@app.put("/api/cart/addresses/{address_id}")
def edit_address(address_id: str, a: Address, c: dict = Depends(who)) -> dict:
    redis = shared_redis()
    old = redis.hget(_addr_key(c), address_id)
    if not old:
        raise HTTPException(status_code=404, detail="address not found")
    redis.hset(_addr_key(c), address_id, json.dumps({"id": address_id, "created": json.loads(old).get("created", 0), **a.model_dump()}))
    return _addresses(c)


@app.put("/api/cart/addresses/{address_id}/default")
def default_address(address_id: str, c: dict = Depends(who)) -> dict:
    redis = shared_redis()
    if not redis.hexists(_addr_key(c), address_id):
        raise HTTPException(status_code=404, detail="address not found")
    redis.set(_addr_default_key(c), address_id)
    return _addresses(c)


@app.delete("/api/cart/addresses/{address_id}")
def delete_address(address_id: str, c: dict = Depends(who)) -> dict:
    redis = shared_redis()
    redis.hdel(_addr_key(c), address_id)
    if _text(redis.get(_addr_default_key(c))) == address_id:
        rest = sorted(json.loads(v)["id"] for v in redis.hvals(_addr_key(c)))
        redis.set(_addr_default_key(c), rest[0]) if rest else redis.delete(_addr_default_key(c))
    return _addresses(c)


def _on_catalog_event(event_type: str, data: dict) -> None:
    if event_type == "product.upserted":
        redis = shared_redis()
        redis.set(f"product:{data['id']}", json.dumps({"name": data["name"], "category": data.get("category"), "price_cents": data["price_cents"]}))
        redis.sadd("product:ids", data["id"])


app.add_event_handler("startup", lambda: start_event_consumer("cart", "products", [CATALOG_TOPIC], _on_catalog_event))

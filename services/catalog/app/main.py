"""Products and categories (MongoDB, with a short Redis cache for the list), and the storefront web page.

  /api/catalog/...   product API (customer token with ext-api/catalog.read)
  /shop              the storefront (static page). Anyone can browse; customers sign in with Cognito (authorization code + PKCE) to
                     check out and pay with Stripe.js. The sign-in settings come from environment variables (see shop_config).
  /shop/api/...      read-only product data and price quotes for the storefront, open to everyone (same host as the page, behind the
                     WAF of the shop site). Orders, carts and payments still use the customer API, which needs a token.
"""
import json
import logging
import os
import threading
import time
from pathlib import Path

from fastapi import HTTPException
from fastapi.responses import FileResponse, JSONResponse
from pydantic import BaseModel, Field

from ecom_common import create_app, pricing
from ecom_common.datastores import shared_redis
from ecom_common.kafka_events import CATALOG_TOPIC, publish_event

from app.mongo import products, to_api

log = logging.getLogger("catalog")
app = create_app("catalog")

CACHE_SECONDS = 60


def _publish_products() -> None:
    """Tell the other services about the products over Kafka (ecom.catalog.events, one message per product, compacted). The cart service keeps
    a copy of name, category and price, so it does not call the catalog. Sent at start-up, and again after a retry when Kafka is not ready yet."""
    for attempt in range(1, 31):
        try:
            for d in products().find({}):
                publish_event(CATALOG_TOPIC, "product.upserted", to_api(d), key=d["_id"])
            log.info("products published to Kafka")
            return
        except Exception as exc:
            log.warning("product publish attempt %s failed (%s: %s)", attempt, type(exc).__name__, exc)
            time.sleep(10)


app.add_event_handler("startup", lambda: threading.Thread(target=_publish_products, name="publish-products", daemon=True).start())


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


# ---- storefront ----
UI_DIR = Path(__file__).parent / "ui"


def _shop_headers() -> dict:
    api = os.getenv("API_BASE", "")
    auth = f"https://{os.getenv('COGNITO_DOMAIN', '')}"
    return {
        "Cache-Control": "no-store",
        # Stripe.js and its card field (an iframe from js.stripe.com) are the only outside sources
        "Content-Security-Policy": (
            f"default-src 'self'; script-src 'self' 'unsafe-inline' https://js.stripe.com; style-src 'self' 'unsafe-inline'; "
            f"connect-src 'self' {api} {auth} https://cognito-idp.{os.getenv('COGNITO_REGION', 'us-east-1')}.amazonaws.com https://api.stripe.com https://r.stripe.com; frame-src https://js.stripe.com https://hooks.stripe.com; "
            "img-src 'self' data: https://*.stripe.com; frame-ancestors 'none'"
        ),
        "Referrer-Policy": "no-referrer",
        "X-Content-Type-Options": "nosniff",
    }


@app.get("/shop/config.json", include_in_schema=False)
def shop_config() -> JSONResponse:
    return JSONResponse(
        {
            "cognito_domain": os.getenv("COGNITO_DOMAIN", ""),  # extauth-ecom.windevopscloud.com
            "client_id": os.getenv("COGNITO_CLIENT_ID", ""),  # web client of the customers pool (set by the deploy workflow from SSM)
            "api_base": os.getenv("API_BASE", ""),  # https://extsvc-ecom.windevopscloud.com
            "scopes": os.getenv("COGNITO_SCOPES", "openid").split(),
            "region": os.getenv("COGNITO_REGION", "us-east-1"),  # the page signs new customers up through the Cognito API of this region
        },
        headers=_shop_headers(),
    )


@app.get("/shop/api/products", include_in_schema=False)
def shop_products(category: str | None = None, q: str | None = None) -> list[dict]:
    return list_products(category=category, q=q, limit=100)


@app.get("/shop/api/products/{product_id}", include_in_schema=False)
def shop_product(product_id: str) -> dict:
    """The product and the products shown below it: the same category first, then the others."""
    p = get_product(product_id)
    others = [to_api(d) for d in products().find({"_id": {"$ne": product_id}}).sort("_id", 1)]
    related = [o for o in others if o["category"] == p["category"]] + [o for o in others if o["category"] != p["category"]]
    return {**p, "related": related[:8]}


class QuoteItem(BaseModel):
    product_id: str = Field(min_length=1, max_length=64)
    quantity: int = Field(ge=1, le=99)


class Quote(BaseModel):
    items: list[QuoteItem] = Field(max_length=50)
    coupon: str | None = Field(default=None, max_length=40)


@app.post("/shop/api/quote", include_in_schema=False)
def shop_quote(body: Quote) -> dict:
    """Lines and price breakdown for a basket that may still sit in the browser (not signed in yet). Prices come from the catalog."""
    docs = {d["_id"]: d for d in products().find({"_id": {"$in": [i.product_id for i in body.items]}})}
    lines = []
    for i in body.items:
        d = docs.get(i.product_id)
        if d:
            lines.append({**to_api(d), "product_id": i.product_id, "quantity": i.quantity, "line_cents": d["price_cents"] * i.quantity})
    return {"items": lines, "summary": pricing.summarize(sum(x["line_cents"] for x in lines), body.coupon)}


@app.get("/shop", include_in_schema=False)
@app.get("/shop/{path:path}", include_in_schema=False)
def shop_page(path: str = "") -> FileResponse:
    # one page for every path (/, /callback): the page reads the address itself
    return FileResponse(UI_DIR / "index.html", headers=_shop_headers(), media_type="text/html")

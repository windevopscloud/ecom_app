"""Products and categories (MongoDB, with a short Redis cache for the list), and the storefront web page.

  /api/catalog/...   product API (customer token with ext-api/catalog.read)
  /shop              the storefront (static page). Customers sign in with Cognito (authorization code + PKCE), browse, fill the cart,
                     place the order and pay with Stripe.js. The sign-in settings come from environment variables (see shop_config).
"""
import json
import logging
import os
from pathlib import Path

from fastapi import HTTPException
from fastapi.responses import FileResponse, JSONResponse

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
            f"connect-src 'self' {api} {auth} https://api.stripe.com https://r.stripe.com; frame-src https://js.stripe.com https://hooks.stripe.com; "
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
        },
        headers=_shop_headers(),
    )


@app.get("/shop", include_in_schema=False)
@app.get("/shop/{path:path}", include_in_schema=False)
def shop_page(path: str = "") -> FileResponse:
    # one page for every path (/, /callback): the page reads the address itself
    return FileResponse(UI_DIR / "index.html", headers=_shop_headers(), media_type="text/html")

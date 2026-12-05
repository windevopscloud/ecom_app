"""Prices of a cart: subtotal, coupon discount, shipping, tax and total. Used by the cart, order and catalog (quote) services,
so the customer sees the same numbers the order is charged with. Everything is in cents. Settings come from environment variables:

  COUPONS                   JSON list, for example [{"code": "WELCOME10", "percent": 10, "description": "10% off"}]
                            a coupon has "percent" or "amount_cents", optionally "min_cents" (smallest subtotal) and "free_shipping": true
  SHIPPING_CENTS            flat shipping fee (default 500)
  FREE_SHIPPING_OVER_CENTS  no shipping fee when the subtotal after the discount is at least this much (default 10000, 0 = never)
  TAX_PERCENT               tax on the discounted subtotal (default 8)
"""
import json
import os


def coupons() -> dict[str, dict]:
    try:
        items = json.loads(os.getenv("COUPONS", "[]"))
    except ValueError:
        items = []
    return {str(c["code"]).upper(): c for c in items if isinstance(c, dict) and c.get("code")}


def normalize(code: str | None) -> str | None:
    code = (code or "").strip().upper()
    return code or None


def check_coupon(code: str | None, subtotal_cents: int) -> tuple[dict | None, str | None]:
    """(coupon, None) when it can be used, else (None, reason)."""
    code = normalize(code)
    if not code:
        return None, None
    c = coupons().get(code)
    if not c:
        return None, "This coupon code is not valid"
    need = int(c.get("min_cents", 0))
    if subtotal_cents < need:
        return None, f"This coupon needs a subtotal of at least {need / 100:.2f}"
    return c, None


def summarize(subtotal_cents: int, code: str | None = None) -> dict:
    """Breakdown for a subtotal and an optional coupon code. A coupon that cannot be used is left out and explained in coupon_error."""
    subtotal = max(0, int(subtotal_cents))
    coupon, error = check_coupon(code, subtotal)
    discount = 0
    if coupon:
        if coupon.get("percent"):
            discount = subtotal * int(coupon["percent"]) // 100
        elif coupon.get("amount_cents"):
            discount = int(coupon["amount_cents"])
        discount = min(discount, subtotal)
    after = subtotal - discount

    shipping = 0 if subtotal == 0 else int(os.getenv("SHIPPING_CENTS", "500"))
    free_over = int(os.getenv("FREE_SHIPPING_OVER_CENTS", "10000"))
    if (free_over and after >= free_over) or (coupon and coupon.get("free_shipping")):
        shipping = 0

    tax_percent = float(os.getenv("TAX_PERCENT", "8"))
    tax = round(after * tax_percent / 100)
    return {
        "subtotal_cents": subtotal,
        "coupon": normalize(code) if coupon else None,
        "coupon_description": coupon.get("description") if coupon else None,
        "coupon_error": error,
        "discount_cents": discount,
        "shipping_cents": shipping,
        "tax_percent": tax_percent,
        "tax_cents": tax,
        "total_cents": after + shipping + tax,
        "currency": "usd",
    }

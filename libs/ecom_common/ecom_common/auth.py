"""Who is calling. API Gateway has already checked the Cognito token (signature, expiry, pool, scope) before the request reaches a service,
and the services are reachable only through the Istio ingress gateways. So the services read the claims from the token without checking
the signature again and use them for two things: the customer id (sub) and the scopes (customer or staff, which action).
Scopes look like ext-api/order.write (customers pool) and int-api/order.write (staff pool)."""
import base64
import json

from fastapi import HTTPException, Request


def claims(request: Request) -> dict:
    header = request.headers.get("authorization", "")
    if not header.lower().startswith("bearer "):
        return {}
    token = header.split(" ", 1)[1]
    try:
        payload = token.split(".")[1]
        payload += "=" * (-len(payload) % 4)
        return json.loads(base64.urlsafe_b64decode(payload))
    except Exception:
        return {}


def scopes(c: dict) -> set[str]:
    return set(str(c.get("scope", "")).split())


def customer(scope: str):
    """FastAPI dependency: a customer token with this scope (for example ext-api/order.write). Returns the claims."""

    def dep(request: Request) -> dict:
        c = claims(request)
        if not c.get("sub") or scope not in scopes(c):
            raise HTTPException(status_code=403, detail="customer scope required")
        return c

    return dep


def staff(scope: str):
    """FastAPI dependency: a staff token with this scope (for example int-api/order.write). Returns the claims."""

    def dep(request: Request) -> dict:
        c = claims(request)
        if not c.get("sub") or scope not in scopes(c):
            raise HTTPException(status_code=403, detail="staff scope required")
        return c

    return dep


def customer_or_staff(customer_scope: str, staff_scope: str):
    """A customer (ext-api scope) or a staff member (int-api scope). Claims get an extra key is_staff."""

    def dep(request: Request) -> dict:
        c = claims(request)
        s = scopes(c)
        if not c.get("sub"):
            raise HTTPException(status_code=403, detail="token required")
        if staff_scope in s:
            return {**c, "is_staff": True}
        if customer_scope in s:
            return {**c, "is_staff": False}
        raise HTTPException(status_code=403, detail="scope required")

    return dep

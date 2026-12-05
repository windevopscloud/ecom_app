"""Orders. A customer turns the cart into an order; the order is stored in PostgreSQL, its history in Cassandra (order_events),
stock is reserved at the inventory service, and the other services learn about it through RabbitMQ events:

  publishes  order.created  (payment makes a payment record, notification tells the customer)
             order.paid     (delivery starts a delivery)
             order.status   (staff changed the status)
  consumes   payment.succeeded, payment.failed, delivery.updated
"""
import json
import logging
import os

import httpx
from fastapi import Depends, HTTPException
from pydantic import BaseModel

from ecom_common import create_app, pricing
from ecom_common.auth import customer, customer_or_staff, staff
from ecom_common.datastores import postgres_connection, shared_cassandra, shared_redis, utc_iso
from ecom_common.events import publish, start_consumer

log = logging.getLogger("order")
app = create_app("order")

INVENTORY_URL = os.getenv("INVENTORY_URL", "http://inventory:8080")
KEYSPACE = "ecom_order"

place_scope = customer("ext-api/order.write")
any_scope = customer_or_staff("ext-api/order.write", "int-api/order.write")
staff_scope = staff("int-api/order.write")

STAFF_STATUSES = {"packed", "shipped", "delivered", "cancelled"}
# an order the customer has not paid for stays out of My orders: its items are still in the cart, to buy or remove
UNPAID_STATUSES = ("pending", "created", "rejected", "abandoned")


def _event(order_id: int, event_type: str, payload: dict) -> None:
    try:
        shared_cassandra(KEYSPACE).execute(
            "insert into order_events (order_id, event_time, event_type, payload) values (%s, now(), %s, %s)",
            (order_id, event_type, json.dumps(payload)),
        )
    except Exception:  # the history is secondary: do not fail the order because of it
        log.warning("order event not written", exc_info=True)


def _order(c, order_id: int) -> dict | None:
    row = c.execute(
        "select id, customer_id, status, total_cents, currency, created_at, subtotal_cents, discount_cents, shipping_cents, tax_cents, coupon_code "
        "from orders where id = %s", (order_id,),
    ).fetchone()
    if not row:
        return None
    items = c.execute("select product_id, quantity, price_cents from order_items where order_id = %s order by id", (order_id,)).fetchall()
    return {
        "id": row[0], "customer_id": row[1], "status": row[2], "total_cents": row[3], "currency": row[4], "created_at": row[5].isoformat(),
        # the price split; orders from before it was stored have only the total
        "subtotal_cents": row[6] or row[3], "discount_cents": row[7] or 0, "shipping_cents": row[8] or 0, "tax_cents": row[9] or 0, "coupon_code": row[10],
        "items": [{"product_id": i[0], "quantity": i[1], "price_cents": i[2]} for i in items],
    }


class StatusChange(BaseModel):
    status: str


@app.get("/api/order")
def my_orders(c: dict = Depends(place_scope)) -> list[dict]:
    with postgres_connection() as db:
        ids = [r[0] for r in db.execute(
            "select id from orders where customer_id = %s and status <> all(%s) order by id desc limit 50", (c["sub"], list(UNPAID_STATUSES))).fetchall()]
        return [_order(db, i) for i in ids]


def _abandon_unpaid(customer_id: str) -> None:
    with postgres_connection() as db:
        old = [r[0] for r in db.execute("select id from orders where customer_id = %s and status = 'created'", (customer_id,)).fetchall()]
    for oid in old:
        _set_status(oid, "abandoned")
        _event(oid, "abandoned", {"reason": "new checkout"})
        try:
            httpx.post(f"{INVENTORY_URL}/internal/release/{oid}", timeout=10)
        except httpx.HTTPError:
            log.warning("stock release failed for order %s", oid, exc_info=True)


@app.post("/api/order", status_code=201)
def place_order(c: dict = Depends(place_scope)) -> dict:
    redis = shared_redis()
    key = f"cart:{c['sub']}"
    raw = redis.hgetall(key)
    if not raw:
        raise HTTPException(status_code=400, detail="cart is empty")
    items = []
    for pid, v in raw.items():
        d = json.loads(v)
        items.append({"product_id": pid.decode() if isinstance(pid, bytes) else pid, "quantity": d["quantity"], "price_cents": d["price_cents"]})
    _abandon_unpaid(c["sub"])  # checkout again: the earlier unpaid order is dropped and its stock released
    subtotal = sum(i["quantity"] * i["price_cents"] for i in items)
    coupon = redis.get(f"cart:{c['sub']}:coupon")
    # the same rules as the cart view; a coupon that no longer applies is dropped here instead of failing the order
    price = pricing.summarize(subtotal, coupon.decode() if isinstance(coupon, bytes) else coupon)
    total = price["total_cents"]

    with postgres_connection() as db:
        order_id = db.execute(
            "insert into orders (customer_id, status, total_cents, subtotal_cents, discount_cents, shipping_cents, tax_cents, coupon_code) "
            "values (%s, 'pending', %s, %s, %s, %s, %s, %s) returning id",
            (c["sub"], total, price["subtotal_cents"], price["discount_cents"], price["shipping_cents"], price["tax_cents"], price["coupon"]),
        ).fetchone()[0]
        for i in items:
            db.execute(
                "insert into order_items (order_id, product_id, quantity, price_cents) values (%s, %s, %s, %s)",
                (order_id, i["product_id"], i["quantity"], i["price_cents"]),
            )
        db.commit()

    try:
        r = httpx.post(f"{INVENTORY_URL}/internal/reserve", json={"order_id": order_id, "items": [{"product_id": i["product_id"], "quantity": i["quantity"]} for i in items]}, timeout=10)
    except httpx.HTTPError as exc:
        _set_status(order_id, "rejected")
        log.warning("inventory unreachable: %s", exc)
        raise HTTPException(status_code=502, detail="inventory unavailable")
    if r.status_code == 409:
        _set_status(order_id, "rejected")
        _event(order_id, "rejected", {"reason": r.json().get("detail")})
        raise HTTPException(status_code=409, detail=r.json().get("detail", "not enough stock"))
    r.raise_for_status()

    _set_status(order_id, "created")
    _event(order_id, "created", {"total_cents": total, "subtotal_cents": price["subtotal_cents"], "discount_cents": price["discount_cents"], "coupon": price["coupon"]})
    publish("order.created", {"order_id": order_id, "customer_id": c["sub"], "total_cents": total, "currency": "usd", "items": items})
    with postgres_connection() as db:
        return _order(db, order_id)


@app.get("/api/order/all")
def all_orders(status: str | None = None, _: dict = Depends(staff_scope)) -> list[dict]:
    with postgres_connection() as db:
        if status:
            ids = [r[0] for r in db.execute("select id from orders where status = %s order by id desc limit 100", (status,)).fetchall()]
        else:
            ids = [r[0] for r in db.execute("select id from orders order by id desc limit 100").fetchall()]
        return [_order(db, i) for i in ids]


@app.get("/api/order/{order_id}")
def get_order(order_id: int, c: dict = Depends(any_scope)) -> dict:
    with postgres_connection() as db:
        o = _order(db, order_id)
    if not o or (not c["is_staff"] and o["customer_id"] != c["sub"]):
        raise HTTPException(status_code=404, detail="order not found")
    return o


@app.get("/api/order/{order_id}/events")
def order_events(order_id: int, c: dict = Depends(any_scope)) -> list[dict]:
    get_order(order_id, c)  # same access rule
    rows = shared_cassandra(KEYSPACE).execute("select event_type, payload, toTimestamp(event_time) from order_events where order_id = %s", (order_id,))
    return [{"type": r[0], "payload": json.loads(r[1]) if r[1] else {}, "at": utc_iso(r[2])} for r in rows]


@app.post("/api/order/{order_id}/status")
def change_status(order_id: int, body: StatusChange, _: dict = Depends(staff_scope)) -> dict:
    if body.status not in STAFF_STATUSES:
        raise HTTPException(status_code=400, detail=f"status must be one of {sorted(STAFF_STATUSES)}")
    with postgres_connection() as db:
        o = _order(db, order_id)
    if not o:
        raise HTTPException(status_code=404, detail="order not found")
    _set_status(order_id, body.status)
    _event(order_id, body.status, {"by": "staff"})
    if body.status == "cancelled":
        try:
            httpx.post(f"{INVENTORY_URL}/internal/release/{order_id}", timeout=10)
        except httpx.HTTPError:
            log.warning("stock release failed for order %s", order_id, exc_info=True)
    publish("order.status", {"order_id": order_id, "customer_id": o["customer_id"], "status": body.status})
    return {"id": order_id, "status": body.status}


def _set_status(order_id: int, status: str) -> None:
    with postgres_connection() as db:
        db.execute("update orders set status = %s, updated_at = now() where id = %s", (status, order_id))
        db.commit()


# ---- events from the other services ----

def _on_event(key: str, body: dict) -> None:
    order_id = int(body["order_id"])
    if key == "payment.succeeded":
        with postgres_connection() as db:
            cur = db.execute("update orders set status = 'paid', updated_at = now() where id = %s and status = 'created'", (order_id,))
            db.commit()
            changed = cur.rowcount
            o = _order(db, order_id)
        if changed and o:
            _event(order_id, "paid", {"amount_cents": body.get("amount_cents")})
            shared_redis().delete(f"cart:{o['customer_id']}", f"cart:{o['customer_id']}:coupon")  # paid: now the cart is empty
            publish("order.paid", {"order_id": order_id, "customer_id": o["customer_id"], "total_cents": o["total_cents"]})
    elif key == "payment.failed":
        _event(order_id, "payment_failed", {})
    elif key == "delivery.updated" and body.get("status") == "delivered":
        _set_status(order_id, "delivered")
        _event(order_id, "delivered", {})


def _start() -> None:
    start_consumer("order.q", ["payment.*", "delivery.updated"], _on_event)


app.add_event_handler("startup", _start)

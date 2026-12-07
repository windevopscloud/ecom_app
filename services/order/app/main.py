"""Orders. A customer turns the cart into an order; the order is stored in PostgreSQL, its history in Cassandra (order_events).
The other services learn about it through events:

  Kafka     publishes  order.created     (inventory reserves the stock)
                       order.confirmed   (stock reserved: payment makes the payment record, notification tells the customer)
                       order.cancelled, order.abandoned  (inventory gives the stock back)
                       refund.requested  (payment makes the Stripe refund)           all on ecom.order.events
            consumes   inventory.reserved, inventory.rejected (ecom.inventory.events)
                       payment.succeeded, payment.failed, refund.completed, refund.failed (ecom.payment.events)
  RabbitMQ  publishes  order.paid (delivery starts a delivery), order.status (staff changed the status), order.refund (refund step)
            consumes   delivery.updated (the order follows the delivery)

A new order is "pending" until inventory answers; then it is "created" (waiting for payment) or "rejected" (not enough stock).
"""
import json
import logging
import os
import threading
import time
import random
import re
import uuid
from datetime import datetime, timedelta, timezone

from fastapi import Depends, HTTPException
from pydantic import BaseModel, Field

from ecom_common import create_app, pricing
from ecom_common.auth import customer, customer_or_staff, staff
from ecom_common.datastores import postgres_connection, shared_cassandra, shared_redis, utc_iso
from ecom_common.events import publish, start_consumer
from ecom_common.kafka_events import INVENTORY_TOPIC, ORDER_TOPIC, PAYMENT_TOPIC, publish_event, start_event_consumer

log = logging.getLogger("order")
app = create_app("order")

KEYSPACE = "ecom_order"
REFUND_WINDOW_HOURS = int(os.getenv("REFUND_WINDOW_HOURS", "24"))  # a delivered order can be refunded this long after delivery
NON_REFUNDABLE = {p.strip() for p in os.getenv("NON_REFUNDABLE_PRODUCTS", "").split(",") if p.strip()}  # for example hygiene items

place_scope = customer("ext-api/order.write")
any_scope = customer_or_staff("ext-api/order.write", "int-api/order.write")
staff_scope = staff("int-api/order.write")

STAFF_STATUSES = {"packed", "shipped", "delivered", "cancelled"}
DELIVERY_TO_ORDER = {"awaiting_pickup": "packed", "picked_up": "shipped", "out_for_delivery": "shipped", "delivered": "delivered"}
FORWARD_FROM = {"packed": ["paid"], "shipped": ["paid", "packed"], "delivered": ["paid", "packed", "shipped"]}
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


def _contact(o: dict) -> dict:
    """Who an event is about: the notification service sends the e-mail to this address (it has no access to the orders database)."""
    return {"customer_id": o["customer_id"], "email": o.get("customer_email"), "name": o.get("customer_name")}


def _order(c, order_id: int) -> dict | None:
    row = c.execute(
        "select id, customer_id, status, total_cents, currency, created_at, subtotal_cents, discount_cents, shipping_cents, tax_cents, coupon_code, ship_address, delivered_at, refunds, "
        "customer_no, customer_email, customer_name, customer_phone_last4, cancel_reason "
        "from orders where id = %s", (order_id,),
    ).fetchone()
    if not row:
        return None
    items = c.execute("select product_id, quantity, price_cents from order_items where order_id = %s order by id", (order_id,)).fetchall()
    # the number the customer sees: 1, 2, 3 ... among their own orders (the id is shared by all customers)
    number = c.execute(
        "select count(*) from orders where customer_id = %s and id <= %s and (status <> all(%s) or id = %s)",
        (row[1], order_id, list(UNPAID_STATUSES), order_id),
    ).fetchone()[0]
    refunds = json.loads(row[13]) if row[13] else []
    taken: dict[str, int] = {}
    for r in refunds:
        if r["status"] != "rejected":
            for i in r["items"]:
                taken[i["product_id"]] = taken.get(i["product_id"], 0) + i["quantity"]
    ends = row[12] + timedelta(hours=REFUND_WINDOW_HOURS) if row[12] else None
    return {
        "delivered_at": row[12].isoformat() if row[12] else None, "refund_window_ends": ends.isoformat() if ends else None,
        "refund_open": bool(ends and row[2] == "delivered" and datetime.now(timezone.utc) < ends), "refunds": refunds,
        "number": number, "id": row[0], "customer_id": row[1], "status": row[2], "total_cents": row[3], "currency": row[4], "created_at": row[5].isoformat(),
        # the price split; orders from before it was stored have only the total
        "subtotal_cents": row[6] or row[3], "discount_cents": row[7] or 0, "shipping_cents": row[8] or 0, "tax_cents": row[9] or 0, "coupon_code": row[10],
        "address": json.loads(row[11]) if row[11] else None,
        "cancel_reason": row[18],  # what staff wrote when they cancelled the order, shown to the customer
        "customer_no": row[14], "customer_email": row[15], "customer_name": row[16], "customer_phone_last4": row[17],  # only the last 4 digits of the mobile are kept
        "items": [{"product_id": i[0], "quantity": i[1], "price_cents": i[2], "refundable": i[0] not in NON_REFUNDABLE, "refund_qty": taken.get(i[0], 0)} for i in items],
    }


class StatusChange(BaseModel):
    status: str
    comment: str | None = Field(default=None, max_length=300)  # the reason: required when staff cancel an order


@app.get("/api/order")
def my_orders(c: dict = Depends(place_scope)) -> list[dict]:
    with postgres_connection() as db:
        ids = [r[0] for r in db.execute(
            "select id from orders where customer_id = %s and status <> all(%s) order by id desc limit 50", (c["sub"], list(UNPAID_STATUSES))).fetchall()]
        return [_order(db, i) for i in ids]


def _abandon_unpaid(customer_id: str) -> None:
    with postgres_connection() as db:
        old = [r[0] for r in db.execute("select id from orders where customer_id = %s and status in ('created', 'pending')", (customer_id,)).fetchall()]
    for oid in old:
        _set_status(oid, "abandoned")
        _event(oid, "abandoned", {"reason": "new checkout"})
        _release_stock(oid, "order.abandoned")


def _release_stock(order_id: int, event_type: str) -> None:
    """Tell inventory (Kafka) to give the stock of this order back. A failure is only logged: the order itself is already finished."""
    try:
        publish_event(ORDER_TOPIC, event_type, {"order_id": order_id}, key=order_id)
    except Exception:
        log.warning("stock release for order %s not sent", order_id, exc_info=True)


class PlaceOrder(BaseModel):
    address_id: str


@app.post("/api/order", status_code=201)
def place_order(body: PlaceOrder, c: dict = Depends(place_scope)) -> dict:
    redis = shared_redis()
    raw_address = redis.hget(f"addr:{c['sub']}", body.address_id)  # the customer's own address list (cart service); a copy is kept on the order
    if not raw_address:
        raise HTTPException(status_code=400, detail="choose a delivery address")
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

    prof = {(k.decode() if isinstance(k, bytes) else k): (v.decode() if isinstance(v, bytes) else v) for k, v in redis.hgetall(f"profile:{c['sub']}").items()}  # saved at sign-in (verified ID token)
    with postgres_connection() as db:
        known = db.execute("select customer_no from orders where customer_id = %s and customer_no is not null limit 1", (c["sub"],)).fetchone()
        customer_no = known[0] if known else db.execute("select coalesce(max(customer_no), 0) + 1 from orders").fetchone()[0]  # the customer's own number, kept for all their orders
        order_id = db.execute(
            "insert into orders (customer_id, status, total_cents, subtotal_cents, discount_cents, shipping_cents, tax_cents, coupon_code, ship_address, "
            "customer_no, customer_email, customer_name, customer_phone_last4) values (%s, 'pending', %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s) returning id",
            (c["sub"], total, price["subtotal_cents"], price["discount_cents"], price["shipping_cents"], price["tax_cents"], price["coupon"],
             raw_address.decode() if isinstance(raw_address, bytes) else raw_address, customer_no, prof.get("email"), prof.get("name"), prof.get("last4")),
        ).fetchone()[0]
        for i in items:
            db.execute(
                "insert into order_items (order_id, product_id, quantity, price_cents) values (%s, %s, %s, %s)",
                (order_id, i["product_id"], i["quantity"], i["price_cents"]),
            )
        db.commit()

    try:  # inventory reserves the stock and answers on Kafka; until then the order is pending
        publish_event(ORDER_TOPIC, "order.created", {"order_id": order_id, "customer_id": c["sub"], "total_cents": total, "currency": "usd", "items": items}, key=order_id)
    except Exception as exc:
        _set_status(order_id, "rejected")
        _event(order_id, "rejected", {"reason": "the order could not be started"})
        log.warning("order.created not sent: %s", exc)
        raise HTTPException(status_code=502, detail="the order could not be started, try again")
    with postgres_connection() as db:
        return _order(db, order_id)


def _product(pid: str) -> dict:
    """Name and category of a product for the staff lists, from the copy the cart service keeps in Redis (catalog events on Kafka)."""
    try:
        raw = shared_redis().get(f"product:{pid}")
        d = json.loads(raw) if raw else {}
    except Exception:
        d = {}
    return {"name": d.get("name"), "category": d.get("category")}


def _with_names(o: dict) -> dict:
    for i in o.get("items") or []:
        i.update(_product(i["product_id"]))
    return o


@app.get("/api/order/all")
def all_orders(status: str | None = None, _: dict = Depends(staff_scope)) -> list[dict]:
    with postgres_connection() as db:
        if status:
            ids = [r[0] for r in db.execute("select id from orders where status = %s order by id desc limit 100", (status,)).fetchall()]
        else:
            ids = [r[0] for r in db.execute("select id from orders order by id desc limit 100").fetchall()]
        orders = [_order(db, i) for i in ids]
    return [_with_names(o) for o in orders]


# ---- customers: who is this (for staff), with only the last 4 digits of the mobile ----
_jwks: dict = {}


class ProfileSync(BaseModel):
    id_token: str = Field(min_length=20, max_length=8000)


@app.post("/api/order/profile")
def sync_profile(body: ProfileSync, c: dict = Depends(place_scope)) -> dict:
    """The shop sends the customer's ID token after sign-in. Its signature is checked against the Cognito pool of the access token, then the e-mail,
    the name and the last 4 digits of the mobile are kept for staff to find the customer. The full mobile number is not stored."""
    try:
        import jwt  # PyJWT with the crypto extra
        iss = str(c.get("iss", ""))
        if not iss.startswith("https://cognito-idp."):
            raise ValueError("issuer")
        client = _jwks.setdefault(iss, jwt.PyJWKClient(f"{iss}/.well-known/jwks.json", cache_keys=True))
        key = client.get_signing_key_from_jwt(body.id_token).key
        d = jwt.decode(body.id_token, key, algorithms=["RS256"], audience=c.get("client_id"), issuer=iss)
        if d.get("token_use") != "id" or d.get("sub") != c["sub"]:
            raise ValueError("token")
    except Exception:
        log.warning("id token not accepted", exc_info=True)
        raise HTTPException(status_code=400, detail="id token not accepted")
    name = " ".join(x for x in [d.get("given_name"), d.get("family_name")] if x) or None
    digits = "".join(ch for ch in str(d.get("phone_number") or "") if ch.isdigit())
    prof = {"email": d.get("email") or "", "name": name or "", "last4": digits[-4:]}
    redis = shared_redis()
    redis.hset(f"profile:{c['sub']}", mapping=prof)
    redis.expire(f"profile:{c['sub']}", 90 * 86400)
    with postgres_connection() as db:  # the orders already placed get the details too
        db.execute("update orders set customer_email = %s, customer_name = %s, customer_phone_last4 = %s where customer_id = %s",
                   (prof["email"] or None, prof["name"] or None, prof["last4"] or None, c["sub"]))
        db.commit()
    return {"ok": True}


@app.get("/api/order/customers")
def find_customers(q: str = "", _: dict = Depends(staff_scope)) -> list[dict]:
    """Search by customer number (7, C7, C0007) or by part of the e-mail or name. Only customers with at least one order are listed."""
    q = q.strip()[:80]
    if not q:
        return []
    m = re.fullmatch(r"[cC]?0*(\d+)", q)
    where, args = ("customer_no = %s", (int(m.group(1)),)) if m else ("(customer_email ilike %s or customer_name ilike %s)", (f"%{q}%", f"%{q}%"))
    with postgres_connection() as db:
        rows = db.execute(
            "select customer_id, customer_no, max(customer_email), max(customer_name), max(customer_phone_last4), count(*), max(created_at) "
            f"from orders where {where} group by customer_id, customer_no order by customer_no limit 20", args).fetchall()
    return [{"customer_id": r[0], "customer_no": r[1], "email": r[2], "name": r[3], "phone_last4": r[4], "orders": r[5], "last_order_at": r[6].isoformat()} for r in rows]


@app.get("/api/order/customers/{customer_no}")
def customer_orders(customer_no: int, _: dict = Depends(staff_scope)) -> dict:
    with postgres_connection() as db:
        ids = [r[0] for r in db.execute("select id from orders where customer_no = %s order by id desc limit 50", (customer_no,)).fetchall()]
        orders = [_order(db, i) for i in ids]
    if not orders:
        raise HTTPException(status_code=404, detail="customer not found")
    first = orders[0]
    return {"customer_no": customer_no, "customer_id": first["customer_id"], "email": next((o["customer_email"] for o in orders if o["customer_email"]), None),
            "name": next((o["customer_name"] for o in orders if o["customer_name"]), None),
            "phone_last4": next((o["customer_phone_last4"] for o in orders if o["customer_phone_last4"]), None),
            "orders": [_with_names(o) for o in orders]}


class RefundItem(BaseModel):
    product_id: str = Field(min_length=1, max_length=64)
    quantity: int = Field(ge=1, le=99)


class RefundRequest(BaseModel):
    items: list[RefundItem] = Field(min_length=1, max_length=20)
    reason: str = Field(min_length=1, max_length=60)
    note: str | None = Field(default=None, max_length=300)


class RefundStatus(BaseModel):
    status: str
    comment: str | None = Field(default=None, max_length=300)  # the reason: required when staff reject a return or send the item back


# a return: requested -> approved (waiting for the item) -> received (checking) -> refunded, or rejected; a rejection after the item arrived sends it back
# ("returning"), which then tracks itself (awaiting pickup, picked up, out for delivery, delivered) and ends as "returned"
REFUND_NEXT = {"requested": {"approved", "rejected"}, "approved": {"received", "rejected"}, "received": {"refunded", "returning"}}
NEEDS_REASON = {"rejected", "returning"}
RETURN_FLOW = ["awaiting_pickup", "picked_up", "out_for_delivery", "delivered"]
RETURN_STEP_SECONDS = int(os.getenv("RETURN_STEP_SECONDS", "60"))
REFUND_FINISHED = ("refunded", "rejected", "returned")


def _refund_amount(o: dict, line: dict, qty: int) -> int:
    """The item's share of what the customer paid: the same part of the discount and the tax, no shipping."""
    if o["subtotal_cents"] <= 0:
        return 0
    return round(qty * line["price_cents"] / o["subtotal_cents"] * (o["subtotal_cents"] - o["discount_cents"] + o["tax_cents"]))


def _save_refunds(order_id: int, refunds: list[dict]) -> None:
    with postgres_connection() as db:
        db.execute("update orders set refunds = %s where id = %s", (json.dumps(refunds), order_id))
        db.commit()


@app.post("/api/order/{order_id}/refund", status_code=201)
def request_refund(order_id: int, body: RefundRequest, c: dict = Depends(place_scope)) -> dict:
    with postgres_connection() as db:
        o = _order(db, order_id)
    if not o or o["customer_id"] != c["sub"]:
        raise HTTPException(status_code=404, detail="order not found")
    if o["status"] != "delivered":
        raise HTTPException(status_code=400, detail="only delivered orders can be refunded")
    if not o["refund_open"]:
        raise HTTPException(status_code=400, detail=f"the {REFUND_WINDOW_HOURS} hour refund window has closed")
    lines = {i["product_id"]: i for i in o["items"]}
    wanted: dict[str, int] = {}
    for r in body.items:
        wanted[r.product_id] = wanted.get(r.product_id, 0) + r.quantity
    if len(wanted) != 1:
        raise HTTPException(status_code=400, detail="request a refund for one item at a time")
    items = []
    for pid, qty in wanted.items():
        line = lines.get(pid)
        if not line:
            raise HTTPException(status_code=400, detail=f"{pid} is not in this order")
        if not line["refundable"]:
            raise HTTPException(status_code=400, detail=f"{pid} cannot be refunded")
        if qty > line["quantity"] - line["refund_qty"]:
            raise HTTPException(status_code=400, detail=f"too many of {pid} for a refund")
        items.append({"product_id": pid, "quantity": qty, "amount_cents": _refund_amount(o, line, qty)})
    now = datetime.now(timezone.utc).isoformat()
    refund = {"id": uuid.uuid4().hex[:8], "items": items, "amount_cents": sum(i["amount_cents"] for i in items), "reason": body.reason, "note": body.note,
              "status": "requested", "requested_at": now, "history": [{"status": "requested", "at": now}]}
    _save_refunds(order_id, o["refunds"] + [refund])
    _event(order_id, "refund_requested", {"refund_id": refund["id"], "amount_cents": refund["amount_cents"]})
    publish("order.refund", {"order_id": order_id, **_contact(o), "refund_id": refund["id"], "status": "requested", "amount_cents": refund["amount_cents"]})
    with postgres_connection() as db:
        return _order(db, order_id)


@app.post("/api/order/{order_id}/refund/{refund_id}/status")
def change_refund(order_id: int, refund_id: str, body: RefundStatus, _: dict = Depends(staff_scope)) -> dict:
    with postgres_connection() as db:
        o = _order(db, order_id)
    if not o:
        raise HTTPException(status_code=404, detail="order not found")
    refunds = o["refunds"]
    r = next((x for x in refunds if x["id"] == refund_id), None)
    if not r:
        raise HTTPException(status_code=404, detail="refund not found")
    if body.status not in REFUND_NEXT.get(r["status"], set()):
        raise HTTPException(status_code=400, detail=f"a {r['status']} refund cannot become {body.status}")
    comment = (body.comment or "").strip()
    if body.status in NEEDS_REASON and len(comment) < 3:
        raise HTTPException(status_code=400, detail="type a reason for the customer")
    now = datetime.now(timezone.utc).isoformat()
    new = "refunding" if body.status == "refunded" else body.status  # the money goes back to the card through Stripe: payment answers on Kafka, then it is refunded
    r["status"] = new
    r["history"].append({"status": new, "at": now, **({"comment": comment} if comment else {})})
    r.pop("error", None)
    if comment:
        r["comment"] = comment
    if body.status == "returning":
        r["tracking"] = [{"status": RETURN_FLOW[0], "at": now}]  # the item goes back to the customer; the scheduler moves it on
    _save_refunds(order_id, refunds)  # saved before the event goes out: payment may answer within a second
    if new == "refunding":
        try:
            publish_event(ORDER_TOPIC, "refund.requested", {"order_id": order_id, "refund_id": r["id"], "amount_cents": r["amount_cents"]}, key=order_id)
        except Exception as exc:
            log.warning("refund.requested not sent: %s", exc)
            r["status"] = "received"
            r["history"].pop()
            _save_refunds(order_id, refunds)
            raise HTTPException(status_code=502, detail="the refund could not be started, try again")
    _event(order_id, "refund_" + new, {"refund_id": r["id"], "amount_cents": r["amount_cents"]})
    publish("order.refund", {"order_id": order_id, **_contact(o), "refund_id": r["id"], "status": new, "amount_cents": r["amount_cents"]})
    return {"order_id": order_id, "refund": r}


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
    allowed = ("created", "paid", "packed", "shipped") if body.status == "cancelled" else ("paid", "packed", "shipped")  # only an open order can be changed by hand
    if o["status"] not in allowed:
        raise HTTPException(status_code=409, detail=f"order is {o['status']}: it is finished or not paid, so its status cannot be changed")
    reason = (body.comment or "").strip()
    if body.status == "cancelled" and len(reason) < 3:
        raise HTTPException(status_code=400, detail="type a reason for the customer")
    _set_status(order_id, body.status)
    if body.status == "cancelled":
        with postgres_connection() as db:
            db.execute("update orders set cancel_reason = %s where id = %s", (reason, order_id))
            db.commit()
    _event(order_id, body.status, {"by": "staff", "reason": reason} if reason else {"by": "staff"})
    if body.status == "cancelled":
        _release_stock(order_id, "order.cancelled")
    publish("order.status", {"order_id": order_id, **_contact(o), "status": body.status})
    return {"id": order_id, "status": body.status}


def _set_status(order_id: int, status: str) -> None:
    with postgres_connection() as db:
        db.execute(
            "update orders set status = %s, updated_at = now(), delivered_at = case when %s = 'delivered' then coalesce(delivered_at, now()) else delivered_at end where id = %s",
            (status, status, order_id),
        )
        db.commit()


# ---- events from the other services ----

def _find_refund(o: dict, refund_id: str) -> dict | None:
    return next((x for x in o["refunds"] if x["id"] == refund_id), None)


def _on_kafka_event(event_type: str, body: dict) -> None:
    order_id = int(body["order_id"])
    if event_type == "inventory.reserved":
        with postgres_connection() as db:
            cur = db.execute("update orders set status = 'created', updated_at = now() where id = %s and status = 'pending'", (order_id,))
            db.commit()
            changed = cur.rowcount
            o = _order(db, order_id)
        if changed and o:
            _event(order_id, "created", {"total_cents": o["total_cents"], "subtotal_cents": o.get("subtotal_cents"), "discount_cents": o.get("discount_cents"), "coupon": o.get("coupon_code")})
            publish_event(ORDER_TOPIC, "order.confirmed", {"order_id": order_id, **_contact(o), "total_cents": o["total_cents"], "currency": "usd"}, key=order_id)
        elif o and o["status"] in ("abandoned", "cancelled", "rejected"):
            _release_stock(order_id, "order.abandoned")  # the customer started another checkout while this one waited: give the stock back
    elif event_type == "inventory.rejected":
        reason = str(body.get("reason") or "not enough stock")
        with postgres_connection() as db:
            cur = db.execute("update orders set status = 'rejected', cancel_reason = %s, updated_at = now() where id = %s and status = 'pending'", (reason, order_id))
            db.commit()
            changed = cur.rowcount
        if changed:
            _event(order_id, "rejected", {"reason": reason})
            with postgres_connection() as db:
                o = _order(db, order_id)
            if o and o.get("customer_id"):
                publish("order.status", {"order_id": order_id, **_contact(o), "status": "rejected"})
    elif event_type == "payment.succeeded":
        with postgres_connection() as db:
            cur = db.execute("update orders set status = 'paid', updated_at = now() where id = %s and status = 'created'", (order_id,))
            db.commit()
            changed = cur.rowcount
            o = _order(db, order_id)
        if changed and o:
            _event(order_id, "paid", {"amount_cents": body.get("amount_cents")})
            shared_redis().delete(f"cart:{o['customer_id']}", f"cart:{o['customer_id']}:coupon")  # paid: now the cart is empty
            publish("order.paid", {"order_id": order_id, **_contact(o), "total_cents": o["total_cents"]})
    elif event_type == "payment.failed":
        _event(order_id, "payment_failed", {})
    elif event_type in ("refund.completed", "refund.failed"):
        with postgres_connection() as db:
            o = _order(db, order_id)
        r = _find_refund(o, str(body.get("refund_id"))) if o else None
        if not r or r["status"] != "refunding":
            return  # already handled, or not ours
        now = datetime.now(timezone.utc).isoformat()
        if event_type == "refund.completed":
            r["status"] = "refunded"
            r["history"].append({"status": "refunded", "at": now})
            _save_refunds(order_id, o["refunds"])
            _event(order_id, "refund_refunded", {"refund_id": r["id"], "amount_cents": r["amount_cents"]})
            publish("order.refund", {"order_id": order_id, **_contact(o), "refund_id": r["id"], "status": "refunded", "amount_cents": r["amount_cents"]})
        else:
            r["status"] = "received"  # staff can try again
            r["error"] = str(body.get("reason") or "the refund failed")
            _save_refunds(order_id, o["refunds"])
            _event(order_id, "refund_failed", {"refund_id": r["id"], "reason": r["error"]})


def _on_event(key: str, body: dict) -> None:
    order_id = int(body["order_id"])
    if key == "delivery.updated" and body.get("status") in DELIVERY_TO_ORDER:
        # the order follows the delivery by itself: awaiting pickup = packed, picked up / out for delivery = shipped, delivered = delivered.
        # It only moves forward, so a late or repeated message never undoes a later status (or a cancelled order).
        new = DELIVERY_TO_ORDER[body["status"]]
        with postgres_connection() as db:
            cur = db.execute(
                "update orders set status = %s, updated_at = now(), delivered_at = case when %s = 'delivered' then coalesce(delivered_at, now()) else delivered_at end "
                "where id = %s and status = any(%s)", (new, new, order_id, FORWARD_FROM[new]))
            db.commit()
            changed = cur.rowcount
        if changed:
            _event(order_id, new, {"by": "delivery"})


def _start() -> None:
    start_consumer("order.q", ["delivery.updated"], _on_event)
    start_event_consumer("order", "events", [INVENTORY_TOPIC, PAYMENT_TOPIC], _on_kafka_event)


app.add_event_handler("startup", _start)


# ---- the item going back to the customer after a rejected return: it tracks itself like a delivery ----
def _advance_returns() -> int:
    moved = 0
    with postgres_connection() as db:
        ids = [r[0] for r in db.execute("select id from orders where refunds like %s", ('%"returning"%',)).fetchall()]
    for oid in ids:
        with postgres_connection() as db:
            row = db.execute("select refunds, customer_id, customer_email, customer_name from orders where id = %s for update", (oid,)).fetchone()  # the lock keeps two replicas from moving it twice
            refunds = json.loads(row[0]) if row and row[0] else []
            customer = {"customer_id": row[1], "customer_email": row[2], "customer_name": row[3]} if row and row[1] else None
            returned = []
            changed = False
            for r in refunds:
                if r["status"] != "returning":
                    continue
                last = r["tracking"][-1]
                if (datetime.now(timezone.utc) - datetime.fromisoformat(last["at"])).total_seconds() < RETURN_STEP_SECONDS:
                    continue
                nxt = RETURN_FLOW[RETURN_FLOW.index(last["status"]) + 1]
                now = datetime.now(timezone.utc).isoformat()
                r["tracking"].append({"status": nxt, "at": now})
                if nxt == RETURN_FLOW[-1]:
                    r["status"] = "returned"
                    r["history"].append({"status": "returned", "at": now})
                    _event(oid, "refund_returned", {"refund_id": r["id"], "amount_cents": r["amount_cents"]})
                    returned.append(r)
                changed = True
                moved += 1
            if changed:
                db.execute("update orders set refunds = %s where id = %s", (json.dumps(refunds), oid))
            db.commit()
        for r in returned:  # after the commit and the lock: the message is only sent for a saved change
            if customer:
                publish("order.refund", {"order_id": oid, **_contact(customer), "refund_id": r["id"], "status": "returned", "amount_cents": r["amount_cents"]})
    return moved


def _return_scheduler() -> None:
    if RETURN_STEP_SECONDS <= 0:
        return
    while True:
        time.sleep(random.uniform(10, 15))
        try:
            _advance_returns()
        except Exception:
            log.warning("return scheduler run failed", exc_info=True)


app.add_event_handler("startup", lambda: threading.Thread(target=_return_scheduler, name="return-scheduler", daemon=True).start())

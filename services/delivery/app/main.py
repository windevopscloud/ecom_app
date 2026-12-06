"""Delivery tracking. A delivery has the id of its order. It starts when the order is paid (event order.paid); staff move it
through the statuses; customers read the timeline. Stored in Cassandra (deliveries, delivery_events).

  consumes  order.paid
  publishes delivery.updated

A scheduler thread moves every open delivery to its next status (awaiting_pickup, picked_up, out_for_delivery, delivered) once the
current status is DELIVERY_STEP_SECONDS old; this stands in for the drivers. Set DELIVERY_STEP_SECONDS to 0 to switch it off (staff
then change the status by hand). Staff can still set any status at any time, and a "failed" delivery is left alone.
"""
import logging
import os
import random
import threading
import time
from datetime import datetime, timezone

from fastapi import Depends, HTTPException
from pydantic import BaseModel

from ecom_common import create_app
from ecom_common.auth import customer_or_staff, staff
from ecom_common.datastores import shared_cassandra, utc_iso
from ecom_common.events import publish, start_consumer

log = logging.getLogger("delivery")
app = create_app("delivery")

KEYSPACE = "ecom_delivery"
STATUSES = ["awaiting_pickup", "picked_up", "out_for_delivery", "delivered", "failed"]  # a cancelled delivery is set by the order being cancelled, not by hand
read_scope = customer_or_staff("ext-api/delivery.read", "int-api/delivery.write")
write_scope = staff("int-api/delivery.write")


class Update(BaseModel):
    status: str
    location: str | None = None


def _add_event(order_id: int, status: str, location: str | None) -> None:
    shared_cassandra(KEYSPACE).execute(
        "insert into delivery_events (delivery_id, event_time, status, location) values (%s, now(), %s, %s)", (order_id, status, location or "")
    )


def _owner(order_id: int) -> str | None:
    row = shared_cassandra(KEYSPACE).execute("select customer_id from deliveries where delivery_id = %s", (order_id,)).one()
    return row[0] if row else None


@app.get("/api/delivery")
def root() -> dict:
    return {"service": "delivery", "status": "ok"}


@app.get("/api/delivery/{order_id}")
def timeline(order_id: int, c: dict = Depends(read_scope)) -> dict:
    owner = _owner(order_id)
    if owner is None or (not c["is_staff"] and owner != c["sub"]):
        raise HTTPException(status_code=404, detail="delivery not found")
    rows = shared_cassandra(KEYSPACE).execute(
        "select status, location, toTimestamp(event_time) from delivery_events where delivery_id = %s", (order_id,)
    )
    events = [{"status": r[0], "location": r[1], "at": utc_iso(r[2])} for r in rows]
    return {"order_id": order_id, "status": events[0]["status"] if events else None, "events": events}  # newest first


@app.post("/api/delivery/{order_id}/status")
def update(order_id: int, body: Update, _: dict = Depends(write_scope)) -> dict:
    if body.status not in STATUSES:
        raise HTTPException(status_code=400, detail=f"status must be one of {STATUSES}")
    owner = _owner(order_id)
    if owner is None:
        raise HTTPException(status_code=404, detail="delivery not found")
    newest = shared_cassandra(KEYSPACE).execute("select status from delivery_events where delivery_id = %s limit 1", (order_id,)).one()
    if newest and newest[0] in ("delivered", "cancelled"):
        raise HTTPException(status_code=409, detail=f"the delivery is {newest[0]}, its status cannot be changed")
    _add_event(order_id, body.status, body.location)
    publish("delivery.updated", {"order_id": order_id, "customer_id": owner, "status": body.status})
    return {"order_id": order_id, "status": body.status}


class Start(BaseModel):
    customer_id: str


@app.post("/api/delivery/{order_id}/start")
def start(order_id: int, body: Start, _: dict = Depends(write_scope)) -> dict:
    """For a paid order whose delivery never started (the order.paid message was lost). Safe to call twice."""
    _on_order_paid("order.paid", {"order_id": order_id, "customer_id": body.customer_id})
    return {"order_id": order_id, "status": "awaiting_pickup"}


def _on_order_paid(key: str, body: dict) -> None:
    order_id = int(body["order_id"])
    if _owner(order_id) is not None:
        return  # event delivered twice
    shared_cassandra(KEYSPACE).execute(
        "insert into deliveries (delivery_id, customer_id, created_at) values (%s, %s, %s)",
        (order_id, body["customer_id"], datetime.now(timezone.utc)),
    )
    _add_event(order_id, "awaiting_pickup", None)
    publish("delivery.updated", {"order_id": order_id, "customer_id": body["customer_id"], "status": "awaiting_pickup"})


def _on_order_cancelled(body: dict) -> None:
    """The order was cancelled: the delivery stops (the scheduler leaves a cancelled delivery alone)."""
    order_id = int(body["order_id"])
    owner = _owner(order_id)
    if owner is None:
        return  # not paid yet, there is no delivery
    newest = shared_cassandra(KEYSPACE).execute("select status from delivery_events where delivery_id = %s limit 1", (order_id,)).one()
    if newest and newest[0] in ("delivered", "cancelled"):
        return
    _add_event(order_id, "cancelled", None)
    publish("delivery.updated", {"order_id": order_id, "customer_id": owner, "status": "cancelled"})


def _on_order_event(key: str, body: dict) -> None:
    if key == "order.paid":
        _on_order_paid(key, body)
    elif key == "order.status" and body.get("status") == "cancelled":
        _on_order_cancelled(body)


app.add_event_handler("startup", lambda: start_consumer("delivery.q", ["order.paid", "order.status"], _on_order_event))


# ---- scheduler ----
FLOW = ["awaiting_pickup", "picked_up", "out_for_delivery", "delivered"]
STEP_SECONDS = int(os.getenv("DELIVERY_STEP_SECONDS", "60"))


def _advance_due() -> int:
    """Moves each delivery whose newest status is old enough to the next one. With several pods two of them may both move the same
    delivery (a repeated status line); a short random wait and a second read before the write keep that rare."""
    session = shared_cassandra(KEYSPACE)
    moved = 0
    for order_id, customer_id in list(session.execute("select delivery_id, customer_id from deliveries")):
        row = session.execute("select status, toTimestamp(event_time) from delivery_events where delivery_id = %s limit 1", (order_id,)).one()
        if not row or row[0] not in FLOW[:-1]:
            continue
        at = row[1] if row[1].tzinfo else row[1].replace(tzinfo=timezone.utc)
        if (datetime.now(timezone.utc) - at).total_seconds() < STEP_SECONDS:
            continue
        time.sleep(random.random())
        again = session.execute("select status from delivery_events where delivery_id = %s limit 1", (order_id,)).one()
        if not again or again[0] != row[0]:
            continue  # someone else moved it meanwhile
        nxt = FLOW[FLOW.index(row[0]) + 1]
        _add_event(order_id, nxt, None)
        publish("delivery.updated", {"order_id": order_id, "customer_id": customer_id, "status": nxt})
        log.info("scheduler: delivery %s %s -> %s", order_id, row[0], nxt)
        moved += 1
    return moved


def _scheduler() -> None:
    if STEP_SECONDS <= 0:
        log.info("delivery scheduler is off")
        return
    log.info("delivery scheduler on: a status moves on after %s seconds", STEP_SECONDS)
    while True:
        time.sleep(random.uniform(10, 15))
        try:
            _advance_due()
        except Exception:
            log.warning("scheduler run failed", exc_info=True)


app.add_event_handler("startup", lambda: threading.Thread(target=_scheduler, name="delivery-scheduler", daemon=True).start())

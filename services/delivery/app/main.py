"""Delivery tracking. A delivery has the id of its order. It starts when the order is paid (event order.paid); staff move it
through the statuses; customers read the timeline. Stored in Cassandra (deliveries, delivery_events).

  consumes  order.paid
  publishes delivery.updated
"""
import logging
from datetime import datetime, timezone

from fastapi import Depends, HTTPException
from pydantic import BaseModel

from ecom_common import create_app
from ecom_common.auth import customer_or_staff, staff
from ecom_common.datastores import shared_cassandra
from ecom_common.events import publish, start_consumer

log = logging.getLogger("delivery")
app = create_app("delivery")

KEYSPACE = "ecom_delivery"
STATUSES = ["awaiting_pickup", "picked_up", "out_for_delivery", "delivered", "failed"]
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
    events = [{"status": r[0], "location": r[1], "at": r[2].isoformat()} for r in rows]
    return {"order_id": order_id, "status": events[0]["status"] if events else None, "events": events}  # newest first


@app.post("/api/delivery/{order_id}/status")
def update(order_id: int, body: Update, _: dict = Depends(write_scope)) -> dict:
    if body.status not in STATUSES:
        raise HTTPException(status_code=400, detail=f"status must be one of {STATUSES}")
    owner = _owner(order_id)
    if owner is None:
        raise HTTPException(status_code=404, detail="delivery not found")
    _add_event(order_id, body.status, body.location)
    publish("delivery.updated", {"order_id": order_id, "customer_id": owner, "status": body.status})
    return {"order_id": order_id, "status": body.status}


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


app.add_event_handler("startup", lambda: start_consumer("delivery.q", ["order.paid"], _on_order_paid))

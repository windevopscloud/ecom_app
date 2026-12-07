"""Notifications. Listens to the events of the other services and writes one line per customer notification to Cassandra
(notification_log). The subject comes from a template in MongoDB (templates collection; defaults are stored on first use).
No email or SMS is sent yet: the status is "logged"; plugging in Amazon SES or SNS would go in send().

  consumes (RabbitMQ)  order.paid, order.status, order.refund, delivery.updated
           (Kafka)     order.confirmed (the "we received your order" message), payment.failed
"""
import logging
import os

from fastapi import Depends
from pydantic import BaseModel

from ecom_common import create_app
from ecom_common.auth import staff
from ecom_common.datastores import shared_cassandra, shared_mongo, utc_iso
from ecom_common.events import start_consumer
from ecom_common.kafka_events import ORDER_TOPIC, PAYMENT_TOPIC, start_event_consumer

log = logging.getLogger("notification")
app = create_app("notification")

KEYSPACE = "ecom_notification"
who = staff("int-api/notification.write")

DEFAULT_TEMPLATES = {
    "order.created": "We received your order #{order_id}",
    "order.paid": "Payment received for order #{order_id}",
    "order.status": "Your order #{order_id} is now {status}",
    "payment.failed": "Payment for order #{order_id} failed, please try again",
    "delivery.updated": "Delivery of order #{order_id}: {status}",
    "refund.requested": "We received your refund request of {amount} for order #{order_id}",
    "refund.received": "Your refund request for order #{order_id} is accepted: we are reviewing it",
    "refund.approved": "Your refund request for order #{order_id} is approved",
    "refund.rejected": "Your refund request for order #{order_id} was not approved",
    "refund.returning": "The item from order #{order_id} is on its way back to you",
    "refund.returned": "The item from order #{order_id} was returned to you",
    "refund.refunding": "Your refund of {amount} for order #{order_id} is being sent to your card",
    "refund.refunded": "Your refund of {amount} for order #{order_id} was sent to your card",
}


class Manual(BaseModel):
    customer_id: str
    subject: str


def _templates():
    col = shared_mongo()[os.getenv("MONGO_DB", "ecom_notification")]["templates"]
    for key, text in DEFAULT_TEMPLATES.items():
        col.update_one({"_id": key}, {"$setOnInsert": {"subject": text}}, upsert=True)
    return col


def send(customer_id: str, subject: str, channel: str = "email") -> None:
    # a real sender (SES, SNS) would be called here; for now the notification is only logged
    shared_cassandra(KEYSPACE).execute(
        "insert into notification_log (customer_id, sent_at, channel, subject, status) values (%s, now(), %s, %s, 'logged')",
        (customer_id, channel, subject),
    )


def _on_event(key: str, body: dict) -> None:
    customer_id = body.get("customer_id")
    if not customer_id:
        return
    if key == "order.refund":
        key = "refund." + str(body.get("status", ""))  # one template per refund state
    doc = _templates().find_one({"_id": key})
    template = doc["subject"] if doc else DEFAULT_TEMPLATES.get(key, key)
    cents = body.get("amount_cents")
    amount = "{:,.2f} USD".format(cents / 100) if isinstance(cents, (int, float)) else ""
    send(customer_id, template.format(**{"order_id": body.get("order_id", "?"), "status": body.get("status", ""), "amount": amount}))


@app.get("/api/notification")
def root() -> dict:
    return {"service": "notification", "status": "ok"}


@app.get("/api/notification/{customer_id}")
def history(customer_id: str, limit: int = 20, _: dict = Depends(who)) -> list[dict]:
    limit = max(1, min(limit, 100))
    rows = shared_cassandra(KEYSPACE).execute(
        "select channel, subject, status, toTimestamp(sent_at) from notification_log where customer_id = %s limit %s", (customer_id, limit)
    )
    return [{"channel": r[0], "subject": r[1], "status": r[2], "at": utc_iso(r[3])} for r in rows]


@app.post("/api/notification/send", status_code=201)
def manual(body: Manual, _: dict = Depends(who)) -> dict:
    send(body.customer_id, body.subject)
    return {"sent": True}


def _on_kafka_event(event_type: str, body: dict) -> None:
    if event_type == "order.confirmed":
        _on_event("order.created", body)  # same text as before: we received your order
    elif event_type == "payment.failed":
        _on_event("payment.failed", body)


app.add_event_handler("startup", lambda: start_consumer("notification.q", ["order.paid", "order.status", "order.refund", "delivery.updated"], _on_event))
app.add_event_handler("startup", lambda: start_event_consumer("notification", "events", [ORDER_TOPIC, PAYMENT_TOPIC], _on_kafka_event))

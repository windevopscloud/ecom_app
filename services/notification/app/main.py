"""Notifications. Listens to the events of the other services, writes one line per customer notification to Cassandra
(notification_log) and sends the customer an e-mail through Amazon SES. The wording comes from templates in MongoDB
(templates collection; defaults are stored on first use and can be edited there: subject, heading, body).
The status of a line is "sent", "failed" (SES refused: see the log), "no_email" (the event carried no address) or
"logged" (SES_FROM is not set, nothing is sent). A failed e-mail never stops the other notifications.

  consumes (RabbitMQ)  order.paid, order.status, order.refund, delivery.updated
           (Kafka)     order.confirmed (the "we received your order" message), payment.failed
"""
import html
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

SES_FROM = os.getenv("SES_FROM", "")  # a verified SES identity; empty = do not send e-mail
SHOP_NAME = os.getenv("SHOP_NAME", "Ecom Shop")
SHOP_URL = os.getenv("SHOP_URL", "https://ecom.windevopscloud.com/shop")
BRAND = os.getenv("BRAND_COLOR", "#0f6b5c")

# one entry per event: the subject line, the heading and the text of the e-mail. {order_id} {status} {amount} are filled in
DEFAULT_TEMPLATES = {
    "order.created": {"subject": "We received your order #{order_id}", "heading": "Thanks, we got your order",
                      "body": "Your order #{order_id} is placed and the items are reserved for you. Complete the payment to confirm it."},
    "order.paid": {"subject": "Payment received for order #{order_id}", "heading": "Payment received",
                   "body": "We received your payment{amount_for}. We are preparing order #{order_id} now."},
    "order.status": {"subject": "Your order #{order_id} is now {status}", "heading": "Your order is {status}",
                     "body": "The status of order #{order_id} changed to {status}."},
    "payment.failed": {"subject": "Payment for order #{order_id} failed, please try again", "heading": "Your payment did not go through",
                       "body": "The payment for order #{order_id} failed. No money was taken. Open your order and try again."},
    "delivery.updated": {"subject": "Delivery of order #{order_id}: {status}", "heading": "Delivery update",
                         "body": "Delivery of order #{order_id} is now: {status}."},
    "refund.requested": {"subject": "We received your refund request for order #{order_id}", "heading": "Refund request received",
                         "body": "We received your refund request of {amount} for order #{order_id}. We will review it and write to you again."},
    "refund.approved": {"subject": "Your refund request for order #{order_id} is approved", "heading": "Refund request approved",
                        "body": "Your refund request for order #{order_id} is approved. We will tell you the next step shortly."},
    "refund.received": {"subject": "Your refund request for order #{order_id} is being reviewed", "heading": "Refund in review",
                        "body": "Your refund request for order #{order_id} is accepted and we are reviewing the item."},
    "refund.rejected": {"subject": "Your refund request for order #{order_id} was not approved", "heading": "Refund request not approved",
                        "body": "We could not approve the refund request for order #{order_id}. Open the order to see the reason."},
    "refund.returning": {"subject": "The item from order #{order_id} is on its way back to you", "heading": "Your item is on its way back",
                         "body": "The item from order #{order_id} is being sent back to you."},
    "refund.returned": {"subject": "The item from order #{order_id} was returned to you", "heading": "Your item was returned",
                        "body": "The item from order #{order_id} was delivered back to you."},
    "refund.refunding": {"subject": "Your refund of {amount} for order #{order_id} is being sent", "heading": "Your refund is on its way",
                         "body": "We are sending {amount} back to your card for order #{order_id}. It can take a few days to show on your statement."},
    "refund.refunded": {"subject": "Your refund of {amount} for order #{order_id} was sent", "heading": "Refund sent",
                        "body": "We sent {amount} back to your card for order #{order_id}. It can take a few days to show on your statement."},
}


class Manual(BaseModel):
    customer_id: str
    subject: str


def _db():
    return shared_mongo()[os.getenv("MONGO_DB", "ecom_notification")]


def _templates():
    col = _db()["templates"]
    for key, doc in DEFAULT_TEMPLATES.items():
        col.update_one({"_id": key}, {"$setOnInsert": doc}, upsert=True)
    return col


def _contact_for(customer_id: str, body: dict | None = None) -> str | None:
    """The address comes with the order events; it is remembered because the delivery and payment events do not carry it."""
    col = _db()["contacts"]
    email = (body or {}).get("email")
    if email:
        col.update_one({"_id": customer_id}, {"$set": {"email": email, "name": (body or {}).get("name") or ""}}, upsert=True)
        return email
    doc = col.find_one({"_id": customer_id})
    return doc.get("email") if doc else None


_ses = None


def _client():
    global _ses
    if _ses is None:
        import boto3
        _ses = boto3.client("sesv2", region_name=os.getenv("AWS_REGION") or os.getenv("AWS_DEFAULT_REGION") or "us-east-1")
    return _ses


def render_email(heading: str, text: str, rows: list[tuple[str, str]], name: str = "") -> tuple[str, str]:
    """(html, plain text) of one message. Inline styles and tables only: that is what mail programs render reliably."""
    e = html.escape
    hello = f"Hi {e(name)}," if name else "Hello,"
    details = "".join(
        f'<tr><td style="padding:6px 0;color:#6b7280;font-size:14px">{e(k)}</td>'
        f'<td style="padding:6px 0;color:#111827;font-size:14px;text-align:right;font-weight:600">{e(v)}</td></tr>' for k, v in rows)
    page = f"""<!doctype html><html><body style="margin:0;padding:0;background:#f3f4f6">
<table role="presentation" width="100%" cellpadding="0" cellspacing="0" style="background:#f3f4f6;padding:24px 12px"><tr><td align="center">
<table role="presentation" width="100%" cellpadding="0" cellspacing="0" style="max-width:560px;background:#ffffff;border-radius:10px;overflow:hidden;font-family:-apple-system,Segoe UI,Roboto,Arial,sans-serif">
<tr><td style="background:{e(BRAND)};padding:18px 28px;color:#ffffff;font-size:18px;font-weight:700">{e(SHOP_NAME)}</td></tr>
<tr><td style="padding:28px 28px 8px"><div style="font-size:22px;font-weight:700;color:#111827;line-height:1.3">{e(heading)}</div>
<p style="font-size:15px;line-height:1.6;color:#374151;margin:14px 0 6px">{hello}</p>
<p style="font-size:15px;line-height:1.6;color:#374151;margin:0">{e(text)}</p></td></tr>
<tr><td style="padding:12px 28px"><table role="presentation" width="100%" cellpadding="0" cellspacing="0" style="border-top:1px solid #e5e7eb;border-bottom:1px solid #e5e7eb">{details}</table></td></tr>
<tr><td style="padding:12px 28px 28px"><a href="{e(SHOP_URL)}" style="display:inline-block;background:{e(BRAND)};color:#ffffff;text-decoration:none;padding:11px 22px;border-radius:7px;font-size:15px;font-weight:600">View my orders</a></td></tr>
<tr><td style="padding:16px 28px;background:#f9fafb;color:#6b7280;font-size:12px;line-height:1.5">You get this e-mail because of an order in {e(SHOP_NAME)}. This is a practice shop: no real goods are sent and no real money is taken.</td></tr>
</table></td></tr></table></body></html>"""
    plain = f"{heading}\n\n{hello}\n{text}\n\n" + "\n".join(f"{k}: {v}" for k, v in rows) + f"\n\n{SHOP_URL}\n"
    return page, plain


def _deliver(to: str | None, subject: str, html_body: str, text_body: str) -> str:
    if not SES_FROM:
        return "logged"
    if not to:
        return "no_email"
    try:
        _client().send_email(
            FromEmailAddress=f"{SHOP_NAME} <{SES_FROM}>",
            Destination={"ToAddresses": [to]},
            Content={"Simple": {"Subject": {"Data": subject, "Charset": "UTF-8"},
                                "Body": {"Html": {"Data": html_body, "Charset": "UTF-8"}, "Text": {"Data": text_body, "Charset": "UTF-8"}}}},
        )
        return "sent"
    except Exception as exc:  # unverified address (SES sandbox), no permission, endpoint unreachable ...
        log.warning("e-mail to %s not sent: %s", to, exc)
        return "failed"


def send(customer_id: str, subject: str, channel: str = "email", html_body: str = "", text_body: str = "", to: str | None = None) -> str:
    status = _deliver(to, subject, html_body or f"<p>{html.escape(subject)}</p>", text_body or subject)
    shared_cassandra(KEYSPACE).execute(
        "insert into notification_log (customer_id, sent_at, channel, subject, status) values (%s, now(), %s, %s, %s)",
        (customer_id, channel, subject, status),
    )
    return status


class _Fill(dict):
    def __missing__(self, key):  # a template edited in MongoDB with an unknown {name} must not break the notification
        return ""


def _pretty(value: str) -> str:
    return str(value).replace("_", " ")


def _on_event(key: str, body: dict) -> None:
    customer_id = body.get("customer_id")
    if not customer_id:
        return
    if key == "order.refund":
        key = "refund." + str(body.get("status", ""))  # one template per refund state
    to = _contact_for(customer_id, body)
    default = DEFAULT_TEMPLATES.get(key, {"subject": key, "heading": key, "body": key})
    doc = _templates().find_one({"_id": key}) or {}
    cents = body.get("total_cents") if key in ("order.paid", "order.created", "payment.failed") else body.get("amount_cents")
    amount = "{:,.2f} USD".format(cents / 100) if isinstance(cents, (int, float)) else ""
    fill = {"order_id": body.get("order_id", "?"), "status": _pretty(body.get("status", "")), "amount": amount, "amount_for": f" of {amount}" if amount else ""}
    subject, heading, text = (str(doc.get(f) or default[f]).format_map(_Fill(fill)) for f in ("subject", "heading", "body"))
    rows = [("Order", f"#{body.get('order_id', '?')}")]
    if body.get("status"):
        rows.append(("Status", _pretty(body["status"]).capitalize()))
    if amount:
        rows.append(("Amount", amount))
    html_body, text_body = render_email(heading, text, rows, str(body.get("name") or ""))
    send(customer_id, subject, "email", html_body, text_body, to)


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
    html_body, text_body = render_email(body.subject, body.subject, [])
    status = send(body.customer_id, body.subject, "email", html_body, text_body, _contact_for(body.customer_id))
    return {"sent": status == "sent", "status": status}


def _on_kafka_event(event_type: str, body: dict) -> None:
    if event_type == "order.confirmed":
        _on_event("order.created", body)  # same text as before: we received your order
    elif event_type == "payment.failed":
        _on_event("payment.failed", body)


app.add_event_handler("startup", lambda: start_consumer("notification.q", ["order.paid", "order.status", "order.refund", "delivery.updated"], _on_event))
app.add_event_handler("startup", lambda: start_event_consumer("notification", "events", [ORDER_TOPIC, PAYMENT_TOPIC], _on_kafka_event))

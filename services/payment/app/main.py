"""Payments with Stripe (test mode).

  order.confirmed (Kafka, ecom.order.events)  -> a payment row for the order (stock is reserved), amount taken from the event (never from the browser)
  refund.requested (Kafka)  -> Stripe refund on the order's payment; answers refund.completed or refund.failed (ecom.payment.events)
  POST /api/payment/{order_id}/intent  -> Stripe PaymentIntent, returns the client secret for Stripe.js
  POST /webhooks/stripe  -> Stripe tells us the result; the signature is checked with the webhook secret
  payment.succeeded / payment.failed (Kafka, ecom.payment.events) -> order and notification services

The Stripe keys are in the Secrets Manager secret STRIPE_SECRET_NAME (secret_key, publishable_key, webhook_secret).
While they still hold the placeholder the Stripe calls answer 503.
"""
import logging
import os

from fastapi import Depends, HTTPException, Request

from ecom_common import create_app
from ecom_common.auth import customer
from ecom_common.datastores import postgres_connection
from ecom_common.kafka_events import ORDER_TOPIC, PAYMENT_TOPIC, publish_event, start_event_consumer
from ecom_common.secrets import get_json_secret

log = logging.getLogger("payment")
app = create_app("payment")

who = customer("ext-api/payment.write")


def _stripe():
    """The stripe module with the secret key set, or 503 while the keys are still placeholders."""
    import stripe

    keys = get_json_secret(os.environ["STRIPE_SECRET_NAME"])
    if not str(keys.get("secret_key", "")).startswith("sk_"):
        raise HTTPException(status_code=503, detail="Stripe keys are not set yet")
    stripe.api_key = keys["secret_key"]
    return stripe, keys


def _payment(order_id: int) -> dict | None:
    with postgres_connection() as db:
        r = db.execute(
            "select id, order_id, customer_id, stripe_payment_id, status, amount_cents, currency from payments where order_id = %s", (order_id,)
        ).fetchone()
    if not r:
        return None
    return {"id": r[0], "order_id": r[1], "customer_id": r[2], "stripe_payment_id": r[3], "status": r[4], "amount_cents": r[5], "currency": r[6]}


def _owned(order_id: int, c: dict) -> dict:
    p = _payment(order_id)
    if not p or p["customer_id"] != c["sub"]:
        raise HTTPException(status_code=404, detail="payment not found")
    return p


@app.get("/api/payment")
def root() -> dict:
    return {"service": "payment", "status": "ok"}


@app.get("/api/payment/{order_id}")
def get_payment(order_id: int, c: dict = Depends(who)) -> dict:
    p = _owned(order_id, c)
    return {k: p[k] for k in ("order_id", "status", "amount_cents", "currency")}


@app.post("/api/payment/{order_id}/intent")
def create_intent(order_id: int, c: dict = Depends(who)) -> dict:
    p = _owned(order_id, c)
    if p["status"] == "succeeded":
        raise HTTPException(status_code=409, detail="already paid")
    stripe, keys = _stripe()
    # the idempotency key makes a repeated call return the same PaymentIntent; it holds the amount and customer too, because Stripe rejects a key reused with other parameters (order ids start again after a database reset)
    intent = stripe.PaymentIntent.create(
        amount=p["amount_cents"], currency=p["currency"], automatic_payment_methods={"enabled": True, "allow_redirects": "never"},
        metadata={"order_id": str(order_id)}, idempotency_key=f"order-{order_id}-{p['amount_cents']}-{p['customer_id']}",
    )
    with postgres_connection() as db:
        db.execute("update payments set stripe_payment_id = %s, updated_at = now() where order_id = %s", (intent["id"], order_id))
        db.commit()
    return {"order_id": order_id, "client_secret": intent["client_secret"], "publishable_key": keys.get("publishable_key")}


@app.post("/api/payment/{order_id}/pay-test")
def pay_with_test_card(order_id: int, c: dict = Depends(who)) -> dict:
    """Test mode only: pays the order with Stripe's test card pm_card_visa, so the whole flow can be tried without a browser.
    Switched on with STRIPE_TEST_CONFIRM=true and refused for a live key."""
    if os.getenv("STRIPE_TEST_CONFIRM", "false").lower() != "true":
        raise HTTPException(status_code=404, detail="not enabled")
    p = _owned(order_id, c)
    stripe, keys = _stripe()
    if not keys["secret_key"].startswith("sk_test_"):
        raise HTTPException(status_code=403, detail="test keys only")
    if not p["stripe_payment_id"]:
        create_intent(order_id, c)
        p = _owned(order_id, c)
    intent = stripe.PaymentIntent.confirm(p["stripe_payment_id"], payment_method="pm_card_visa", return_url="https://example.com/return")
    return {"order_id": order_id, "stripe_status": intent["status"]}


def _refund(order_id: int, amount_cents: int, refund_id: str) -> str | None:
    """A Stripe refund on the order's payment. Returns None when done, or the reason it failed."""
    p = _payment(order_id)
    if not p or not p["stripe_payment_id"]:
        return "no payment for this order"
    try:
        stripe, _ = _stripe()
        stripe.Refund.create(payment_intent=p["stripe_payment_id"], amount=amount_cents,
                             metadata={"order_id": str(order_id), "refund_id": refund_id},
                             idempotency_key=f"refund-{order_id}-{refund_id}-{amount_cents}-{p['stripe_payment_id']}")
    except Exception as exc:  # HTTPException while the keys are placeholders, or a StripeError (the class moved between stripe versions)
        log.warning("stripe refund failed for order %s: %s", order_id, exc)
        return getattr(exc, "user_message", None) or getattr(exc, "detail", None) or str(exc)
    return None


@app.post("/webhooks/stripe", include_in_schema=False)
async def stripe_webhook(request: Request) -> dict:
    stripe, keys = _stripe()
    payload = await request.body()
    try:
        event = stripe.Webhook.construct_event(payload, request.headers.get("stripe-signature", ""), keys["webhook_secret"])
    except Exception:  # bad body or bad signature
        log.warning("stripe webhook rejected: signature check failed")
        raise HTTPException(status_code=400, detail="invalid signature")

    # Already handled? Stripe sends an event again when it did not get a 2xx, so a repeat is answered 200 without doing the work twice.
    with postgres_connection() as db:
        seen = db.execute("select 1 from stripe_events where event_id = %s", (event["id"],)).fetchone()
    if seen:
        return {"received": True, "duplicate": True}

    obj = event["data"]["object"]
    if event["type"] in ("payment_intent.succeeded", "payment_intent.payment_failed"):
        order_id = (obj.get("metadata") or {}).get("order_id")
        if not str(order_id or "").isdigit():
            # not one of our orders (for example `stripe trigger` test events): nothing to do, and no retry is needed
            log.info("stripe event %s (%s) ignored: no order_id in the metadata", event["id"], event["type"])
            return {"received": True, "ignored": True}
        order_id = int(order_id)
        ok = event["type"] == "payment_intent.succeeded"
        with postgres_connection() as db:
            db.execute(
                "update payments set status = %s, stripe_payment_id = %s, updated_at = now() where order_id = %s",
                ("succeeded" if ok else "failed", obj["id"], order_id),
            )
            db.commit()
        p = _payment(order_id)
        publish_event(PAYMENT_TOPIC, "payment.succeeded" if ok else "payment.failed", {
            "order_id": order_id, "customer_id": p["customer_id"] if p else None, "amount_cents": obj.get("amount"),
        }, key=order_id)

    # The event is recorded only after it was processed: when the work above fails, the 500 makes Stripe send the event again
    with postgres_connection() as db:
        db.execute("insert into stripe_events (event_id, type) values (%s, %s) on conflict (event_id) do nothing", (event["id"], event["type"]))
        db.commit()
    return {"received": True}


def _on_order_event(event_type: str, body: dict) -> None:
    if event_type == "order.confirmed":
        with postgres_connection() as db:
            db.execute(
                "insert into payments (order_id, customer_id, amount_cents, currency) values (%s, %s, %s, %s) on conflict (order_id) do nothing",
                (body["order_id"], body["customer_id"], body["total_cents"], body.get("currency", "usd")),
            )
            db.commit()
    elif event_type == "refund.requested":
        reason = _refund(int(body["order_id"]), int(body["amount_cents"]), str(body["refund_id"]))
        publish_event(PAYMENT_TOPIC, "refund.failed" if reason else "refund.completed",
                      {"order_id": body["order_id"], "refund_id": body["refund_id"], **({"reason": str(reason)[:200]} if reason else {})}, key=body["order_id"])


app.add_event_handler("startup", lambda: start_event_consumer("payment", "orders", [ORDER_TOPIC], _on_order_event))

"""Events between services over Kafka (the business events of the order flow; status updates and notifications stay on RabbitMQ, see events.py).

A message is JSON {"type": "order.created", "data": {...}, "at": "<utc time>"} on a topic (ecom.order.events, ecom.payment.events, ...). The key is the
order id (or the product id), so the events of one order stay in order. Clients use TLS with the service's own certificate:
KAFKA_BOOTSTRAP is the bootstrap address and KAFKA_TLS_DIR holds user.crt, user.key and ca.crt (the deploy workflow copies them from the Strimzi
KafkaUser secret into the secret kafka-<service>, which the chart mounts). Consumer groups start with the service name (the ACLs allow <service>-*).

publish_event: one shared producer, waits until the broker has acknowledged the message (acks=all) and raises when it cannot.
start_event_consumer: a background thread; the handler gets (type, data). The offset is committed after the handler ran; a handler that raises is
logged and the message is skipped (the same rule as the RabbitMQ consumer)."""
import json
import logging
import os
import threading
import time
from datetime import datetime, timezone
from typing import Callable

log = logging.getLogger("ecom.kafka")

ORDER_TOPIC = "ecom.order.events"
PAYMENT_TOPIC = "ecom.payment.events"
INVENTORY_TOPIC = "ecom.inventory.events"
CATALOG_TOPIC = "ecom.catalog.events"  # compacted: the latest message per product id is kept

_producer = None
_lock = threading.Lock()


def _config() -> dict:
    tls = os.getenv("KAFKA_TLS_DIR", "/etc/kafka-tls")
    return {
        "bootstrap.servers": os.environ["KAFKA_BOOTSTRAP"],
        "security.protocol": "SSL",
        "ssl.ca.location": f"{tls}/ca.crt",
        "ssl.certificate.location": f"{tls}/user.crt",
        "ssl.key.location": f"{tls}/user.key",
        "client.id": os.getenv("SERVICE_NAME", "ecom"),
    }


def _get_producer():
    global _producer
    with _lock:
        if _producer is None:
            from confluent_kafka import Producer

            _producer = Producer({**_config(), "acks": "all", "enable.idempotence": False, "message.timeout.ms": 15000})
        return _producer


def publish_event(topic: str, event_type: str, data: dict, key: str | int | None = None) -> None:
    """Send one event and wait for the acknowledgement. Raises RuntimeError when Kafka did not accept it."""
    result: dict = {}

    def done(err, _msg) -> None:
        result["err"] = err

    body = json.dumps({"type": event_type, "data": data, "at": datetime.now(timezone.utc).isoformat()}).encode()
    p = _get_producer()
    p.produce(topic, value=body, key=None if key is None else str(key).encode(), on_delivery=done)
    left = p.flush(20)
    if left or result.get("err"):
        raise RuntimeError(f"kafka publish to {topic} failed: {result.get('err') or 'timeout'}")
    log.info("published %s to %s", event_type, topic)


def start_event_consumer(service: str, name: str, topics: list[str], handler: Callable[[str, dict], None]) -> threading.Thread:
    """Start a daemon thread that calls handler(event_type, data) for every message on the topics. Group id: <service>-<name>."""

    def run() -> None:
        from confluent_kafka import Consumer

        while True:
            consumer = None
            try:
                consumer = Consumer({
                    **_config(),
                    "group.id": f"{service}-{name}",
                    "auto.offset.reset": "earliest",
                    "enable.auto.commit": False,
                    "session.timeout.ms": 30000,
                })
                consumer.subscribe(topics)
                log.info("consuming %s as group %s-%s", topics, service, name)
                while True:
                    msg = consumer.poll(1.0)
                    if msg is None:
                        continue
                    if msg.error():
                        log.warning("kafka consumer error: %s", msg.error())
                        continue
                    try:
                        event = json.loads(msg.value())
                        handler(event["type"], event["data"])
                    except Exception:
                        log.exception("handler failed for a message on %s, message skipped", msg.topic())
                    consumer.commit(message=msg, asynchronous=False)
            except Exception as exc:
                log.warning("kafka consumer %s-%s lost its connection (%s: %s), retrying in 10s", service, name, type(exc).__name__, exc)
                time.sleep(10)
            finally:
                if consumer is not None:
                    try:
                        consumer.close()
                    except Exception:
                        pass

    t = threading.Thread(target=run, name=f"kafka-{service}-{name}", daemon=True)
    t.start()
    return t

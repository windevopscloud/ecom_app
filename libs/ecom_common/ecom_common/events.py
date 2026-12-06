"""Events between services over RabbitMQ: one topic exchange (ecom.events), routing keys like order.created.
Publish: short connection per message (low volume). Consume: a background thread per service with its own durable queue,
reconnecting when the connection drops. A handler that raises is logged and the message is dropped (no retry loop)."""
import json
import os
import logging
import threading
import time
from typing import Callable

from ecom_common.datastores import rabbitmq_connection

EXCHANGE = "ecom.events"
log = logging.getLogger("ecom.events")


def publish(routing_key: str, body: dict) -> None:
    import pika

    conn = rabbitmq_connection()
    try:
        ch = conn.channel()
        ch.exchange_declare(exchange=EXCHANGE, exchange_type="topic", durable=True)
        ch.basic_publish(
            exchange=EXCHANGE,
            routing_key=routing_key,
            body=json.dumps(body).encode(),
            properties=pika.BasicProperties(content_type="application/json", delivery_mode=2),
        )
    finally:
        conn.close()
    log.info("published %s", routing_key)


RETRIES = int(os.getenv("CONSUMER_RETRIES", "6"))          # tries per message before it is dropped
RETRY_SECONDS = int(os.getenv("CONSUMER_RETRY_SECONDS", "10"))  # wait between tries


def start_consumer(queue: str, routing_keys: list[str], handler: Callable[[str, dict], None]) -> threading.Thread:
    """Start a daemon thread that calls handler(routing_key, body) for each message."""

    def run() -> None:
        while True:
            try:
                conn = rabbitmq_connection()
                ch = conn.channel()
                ch.exchange_declare(exchange=EXCHANGE, exchange_type="topic", durable=True)
                ch.queue_declare(queue=queue, durable=True)
                for key in routing_keys:
                    ch.queue_bind(queue=queue, exchange=EXCHANGE, routing_key=key)
                ch.basic_qos(prefetch_count=10)
                log.info("consuming %s from %s", routing_keys, queue)
                for method, _props, raw in ch.consume(queue, inactivity_timeout=30):
                    if method is None:
                        conn.process_data_events(0)  # keeps the heartbeat going on a quiet queue
                        continue
                    try:
                        body = json.loads(raw)
                    except ValueError:
                        log.error("message on %s is not JSON, dropped", method.routing_key)
                        ch.basic_nack(method.delivery_tag, requeue=False)
                        continue
                    for attempt in range(1, RETRIES + 1):
                        try:
                            handler(method.routing_key, body)
                            ch.basic_ack(method.delivery_tag)
                            break
                        except Exception:
                            # a database that is still starting or restarting is the usual cause: wait and try the same message again
                            if attempt < RETRIES:
                                log.warning("handler failed for %s (try %s of %s), trying again in %ss", method.routing_key, attempt, RETRIES, RETRY_SECONDS, exc_info=True)
                                conn.process_data_events(0)
                                time.sleep(RETRY_SECONDS)
                                continue
                            log.exception("handler failed for %s after %s tries, message dropped", method.routing_key, RETRIES)
                            ch.basic_nack(method.delivery_tag, requeue=False)
            except Exception as exc:
                log.warning("consumer %s lost its connection (%s: %s), retrying in 10s", queue, type(exc).__name__, exc)
                time.sleep(10)

    t = threading.Thread(target=run, name=f"consumer-{queue}", daemon=True)
    t.start()
    return t

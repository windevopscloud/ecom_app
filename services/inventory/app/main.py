"""Stock levels (PostgreSQL). Staff manage stock through /api/inventory. Stock is reserved and released through Kafka events:

  consumes  order.created                    (ecom.order.events)      reserve the items, all or none
            order.cancelled, order.abandoned                          give the reserved stock back
            product.upserted                 (ecom.catalog.events)    keep a copy of each product's name and category for the staff list
  publishes inventory.reserved / inventory.rejected (ecom.inventory.events)  the answer the order service waits for
"""
import logging
import os

from fastapi import Depends
from pydantic import BaseModel, Field

from ecom_common import create_app
from ecom_common.auth import staff
from ecom_common.datastores import postgres_connection
from ecom_common.kafka_events import CATALOG_TOPIC, INVENTORY_TOPIC, ORDER_TOPIC, publish_event, start_event_consumer

log = logging.getLogger("inventory")
app = create_app("inventory")

who = staff("int-api/inventory.write")
SEED_PRODUCT_IDS = [f"sku-{n}" for n in range(1001, 1013)]  # the catalog sample products
SEED_QUANTITY = int(os.getenv("SEED_STOCK_QUANTITY", "100"))


def _seed() -> None:
    with postgres_connection() as c:
        for pid in SEED_PRODUCT_IDS:
            c.execute("insert into stock (product_id, quantity) values (%s, %s) on conflict (product_id) do nothing", (pid, SEED_QUANTITY))
        c.commit()


app.add_event_handler("startup", lambda: _try_seed())


def _try_seed() -> None:
    try:
        _seed()
    except Exception:  # the database may not be reachable yet; stock can also be set through the API
        log.warning("stock seed skipped", exc_info=True)


class Stock(BaseModel):
    quantity: int = Field(ge=0)


@app.get("/api/inventory")
def root() -> dict:
    return {"service": "inventory", "status": "ok"}


@app.get("/api/inventory/stock")
def list_stock(_: dict = Depends(who)) -> list[dict]:
    with postgres_connection() as c:
        rows = c.execute("select product_id, quantity, reserved, quantity - reserved, name, category from stock order by product_id").fetchall()
    return [{"product_id": r[0], "quantity": r[1], "reserved": r[2], "available": r[3], "name": r[4], "category": r[5]} for r in rows]


@app.put("/api/inventory/stock/{product_id}")
def set_stock(product_id: str, body: Stock, _: dict = Depends(who)) -> dict:
    with postgres_connection() as c:
        old = c.execute("select quantity from stock where product_id = %s for update", (product_id,)).fetchone()
        if old is None:
            c.execute("insert into stock (product_id, quantity) values (%s, %s)", (product_id, body.quantity))
            change = body.quantity
        else:
            c.execute("update stock set quantity = %s, updated_at = now() where product_id = %s", (body.quantity, product_id))
            change = body.quantity - old[0]
        c.execute("insert into stock_movements (product_id, change, reason) values (%s, %s, 'staff')", (product_id, change))
        c.commit()
    return {"product_id": product_id, "quantity": body.quantity}


def _reserve(order_id: int, items: list[dict]) -> str | None:
    """All items or none: one transaction. Returns None when reserved, or the reason. Safe to run twice for the same order."""
    with postgres_connection() as c:
        if c.execute("select 1 from stock_movements where order_id = %s and reason = 'reserve' limit 1", (order_id,)).fetchone():
            return None  # this order was reserved already (the event came again)
        for it in items:
            cur = c.execute(
                "update stock set reserved = reserved + %s, updated_at = now() where product_id = %s and quantity - reserved >= %s",
                (it["quantity"], it["product_id"], it["quantity"]),
            )
            if cur.rowcount != 1:
                c.rollback()
                return f"not enough stock for {it['product_id']}"
            c.execute(
                "insert into stock_movements (product_id, change, reason, order_id) values (%s, %s, 'reserve', %s)",
                (it["product_id"], -it["quantity"], order_id),
            )
        c.commit()
    return None


def _release(order_id: int) -> None:
    """Give back the stock reserved for an order (cancelled or abandoned). Safe to run twice."""
    with postgres_connection() as c:
        rows = c.execute("select product_id, -change from stock_movements where order_id = %s and reason = 'reserve'", (order_id,)).fetchall()
        done = c.execute("select 1 from stock_movements where order_id = %s and reason = 'release' limit 1", (order_id,)).fetchone()
        if done:
            return
        for pid, qty in rows:
            c.execute("update stock set reserved = greatest(reserved - %s, 0), updated_at = now() where product_id = %s", (qty, pid))
            c.execute("insert into stock_movements (product_id, change, reason, order_id) values (%s, %s, 'release', %s)", (pid, qty, order_id))
        c.commit()


def _on_order_event(event_type: str, data: dict) -> None:
    order_id = int(data["order_id"])
    if event_type == "order.created":
        reason = _reserve(order_id, data["items"])
        if reason:
            publish_event(INVENTORY_TOPIC, "inventory.rejected", {"order_id": order_id, "reason": reason}, key=order_id)
        else:
            publish_event(INVENTORY_TOPIC, "inventory.reserved", {"order_id": order_id}, key=order_id)
    elif event_type in ("order.cancelled", "order.abandoned"):
        _release(order_id)


app.add_event_handler("startup", lambda: start_event_consumer("inventory", "orders", [ORDER_TOPIC], _on_order_event))


def _on_catalog_event(event_type: str, data: dict) -> None:
    """Keep the product's name and category next to its stock. A product the stock table does not know yet gets a row with 0 in stock."""
    if event_type != "product.upserted":
        return
    with postgres_connection() as c:
        c.execute(
            "insert into stock (product_id, quantity, name, category) values (%s, 0, %s, %s) "
            "on conflict (product_id) do update set name = excluded.name, category = excluded.category",
            (data["id"], data.get("name"), data.get("category")),
        )
        c.commit()


app.add_event_handler("startup", lambda: start_event_consumer("inventory", "products", [CATALOG_TOPIC], _on_catalog_event))

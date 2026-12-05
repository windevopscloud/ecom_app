"""Stock levels (PostgreSQL). Staff manage stock through /api/inventory; the order service reserves stock through /internal/*,
which is not routed from outside the cluster."""
import logging
import os

from fastapi import Depends, HTTPException
from pydantic import BaseModel, Field

from ecom_common import create_app
from ecom_common.auth import staff
from ecom_common.datastores import postgres_connection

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


class ReserveItem(BaseModel):
    product_id: str
    quantity: int = Field(gt=0)


class Reserve(BaseModel):
    order_id: int
    items: list[ReserveItem]


@app.get("/api/inventory")
def root() -> dict:
    return {"service": "inventory", "status": "ok"}


@app.get("/api/inventory/stock")
def list_stock(_: dict = Depends(who)) -> list[dict]:
    with postgres_connection() as c:
        rows = c.execute("select product_id, quantity, reserved, quantity - reserved from stock order by product_id").fetchall()
    return [{"product_id": r[0], "quantity": r[1], "reserved": r[2], "available": r[3]} for r in rows]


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


@app.post("/internal/reserve", include_in_schema=False)
def reserve(body: Reserve) -> dict:
    """All items or none: one transaction."""
    with postgres_connection() as c:
        for it in body.items:
            cur = c.execute(
                "update stock set reserved = reserved + %s, updated_at = now() where product_id = %s and quantity - reserved >= %s",
                (it.quantity, it.product_id, it.quantity),
            )
            if cur.rowcount != 1:
                c.rollback()
                raise HTTPException(status_code=409, detail=f"not enough stock for {it.product_id}")
            c.execute(
                "insert into stock_movements (product_id, change, reason, order_id) values (%s, %s, 'reserve', %s)",
                (it.product_id, -it.quantity, body.order_id),
            )
        c.commit()
    return {"reserved": True}


@app.post("/internal/release/{order_id}", include_in_schema=False)
def release(order_id: int) -> dict:
    """Give back the stock reserved for an order (cancelled or rejected). Safe to call twice."""
    with postgres_connection() as c:
        rows = c.execute("select product_id, -change from stock_movements where order_id = %s and reason = 'reserve'", (order_id,)).fetchall()
        done = c.execute("select 1 from stock_movements where order_id = %s and reason = 'release' limit 1", (order_id,)).fetchone()
        if done:
            return {"released": False}
        for pid, qty in rows:
            c.execute("update stock set reserved = greatest(reserved - %s, 0), updated_at = now() where product_id = %s", (qty, pid))
            c.execute("insert into stock_movements (product_id, change, reason, order_id) values (%s, %s, 'release', %s)", (pid, qty, order_id))
        c.commit()
    return {"released": True, "items": len(rows)}

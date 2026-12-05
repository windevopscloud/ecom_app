from fastapi.testclient import TestClient

from app.main import app

client = TestClient(app)


def test_health() -> None:
    assert client.get("/healthz").json() == {"status": "ok"}
    assert client.get("/readyz").json() == {"status": "ready"}


def test_orders_need_a_token() -> None:
    assert client.get("/api/order").status_code == 403
    assert client.get("/api/order/all").status_code == 403

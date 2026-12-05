from fastapi.testclient import TestClient

from app.main import app

client = TestClient(app)


def test_health() -> None:
    assert client.get("/healthz").json() == {"status": "ok"}
    assert client.get("/readyz").json() == {"status": "ready"}


def test_root() -> None:
    assert client.get("/api/payment").json()["service"] == "payment"


def test_payment_needs_a_token() -> None:
    assert client.get("/api/payment/1").status_code == 403

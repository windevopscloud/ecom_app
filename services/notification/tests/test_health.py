from fastapi.testclient import TestClient

from app.main import app

client = TestClient(app)


def test_health() -> None:
    assert client.get("/healthz").json() == {"status": "ok"}
    assert client.get("/readyz").json() == {"status": "ready"}


def test_root() -> None:
    assert client.get("/api/notification").json()["service"] == "notification"


def test_protected_route_needs_a_staff_token() -> None:
    assert client.get("/api/notification/c1").status_code == 403

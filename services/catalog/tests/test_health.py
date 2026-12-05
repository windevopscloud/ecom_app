from fastapi.testclient import TestClient

from app.main import app

client = TestClient(app)


def test_health() -> None:
    assert client.get("/healthz").json() == {"status": "ok"}
    assert client.get("/readyz").json() == {"status": "ready"}


def test_root() -> None:
    assert client.get("/api/catalog").json()["service"] == "catalog"


def test_shop_page_and_config(monkeypatch) -> None:
    monkeypatch.setenv("COGNITO_DOMAIN", "auth.example.com")
    monkeypatch.setenv("COGNITO_CLIENT_ID", "abc")
    cfg = client.get("/shop/config.json").json()
    assert cfg["cognito_domain"] == "auth.example.com" and cfg["client_id"] == "abc"
    page = client.get("/shop/callback")
    assert page.status_code == 200 and "ecom shop" in page.text
    assert "js.stripe.com" in page.headers["content-security-policy"]

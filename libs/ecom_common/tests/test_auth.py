import base64
import json

from fastapi import Depends, FastAPI
from fastapi.testclient import TestClient

from ecom_common.auth import claims, customer, customer_or_staff, scopes, staff


def token(payload: dict) -> str:
    body = base64.urlsafe_b64encode(json.dumps(payload).encode()).decode().rstrip("=")
    return f"header.{body}.signature"


def make_client() -> TestClient:
    app = FastAPI()

    @app.get("/customer")
    def c(c=Depends(customer("ext-api/order.write"))):
        return {"sub": c["sub"]}

    @app.get("/staff")
    def s(c=Depends(staff("int-api/order.write"))):
        return {"sub": c["sub"]}

    @app.get("/either")
    def e(c=Depends(customer_or_staff("ext-api/order.write", "int-api/order.write"))):
        return {"staff": c["is_staff"]}

    return TestClient(app)


def auth(scope: str) -> dict:
    return {"Authorization": "Bearer " + token({"sub": "u1", "scope": f"openid {scope}"})}


def test_claims_and_scopes() -> None:
    class R:
        headers = {"authorization": "Bearer " + token({"sub": "u1", "scope": "openid a b"})}

    c = claims(R())
    assert c["sub"] == "u1"
    assert scopes(c) == {"openid", "a", "b"}


def test_bad_token_gives_no_claims() -> None:
    class R:
        headers = {"authorization": "Bearer nonsense"}

    assert claims(R()) == {}


def test_customer_and_staff_scopes_are_kept_apart() -> None:
    client = make_client()
    assert client.get("/customer", headers=auth("ext-api/order.write")).status_code == 200
    assert client.get("/customer", headers=auth("int-api/order.write")).status_code == 403
    assert client.get("/staff", headers=auth("int-api/order.write")).status_code == 200
    assert client.get("/staff", headers=auth("ext-api/order.write")).status_code == 403
    assert client.get("/staff").status_code == 403


def test_customer_or_staff() -> None:
    client = make_client()
    assert client.get("/either", headers=auth("ext-api/order.write")).json() == {"staff": False}
    assert client.get("/either", headers=auth("int-api/order.write")).json() == {"staff": True}

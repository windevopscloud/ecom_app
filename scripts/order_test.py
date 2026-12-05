#!/usr/bin/env python3
"""End-to-end order test for the ecom dev environment (Python 3.9+, standard library only).

  python scripts/order_test.py

What it does:
  1. signs the customer in with Cognito (authorization code + PKCE): it opens the login page in your browser and waits on
     http://localhost:8765/callback for the answer
  2. empties the cart, adds a product, places the order
  3. pays the order with Stripe's test card (POST /api/payment/<order>/pay-test, needs STRIPE_TEST_CONFIRM=true on payment)
  4. waits until the order is paid, then shows the delivery timeline

Settings come from the environment (defaults are the dev values):
  ECOM_CLIENT_ID    web client id of the customers pool; when empty it is read with `aws ssm get-parameter` (/ecom-dev/cognito/customers/web-client-id)
  ECOM_AUTH_DOMAIN  extauth-ecom.windevopscloud.com
  ECOM_API          https://extsvc-ecom.windevopscloud.com
  ECOM_PRODUCT      sku-1001
  ECOM_QTY          2
The password of customer1@example.com is in Secrets Manager (cognito/ecom-dev/test-users, customers.customer1@example.com).
"""
from __future__ import annotations

import base64
import hashlib
import http.server
import json
import os
import secrets
import subprocess
import sys
import threading
import time
import urllib.error
import urllib.parse
import urllib.request
import webbrowser

AUTH = os.getenv("ECOM_AUTH_DOMAIN", "extauth-ecom.windevopscloud.com")
API = os.getenv("ECOM_API", "https://extsvc-ecom.windevopscloud.com").rstrip("/")
PRODUCT = os.getenv("ECOM_PRODUCT", "sku-1001")
QTY = int(os.getenv("ECOM_QTY", "2"))
PORT = 8765
REDIRECT = f"http://localhost:{PORT}/callback"
SCOPES = "openid ext-api/catalog.read ext-api/cart.write ext-api/order.write ext-api/payment.write ext-api/delivery.read"


def client_id() -> str:
    cid = os.getenv("ECOM_CLIENT_ID", "").strip()
    if cid:
        return cid
    try:
        out = subprocess.run(
            ["aws", "ssm", "get-parameter", "--name", "/ecom-dev/cognito/customers/web-client-id", "--query", "Parameter.Value", "--output", "text"],
            capture_output=True, text=True, check=True,
        )
        return out.stdout.strip()
    except (OSError, subprocess.CalledProcessError):
        sys.exit("Set ECOM_CLIENT_ID (customers pool web client id), or install the AWS CLI with access to SSM.")


def login(cid: str) -> str:
    verifier = secrets.token_urlsafe(64)
    challenge = base64.urlsafe_b64encode(hashlib.sha256(verifier.encode()).digest()).rstrip(b"=").decode()
    state = secrets.token_urlsafe(16)
    got: dict = {}

    class Handler(http.server.BaseHTTPRequestHandler):
        def do_GET(self):  # noqa: N802
            q = urllib.parse.parse_qs(urllib.parse.urlparse(self.path).query)
            got.update({k: v[0] for k, v in q.items()})
            self.send_response(200)
            self.send_header("Content-Type", "text/plain; charset=utf-8")
            self.end_headers()
            self.wfile.write(b"Signed in. You can close this tab and go back to the terminal.")

        def log_message(self, *a):
            pass

    server = http.server.HTTPServer(("127.0.0.1", PORT), Handler)
    threading.Thread(target=server.handle_request, daemon=True).start()
    url = f"https://{AUTH}/oauth2/authorize?" + urllib.parse.urlencode({
        "response_type": "code", "client_id": cid, "redirect_uri": REDIRECT, "scope": SCOPES,
        "state": state, "code_challenge": challenge, "code_challenge_method": "S256",
    })
    print("Open this page and sign in as customer1@example.com:\n  " + url)
    try:
        webbrowser.open(url)
    except Exception:  # noqa: BLE001
        pass
    for _ in range(300):
        if got:
            break
        time.sleep(1)
    server.server_close()
    if got.get("state") != state or "code" not in got:
        sys.exit(f"Login failed: {got or 'no answer within 5 minutes'}")
    body = urllib.parse.urlencode({
        "grant_type": "authorization_code", "client_id": cid, "code": got["code"], "redirect_uri": REDIRECT, "code_verifier": verifier,
    }).encode()
    req = urllib.request.Request(f"https://{AUTH}/oauth2/token", data=body, headers={"Content-Type": "application/x-www-form-urlencoded"})
    with urllib.request.urlopen(req, timeout=20) as r:
        return json.load(r)["access_token"]


def call(token: str, method: str, path: str, body: dict | None = None, ok=(200, 201)):
    data = json.dumps(body).encode() if body is not None else None
    req = urllib.request.Request(API + path, data=data, method=method, headers={"Authorization": f"Bearer {token}", "Content-Type": "application/json"})
    try:
        with urllib.request.urlopen(req, timeout=30) as r:
            return r.status, json.load(r)
    except urllib.error.HTTPError as e:
        txt = e.read().decode(errors="replace")
        try:
            return e.code, json.loads(txt)
        except ValueError:
            return e.code, {"raw": txt}


def step(title: str) -> None:
    print(f"\n== {title}")


def main() -> None:
    token = login(client_id())
    step("cart")
    call(token, "DELETE", "/api/cart")
    code, cart = call(token, "PUT", "/api/cart/items", {"product_id": PRODUCT, "quantity": QTY})
    print(code, json.dumps(cart))
    if code != 200:
        sys.exit("adding to the cart failed")

    step("order")
    code, book = call(token, "POST", "/api/cart/addresses", {"label": "Home", "full_name": "Test Customer", "mobile": "501234567", "emirate": "Dubai", "area": "Al Barsha", "street": "Street 1", "building": "Villa 1", "landmark": None})
    address_id = book["addresses"][-1]["id"]
    code, order = call(token, "POST", "/api/order", {"address_id": address_id})
    print(code, json.dumps(order))
    if code != 201:
        sys.exit("placing the order failed")
    oid = order["id"]

    step(f"pay order {oid} with the Stripe test card")
    # the payment row is created from the order.created event, so the first try can be a moment early
    for attempt in range(10):
        code, pay = call(token, "POST", f"/api/payment/{oid}/pay-test")
        if code == 404 and attempt < 9:
            time.sleep(2)
            continue
        break
    print(code, json.dumps(pay))
    if code != 200:
        sys.exit("payment failed (503 = Stripe keys not set, 404 = pay-test is switched off or the payment row is missing)")

    step("waiting for the order to be paid (webhook, then the order service)")
    status = None
    for _ in range(30):
        code, o = call(token, "GET", f"/api/order/{oid}")
        status = o.get("status")
        if status in ("paid", "rejected", "payment_failed"):
            break
        time.sleep(2)
    print("order status:", status)

    step("delivery")
    for _ in range(15):
        code, d = call(token, "GET", f"/api/delivery/{oid}")
        if code == 200:
            break
        time.sleep(2)
    print(code, json.dumps(d))

    ok = status == "paid" and code == 200
    print("\nRESULT:", "PASS" if ok else "CHECK THE STEPS ABOVE")
    print(f"Notification: kubectl -n ecom logs deploy/notification --tail=30 | grep -i {oid}")
    sys.exit(0 if ok else 1)


if __name__ == "__main__":
    main()

# ecom_app

The ecom services (Python, FastAPI). Infrastructure is in `aws_infra_ecom`.

```
services/<name>/     app/main.py, requirements.txt, tests/    one folder per service
libs/ecom_common/    shared code: app factory (/healthz, /readyz, JSON logs, tracing, CORS), token claims, RabbitMQ events, datastore clients
docker/Dockerfile    one Dockerfile for all services (--build-arg SERVICE=<name>)
charts/service/      shared Helm chart: Deployment, Service, ServiceAccount, HPA
deploy/values/       common.yaml plus one file per service (env holds the Secrets Manager names of its datastore logins)
deploy/dbinit/       Job manifest for the one-time database setup
services/dbinit/     SQL and CQL scripts (app/db/postgres/<service>/*.sql, app/db/cassandra/*.cql) and the job code
.github/workflows/   ci-build (image to ECR), deploy (helm upgrade)
```

Services: catalog, cart, order, payment, inventory, delivery, driver, notification, backoffice.
Every service listens on 8080, serves `/healthz` and `/readyz`, and its API under `/api/<name>`
(payment also has `POST /webhooks/stripe`). Service address inside the cluster: `<name>.ecom.svc:8080`.

## Run one locally
```
pip install -r requirements-dev.txt ./libs/ecom_common
cd services/catalog && python -m pytest
uvicorn app.main:app --port 8080
```

## Databases
Scripts: `services/dbinit/app/db/`. The `db-init` workflow (target postgres, cassandra or all) runs them in a one-time Job that is the only
workload using admin logins; services connect with their own logins (`ecom_common.datastores`) and have no admin rights.
Add a numbered file (`002_*.sql`) for a schema change: Postgres files are applied once each (tracked in `schema_migrations`).
Each service serves `/dbcheck` (inside the cluster only) that tests its configured datastores.

## Build and deploy
1. `ci-build` pushes `ecom-<service>:<short sha>` to ECR (runs on push to main for changed services, or by hand).
2. `deploy` with the service name (or `all`) and that tag runs `helm upgrade --install` in namespace `ecom`.
   Tag `latest` (the default) uses the newest tagged image in each service's ECR repo; services with no image yet are skipped.

Runner needs: Docker, AWS CLI, kubectl, helm, and access to the EKS cluster
(check with `aws eks update-kubeconfig --name ecom-eks-cluster --region us-east-1 && kubectl get ns`).

## What the services do
| Service | API (all under `/api/<name>`) | Stores | Events (Kafka topics `ecom.*.events` for the order flow; RabbitMQ exchange `ecom.events` for status updates and notifications) |
|---|---|---|---|
| catalog | products, categories (public read) | MongoDB, Redis cache | Kafka: publishes `product.upserted` at start-up |
| cart | the customer's cart | Redis | Kafka: consumes `product.upserted` (keeps a copy of name, category and price in Redis) |
| order | place order from the cart, my orders, staff: all orders and status | PostgreSQL, Cassandra history | Kafka: publishes `order.created`, `order.confirmed`, `order.cancelled`, `order.abandoned`, `refund.requested`; consumes `inventory.reserved/rejected`, `payment.succeeded/failed`, `refund.completed/failed`. RabbitMQ: publishes `order.paid`, `order.status`, `order.refund`; consumes `delivery.updated` |
| payment | Stripe PaymentIntent, `POST /webhooks/stripe` (signature checked) | PostgreSQL | Kafka: consumes `order.confirmed`, `refund.requested`; publishes `payment.succeeded`, `payment.failed`, `refund.completed`, `refund.failed` |
| inventory | staff: stock levels | PostgreSQL | Kafka: consumes `order.created`, `order.cancelled`, `order.abandoned`, `product.upserted` (name and category for the staff stock list); publishes `inventory.reserved`, `inventory.rejected` |
| delivery | customer timeline, staff status | Cassandra | RabbitMQ: consumes `order.paid`, `order.status`; publishes `delivery.updated` |
| driver | staff: driver locations | Cassandra | |
| notification | staff: history, send; logs one line per event (no real email yet) | MongoDB templates, Cassandra log | Kafka: `order.confirmed`, `payment.failed`; RabbitMQ: `order.paid`, `order.status`, `delivery.updated` |
| backoffice | staff tickets (complaints, returns, payment issues) and the admin UI at `/ui` | MongoDB | |

Who may call what: API Gateway checks the Cognito token and scope; the service reads the claims (`ecom_common.auth`) to find the customer (`sub`)
and to tell customer scopes (`ext-api/...`) from staff scopes (`int-api/...`). Services do not call each other over HTTP: they use the events above.
Kafka clients use TLS with a certificate per service: the deploy workflow copies it from the Strimzi KafkaUser secret (namespace `kafka`) into the secret `kafka-<service>`, mounted at `/etc/kafka-tls`.

Flow: cart -> `POST /api/order` (order `pending`, `order.created`) -> inventory reserves the stock (`inventory.reserved`) -> order `created`, `order.confirmed` -> payment row -> `POST /api/payment/<order>/intent` (Stripe) -> webhook
`payment_intent.succeeded` -> `payment.succeeded` -> order is `paid`, `order.paid` -> delivery starts -> staff update the delivery -> order `delivered`.
For a test without a browser: `POST /api/payment/<order>/pay-test` pays with Stripe's test card (only with test keys and `STRIPE_TEST_CONFIRM=true`).

Stripe keys: Terraform creates the secret `ecom/dev/stripe` with placeholders; put the test keys in with `aws secretsmanager put-secret-value`.
Stripe dashboard: webhook endpoint `https://extsvc-ecom.windevopscloud.com/webhooks/stripe`, events `payment_intent.succeeded` and `payment_intent.payment_failed`.

## Admin UI
`https://admin-ecom.windevopscloud.com` (served by the backoffice service at `/ui`, signs staff in with Cognito, calls `https://intsvc-ecom.windevopscloud.com`).
Staff users come from the staff user pool (`staff1`, password in Secrets Manager `cognito/ecom-dev/test-users`).

## Traces and logs
Each service sends traces to Tempo (`OTEL_EXPORTER_OTLP_ENDPOINT` in `deploy/values/common.yaml`) and writes JSON logs with `trace_id`,
which Alloy ships to Loki. In Grafana (grafana-ecom): Explore, Tempo for traces, Loki for logs.

## Storefront
`https://ecom.windevopscloud.com` is a single page served by the catalog service at `/shop` (the same pattern as the admin UI).

| Page | What it does |
|---|---|
| Home (`/`) | product list with category filter and search; each product has Add to cart, then - / + and a bin icon |
| Product (`/product/<id>`) | description, price, cart controls and a strip of related products (same category first) |
| Cart (`/cart`) | quantities, coupon code, price split (subtotal, discount, shipping, tax, total), Checkout |
| Payment (`/pay/<order>`) | order summary and the Stripe card form (test card `4242 4242 4242 4242`) |
| Order (`/order/<id>`) | order status, delivery steps and history; refreshes every 5 seconds |
| Orders, Profile, Register | order list, name/e-mail/mobile from the ID token, sign-up form |

The header (home, cart with item count, profile) is on every page. Anyone can browse and fill a cart: until sign-in the cart is kept in the browser and the prices come from `POST /shop/api/quote` (open, read-only, no tokens). Checkout asks to sign in or register and returns to the cart; the browser cart then moves into the customer's cart. Orders, carts and payments use the customer API (`extsvc-ecom`) with the Cognito token.

**Prices.** `ecom_common/pricing.py` gives every service the same numbers: coupon discount, shipping (flat fee, free from a subtotal or with a free-shipping coupon) and tax. The settings are the environment variables `COUPONS`, `SHIPPING_CENTS`, `FREE_SHIPPING_OVER_CENTS` and `TAX_PERCENT` in `deploy/values/common.yaml`. The order stores the split (`orders.subtotal_cents`, `discount_cents`, `shipping_cents`, `tax_cents`, `coupon_code`, migration `002_order_breakdown.sql`).

**Registration.** The form asks first name, last name, mobile (with country code), e-mail and password, calls the Cognito sign-up API, and Cognito e-mails a verification code (Cognito's own sender, limited to 50 e-mails a day; use SES later for more). Sign-in uses Cognito's hosted page.

**Delivery scheduler.** The delivery service moves each open delivery to its next status (awaiting pickup, picked up, out for delivery, delivered) after `DELIVERY_STEP_SECONDS` (60); staff can still set any status in the admin page. The order becomes `delivered` with the last step.

The card is typed into Stripe's own field, so card data never reaches our services. The deploy workflow reads the customers web client id from SSM for the catalog service.

## Order test
`python scripts/order_test.py` runs the whole flow from a terminal (sign in through the browser on `http://localhost:8765/callback`, cart, order, Stripe test card, paid, delivery). It needs only Python 3.9+ and, to find the client id, the AWS CLI (or set `ECOM_CLIENT_ID`).

## Stripe webhook
`POST /webhooks/stripe` checks the signature, ignores events that carry no `order_id` (for example `stripe trigger` test events) and records an event in `stripe_events` only after it was processed, so a failed event is sent again by Stripe.

## Not built yet
Real email/SMS sending, Kafka in the services, network policies, TLS between the Istio ingress gateway and the pods.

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
| Service | API (all under `/api/<name>`) | Stores | Events (RabbitMQ exchange `ecom.events`) |
|---|---|---|---|
| catalog | products, categories (public read) | MongoDB, Redis cache | |
| cart | the customer's cart | Redis | |
| order | place order from the cart, my orders, staff: all orders and status | PostgreSQL, Cassandra history | publishes `order.created`, `order.paid`, `order.status`; consumes `payment.*`, `delivery.updated` |
| payment | Stripe PaymentIntent, `POST /webhooks/stripe` (signature checked) | PostgreSQL | consumes `order.created`; publishes `payment.succeeded`, `payment.failed` |
| inventory | staff: stock levels; internal reserve/release | PostgreSQL | |
| delivery | customer timeline, staff status | Cassandra | consumes `order.paid`; publishes `delivery.updated` |
| driver | staff: driver locations | Cassandra | |
| notification | staff: history, send; logs one line per event (no real email yet) | MongoDB templates, Cassandra log | consumes order, payment and delivery events |
| backoffice | staff tickets (complaints, returns, payment issues) and the admin UI at `/ui` | MongoDB | |

Who may call what: API Gateway checks the Cognito token and scope; the service reads the claims (`ecom_common.auth`) to find the customer (`sub`)
and to tell customer scopes (`ext-api/...`) from staff scopes (`int-api/...`). `/internal/*` (stock reserve) is not routed from outside.

Flow: cart -> `POST /api/order` (stock reserved, `order.created`) -> payment row -> `POST /api/payment/<order>/intent` (Stripe) -> webhook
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

## Not built yet
Storefront web UI (ecom), real email/SMS sending, Kafka in the services, network policies, TLS between the Istio ingress gateway and the pods.

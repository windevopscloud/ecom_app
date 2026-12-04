# ecom_app

The ecom services (Python, FastAPI). Infrastructure is in `aws_infra_ecom`.

```
services/<name>/     app/main.py, requirements.txt, tests/    one folder per service
libs/ecom_common/    shared app factory: /healthz, /readyz, JSON logs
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

## Not built yet
Real routes in Istio to these services (they replace the smoke routes), per-service IAM and secrets from
Secrets Manager, datastore and Kafka clients, the Stripe logic, and the two web UIs.

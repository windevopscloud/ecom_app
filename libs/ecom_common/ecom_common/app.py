"""App factory shared by all services: health endpoints, JSON logs (with the trace id), tracing, CORS, settings from environment variables."""
import json
import logging
import os
import sys

from fastapi import FastAPI
from fastapi.responses import JSONResponse


class JsonFormatter(logging.Formatter):
    def __init__(self, service: str) -> None:
        super().__init__()
        self.service = service

    def format(self, record: logging.LogRecord) -> str:
        from ecom_common.tracing import current_trace_id

        entry = {
            "ts": self.formatTime(record, "%Y-%m-%dT%H:%M:%S%z"),
            "level": record.levelname,
            "service": self.service,
            "logger": record.name,
            "msg": record.getMessage(),
        }
        trace_id = current_trace_id()
        if trace_id:
            entry["trace_id"] = trace_id  # find the trace in Tempo from a log line in Loki
        if record.exc_info:
            entry["exc"] = self.formatException(record.exc_info)
        return json.dumps(entry)


def setup_logging(service: str) -> None:
    handler = logging.StreamHandler(sys.stdout)
    handler.setFormatter(JsonFormatter(service))
    root = logging.getLogger()
    root.handlers = [handler]
    root.setLevel(os.getenv("LOG_LEVEL", "INFO").upper())


def create_app(service: str) -> FastAPI:
    """FastAPI app with /healthz (liveness) and /readyz (readiness). Docs are off unless ENABLE_DOCS=true."""
    setup_logging(service)
    docs = os.getenv("ENABLE_DOCS", "false").lower() == "true"
    app = FastAPI(
        title=f"ecom-{service}",
        docs_url="/docs" if docs else None,
        redoc_url=None,
        openapi_url="/openapi.json" if docs else None,
    )
    app.state.service = service
    app.state.environment = os.getenv("ENVIRONMENT", "dev")

    # Browser UIs (the admin UI) call the API from another host: API Gateway answers the preflight, the service adds the origin to its replies
    origin = os.getenv("CORS_ALLOW_ORIGIN")
    if origin:
        from fastapi.middleware.cors import CORSMiddleware

        app.add_middleware(
            CORSMiddleware,
            allow_origins=[o.strip() for o in origin.split(",") if o.strip()],
            allow_methods=["GET", "POST", "PUT", "PATCH", "DELETE", "OPTIONS"],
            allow_headers=["Authorization", "Content-Type"],
            max_age=600,
        )

    from ecom_common.tracing import setup_tracing

    setup_tracing(app, service)

    @app.get("/healthz", include_in_schema=False)
    def healthz() -> dict:
        return {"status": "ok"}

    @app.get("/readyz", include_in_schema=False)
    def readyz() -> dict:
        # the pod is ready when it can serve; datastore problems are visible in /dbcheck, not here (a datastore outage must not empty the Service)
        return {"status": "ready"}

    @app.get("/dbcheck", include_in_schema=False)
    def dbcheck() -> JSONResponse:
        """Connection test for each configured datastore. Not under /api, so it is not routed from outside the cluster."""
        from ecom_common.datastores import run_checks

        results, ok = run_checks()
        return JSONResponse(results, status_code=200 if ok else 503)

    return app

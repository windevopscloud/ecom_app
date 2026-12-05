"""OpenTelemetry tracing. Switched on only when OTEL_EXPORTER_OTLP_ENDPOINT is set (Tempo, OTLP over HTTP on port 4318).
The service name comes from the app factory; sampling is "always on" because dev traffic is small."""
import logging
import os

log = logging.getLogger("ecom.tracing")


def setup_tracing(app, service: str) -> bool:
    endpoint = os.getenv("OTEL_EXPORTER_OTLP_ENDPOINT")
    if not endpoint:
        return False
    try:
        from opentelemetry import trace
        from opentelemetry.exporter.otlp.proto.http.trace_exporter import OTLPSpanExporter
        from opentelemetry.instrumentation.fastapi import FastAPIInstrumentor
        from opentelemetry.sdk.resources import Resource
        from opentelemetry.sdk.trace import TracerProvider
        from opentelemetry.sdk.trace.export import BatchSpanProcessor

        resource = Resource.create({
            "service.name": f"ecom-{service}",
            "deployment.environment": os.getenv("ENVIRONMENT", "dev"),
        })
        provider = TracerProvider(resource=resource)
        provider.add_span_processor(BatchSpanProcessor(OTLPSpanExporter()))
        trace.set_tracer_provider(provider)
        # health probes would fill Tempo with noise
        FastAPIInstrumentor.instrument_app(app, tracer_provider=provider, excluded_urls="healthz,readyz")
        try:
            from opentelemetry.instrumentation.httpx import HTTPXClientInstrumentor

            HTTPXClientInstrumentor().instrument(tracer_provider=provider)
        except Exception:  # httpx calls are just not traced
            log.warning("httpx tracing not available")
        log.info("tracing on, exporting to %s", endpoint)
        return True
    except Exception as exc:  # tracing must never stop the service
        log.warning("tracing disabled: %s: %s", type(exc).__name__, exc)
        return False


def current_trace_id() -> str | None:
    try:
        from opentelemetry import trace

        ctx = trace.get_current_span().get_span_context()
        return format(ctx.trace_id, "032x") if ctx and ctx.is_valid else None
    except Exception:
        return None

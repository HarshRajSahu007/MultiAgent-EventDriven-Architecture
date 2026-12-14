"""Logging, tracing and metrics setup shared by all services."""
import logging
from contextlib import nullcontext

from prometheus_client import Counter, Histogram

from .config import get_settings

settings = get_settings()


def setup_logging() -> None:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s")
    logging.getLogger("aiokafka").setLevel(logging.WARNING)
    logging.getLogger("aio_pika").setLevel(logging.WARNING)


# ---------------------------------------------------------------- tracing
try:
    from opentelemetry import trace

    _tracer = trace.get_tracer("event-driven-agents")
except ImportError:  # tracing is optional
    _tracer = None


def setup_tracing(service_name: str) -> None:
    """Send traces to an OpenTelemetry collector if OTLP_ENDPOINT is set."""
    if not settings.otlp_endpoint or _tracer is None:
        return
    from opentelemetry.exporter.otlp.proto.grpc.trace_exporter import OTLPSpanExporter
    from opentelemetry.sdk.resources import Resource
    from opentelemetry.sdk.trace import TracerProvider
    from opentelemetry.sdk.trace.export import BatchSpanProcessor

    provider = TracerProvider(resource=Resource.create({"service.name": service_name}))
    provider.add_span_processor(BatchSpanProcessor(OTLPSpanExporter(endpoint=settings.otlp_endpoint, insecure=True)))
    trace.set_tracer_provider(provider)


def span(name: str, **attributes):
    """Usage: with span("agent.task", correlation_id=cid): ...  (every span carries the correlation_id)"""
    if _tracer is None:
        return nullcontext()
    return _tracer.start_as_current_span(name, attributes={k: str(v) for k, v in attributes.items()})


# ---------------------------------------------------------------- metrics
HTTP_REQUESTS = Counter("gateway_requests_total", "Requests handled by POST /requests", ["outcome"])
ORCH_EVENTS = Counter("orchestrator_events_total", "Kafka events handled", ["topic"])
REQUESTS_FINISHED = Counter("requests_finished_total", "Finished requests", ["status"])
TASKS = Counter("agent_tasks_total", "Tasks processed by agents", ["agent", "outcome"])
TASK_SECONDS = Histogram("agent_task_seconds", "Task duration", ["agent"])
LLM_TOKENS = Counter("llm_tokens_total", "LLM tokens used", ["agent", "direction"])

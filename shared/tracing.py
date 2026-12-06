"""OpenTelemetry exporters and job spans."""

import os
from collections.abc import Iterator
from contextlib import contextmanager

from opentelemetry.context import Context
from opentelemetry.sdk.resources import Resource
from opentelemetry.sdk.trace import TracerProvider
from opentelemetry.sdk.trace.export import BatchSpanProcessor, ConsoleSpanExporter, SimpleSpanProcessor, SpanExporter
from opentelemetry.trace import Link, NoOpTracerProvider, Span, SpanKind, StatusCode, Tracer, get_current_span
from opentelemetry.trace.propagation.tracecontext import TraceContextTextMapPropagator

from .schemas import JobEventMessage, JobStage, JobStatus

TRACEPARENT = "traceparent"
trace_context = TraceContextTextMapPropagator()


def current_traceparent() -> str | None:
    carrier: dict[str, str] = {}
    trace_context.inject(carrier)
    return carrier.get(TRACEPARENT)


def extract_traceparent(value: object) -> Context:
    carrier = {TRACEPARENT: value} if isinstance(value, str) else {}
    return trace_context.extract(carrier)


def message_trace_context(properties: object) -> Context:
    headers = getattr(properties, "headers", None) or {}
    return extract_traceparent(headers.get(TRACEPARENT))


def create_tracer_provider(
    service_name: str, console_flag: str, exporter: SpanExporter | None = None,
) -> TracerProvider | None:
    console_enabled = exporter is None and os.getenv(console_flag, "").strip().lower() == "true"
    endpoint = os.getenv("OTEL_EXPORTER_OTLP_TRACES_ENDPOINT", "").strip() if exporter is None else ""
    if exporter is None and not console_enabled and not endpoint:
        return None

    provider = TracerProvider(resource=Resource({"service.name": service_name}), shutdown_on_exit=False)
    if exporter is not None:
        provider.add_span_processor(SimpleSpanProcessor(exporter))
    elif console_enabled:
        provider.add_span_processor(SimpleSpanProcessor(ConsoleSpanExporter()))
    if endpoint:
        from opentelemetry.exporter.otlp.proto.http.trace_exporter import OTLPSpanExporter

        provider.add_span_processor(BatchSpanProcessor(OTLPSpanExporter(endpoint=endpoint)))
    return provider


@contextmanager
def worker_tracer(service_name: str, exporter: SpanExporter | None) -> Iterator[Tracer]:
    provider = create_tracer_provider(service_name, "WORKER_TRACE_CONSOLE", exporter)
    try:
        yield (provider or NoOpTracerProvider()).get_tracer(service_name)
    finally:
        if provider is not None:
            provider.shutdown()


@contextmanager
def job_span(
    tracer: Tracer, job_id: str, stage: JobStage, *,
    name: str | None = None, kind: SpanKind = SpanKind.CONSUMER,
    context: Context | None = None, links: tuple[Link, ...] = (),
) -> Iterator[Span]:
    with tracer.start_as_current_span(
        name or stage.value, context=context, kind=kind, links=links,
        attributes={"job.id": job_id, "job.stage": stage.value},
        record_exception=False, set_status_on_exception=False,
    ) as span:
        try:
            yield span
        except Exception:
            span.set_status(StatusCode.ERROR)
            raise


def mark_worker_failure(message: object) -> None:
    if isinstance(message, JobEventMessage) and message.status == JobStatus.FAILED:
        get_current_span().set_status(StatusCode.ERROR)

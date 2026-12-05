"""Local OpenTelemetry exporters and worker job spans."""

import os
from collections.abc import Iterator
from contextlib import contextmanager

from opentelemetry.context import Context
from opentelemetry.sdk.resources import Resource
from opentelemetry.sdk.trace import TracerProvider
from opentelemetry.sdk.trace.export import ConsoleSpanExporter, SimpleSpanProcessor, SpanExporter
from opentelemetry.trace import NoOpTracerProvider, SpanKind, StatusCode, Tracer, get_current_span

from .schemas import JobEventMessage, JobStage, JobStatus


def create_tracer_provider(
    service_name: str, console_flag: str, exporter: SpanExporter | None = None,
) -> TracerProvider | None:
    if exporter is None:
        if os.getenv(console_flag, "false").strip().lower() != "true":
            return None
        exporter = ConsoleSpanExporter()
    provider = TracerProvider(resource=Resource({"service.name": service_name}), shutdown_on_exit=False)
    provider.add_span_processor(SimpleSpanProcessor(exporter))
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
def worker_job_span(tracer: Tracer, job_id: str, stage: JobStage) -> Iterator[None]:
    with tracer.start_as_current_span(
        stage.value, context=Context(), kind=SpanKind.CONSUMER,
        attributes={"job.id": job_id, "job.stage": stage.value},
        record_exception=False, set_status_on_exception=False,
    ) as span:
        try:
            yield
        except Exception:
            span.set_status(StatusCode.ERROR)
            raise


def mark_worker_failure(message: object) -> None:
    if isinstance(message, JobEventMessage) and message.status == JobStatus.FAILED:
        get_current_span().set_status(StatusCode.ERROR)

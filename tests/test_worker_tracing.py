"""Verify local worker spans and their privacy using exported OpenTelemetry data."""

import sys
from types import SimpleNamespace
from unittest.mock import Mock

import pytest
from opentelemetry.sdk.trace.export.in_memory_span_exporter import InMemorySpanExporter
from opentelemetry.trace import SpanKind, StatusCode

from analysis_worker import __main__ as analysis_worker
from media_worker import __main__ as media_worker
from shared.tracing import create_tracer_provider
from transcription_worker import __main__ as transcription_worker


def test_configured_otlp_exports_all_service_names_without_a_network_connection(monkeypatch):
    service_names = ("session-api", "media-worker", "transcription-worker", "analysis-worker")
    endpoint = "https://example.invalid/v1/traces"
    monkeypatch.delenv("OTEL_EXPORTER_OTLP_TRACES_ENDPOINT", raising=False)
    assert create_tracer_provider("session-api", "TEST_TRACE_CONSOLE") is None
    monkeypatch.setenv("OTEL_EXPORTER_OTLP_TRACES_ENDPOINT", endpoint)
    exporters = [InMemorySpanExporter() for _ in service_names]
    exporter_factory = Mock(side_effect=exporters)
    monkeypatch.setitem(
        sys.modules, "opentelemetry.exporter.otlp.proto.http.trace_exporter",
        SimpleNamespace(OTLPSpanExporter=exporter_factory),
    )

    for service, remote_exporter in zip(service_names, exporters, strict=True):
        provider = create_tracer_provider(service, "TEST_TRACE_CONSOLE")
        assert provider is not None
        try:
            provider.get_tracer(__name__).start_span("test span").end()
            assert provider.force_flush()
        finally:
            provider.shutdown()
        span, = remote_exporter.get_finished_spans()
        assert span.resource.attributes["service.name"] == service

    assert exporter_factory.call_count == len(service_names)
    assert all(call.kwargs == {"endpoint": endpoint} for call in exporter_factory.call_args_list)
    injected = InMemorySpanExporter()
    provider = create_tracer_provider("session-api", "TEST_TRACE_CONSOLE", injected)
    assert provider is not None
    try:
        provider.get_tracer(__name__).start_span("test span").end()
    finally:
        provider.shutdown()
    assert len(injected.get_finished_spans()) == 1
    assert exporter_factory.call_count == len(service_names)


@pytest.mark.parametrize(("worker", "service", "handler_name", "stage", "payload"), [
    (media_worker, "media-worker", "process_media_job", "processing_media", {"media_key": "private-storage-key"}),
    (media_worker, "media-worker", "process_media_job", "clipping_quotes", {
        "media_key": "private-storage-key", "action": "clip_quotes", "result_key": "results/job-1.json",
        "quote_clips": [{"quote_id": "quote-1", "start_time": 1, "end_time": 2}],
    }),
    (transcription_worker, "transcription-worker", "process_transcription_job", "transcribing", {
        "audio_key": "private-storage-key",
    }),
    (analysis_worker, "analysis-worker", "process_analysis_job", "analyzing", {
        "transcript_key": "private-storage-key", "source_type": "media", "analysis_prompt": "private-analysis-prompt",
    }),
])
def test_worker_exports_safe_job_spans(worker, service, handler_name, stage, payload, monkeypatch):
    exporter = InMemorySpanExporter()
    monkeypatch.setattr(worker, "load_dotenv", Mock())
    monkeypatch.setattr(worker, "S3Storage", Mock())
    monkeypatch.setattr(worker, "publish_message", Mock())
    monkeypatch.setenv("USE_MOCK_DEEPGRAM", "true")
    if worker is analysis_worker:
        monkeypatch.setattr(worker, "create_analysis_model", Mock())

    failure = "private-transcript-content private-clip-url private-provider-key"
    error = media_worker.FFmpegError(failure) if stage == "clipping_quotes" else RuntimeError(failure)
    monkeypatch.setattr(worker, handler_name, Mock(side_effect=[{}, error]))
    spans = []

    def consume(_queue, model, handler, **_kwargs):
        job = model(job_id="job-1", **payload)
        handler(job)
        if stage == "clipping_quotes":
            handler(job)  # The clip handler reports this failure as an event.
        else:
            with pytest.raises(RuntimeError):
                handler(job)
        spans.extend(exporter.get_finished_spans())

    monkeypatch.setattr(worker, "consume_queue", consume)
    worker.main(trace_exporter=exporter)

    assert len(spans) == 2
    assert [span.status.status_code for span in spans] == [StatusCode.UNSET, StatusCode.ERROR]
    for span in spans:
        assert span.resource.attributes["service.name"] == service
        assert span.name == stage
        assert span.kind == SpanKind.CONSUMER
        assert span.parent is None
        assert span.attributes == {"job.id": "job-1", "job.stage": stage}
        assert span.end_time >= span.start_time
        assert not span.events
        assert "private-" not in span.to_json()

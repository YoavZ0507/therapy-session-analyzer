"""Run the Transcription Worker as a RabbitMQ consumer."""

import logging
import os
from pathlib import Path

from botocore.exceptions import BotoCoreError, ClientError
from dotenv import load_dotenv
from opentelemetry.sdk.trace.export import SpanExporter

from shared.mq import consume_queue, publish_message
from shared.s3 import S3Storage
from shared.schemas import QUEUE_JOB_EVENTS, QUEUE_TRANSCRIBE_JOBS, JobEventMessage, JobStage, JobStatus, TranscribeJobMessage
from shared.tracing import mark_worker_failure, worker_job_span, worker_tracer

from .jobs import process_transcription_job
from .transcriber import DeepgramTranscriber, MockTranscriber, Transcriber, TranscriptionProviderError

PROJECT_ENV_FILE = Path(__file__).resolve().parents[1] / ".env"
MAX_ATTEMPTS = 3


class TranscriptionPublicationError(RuntimeError):
    """RabbitMQ did not confirm the transcription event."""


def _publish_event(queue_name: str, event: JobEventMessage) -> None:
    mark_worker_failure(event)
    try:
        publish_message(queue_name, event, confirm_delivery=True)
    except Exception as exc:
        raise TranscriptionPublicationError("Could not confirm the transcription event.") from exc


def _report_exhausted(job: TranscribeJobMessage | None, _body: bytes, error: Exception) -> None:
    if job is None:
        return
    if isinstance(error, TranscriptionPublicationError):
        raise error

    if isinstance(error, TranscriptionProviderError):
        reason = f"{error} Transcription failed after {MAX_ATTEMPTS} attempts."
    else:
        component = "Transcription storage" if isinstance(error, (BotoCoreError, ClientError)) else "Transcription"
        reason = f"{component} failed after {MAX_ATTEMPTS} attempts."
    _publish_event(
        QUEUE_JOB_EVENTS,
        JobEventMessage(
            job_id=job.job_id, stage=JobStage.TRANSCRIBING, status=JobStatus.FAILED,
            error=reason,
        ),
    )


def create_transcriber() -> Transcriber:
    use_mock = os.getenv("USE_MOCK_DEEPGRAM", "true").strip().lower()
    if use_mock == "true":
        return MockTranscriber()
    if use_mock != "false":
        raise ValueError("USE_MOCK_DEEPGRAM must be true or false.")

    api_key = os.getenv("DEEPGRAM_API_KEY", "").strip()
    if not api_key:
        raise ValueError("Set DEEPGRAM_API_KEY in .env when USE_MOCK_DEEPGRAM is false.")
    return DeepgramTranscriber(api_key)


def main(*, trace_exporter: SpanExporter | None = None) -> None:
    load_dotenv(PROJECT_ENV_FILE)
    transcriber = create_transcriber()
    storage = S3Storage()
    with worker_tracer("transcription-worker", trace_exporter) as tracer:
        def handler(job: TranscribeJobMessage) -> None:
            with worker_job_span(tracer, job.job_id, JobStage.TRANSCRIBING):
                process_transcription_job(job, storage=storage, publish=_publish_event, transcriber=transcriber)

        consume_queue(
            QUEUE_TRANSCRIBE_JOBS, TranscribeJobMessage, handler,
            max_retries=MAX_ATTEMPTS, on_permanent_failure=_report_exhausted,
        )


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO)
    main()

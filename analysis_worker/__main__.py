"""Run the Analysis Worker as a RabbitMQ consumer."""

import logging

from botocore.exceptions import BotoCoreError, ClientError
from dotenv import load_dotenv
from opentelemetry.sdk.trace.export import SpanExporter
from pydantic import BaseModel

from shared.mq import analysis_queue_wait_ms, consume_queue, publish_message
from shared.s3 import S3Storage
from shared.schemas import QUEUE_ANALYSIS_JOBS, QUEUE_JOB_EVENTS, AnalysisJobMessage, JobEventMessage, JobStage, JobStatus
from shared.tracing import job_span, mark_worker_failure, worker_tracer

from .jobs import process_analysis_job
from .llm import PROJECT_ENV_FILE, ModelResponseError, create_analysis_model

MAX_ATTEMPTS = 3


class EventPublicationError(RuntimeError):
    """The broker did not confirm a progress or terminal event."""


def _publish_event(queue_name: str, message: BaseModel) -> None:
    mark_worker_failure(message)
    try:
        publish_message(queue_name, message, confirm_delivery=True)
    except Exception as exc:
        raise EventPublicationError("Could not confirm the analysis event.") from exc


def _report_exhausted(job: AnalysisJobMessage | None, _body: bytes, error: Exception) -> None:
    if job is None:
        return
    if isinstance(error, EventPublicationError):
        # The original outcome still needs to be delivered.
        raise error

    component = "Analysis"
    if isinstance(error, (BotoCoreError, ClientError)):
        component = "Analysis storage"
    elif isinstance(error, ModelResponseError):
        component = "The analysis provider"
    _publish_event(
        QUEUE_JOB_EVENTS,
        JobEventMessage(
            job_id=job.job_id,
            stage=JobStage.ANALYZING,
            status=JobStatus.FAILED,
            error=f"{component} failed after {MAX_ATTEMPTS} attempts.",
        ),
    )


def main(*, trace_exporter: SpanExporter | None = None) -> None:
    load_dotenv(PROJECT_ENV_FILE)
    storage = S3Storage()
    model = create_analysis_model()
    with worker_tracer("analysis-worker", trace_exporter) as tracer:
        def handler(job: AnalysisJobMessage) -> None:
            with job_span(tracer, job.job_id, JobStage.ANALYZING) as span:
                if (wait_ms := analysis_queue_wait_ms()) is not None:
                    span.set_attribute("job.queue_wait_ms", wait_ms)
                process_analysis_job(job, storage=storage, publish=_publish_event, model=model)

        consume_queue(
            QUEUE_ANALYSIS_JOBS, AnalysisJobMessage, handler,
            max_retries=MAX_ATTEMPTS, on_permanent_failure=_report_exhausted,
        )


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO)
    main()

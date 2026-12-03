"""Run the Analysis Worker as a RabbitMQ consumer."""

import logging
from functools import partial

from botocore.exceptions import BotoCoreError, ClientError
from dotenv import load_dotenv
from pydantic import BaseModel

from shared.mq import consume_queue, publish_message
from shared.s3 import S3Storage
from shared.schemas import QUEUE_ANALYSIS_JOBS, QUEUE_JOB_EVENTS, AnalysisJobMessage, JobEventMessage, JobStage, JobStatus

from .jobs import process_analysis_job
from .llm import PROJECT_ENV_FILE, ModelResponseError, create_analysis_model

MAX_ATTEMPTS = 3


class EventPublicationError(RuntimeError):
    """The broker did not confirm a progress or terminal event."""


def _publish_event(queue_name: str, message: BaseModel) -> None:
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


def main() -> None:
    load_dotenv(PROJECT_ENV_FILE)
    storage = S3Storage()
    model = create_analysis_model()
    handler = partial(process_analysis_job, storage=storage, publish=_publish_event, model=model)
    consume_queue(
        QUEUE_ANALYSIS_JOBS,
        AnalysisJobMessage,
        handler,
        max_retries=MAX_ATTEMPTS,
        on_permanent_failure=_report_exhausted,
    )


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO)
    main()

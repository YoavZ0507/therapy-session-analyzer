"""Process one analysis job and publish its progress events."""

import logging
from collections.abc import Callable

from botocore.exceptions import ClientError
from pydantic import TypeAdapter

from shared.s3 import S3Storage
from shared.schemas import QUEUE_JOB_EVENTS, AnalysisJobMessage, JobEventMessage, JobStage, JobStatus, Turn

from .analysis import InvalidAnalysisFormat, analyze
from .llm import AnalysisModel
from .schemas import AnalysisResult

logger = logging.getLogger(__name__)
transcript_adapter = TypeAdapter(list[Turn])
EventPublisher = Callable[[str, JobEventMessage], None]


def _has_saved_result(storage: S3Storage, result_key: str, job_id: str) -> bool:
    try:
        result = AnalysisResult.model_validate(storage.get_json(result_key))
        if result.job_id == job_id:
            return True
    except ClientError as exc:
        if exc.response.get("Error", {}).get("Code") in {"NoSuchKey", "NotFound", "404"}:
            return False
        raise
    except ValueError:
        pass

    logger.warning("Ignoring invalid stored analysis result for job %s", job_id)
    return False


def process_analysis_job(
    job: AnalysisJobMessage,
    storage: S3Storage,
    publish: EventPublisher,
    model: AnalysisModel | None = None,
) -> None:
    """Save the result before reporting completion and propagate retryable failures."""
    result_key = f"results/{job.job_id}.json"
    completed = JobEventMessage(
        job_id=job.job_id, stage=JobStage.COMPLETED, status=JobStatus.FINISHED, data={"result_key": result_key},
    )
    if _has_saved_result(storage, result_key, job.job_id):
        publish(QUEUE_JOB_EVENTS, completed)
        return

    publish(
        QUEUE_JOB_EVENTS,
        JobEventMessage(job_id=job.job_id, stage=JobStage.ANALYZING, status=JobStatus.RUNNING),
    )
    try:
        turns = transcript_adapter.validate_python(storage.get_json(job.transcript_key))
    except ValueError:
        publish(
            QUEUE_JOB_EVENTS,
            JobEventMessage(
                job_id=job.job_id, stage=JobStage.ANALYZING, status=JobStatus.FAILED,
                error="The stored transcript is not a valid list of turns.",
            ),
        )
        return

    try:
        result = analyze(job, turns, model)
    except InvalidAnalysisFormat as exc:
        publish(
            QUEUE_JOB_EVENTS,
            JobEventMessage(job_id=job.job_id, stage=JobStage.ANALYZING, status=JobStatus.FAILED, error=str(exc)),
        )
        return

    storage.put_json(result_key, result.model_dump(mode="json", exclude_none=True))
    publish(QUEUE_JOB_EVENTS, completed)

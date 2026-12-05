"""Run the Media Worker consumer for preparation and quote clipping."""

import logging
from pathlib import Path
from typing import Literal

from botocore.exceptions import BotoCoreError, ClientError
from dotenv import load_dotenv
from opentelemetry.sdk.trace.export import SpanExporter
from pydantic import BaseModel, model_validator

from shared.mq import consume_queue, publish_message
from shared.s3 import S3Storage
from shared.schemas import QUEUE_JOB_EVENTS, QUEUE_MEDIA_JOBS, JobEventMessage, JobStage, JobStatus, MediaJobMessage
from shared.tracing import mark_worker_failure, worker_job_span, worker_tracer

from .ffmpeg import FFmpeg, FFmpegError
from .jobs import process_media_job

PROJECT_ENV_FILE = Path(__file__).resolve().parents[1] / ".env"
MAX_ATTEMPTS = 3


class QueuedMediaJobMessage(MediaJobMessage):
    action: Literal["prepare", "clip_quotes"] = "prepare"

    @model_validator(mode="after")
    def validate_clip_completion(self) -> "QueuedMediaJobMessage":
        if self.action == "clip_quotes" and (self.result_key != f"results/{self.job_id}.json" or not self.quote_clips):
            raise ValueError("Clip jobs require at least one quote and the matching analysis result key.")
        return self


class MediaPublicationError(RuntimeError):
    """The broker did not confirm a media message or progress event."""


def _publish_confirmed(queue_name: str, message: BaseModel) -> None:
    mark_worker_failure(message)
    try:
        publish_message(queue_name, message, confirm_delivery=True)
    except Exception as exc:
        raise MediaPublicationError("Could not confirm the media job publication.") from exc


def _report_exhausted(job: QueuedMediaJobMessage | None, _body: bytes, error: Exception) -> None:
    if job is None:
        return
    if isinstance(error, MediaPublicationError):
        raise error

    clipping = job.action == "clip_quotes"
    component = "Quote clipping" if clipping else "Media preparation"
    if isinstance(error, (BotoCoreError, ClientError)):
        component = "Media storage"
    _publish_confirmed(
        QUEUE_JOB_EVENTS,
        JobEventMessage(
            job_id=job.job_id, stage=JobStage.CLIPPING_QUOTES if clipping else JobStage.PROCESSING_MEDIA,
            status=JobStatus.FAILED,
            error=f"{component} failed after {MAX_ATTEMPTS} attempts.",
        ),
    )


def _handle_delivery(job: QueuedMediaJobMessage, storage: S3Storage, ffmpeg: FFmpeg) -> None:
    try:
        clips = process_media_job(job, storage=storage, publish=_publish_confirmed, ffmpeg=ffmpeg)
    except (FFmpegError, ValueError) as exc:
        if job.action != "clip_quotes":
            raise
        _publish_confirmed(
            QUEUE_JOB_EVENTS,
            JobEventMessage(job_id=job.job_id, stage=JobStage.CLIPPING_QUOTES, status=JobStatus.FAILED, error=str(exc)),
        )
        return
    if job.action == "clip_quotes":
        _publish_confirmed(
            QUEUE_JOB_EVENTS,
            JobEventMessage(
                job_id=job.job_id, stage=JobStage.COMPLETED, status=JobStatus.FINISHED,
                data={"result_key": job.result_key, "quote_clips": clips},
            ),
        )


def main(*, trace_exporter: SpanExporter | None = None) -> None:
    load_dotenv(PROJECT_ENV_FILE)
    storage, ffmpeg = S3Storage(), FFmpeg()
    with worker_tracer("media-worker", trace_exporter) as tracer:
        def handler(job: QueuedMediaJobMessage) -> None:
            stage = JobStage.CLIPPING_QUOTES if job.action == "clip_quotes" else JobStage.PROCESSING_MEDIA
            with worker_job_span(tracer, job.job_id, stage):
                _handle_delivery(job, storage, ffmpeg)

        consume_queue(
            QUEUE_MEDIA_JOBS, QueuedMediaJobMessage, handler,
            max_retries=MAX_ATTEMPTS, on_permanent_failure=_report_exhausted,
        )


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO)
    main()

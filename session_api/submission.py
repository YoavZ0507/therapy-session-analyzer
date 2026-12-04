"""Store each valid submission and dispatch its first job."""

import logging
from collections.abc import Callable
from pathlib import Path
from uuid import uuid4

from pydantic import BaseModel, ValidationError
from starlette.datastructures import FormData, UploadFile

from shared.s3 import S3Storage
from shared.schemas import (
    QUEUE_ANALYSIS_JOBS,
    QUEUE_MEDIA_JOBS,
    AnalysisJobMessage,
    JobStage,
    JobStatus,
    MediaJobMessage,
    MediaKind,
)

from . import db
from .schemas import MediaSubmission, SubmissionResult, submission_adapter

logger = logging.getLogger(__name__)
Publisher = Callable[[str, BaseModel], None]


def submit_sessions(
    items: list[object],
    form: FormData,
    owner_id: str,
    db_path: Path,
    storage_factory: Callable[[], S3Storage],
    publish: Publisher,
) -> list[SubmissionResult]:
    results = []
    storage = None
    for index, item in enumerate(items):
        title = item.get("title") if isinstance(item, dict) else None
        result = SubmissionResult(index=index, title=title if isinstance(title, str) else None)
        results.append(result)
        try:
            submission = submission_adapter.validate_python(item)
        except ValidationError as exc:
            result.error = "; ".join(
                f"{'.'.join(map(str, error['loc']))}: {error['msg']}" for error in exc.errors()
            )
            continue

        result.title = submission.title
        job_id = str(uuid4())
        media_key = transcript_key = None
        if isinstance(submission, MediaSubmission):
            attachments = form.getlist(submission.file_field)
            upload = attachments[0] if len(attachments) == 1 else None
            if not isinstance(upload, UploadFile) or not upload.filename or upload.size == 0:
                kind = "full audio or video file" if submission.media_kind == MediaKind.FULL else "pre-cut clip"
                result.error = f"Attach one non-empty {kind} in multipart field '{submission.file_field}'."
                continue
            media_key = f"raw/{job_id}/media"
            stage = JobStage.QUEUED_MEDIA
            queue = QUEUE_MEDIA_JOBS
            message: BaseModel = MediaJobMessage(
                job_id=job_id,
                media_key=media_key,
                media_kind=submission.media_kind,
                start_seconds=submission.start_seconds or 0,
                duration_seconds=submission.duration_seconds,
            )
        else:
            stage = JobStage.QUEUED_ANALYSIS
            queue = QUEUE_ANALYSIS_JOBS
            transcript_key = f"transcripts/{job_id}.json"
            message = AnalysisJobMessage(
                job_id=job_id,
                transcript_key=transcript_key,
                source_type=submission.source_type,
                role_map=submission.role_map or {},
                youtube_url=str(submission.youtube_url),
                excerpt_start_seconds=submission.excerpt_start_seconds,
            )

        try:
            if storage is None:
                storage = storage_factory()
            if isinstance(submission, MediaSubmission):
                upload.file.seek(0)
                storage.upload_fileobj(upload.file, media_key)
            else:
                storage.put_json(transcript_key, [turn.model_dump(mode="json") for turn in submission.turns])
        except Exception as exc:
            logger.warning("Failed to store input for job %s (%s)", job_id, type(exc).__name__)
            result.error = "Could not store the session input. Please try again."
            continue

        db.insert_job(
            db_path,
            job_id=job_id,
            owner_id=owner_id,
            submission=submission,
            stage=stage,
            media_key=media_key,
            transcript_key=transcript_key,
        )
        result.job_id = job_id
        try:
            publish(queue, message)
        except Exception as exc:
            logger.warning("Publication could not be confirmed for job %s (%s)", job_id, type(exc).__name__)
            result.stage = JobStage.FAILED
            result.status = JobStatus.FAILED
            result.error = "Could not confirm that the job was queued."
            db.mark_failed(db_path, job_id, result.error)
        else:
            result.stage = stage
            result.status = JobStatus.WAITING
    return results

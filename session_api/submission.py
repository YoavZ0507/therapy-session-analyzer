"""Store each valid submission and dispatch its first job."""

import json
import logging
import sqlite3
from collections.abc import Callable
from pathlib import Path
from uuid import uuid4

from opentelemetry.trace import Tracer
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
from shared.tracing import current_traceparent

from . import db
from .excerpts import analysis_fingerprint, media_excerpt_fingerprint, transcript_excerpt_fingerprint
from .schemas import ExcerptMatch, MediaSubmission, SubmissionResult, submission_adapter, transcript_adapter

logger = logging.getLogger(__name__)
Publisher = Callable[[str, BaseModel], None]


def _record_cache(
    tracer: Tracer | None, index: int, *,
    transcript_hit: bool, analysis_hit: bool = False, reused_job: bool = False,
) -> None:
    if tracer is not None:
        tracer.start_span("submission.cache", attributes={
            "submission.item_index": index,
            "job.reused": reused_job,
            "transcription.cache_hit": transcript_hit,
            "analysis.cache_hit": analysis_hit,
        }).end()


def _reuse_job(result: SubmissionResult, match: sqlite3.Row, tracer: Tracer | None) -> None:
    transcript_ready = match["transcript_key"] is not None
    result.excerpt_match = ExcerptMatch(job_id=match["job_id"], transcript_ready=transcript_ready)
    result.job_id = match["job_id"]
    result.title = match["title"]
    result.stage = JobStage(match["stage"])
    result.status = JobStatus(match["status"])
    _record_cache(
        tracer, result.index, transcript_hit=transcript_ready,
        analysis_hit=result.stage == JobStage.COMPLETED and match["result_key"] is not None,
        reused_job=True,
    )


def submit_sessions(
    items: list[object],
    form: FormData,
    owner_id: str,
    db_path: Path,
    storage_factory: Callable[[], S3Storage],
    publish: Publisher,
    *,
    tracer: Tracer | None = None,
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
        media_key = transcript_key = audio_key = new_object_key = None
        role_map = submission.role_map
        is_media = isinstance(submission, MediaSubmission)
        upload = None
        if is_media:
            attachments = form.getlist(submission.file_field)
            upload = attachments[0] if len(attachments) == 1 else None
            if not isinstance(upload, UploadFile) or not upload.filename or upload.size == 0:
                kind = "full audio or video file" if submission.media_kind == MediaKind.FULL else "pre-cut clip"
                result.error = f"Attach one non-empty {kind} in multipart field '{submission.file_field}'."
                continue

        try:
            if is_media:
                fingerprint = media_excerpt_fingerprint(submission, upload.file)
            else:
                fingerprint = transcript_excerpt_fingerprint(submission)
            settings = analysis_fingerprint(submission.analysis_prompt)
            existing = db.find_matching_analysis(db_path, owner_id, fingerprint, settings, role_map)
            if existing is not None:
                _reuse_job(result, existing, tracer)
                continue

            previous = db.find_matching_excerpt(db_path, owner_id, fingerprint)
            if previous is not None:
                transcript_key, audio_key = previous["transcript_key"], previous["audio_key"]
                result.excerpt_match = ExcerptMatch(job_id=previous["job_id"], transcript_ready=transcript_key is not None)
            if is_media and previous is not None and transcript_key is None:
                existing = db.find_matching_analysis(db_path, owner_id, fingerprint, settings, role_map)
                if existing is not None:
                    _reuse_job(result, existing, tracer)
                    continue
                result.error = "This excerpt is still being transcribed. Retry after the transcript is ready."
                continue

            if is_media and transcript_key and audio_key:
                if role_map is not None:
                    storage = storage if storage is not None else storage_factory()
                    turns = transcript_adapter.validate_python(storage.get_json(transcript_key))
                    if set(role_map) != {turn.speaker for turn in turns}:
                        result.error = "Provide a role for every speaker in the saved transcript and no extra speakers."
                        continue
                elif previous["role_map"] is not None:
                    role_map = json.loads(previous["role_map"])
            elif is_media and role_map is not None:
                result.error = "A saved media transcript and its audio are required to submit new speaker roles."
                continue

            message: BaseModel | None
            if is_media and not audio_key:
                transcript_key = None
                media_key = new_object_key = f"raw/{job_id}/media"
                storage = storage if storage is not None else storage_factory()
                storage.upload_fileobj(upload.file, media_key)
                stage, queue = JobStage.QUEUED_MEDIA, QUEUE_MEDIA_JOBS
                message = MediaJobMessage(
                    job_id=job_id, media_key=media_key, media_kind=submission.media_kind,
                    start_seconds=submission.start_seconds or 0, duration_seconds=submission.duration_seconds,
                )
            elif is_media and role_map is None:
                stage, queue = JobStage.WAITING_ROLE_CONFIRMATION, QUEUE_ANALYSIS_JOBS
                message = None
            else:
                if transcript_key is None:
                    transcript_key = new_object_key = f"transcripts/{job_id}.json"
                    storage = storage if storage is not None else storage_factory()
                    storage.put_json(transcript_key, [turn.model_dump(mode="json") for turn in submission.turns])
                stage, queue = JobStage.QUEUED_ANALYSIS, QUEUE_ANALYSIS_JOBS
                message = AnalysisJobMessage(
                    job_id=job_id, transcript_key=transcript_key, source_type=submission.source_type,
                    role_map=role_map or {}, audio_key=audio_key,
                    youtube_url=None if is_media else str(submission.youtube_url),
                    excerpt_start_seconds=0 if is_media else submission.excerpt_start_seconds,
                    analysis_prompt=submission.analysis_prompt,
                )

            existing = db.insert_job(
                db_path, job_id=job_id, owner_id=owner_id, submission=submission, stage=stage,
                media_key=media_key, transcript_key=transcript_key, audio_key=audio_key, role_map=role_map,
                excerpt_fingerprint=fingerprint, analysis_fingerprint=settings,
                traceparent=current_traceparent(),
            )
        except Exception as exc:
            logger.warning("Failed to store input for job %s (%s)", job_id, type(exc).__name__)
            result.error = "Could not store the session input. Please try again."
            continue

        if existing is not None:
            if new_object_key is not None and storage is not None:
                try:
                    storage.delete_object(new_object_key)
                except Exception as exc:
                    logger.warning("Could not remove superseded input for job %s (%s)", job_id, type(exc).__name__)
            _reuse_job(result, existing, tracer)
            continue

        result.job_id, result.stage, result.status = job_id, stage, JobStatus.WAITING
        if message is not None:
            try:
                publish(queue, message)
            except Exception as exc:
                logger.warning("Publication could not be confirmed for job %s (%s)", job_id, type(exc).__name__)
                result.stage = JobStage.FAILED
                result.status = JobStatus.FAILED
                result.error = "Could not confirm that the job was queued."
                db.mark_failed(db_path, job_id, result.error)
                continue
        _record_cache(tracer, index, transcript_hit=transcript_key is not None and new_object_key is None)
    return results

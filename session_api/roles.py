"""Validate speaker-role assignments and dispatch analysis."""

import json
import logging
from collections.abc import Callable
from pathlib import Path
from time import time

from botocore.exceptions import BotoCoreError, ClientError
from fastapi import HTTPException
from opentelemetry.trace import Link, NoOpTracer, SpanKind, Tracer, get_current_span

from shared.s3 import S3Storage
from shared.schemas import QUEUE_ANALYSIS_JOBS, AnalysisJobMessage, JobStage
from shared.tracing import extract_traceparent, job_span

from . import db
from .schemas import RoleConfirmation, SessionStatus, transcript_adapter
from .submission import Publisher

logger = logging.getLogger(__name__)
DISPATCH_LEASE_SECONDS = 600


def confirm_roles(
    db_path: Path,
    owner_id: str,
    job_id: str,
    confirmation: RoleConfirmation,
    storage_factory: Callable[[], S3Storage],
    publish: Publisher,
    *,
    tracer: Tracer | None = None,
) -> SessionStatus:
    job = db.get_role_confirmation_job(db_path, owner_id, job_id)
    if job is None:
        raise HTTPException(404, "Session not found.")

    saved_map = json.dumps(confirmation.role_map, sort_keys=True)
    if job["role_map"] is not None and job["role_map"] != saved_map:
        raise HTTPException(409, "A different speaker-role mapping has already been saved.")
    if job["roles_dispatched"]:
        return SessionStatus.model_validate(dict(job))

    transcript_key = job["transcript_key"]
    if job["stage"] != JobStage.WAITING_ROLE_CONFIRMATION or transcript_key is None:
        raise HTTPException(409, "Session is not waiting for speaker-role confirmation.")

    try:
        turns = transcript_adapter.validate_python(storage_factory().get_json(transcript_key))
    except (BotoCoreError, ClientError, OSError, ValueError) as exc:
        logger.warning("Could not read transcript for job %s (%s)", job_id, type(exc).__name__)
        raise HTTPException(502, "Could not retrieve the stored transcript.") from exc
    if set(confirmation.role_map) != {turn.speaker for turn in turns}:
        raise HTTPException(422, "Provide a role for every speaker in the transcript and no extra speakers.")

    message = AnalysisJobMessage(
        job_id=job_id,
        transcript_key=transcript_key,
        audio_key=job["audio_key"],
        source_type=job["source_type"],
        role_map=confirmation.role_map,
        analysis_prompt=job["analysis_prompt"],
    )
    now = time()
    until = now + DISPATCH_LEASE_SECONDS
    if not db.claim_role_dispatch(db_path, job_id, saved_map, now, until):
        latest = db.get_role_confirmation_job(db_path, owner_id, job_id)
        if latest is not None and latest["roles_dispatched"] and latest["role_map"] == saved_map:
            return SessionStatus.model_validate(dict(latest))
        raise HTTPException(409, "Speaker roles could not be confirmed in the current state. Check the session status.")

    submission_context = extract_traceparent(job["traceparent"])
    has_submission = get_current_span(submission_context).get_span_context().is_valid
    request_context = get_current_span().get_span_context()
    links = (Link(request_context),) if has_submission and request_context.is_valid else ()
    try:
        with job_span(
            tracer or NoOpTracer(), job_id, JobStage.QUEUED_ANALYSIS, name="confirm_roles",
            kind=SpanKind.INTERNAL, context=submission_context if has_submission else None, links=links,
        ):
            publish(QUEUE_ANALYSIS_JOBS, message)
    except Exception as exc:
        db.finish_role_dispatch(db_path, job_id, until, confirmed=False)
        logger.warning("Could not confirm analysis dispatch for job %s (%s)", job_id, type(exc).__name__)
        raise HTTPException(503, "Could not confirm that analysis was queued. Retry with the same speaker roles.") from exc

    db.finish_role_dispatch(db_path, job_id, until, confirmed=True)
    latest = db.get_role_confirmation_job(db_path, owner_id, job_id)
    if latest is None or not latest["roles_dispatched"]:
        raise HTTPException(503, "Could not confirm that analysis was queued. Check the session status.")
    return SessionStatus.model_validate(dict(latest))

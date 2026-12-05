"""Process one analysis job and publish its progress events."""

import logging
from collections.abc import Callable
from urllib.parse import quote

from botocore.exceptions import ClientError
from pydantic import BaseModel, TypeAdapter

from shared.analysis_results import AnalysisResult, AudioClipPlayback, group_topics
from shared.s3 import S3Storage
from shared.schemas import (
    QUEUE_JOB_EVENTS,
    QUEUE_MEDIA_JOBS,
    AnalysisJobMessage,
    JobEventMessage,
    JobStage,
    JobStatus,
    MediaJobMessage,
    QuoteClipRequest,
    SourceType,
    Turn,
)

from .analysis import InvalidAnalysisFormat, analyze
from .llm import AnalysisModel

logger = logging.getLogger(__name__)
transcript_adapter = TypeAdapter(list[Turn])
Publisher = Callable[[str, BaseModel], None]


def _read_saved_result(storage: S3Storage, result_key: str, job_id: str) -> AnalysisResult | None:
    try:
        result = AnalysisResult.model_validate(storage.get_json(result_key))
        if result.job_id == job_id:
            return result
    except ClientError as exc:
        if exc.response.get("Error", {}).get("Code") in {"NoSuchKey", "NotFound", "404"}:
            return None
        raise
    except ValueError:
        pass

    logger.warning("Ignoring invalid stored analysis result for job %s", job_id)
    return None


def _attach_audio_playback(result: AnalysisResult) -> list[QuoteClipRequest]:
    clips_by_turn: dict[str, QuoteClipRequest] = {}
    for item in [*result.findings, *result.follow_up_questions]:
        item.evidence = [evidence for evidence in item.evidence if evidence.end_time > evidence.start_time]
        for evidence in item.evidence:
            clip = clips_by_turn.get(evidence.turn_id)
            if clip is None:
                clip = QuoteClipRequest(
                    quote_id=f"quote-{len(clips_by_turn) + 1}",
                    start_time=evidence.start_time,
                    end_time=evidence.end_time,
                )
                clips_by_turn[evidence.turn_id] = clip
            evidence.playback = AudioClipPlayback(url=f"/sessions/{quote(result.job_id, safe='')}/quotes/{clip.quote_id}")
    result.findings = [item for item in result.findings if item.evidence]
    result.follow_up_questions = [item for item in result.follow_up_questions if item.evidence]
    return list(clips_by_turn.values())


def process_analysis_job(
    job: AnalysisJobMessage,
    storage: S3Storage,
    publish: Publisher,
    model: AnalysisModel | None = None,
) -> None:
    """Save the result before reporting completion and propagate retryable failures."""
    result_key = f"results/{job.job_id}.json"
    result = _read_saved_result(storage, result_key, job.job_id)
    saved_payload = result.model_dump(mode="json", exclude_none=True) if result is not None else None
    if result is None:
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

    clips = _attach_audio_playback(result) if job.source_type == SourceType.MEDIA else []
    if clips and not job.audio_key:
        publish(
            QUEUE_JOB_EVENTS,
            JobEventMessage(
                job_id=job.job_id, stage=JobStage.ANALYZING, status=JobStatus.FAILED,
                error="The prepared audio is missing. Quote clips cannot be created.",
            ),
        )
        return

    result.topics = group_topics(result.findings)
    payload = result.model_dump(mode="json", exclude_none=True)
    if payload != saved_payload:
        storage.put_json(result_key, payload)
    if clips:
        publish(
            QUEUE_JOB_EVENTS,
            JobEventMessage(job_id=job.job_id, stage=JobStage.CLIPPING_QUOTES, status=JobStatus.RUNNING),
        )
        publish(
            QUEUE_MEDIA_JOBS,
            MediaJobMessage(
                job_id=job.job_id, action="clip_quotes", media_key=job.audio_key,
                quote_clips=clips, result_key=result_key,
            ),
        )
        return

    publish(
        QUEUE_JOB_EVENTS,
        JobEventMessage(
            job_id=job.job_id, stage=JobStage.COMPLETED, status=JobStatus.FINISHED, data={"result_key": result_key},
        ),
    )

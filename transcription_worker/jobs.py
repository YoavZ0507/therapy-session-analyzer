"""Process a transcription job and report when its transcript is available."""

import logging
from collections.abc import Callable
from pathlib import Path
from tempfile import TemporaryDirectory
from typing import Annotated

from botocore.exceptions import ClientError
from pydantic import Field, TypeAdapter

from shared.s3 import S3Storage
from shared.schemas import QUEUE_JOB_EVENTS, JobEventMessage, JobStage, JobStatus, TranscribeJobMessage, Turn

from .transcriber import Transcriber

logger = logging.getLogger(__name__)
transcript_adapter = TypeAdapter(Annotated[list[Turn], Field(min_length=1)])
EventPublisher = Callable[[str, JobEventMessage], None]


def _validate_turns(payload: object) -> list[Turn]:
    turns = transcript_adapter.validate_python(payload)
    if len({turn.id for turn in turns}) != len(turns):
        raise ValueError("Transcript turn IDs must be unique.")
    return turns


def _has_saved_transcript(storage: S3Storage, transcript_key: str, job_id: str) -> bool:
    try:
        _validate_turns(storage.get_json(transcript_key))
    except ClientError as exc:
        if exc.response.get("Error", {}).get("Code") in {"NoSuchKey", "NotFound", "404"}:
            return False
        raise
    except ValueError:
        logger.warning("Ignoring invalid stored transcript for job %s", job_id)
        return False
    return True


def process_transcription_job(
    job: TranscribeJobMessage,
    storage: S3Storage,
    publish: EventPublisher,
    transcriber: Transcriber,
) -> None:
    """Save shared transcript turns before reporting that roles can be confirmed."""
    transcript_key = f"transcripts/{job.job_id}.json"
    if not _has_saved_transcript(storage, transcript_key, job.job_id):
        publish(
            QUEUE_JOB_EVENTS,
            JobEventMessage(job_id=job.job_id, stage=JobStage.TRANSCRIBING, status=JobStatus.RUNNING),
        )
        with TemporaryDirectory(prefix="transcription-worker-") as directory:
            audio_path = Path(directory) / "excerpt.wav"
            storage.download_file(job.audio_key, str(audio_path))
            payload = transcriber.transcribe(audio_path)
        try:
            turns = _validate_turns(payload)
        except ValueError:
            publish(
                QUEUE_JOB_EVENTS,
                JobEventMessage(
                    job_id=job.job_id, stage=JobStage.TRANSCRIBING, status=JobStatus.FAILED,
                    error="The transcriber did not produce a valid non-empty transcript with unique turn IDs.",
                ),
            )
            return
        storage.put_json(transcript_key, [turn.model_dump(mode="json") for turn in turns])

    publish(
        QUEUE_JOB_EVENTS,
        JobEventMessage(
            job_id=job.job_id, stage=JobStage.WAITING_ROLE_CONFIRMATION, status=JobStatus.WAITING,
            data={"transcript_key": transcript_key, "audio_key": job.audio_key},
        ),
    )

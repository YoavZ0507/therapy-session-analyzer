"""Prepare media artifacts and dispatch a transcription job."""

from collections.abc import Callable
from pathlib import Path
from tempfile import TemporaryDirectory

from pydantic import BaseModel

from shared.s3 import S3Storage
from shared.schemas import (
    QUEUE_JOB_EVENTS,
    QUEUE_TRANSCRIBE_JOBS,
    JobEventMessage,
    JobStage,
    JobStatus,
    MediaJobMessage,
    MediaKind,
    TranscribeJobMessage,
)

from .ffmpeg import FFmpeg, FFmpegError

Publisher = Callable[[str, BaseModel], None]


def process_media_job(
    job: MediaJobMessage,
    storage: S3Storage,
    publish: Publisher,
    ffmpeg: FFmpeg | None = None,
) -> None:
    if job.action != "prepare":
        raise ValueError(f"Unsupported media job action: {job.action}")
    if ffmpeg is None:
        ffmpeg = FFmpeg()

    publish(
        QUEUE_JOB_EVENTS,
        JobEventMessage(job_id=job.job_id, stage=JobStage.PROCESSING_MEDIA, status=JobStatus.RUNNING),
    )
    audio_key = f"audio/{job.job_id}.wav"
    excerpt_key = job.media_key
    with TemporaryDirectory(prefix="media-worker-") as directory:
        workspace = Path(directory)
        source = workspace / "source"
        storage.download_file(job.media_key, str(source))
        excerpt = source
        try:
            if job.media_kind == MediaKind.FULL:
                excerpt = ffmpeg.cut_excerpt(
                    source, workspace / "excerpt.mp4", start_seconds=job.start_seconds,
                    duration_seconds=job.duration_seconds,
                )
                audio = ffmpeg.extract_audio(excerpt, workspace / "excerpt.wav", media_kind=MediaKind.CLIP)
            else:
                audio = ffmpeg.extract_audio(
                    excerpt, workspace / "excerpt.wav", media_kind=job.media_kind,
                    start_seconds=job.start_seconds, duration_seconds=job.duration_seconds,
                )
        except (FFmpegError, ValueError) as exc:
            publish(
                QUEUE_JOB_EVENTS,
                JobEventMessage(
                    job_id=job.job_id, stage=JobStage.PROCESSING_MEDIA, status=JobStatus.FAILED, error=str(exc),
                ),
            )
            return

        if job.media_kind == MediaKind.FULL:
            excerpt_key = f"media/{job.job_id}/excerpt.mp4"
            storage.upload_file(str(excerpt), excerpt_key)
        storage.upload_file(str(audio), audio_key)

    publish(QUEUE_TRANSCRIBE_JOBS, TranscribeJobMessage(job_id=job.job_id, audio_key=audio_key))
    publish(
        QUEUE_JOB_EVENTS,
        JobEventMessage(
            job_id=job.job_id, stage=JobStage.QUEUED_TRANSCRIPTION, status=JobStatus.WAITING,
            data={"audio_key": audio_key, "excerpt_media_key": excerpt_key},
        ),
    )

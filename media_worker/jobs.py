"""Prepare media artifacts and cut clips for verified quotes."""

from collections.abc import Callable
from math import isfinite
from pathlib import Path
from tempfile import TemporaryDirectory
from urllib.parse import quote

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
) -> dict[str, str] | None:
    if ffmpeg is None:
        ffmpeg = FFmpeg()
    if job.action == "clip_quotes":
        return _clip_quotes(job, storage, ffmpeg)
    if job.action != "prepare":
        raise ValueError(f"Unsupported media job action: {job.action}")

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
    return None


def _clip_quotes(job: MediaJobMessage, storage: S3Storage, ffmpeg: FFmpeg) -> dict[str, str]:
    quote_ids = set()
    for clip in job.quote_clips:
        if not clip.quote_id.strip():
            raise ValueError("Each quote clip requires a non-blank quote_id.")
        if clip.quote_id in quote_ids:
            raise ValueError("Quote IDs must be unique within a clipping job.")
        quote_ids.add(clip.quote_id)
        if not (isfinite(clip.start_time) and isfinite(clip.end_time) and 0 <= clip.start_time < clip.end_time):
            raise ValueError("Quote clips require finite times with 0 <= start_time < end_time.")
    if not quote_ids:
        return {}

    with TemporaryDirectory(prefix="media-quotes-") as directory:
        workspace = Path(directory)
        source = workspace / "excerpt.wav"
        storage.download_file(job.media_key, str(source))
        output_files = {}
        for index, clip in enumerate(job.quote_clips):
            output_files[clip.quote_id] = ffmpeg.extract_audio(
                source, workspace / f"quote-{index}.wav", media_kind=MediaKind.FULL,
                start_seconds=clip.start_time, duration_seconds=clip.end_time - clip.start_time,
            )

        output_keys = {}
        for quote_id, output_file in output_files.items():
            key = f"quotes/{job.job_id}/{quote(quote_id, safe='')}.wav"
            storage.upload_file(str(output_file), key)
            output_keys[quote_id] = key
        return output_keys

"""Test a media preparation job with fake storage, FFmpeg, and publication."""

import subprocess
from pathlib import Path
from unittest.mock import Mock

import pytest

from media_worker.ffmpeg import FFmpeg
from media_worker.jobs import process_media_job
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

SOURCE_KEY = "raw/job-1/media"
AUDIO_KEY = "audio/job-1.wav"
EXCERPT_KEY = "media/job-1/excerpt.mp4"


@pytest.fixture
def media_storage():
    objects = {SOURCE_KEY: b"uploaded media"}
    storage = Mock(spec=S3Storage)

    def download(key, local_path):
        Path(local_path).write_bytes(objects[key])

    def upload(local_path, key):
        objects[key] = Path(local_path).read_bytes()

    storage.download_file.side_effect = download
    storage.upload_file.side_effect = upload
    return storage, objects


@pytest.mark.parametrize("kind", [MediaKind.FULL, MediaKind.CLIP])
def test_prepare_stores_audio_before_dispatch_and_preserves_precut_media(media_storage, kind):
    storage, objects = media_storage
    commands = []
    published = []

    def run(command, **_kwargs):
        source = Path(command[command.index("-i") + 1])
        destination = Path(command[-1])
        content = source.read_bytes()
        if destination.suffix == ".mp4":
            assert content == b"uploaded media"
            destination.write_bytes(b"prepared excerpt")
        else:
            destination.write_bytes(b"audio from " + content)
        commands.append(command)
        return subprocess.CompletedProcess(command, 0, stdout="", stderr="")

    def publish(queue, message):
        if queue == QUEUE_TRANSCRIBE_JOBS:
            assert message.audio_key in objects
        if isinstance(message, JobEventMessage) and message.stage == JobStage.QUEUED_TRANSCRIPTION:
            assert published[-1][0] == QUEUE_TRANSCRIBE_JOBS
        published.append((queue, message))

    start, duration = (120.5, 25.25) if kind == MediaKind.FULL else (0, None)
    job = MediaJobMessage(
        job_id="job-1", media_key=SOURCE_KEY, media_kind=kind, start_seconds=start, duration_seconds=duration,
    )

    process_media_job(job, storage, publish, FFmpeg(run=run))

    storage.download_file.assert_called_once()
    downloaded_key, downloaded_path = storage.download_file.call_args.args
    assert downloaded_key == SOURCE_KEY
    assert not Path(downloaded_path).exists()
    if kind == MediaKind.FULL:
        excerpt_command, audio_command = commands
        assert excerpt_command[8:12] == ["-ss", "120.5", "-t", "25.25"]
        assert audio_command[audio_command.index("-i") + 1] == excerpt_command[-1]
        assert objects[EXCERPT_KEY] == b"prepared excerpt"
        assert objects[AUDIO_KEY] == b"audio from prepared excerpt"
        excerpt_key = EXCERPT_KEY
    else:
        audio_command, = commands
        assert audio_command[audio_command.index("-i") + 1] == downloaded_path
        assert set(objects) == {SOURCE_KEY, AUDIO_KEY}
        assert objects[AUDIO_KEY] == b"audio from uploaded media"
        excerpt_key = SOURCE_KEY
    assert "-ss" not in audio_command and "-t" not in audio_command
    assert published == [
        (
            QUEUE_JOB_EVENTS,
            JobEventMessage(job_id=job.job_id, stage=JobStage.PROCESSING_MEDIA, status=JobStatus.RUNNING),
        ),
        (QUEUE_TRANSCRIBE_JOBS, TranscribeJobMessage(job_id=job.job_id, audio_key=AUDIO_KEY)),
        (
            QUEUE_JOB_EVENTS,
            JobEventMessage(
                job_id=job.job_id, stage=JobStage.QUEUED_TRANSCRIPTION, status=JobStatus.WAITING,
                data={"audio_key": AUDIO_KEY, "excerpt_media_key": excerpt_key},
            ),
        ),
    ]


def test_ffmpeg_failure_reports_failed_without_dispatching_transcription(media_storage):
    storage, _ = media_storage
    publish = Mock()
    run = Mock(side_effect=subprocess.CalledProcessError(1, ["ffmpeg"]))
    job = MediaJobMessage(job_id="job-1", media_key=SOURCE_KEY)

    process_media_job(job, storage, publish, FFmpeg(run=run))

    storage.upload_file.assert_not_called()
    started, failed = publish.call_args_list
    assert started.args[1].status == JobStatus.RUNNING
    assert failed.args == (
        QUEUE_JOB_EVENTS,
        JobEventMessage(
            job_id=job.job_id, stage=JobStage.PROCESSING_MEDIA, status=JobStatus.FAILED,
            error="FFmpeg could not extract audio.",
        ),
    )


@pytest.mark.parametrize("failing_operation", ["download", "upload", "dispatch"])
def test_storage_or_dispatch_failure_never_reports_queued_transcription(media_storage, failing_operation):
    storage, objects = media_storage
    publish = Mock()

    def extract_audio(command, **_kwargs):
        Path(command[-1]).write_bytes(b"audio")
        return subprocess.CompletedProcess(command, 0, stdout="", stderr="")

    error = ConnectionError("Service unavailable")
    if failing_operation == "download":
        storage.download_file.side_effect = error
    elif failing_operation == "upload":
        storage.upload_file.side_effect = error
    else:
        publish.side_effect = [None, error]
    job = MediaJobMessage(job_id="job-1", media_key=SOURCE_KEY)

    with pytest.raises(ConnectionError, match="Service unavailable"):
        process_media_job(job, storage, publish, FFmpeg(run=Mock(side_effect=extract_audio)))

    if failing_operation == "dispatch":
        assert publish.call_count == 2
        assert publish.call_args.args[0] == QUEUE_TRANSCRIBE_JOBS
        assert AUDIO_KEY in objects
    else:
        publish.assert_called_once()
        assert publish.call_args.args[1].stage == JobStage.PROCESSING_MEDIA
        assert AUDIO_KEY not in objects

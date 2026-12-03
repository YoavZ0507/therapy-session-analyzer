"""Test media preparation and quote clipping with fake external dependencies."""

import subprocess
from pathlib import Path
from unittest.mock import Mock

import pytest

from media_worker.ffmpeg import FFmpeg, FFmpegError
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
    QuoteClipRequest,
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


def test_clip_quotes_downloads_audio_once_and_stores_each_output(media_storage):
    storage, objects = media_storage
    objects[AUDIO_KEY] = b"prepared audio"
    publish = Mock()
    commands = []

    def extract(command, **_kwargs):
        source = Path(command[command.index("-i") + 1])
        assert source.read_bytes() == b"prepared audio"
        commands.append(command)
        Path(command[-1]).write_bytes(f"cut {len(commands)}".encode())
        return subprocess.CompletedProcess(command, 0, stdout="", stderr="")

    job = MediaJobMessage(
        job_id="job-1", media_key=AUDIO_KEY, action="clip_quotes",
        quote_clips=[
            QuoteClipRequest(quote_id="q1", start_time=15.5, end_time=19.75),
            QuoteClipRequest(quote_id="q2/part", start_time=0, end_time=2),
        ],
    )

    keys = process_media_job(job, storage, publish, FFmpeg(run=extract))

    assert keys == {"q1": "quotes/job-1/q1.wav", "q2/part": "quotes/job-1/q2%2Fpart.wav"}
    assert objects[keys["q1"]] == b"cut 1"
    assert objects[keys["q2/part"]] == b"cut 2"
    storage.download_file.assert_called_once()
    assert storage.download_file.call_args.args[0] == AUDIO_KEY
    assert [command[8:12] for command in commands] == [
        ["-ss", "15.5", "-t", "4.25"], ["-ss", "0.0", "-t", "2.0"],
    ]
    assert commands[0][7] == commands[1][7]
    publish.assert_not_called()


@pytest.mark.parametrize(
    ("quote_clips", "error"),
    [
        ([QuoteClipRequest(quote_id="q1", start_time=10, end_time=5)], "finite times"),
        ([QuoteClipRequest(quote_id="q1", start_time=5, end_time=5)], "finite times"),
        ([QuoteClipRequest(quote_id="q1", start_time=1, end_time=float("inf"))], "finite times"),
        ([QuoteClipRequest(quote_id=" ", start_time=0, end_time=1)], "non-blank quote_id"),
        (
            [
                QuoteClipRequest(quote_id="q1", start_time=0, end_time=1),
                QuoteClipRequest(quote_id="q1", start_time=2, end_time=3),
            ],
            "unique",
        ),
    ],
    ids=["inverted", "empty-range", "infinite", "blank-id", "duplicate-id"],
)
def test_invalid_quote_request_fails_before_download_or_ffmpeg(media_storage, quote_clips, error):
    storage, _ = media_storage
    publish = Mock()
    run = Mock()
    job = MediaJobMessage(job_id="job-1", action="clip_quotes", media_key=AUDIO_KEY, quote_clips=quote_clips)

    with pytest.raises(ValueError, match=error):
        process_media_job(job, storage, publish, FFmpeg(run=run))

    assert storage.mock_calls == []
    run.assert_not_called()
    publish.assert_not_called()


def test_ffmpeg_failure_in_quote_batch_leaves_no_clips_uploaded(media_storage):
    storage, objects = media_storage
    objects[AUDIO_KEY] = b"prepared audio"
    publish = Mock()

    def simulate_cut(command, **_kwargs):
        if runner.call_count == 1:
            Path(command[-1]).write_bytes(b"first cut")
        return subprocess.CompletedProcess(command, 0, stdout="", stderr="")

    runner = Mock(side_effect=simulate_cut)
    job = MediaJobMessage(
        job_id="job-1", action="clip_quotes", media_key=AUDIO_KEY,
        quote_clips=[
            QuoteClipRequest(quote_id="q1", start_time=1, end_time=2),
            QuoteClipRequest(quote_id="q2", start_time=3, end_time=4),
        ],
    )

    with pytest.raises(FFmpegError, match="did not produce"):
        process_media_job(job, storage, publish, FFmpeg(run=runner))

    assert runner.call_count == 2
    storage.upload_file.assert_not_called()
    publish.assert_not_called()


def test_empty_quote_job_returns_empty_mapping_without_external_calls(media_storage):
    storage, _ = media_storage
    publish = Mock()
    run = Mock()
    job = MediaJobMessage(job_id="job-1", action="clip_quotes", media_key=AUDIO_KEY)

    assert process_media_job(job, storage, publish, FFmpeg(run=run)) == {}
    assert storage.mock_calls == []
    publish.assert_not_called()
    run.assert_not_called()

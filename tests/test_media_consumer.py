"""Verify media queue delivery and API dispatch without external services."""

import json
from datetime import datetime, timezone
import subprocess
from pathlib import Path
from queue import Empty, Queue
from types import SimpleNamespace
from unittest.mock import MagicMock, Mock, call

import pika
import pytest
from botocore.exceptions import ClientError
from fastapi.testclient import TestClient
from opentelemetry.trace import get_current_span

from analysis_worker import __main__ as analysis_worker
from analysis_worker.llm import MockAnalysisModel
from media_worker import __main__ as worker
from media_worker.ffmpeg import FFmpeg, FFmpegError
from session_api import events_consumer
from session_api.db import apply_job_event
from session_api.main import create_app
from shared import mq, s3
from shared.s3 import S3Storage
from shared.schemas import (
    QUEUE_ANALYSIS_JOBS,
    QUEUE_JOB_EVENTS,
    QUEUE_MEDIA_JOBS,
    QUEUE_TRANSCRIBE_JOBS,
    JobEventMessage,
    JobStage,
    JobStatus,
    MediaJobMessage,
    QuoteClipRequest,
    TranscribeJobMessage,
)

JOB = MediaJobMessage(job_id="job-1", media_key="raw/job-1/media")


@pytest.fixture
def media_broker(monkeypatch):
    connection = MagicMock()
    consumer = connection.__enter__.return_value.channel.return_value
    publisher = connection.channel.return_value
    monkeypatch.setattr(mq, "connect_with_retry", lambda: connection)
    monkeypatch.setattr(worker, "load_dotenv", Mock())
    return consumer, publisher


def deliver(consumer, tag, body, headers=None, *, expected_queue=QUEUE_MEDIA_JOBS):
    registration = consumer.basic_consume.call_args.kwargs
    assert registration["queue"] == expected_queue
    assert registration["auto_ack"] is False
    registration["on_message_callback"](
        consumer, SimpleNamespace(delivery_tag=tag), pika.BasicProperties(headers=headers), body,
    )


def test_api_media_submission_reaches_transcription_through_the_media_consumer(tmp_path, monkeypatch, media_broker):
    consumer, publisher = media_broker
    api_connection = MagicMock()
    api_channel = api_connection.__enter__.return_value.channel.return_value
    monkeypatch.setattr(events_consumer.pika, "BlockingConnection", lambda _parameters: api_connection)
    event_deliveries, event_acks, media_deliveries = Queue(), Queue(), Queue()
    published = []
    objects = {}

    def publish(*, routing_key, body, properties, mandatory, **_kwargs):
        assert mandatory
        published.append((routing_key, body))
        if routing_key == QUEUE_MEDIA_JOBS:
            media_deliveries.put(body)
        elif routing_key == QUEUE_JOB_EVENTS:
            event_deliveries.put((len(published), body, properties))
        else:
            assert routing_key == QUEUE_TRANSCRIBE_JOBS
            consumer.basic_ack.assert_not_called()
            message = TranscribeJobMessage.model_validate_json(body)
            assert objects[message.audio_key] == b"simulated WAV"

    def consume_events(*_args, **_kwargs):
        while True:
            try:
                tag, body, properties = event_deliveries.get(timeout=0.01)
            except Empty:
                yield None, None, None
            else:
                yield SimpleNamespace(delivery_tag=tag), properties, body

    publisher.basic_publish.side_effect = publish
    consumer.start_consuming.side_effect = lambda: deliver(consumer, 1, media_deliveries.get_nowait())
    api_channel.consume.side_effect = consume_events
    api_channel.basic_ack.side_effect = lambda *, delivery_tag: event_acks.put(delivery_tag)
    s3_client = Mock()

    def upload_fileobj(file, _bucket, key):
        objects[key] = file.read()

    def download_file(_bucket, key, filename):
        Path(filename).write_bytes(objects[key])

    def upload_file(filename, _bucket, key):
        objects[key] = Path(filename).read_bytes()

    def run_ffmpeg(command, **_kwargs):
        source = Path(command[command.index("-i") + 1])
        assert source.read_bytes() == b"uploaded clip"
        Path(command[-1]).write_bytes(b"simulated WAV")
        return subprocess.CompletedProcess(command, 0, stdout="", stderr="")

    s3_client.upload_fileobj.side_effect = upload_fileobj
    s3_client.download_file.side_effect = download_file
    s3_client.upload_file.side_effect = upload_file
    monkeypatch.setattr(s3.boto3, "client", lambda *_args, **_kwargs: s3_client)
    monkeypatch.setattr(worker, "FFmpeg", lambda: FFmpeg(run=run_ffmpeg))
    headers = {"Authorization": "Bearer test-reviewer-token"}
    manifest = [{"title": "Clip", "source_type": "media", "media_kind": "clip", "file_field": "clip"}]

    with TestClient(create_app(tmp_path / "jobs.sqlite", owner_tokens={"reviewer": "test-reviewer-token"})) as client:
        submission = client.post(
            "/sessions", headers=headers,
            files=[("sessions", (None, json.dumps(manifest))), ("clip", ("clip.mp4", b"uploaded clip", "video/mp4"))],
        )
        assert submission.status_code == 202
        job_id = submission.json()[0]["job_id"]
        worker.main()
        assert [event_acks.get(timeout=2) for _ in range(2)] == [2, 4]
        status = client.get(f"/sessions/{job_id}", headers=headers)

    assert status.status_code == 200
    assert (status.json()["stage"], status.json()["status"]) == ("queued_transcription", "waiting")
    assert [queue for queue, _ in published] == [
        QUEUE_MEDIA_JOBS, QUEUE_JOB_EVENTS, QUEUE_TRANSCRIBE_JOBS, QUEUE_JOB_EVENTS,
    ]
    assert TranscribeJobMessage.model_validate_json(published[2][1]) == TranscribeJobMessage(
        job_id=job_id, audio_key=f"audio/{job_id}.wav",
    )
    consumer.basic_ack.assert_called_once_with(delivery_tag=1)


def test_media_analysis_waits_for_quote_clips_and_serves_them_only_to_the_owner(tmp_path, monkeypatch, media_broker):
    consumer, publisher = media_broker
    db_path = tmp_path / "jobs.sqlite"
    model = Mock(wraps=MockAnalysisModel())
    deliveries = {queue: Queue() for queue in (QUEUE_MEDIA_JOBS, QUEUE_ANALYSIS_JOBS, QUEUE_TRANSCRIBE_JOBS)}
    objects = {}
    storage = Mock(spec=S3Storage)
    storage.upload_fileobj.side_effect = lambda file, key: objects.__setitem__(key, file.read())
    storage.download_file.side_effect = lambda key, path: Path(path).write_bytes(objects[key])
    storage.upload_file.side_effect = lambda path, key: objects.__setitem__(key, Path(path).read_bytes())
    storage.put_json.side_effect = lambda key, payload: objects.__setitem__(key, json.dumps(payload).encode())
    storage.get_bytes.side_effect = objects.__getitem__

    def get_json(key):
        if key not in objects:
            raise ClientError({"Error": {"Code": "NoSuchKey"}}, "GetObject")
        return json.loads(objects[key])

    def run_ffmpeg(command, **_kwargs):
        source = Path(command[command.index("-i") + 1])
        if "-ss" in command:
            assert source.read_bytes() == b"excerpt WAV"
            assert command[command.index("-ss") + 1] == "15.0"
            assert command[command.index("-t") + 1] == "4.0"
            Path(command[-1]).write_bytes(b"quote WAV")
        else:
            assert source.read_bytes() == b"uploaded clip"
            Path(command[-1]).write_bytes(b"excerpt WAV")
        return subprocess.CompletedProcess(command, 0, stdout="", stderr="")

    def publish(*, routing_key, body, properties, mandatory, **_kwargs):
        assert mandatory
        if routing_key == QUEUE_JOB_EVENTS:
            event = JobEventMessage.model_validate_json(body)
            if event.stage == JobStage.COMPLETED:
                assert all(key in objects for key in event.data["quote_clips"].values())
            apply_job_event(db_path, event)
        else:
            deliveries[routing_key].put((body, properties.headers))

    def run_worker(entrypoint, queue, tag):
        body, retry_headers = deliveries[queue].get_nowait()
        consumer.start_consuming.side_effect = lambda: deliver(
            consumer, tag, body, retry_headers, expected_queue=queue,
        )
        entrypoint()

    storage.get_json.side_effect = get_json
    publisher.basic_publish.side_effect = publish
    monkeypatch.setattr(worker, "S3Storage", lambda: storage)
    monkeypatch.setattr(worker, "FFmpeg", lambda: FFmpeg(run=run_ffmpeg))
    monkeypatch.setattr(analysis_worker, "load_dotenv", Mock())
    monkeypatch.setattr(analysis_worker, "S3Storage", lambda: storage)
    monkeypatch.setattr(analysis_worker, "create_analysis_model", lambda: model)

    headers = {"Authorization": "Bearer test-reviewer-token"}
    manifest = [{"title": "Clip", "source_type": "media", "media_kind": "clip", "file_field": "clip"}]
    app = create_app(
        db_path, storage_factory=lambda: storage, event_consumer=None,
        owner_tokens={"reviewer": "test-reviewer-token", "other": "test-other-token"},
        clip_signing_key="local-clip-signing-key-for-tests-only",
    )
    with TestClient(app) as client:
        submission = client.post(
            "/sessions", headers=headers,
            files=[("sessions", (None, json.dumps(manifest))), ("clip", ("clip.mp4", b"uploaded clip", "video/mp4"))],
        )
        assert submission.status_code == 202
        job_id = submission.json()[0]["job_id"]
        session_url = f"/sessions/{job_id}"
        run_worker(worker.main, QUEUE_MEDIA_JOBS, 1)
        transcription_body, _ = deliveries[QUEUE_TRANSCRIBE_JOBS].get_nowait()
        transcription = TranscribeJobMessage.model_validate_json(transcription_body)
        assert transcription.job_id == job_id

        transcript_key = f"transcripts/{job_id}.json"
        storage.put_json(
            transcript_key,
            [{"id": "t1", "speaker": "Speaker 0", "text": "Work was difficult.", "start_time": 15, "end_time": 19}],
        )
        mq.publish_message(
            QUEUE_JOB_EVENTS,
            JobEventMessage(
                job_id=job_id, stage=JobStage.WAITING_ROLE_CONFIRMATION, status=JobStatus.WAITING,
                data={"transcript_key": transcript_key, "audio_key": transcription.audio_key},
            ),
            confirm_delivery=True,
        )
        roles = client.post(f"{session_url}/roles", headers=headers, json={"role_map": {"Speaker 0": "client"}})
        assert roles.status_code == 202
        run_worker(analysis_worker.main, QUEUE_ANALYSIS_JOBS, 2)
        assert client.get(session_url, headers=headers).json()["stage"] == "clipping_quotes"
        assert client.get(f"{session_url}/result", headers=headers).status_code == 409
        assert client.get(f"{session_url}/quotes/quote-1", headers=headers).status_code == 409
        assert client.post(f"{session_url}/quotes/quote-1/link", headers=headers).status_code == 409

        run_worker(worker.main, QUEUE_MEDIA_JOBS, 3)
        result = client.get(f"{session_url}/result", headers=headers)
        assert result.status_code == 200
        assert client.get(session_url, headers=headers).json()["status"] == "finished"
        playback = result.json()["findings"][0]["evidence"][0]["playback"]
        assert playback == {"type": "audio_clip", "url": f"{session_url}/quotes/quote-1"}
        clip = client.get(playback["url"], headers=headers)
        assert clip.status_code == 200 and clip.headers["content-type"] == "audio/wav"
        assert clip.content == b"quote WAV"
        assert client.get(playback["url"], headers={"Authorization": "Bearer test-other-token"}).status_code == 404
        assert client.get(f"{session_url}/quotes/unknown", headers=headers).status_code == 404

        link_path = f"{playback['url']}/link"
        assert client.post(link_path).status_code == 401
        assert client.post(link_path, headers={"Authorization": "Bearer test-other-token"}).status_code == 404
        assert client.post(f"{session_url}/quotes/unknown/link", headers=headers).status_code == 404
        clock = Mock(return_value=1_800_000_000)
        monkeypatch.setattr("session_api.clip_links.time", clock)
        issued = client.post(link_path, headers=headers)
        assert issued.status_code == 200
        assert issued.headers["cache-control"] == "private, no-store"
        link = issued.json()
        assert datetime.fromisoformat(link["expires_at"]) == datetime.fromtimestamp(1_800_000_300, timezone.utc)

        clock.return_value += 299
        played = client.get(link["url"])
        assert (played.status_code, played.content, played.headers["content-type"]) == (200, clip.content, "audio/wav")
        reads = storage.get_bytes.call_count
        assert client.get(link["url"].replace("quote-1", "different-quote")).status_code == 403
        assert client.get(link["url"].replace(job_id, "different-job")).status_code == 403
        assert client.get(link["url"] + "a").status_code == 403
        assert client.get(f"{playback['url']}/play").status_code == 403
        clock.return_value += 1
        assert client.get(link["url"]).status_code == 403
        assert storage.get_bytes.call_count == reads

    assert consumer.basic_ack.call_args_list == [call(delivery_tag=tag) for tag in (1, 2, 3)]
    model.propose.assert_called_once()


def test_consumer_rejects_malformed_and_incomplete_quote_clip_deliveries(monkeypatch, media_broker):
    consumer, publisher = media_broker
    handler = Mock()
    monkeypatch.setattr(worker, "process_media_job", handler)
    monkeypatch.setattr(worker, "S3Storage", Mock())

    def consume():
        deliver(consumer, 1, b'{"job_id": "missing-fields"}')
        quote_job = JOB.model_copy(update={
            "action": "clip_quotes",
            "quote_clips": [QuoteClipRequest(quote_id="q1", start_time=2, end_time=4)],
        })
        deliver(consumer, 2, quote_job.model_dump_json().encode())

    consumer.start_consuming.side_effect = consume
    worker.main()

    assert consumer.basic_reject.call_args_list == [
        call(delivery_tag=1, requeue=False), call(delivery_tag=2, requeue=False),
    ]
    consumer.basic_ack.assert_not_called()
    handler.assert_not_called()
    publisher.basic_publish.assert_not_called()


def test_invalid_quote_audio_reports_clipping_failure_instead_of_completion(monkeypatch, media_broker):
    consumer, publisher = media_broker
    monkeypatch.setattr(worker, "S3Storage", Mock())
    monkeypatch.setattr(worker, "process_media_job", Mock(side_effect=FFmpegError("FFmpeg could not extract audio.")))
    clip_job = JOB.model_copy(update={
        "action": "clip_quotes",
        "result_key": "results/job-1.json",
        "quote_clips": [QuoteClipRequest(quote_id="q1", start_time=2, end_time=4)],
    })
    consumer.start_consuming.side_effect = lambda: deliver(consumer, 1, clip_job.model_dump_json().encode())

    worker.main()

    publisher.basic_publish.assert_called_once()
    event = JobEventMessage.model_validate_json(publisher.basic_publish.call_args.kwargs["body"])
    assert (event.stage, event.status, event.error) == (
        JobStage.CLIPPING_QUOTES, JobStatus.FAILED, "FFmpeg could not extract audio.",
    )
    consumer.basic_ack.assert_called_once_with(delivery_tag=1)


@pytest.mark.parametrize(
    ("traceparent", "propagates"),
    [
        (None, False), (42, False), ("invalid", False),
        ("00-0123456789abcdef0123456789abcdef-1234567890abcdef-01", True),
    ],
)
def test_media_consumer_retries_storage_failure_and_reports_exhaustion(
    monkeypatch, media_broker, traceparent, propagates,
):
    consumer, publisher = media_broker
    error = ClientError({"Error": {"Code": "ServiceUnavailable"}}, "PutObject")
    handler = Mock(side_effect=error)
    monkeypatch.setattr(worker, "process_media_job", handler)
    monkeypatch.setattr(worker, "S3Storage", Mock())

    def consume():
        deliver(consumer, 1, JOB.model_dump_json().encode(), {"traceparent": traceparent})
        for tag in (2, 3):
            retry = publisher.basic_publish.call_args.kwargs
            assert retry["routing_key"] == QUEUE_MEDIA_JOBS and retry["mandatory"]
            expected = {"x-retries": tag - 1}
            if propagates:
                expected["traceparent"] = traceparent
            assert retry["properties"].headers == expected
            deliver(consumer, tag, retry["body"], retry["properties"].headers)

    consumer.start_consuming.side_effect = consume
    worker.main()

    assert handler.call_count == 3
    assert not get_current_span().get_span_context().is_valid
    failed = publisher.basic_publish.call_args.kwargs
    assert failed["routing_key"] == QUEUE_JOB_EVENTS and failed["mandatory"]
    assert failed["properties"].headers == ({"traceparent": traceparent} if propagates else {})
    assert JobEventMessage.model_validate_json(failed["body"]) == JobEventMessage(
        job_id=JOB.job_id, stage=JobStage.PROCESSING_MEDIA, status=JobStatus.FAILED,
        error="Media storage failed after 3 attempts.",
    )
    assert consumer.basic_ack.call_args_list == [call(delivery_tag=tag) for tag in (1, 2, 3)]


def test_unconfirmed_dispatch_at_attempt_limit_leaves_the_original_message_unacknowledged(monkeypatch, media_broker):
    consumer, publisher = media_broker
    monkeypatch.setattr(worker, "S3Storage", Mock())

    def prepare(job, *, storage, publish, ffmpeg):
        publish(QUEUE_TRANSCRIBE_JOBS, TranscribeJobMessage(job_id=job.job_id, audio_key="audio/job-1.wav"))

    monkeypatch.setattr(worker, "process_media_job", prepare)
    publisher.basic_publish.side_effect = ConnectionError("No broker confirmation")
    consumer.start_consuming.side_effect = lambda: deliver(
        consumer, 1, JOB.model_dump_json().encode(), {"x-retries": 2},
    )

    with pytest.raises(worker.MediaPublicationError):
        worker.main()

    publisher.basic_publish.assert_called_once()
    assert publisher.basic_publish.call_args.kwargs["routing_key"] == QUEUE_TRANSCRIBE_JOBS
    consumer.basic_ack.assert_not_called()

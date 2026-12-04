"""Test transcription job handling with local storage and publication doubles."""

import json
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import MagicMock, Mock, call

import pika
import pytest
from botocore.exceptions import ClientError
from fastapi.testclient import TestClient

from session_api.db import apply_job_event
from session_api.main import create_app
from shared import mq
from shared.s3 import S3Storage
from shared.schemas import (
    QUEUE_ANALYSIS_JOBS,
    QUEUE_JOB_EVENTS,
    QUEUE_MEDIA_JOBS,
    QUEUE_TRANSCRIBE_JOBS,
    JobEventMessage,
    JobStage,
    JobStatus,
    TranscribeJobMessage,
)
from transcription_worker import __main__ as worker
from transcription_worker.jobs import process_transcription_job
from transcription_worker.transcriber import MockTranscriber, TranscriptionProviderError

JOB = TranscribeJobMessage(job_id="job-1", audio_key="audio/job-1.wav")
TRANSCRIPT_KEY = "transcripts/job-1.json"


@pytest.fixture
def storage_with_audio():
    objects = {JOB.audio_key: b"mock prepared audio"}
    storage = Mock(spec=S3Storage)

    def read_json(key):
        if key not in objects:
            raise ClientError({"Error": {"Code": "NoSuchKey"}}, "GetObject")
        return json.loads(objects[key])

    storage.download_file.side_effect = lambda key, path: Path(path).write_bytes(objects[key])
    storage.get_json.side_effect = read_json
    storage.put_json.side_effect = lambda key, payload: objects.__setitem__(key, json.dumps(payload).encode())
    return storage, objects


def test_saved_mock_transcript_becomes_available_and_queues_analysis_after_roles(tmp_path, storage_with_audio):
    storage, objects = storage_with_audio
    db_path = tmp_path / "jobs.sqlite"
    app_publish = Mock()
    app = create_app(
        db_path, storage_factory=lambda: storage, publish=app_publish,
        event_consumer=None, owner_tokens={"reviewer": "test-reviewer-token"},
    )
    headers = {"Authorization": "Bearer test-reviewer-token"}
    manifest = [{"title": "Clip", "source_type": "media", "media_kind": "clip", "file_field": "clip"}]
    events = []
    transcriber = Mock(spec=MockTranscriber)

    def transcribe(path):
        assert path.read_bytes() == b"mock prepared audio"
        return MockTranscriber().transcribe(path)

    def publish(queue, event):
        assert queue == QUEUE_JOB_EVENTS
        if event.stage == JobStage.WAITING_ROLE_CONFIRMATION:
            assert event.data["transcript_key"] in objects
        events.append(event)
        apply_job_event(db_path, event)

    transcriber.transcribe.side_effect = transcribe
    with TestClient(app) as client:
        submitted = client.post(
            "/sessions", headers=headers,
            files=[("sessions", (None, json.dumps(manifest))), ("clip", ("clip.mp4", b"clip", "video/mp4"))],
        )
        assert submitted.status_code == 202
        job_id = submitted.json()[0]["job_id"]
        job = TranscribeJobMessage(job_id=job_id, audio_key=JOB.audio_key)
        process_transcription_job(job, storage, publish, transcriber)

        session_url = f"/sessions/{job_id}"
        status = client.get(session_url, headers=headers)
        assert status.json()["stage"] == "waiting_role_confirmation"
        transcript = client.get(f"{session_url}/transcript", headers=headers)
        assert transcript.status_code == 200
        key = f"transcripts/{job_id}.json"
        assert transcript.json() == json.loads(objects[key])
        assert transcript.json()[1]["text"] == "Work was hard."
        assert [entry.args[0] for entry in app_publish.call_args_list] == [QUEUE_MEDIA_JOBS]

        mapping = {"Speaker 0": "therapist", "Speaker 1": "client"}
        confirmation = client.post(f"{session_url}/roles", headers=headers, json={"role_map": mapping})
        assert confirmation.status_code == 202

    queue, analysis = app_publish.call_args.args
    assert queue == QUEUE_ANALYSIS_JOBS
    assert (analysis.job_id, analysis.transcript_key, analysis.audio_key, analysis.role_map) == (
        job_id, key, job.audio_key, mapping,
    )
    assert [(event.job_id, event.stage, event.status) for event in events] == [
        (job_id, JobStage.TRANSCRIBING, JobStatus.RUNNING),
        (job_id, JobStage.WAITING_ROLE_CONFIRMATION, JobStatus.WAITING),
    ]
    assert events[-1].data == {"transcript_key": key, "audio_key": job.audio_key}
    temp_path = transcriber.transcribe.call_args.args[0]
    assert not temp_path.exists()


def test_retry_after_event_publish_failure_reuses_the_saved_transcript(storage_with_audio):
    storage, objects = storage_with_audio
    transcriber = Mock(wraps=MockTranscriber())
    publish = Mock(side_effect=[None, ConnectionError("Broker unavailable"), None])

    with pytest.raises(ConnectionError, match="Broker unavailable"):
        process_transcription_job(JOB, storage, publish, transcriber)
    assert TRANSCRIPT_KEY in objects

    process_transcription_job(JOB, storage, publish, transcriber)

    transcriber.transcribe.assert_called_once()
    storage.download_file.assert_called_once()
    storage.put_json.assert_called_once()
    assert publish.call_count == 3
    assert publish.call_args_list[1] == publish.call_args_list[2]


def test_invalid_transcriber_output_reports_failure_without_storing_transcript(storage_with_audio):
    storage, objects = storage_with_audio
    transcriber = Mock()
    transcriber.transcribe.return_value = []
    publish = Mock()

    process_transcription_job(JOB, storage, publish, transcriber)

    assert TRANSCRIPT_KEY not in objects
    storage.put_json.assert_not_called()
    started, failed = publish.call_args_list
    assert started.args[1].status == JobStatus.RUNNING
    queue, event = failed.args
    assert queue == QUEUE_JOB_EVENTS
    assert (event.job_id, event.stage, event.status) == (JOB.job_id, JobStage.TRANSCRIBING, JobStatus.FAILED)
    assert event.error


def test_storage_write_failure_is_propagated_without_ready_event(storage_with_audio):
    storage, objects = storage_with_audio
    storage.put_json.side_effect = ConnectionError("Storage unavailable")
    publish = Mock()

    with pytest.raises(ConnectionError, match="Storage unavailable"):
        process_transcription_job(JOB, storage, publish, MockTranscriber())

    assert TRANSCRIPT_KEY not in objects
    publish.assert_called_once()
    assert publish.call_args.args[1].stage == JobStage.TRANSCRIBING


@pytest.fixture
def transcription_broker(monkeypatch, storage_with_audio):
    storage, objects = storage_with_audio
    connection = MagicMock()
    consumer = connection.__enter__.return_value.channel.return_value
    publisher = connection.channel.return_value
    transcriber = Mock(wraps=MockTranscriber())
    monkeypatch.setattr(mq, "connect_with_retry", lambda: connection)
    monkeypatch.setattr(worker, "load_dotenv", Mock())
    monkeypatch.setenv("USE_MOCK_DEEPGRAM", "true")
    monkeypatch.setattr(worker, "S3Storage", lambda: storage)
    monkeypatch.setattr(worker, "MockTranscriber", lambda: transcriber)
    return consumer, publisher, transcriber, storage, objects


def deliver(consumer, tag, body, headers=None):
    registration = consumer.basic_consume.call_args.kwargs
    assert registration["queue"] == QUEUE_TRANSCRIBE_JOBS
    assert registration["auto_ack"] is False
    registration["on_message_callback"](
        consumer, SimpleNamespace(delivery_tag=tag), pika.BasicProperties(headers=headers), body,
    )


def test_consumer_rejects_invalid_delivery_and_retries_unconfirmed_ready_event(transcription_broker):
    consumer, publisher, transcriber, storage, objects = transcription_broker
    events = []

    def publish(*, routing_key, body, mandatory, **_kwargs):
        assert mandatory
        if routing_key == QUEUE_JOB_EVENTS:
            event = JobEventMessage.model_validate_json(body)
            events.append(event)
            if event.stage == JobStage.WAITING_ROLE_CONFIRMATION:
                assert TRANSCRIPT_KEY in objects
                if len(events) == 2:
                    consumer.basic_ack.assert_not_called()
                    raise pika.exceptions.UnroutableError([])
                assert consumer.basic_ack.call_args_list == [call(delivery_tag=2)]
        else:
            assert routing_key == QUEUE_TRANSCRIBE_JOBS
            consumer.basic_ack.assert_not_called()

    def consume():
        deliver(consumer, 1, b'{"job_id": "no-audio-key"}')
        transcriber.transcribe.assert_not_called()
        deliver(consumer, 2, JOB.model_dump_json().encode())
        retry = publisher.basic_publish.call_args.kwargs
        assert retry["routing_key"] == QUEUE_TRANSCRIBE_JOBS
        assert retry["properties"].headers == {"x-retries": 1}
        deliver(consumer, 3, retry["body"], retry["properties"].headers)

    publisher.basic_publish.side_effect = publish
    consumer.start_consuming.side_effect = consume
    worker.main()

    assert [(event.job_id, event.stage) for event in events] == [
        (JOB.job_id, JobStage.TRANSCRIBING),
        (JOB.job_id, JobStage.WAITING_ROLE_CONFIRMATION),
        (JOB.job_id, JobStage.WAITING_ROLE_CONFIRMATION),
    ]
    assert events[-1].data == {"transcript_key": TRANSCRIPT_KEY, "audio_key": JOB.audio_key}
    storage.put_json.assert_called_once()
    transcriber.transcribe.assert_called_once()
    consumer.basic_reject.assert_called_once_with(delivery_tag=1, requeue=False)
    assert consumer.basic_ack.call_args_list == [call(delivery_tag=2), call(delivery_tag=3)]


def test_consumer_reports_terminal_storage_failure_after_three_attempts(transcription_broker):
    consumer, publisher, transcriber, storage, _ = transcription_broker
    storage.download_file.side_effect = ClientError({"Error": {"Code": "ServiceUnavailable"}}, "GetObject")

    def consume():
        deliver(consumer, 1, JOB.model_dump_json().encode())
        for tag in (2, 3):
            retry = publisher.basic_publish.call_args.kwargs
            assert retry["routing_key"] == QUEUE_TRANSCRIBE_JOBS and retry["mandatory"]
            assert retry["properties"].headers == {"x-retries": tag - 1}
            deliver(consumer, tag, retry["body"], retry["properties"].headers)

    consumer.start_consuming.side_effect = consume
    worker.main()

    assert storage.download_file.call_count == 3
    transcriber.transcribe.assert_not_called()
    terminal = publisher.basic_publish.call_args.kwargs
    assert terminal["routing_key"] == QUEUE_JOB_EVENTS and terminal["mandatory"]
    event = JobEventMessage.model_validate_json(terminal["body"])
    assert (event.job_id, event.stage, event.status, event.error) == (
        JOB.job_id, JobStage.TRANSCRIBING, JobStatus.FAILED, "Transcription storage failed after 3 attempts.",
    )
    assert consumer.basic_ack.call_args_list == [call(delivery_tag=tag) for tag in (1, 2, 3)]


def test_unconfirmed_ready_event_at_attempt_limit_leaves_delivery_unacknowledged(transcription_broker):
    consumer, publisher, transcriber, _, objects = transcription_broker
    publisher.basic_publish.side_effect = [None, pika.exceptions.UnroutableError([])]
    consumer.start_consuming.side_effect = lambda: deliver(
        consumer, 1, JOB.model_dump_json().encode(), {"x-retries": 2},
    )

    with pytest.raises(worker.TranscriptionPublicationError):
        worker.main()

    assert TRANSCRIPT_KEY in objects
    assert publisher.basic_publish.call_count == 2
    transcriber.transcribe.assert_called_once()
    consumer.basic_ack.assert_not_called()


def test_consumer_reports_provider_failure_at_attempt_limit(transcription_broker):
    consumer, publisher, transcriber, _, objects = transcription_broker
    transcriber.transcribe.side_effect = TranscriptionProviderError("Deepgram rejected the request (HTTP 401).")
    consumer.start_consuming.side_effect = lambda: deliver(
        consumer, 1, JOB.model_dump_json().encode(), {"x-retries": 2},
    )

    worker.main()

    assert TRANSCRIPT_KEY not in objects
    terminal = publisher.basic_publish.call_args.kwargs
    assert terminal["routing_key"] == QUEUE_JOB_EVENTS and terminal["mandatory"]
    event = JobEventMessage.model_validate_json(terminal["body"])
    assert (event.job_id, event.stage, event.status, event.error) == (
        JOB.job_id, JobStage.TRANSCRIBING, JobStatus.FAILED,
        "Deepgram rejected the request (HTTP 401). Transcription failed after 3 attempts.",
    )
    consumer.basic_ack.assert_called_once_with(delivery_tag=1)

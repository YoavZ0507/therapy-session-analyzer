"""Run the four service entry points through the media flow with local doubles."""

import json
import subprocess
import wave
from io import BytesIO
from pathlib import Path
from queue import Empty, Queue
from types import SimpleNamespace
from unittest.mock import MagicMock, Mock

import pytest
from botocore.exceptions import ClientError
from fastapi.testclient import TestClient
from opentelemetry.sdk.trace.export.in_memory_span_exporter import InMemorySpanExporter

from analysis_worker import __main__ as analysis_worker
from media_worker import __main__ as media_worker
from media_worker.ffmpeg import FFmpeg
from session_api import events_consumer
from session_api.main import create_app
from shared import mq, s3
from shared.schemas import (
    ALL_QUEUES,
    QUEUE_ANALYSIS_JOBS,
    QUEUE_JOB_EVENTS,
    QUEUE_MEDIA_JOBS,
    QUEUE_TRANSCRIBE_JOBS,
    JobEventMessage,
    JobStage,
)
from transcription_worker import __main__ as transcription_worker

HEADERS = {"Authorization": "Bearer test-reviewer-token"}
ROLE_MAP = {"Speaker 0": "therapist", "Speaker 1": "client"}
UPLOADED_CLIP = b"synthetic media"
SAMPLE_RATE = 16_000


def wav_bytes(seconds):
    buffer = BytesIO()
    with wave.open(buffer, "wb") as audio:
        audio.setparams((1, 2, SAMPLE_RATE, 0, "NONE", "not compressed"))
        audio.writeframes(b"\x01\x00" * round(seconds * SAMPLE_RATE))
    return buffer.getvalue()


@pytest.fixture
def local_storage(monkeypatch):
    objects = {}
    client = Mock()

    def upload_fileobj(file, _bucket, key):
        objects[key] = file.read()

    def upload_file(filename, _bucket, key):
        objects[key] = Path(filename).read_bytes()

    def download_file(_bucket, key, filename):
        Path(filename).write_bytes(objects[key])

    def put_object(*, Key, Body, **_kwargs):
        objects[Key] = Body

    def get_object(*, Key, **_kwargs):
        if Key not in objects:
            raise ClientError({"Error": {"Code": "NoSuchKey"}}, "GetObject")
        return {"Body": BytesIO(objects[Key])}

    client.upload_fileobj.side_effect = upload_fileobj
    client.upload_file.side_effect = upload_file
    client.download_file.side_effect = download_file
    client.put_object.side_effect = put_object
    client.get_object.side_effect = get_object
    monkeypatch.setattr(s3.boto3, "client", lambda *_args, **_kwargs: client)
    return objects


def test_media_upload_through_all_workers_to_owner_quote_playback(tmp_path, monkeypatch, local_storage):
    objects = local_storage
    inbox = {queue: Queue() for queue in ALL_QUEUES}
    acknowledged_events = Queue()
    events = []
    event_stages = {}
    published_jobs = []
    worker_connection = MagicMock()
    publisher_channel = worker_connection.channel.return_value
    worker_channel = worker_connection.__enter__.return_value.channel.return_value
    api_connection = MagicMock()
    api_channel = api_connection.__enter__.return_value.channel.return_value
    worker_spans = []
    clock = Mock(return_value=1_800_000_000_000)

    monkeypatch.setattr(mq, "connect_with_retry", lambda: worker_connection)
    monkeypatch.setattr(mq, "_unix_time_ms", clock)
    monkeypatch.setattr(events_consumer.pika, "BlockingConnection", lambda _parameters: api_connection)
    for worker in (media_worker, transcription_worker, analysis_worker):
        monkeypatch.setattr(worker, "load_dotenv", Mock())
    monkeypatch.setenv("USE_MOCK_DEEPGRAM", "true")
    model = Mock()
    model.propose.return_value = json.dumps({
        "findings": [
            {"topic": "work", "feeling": "unclear", "client_turn_ids": ["t2"]},
            {"topic": "work", "feeling": "sadness", "client_turn_ids": ["t2", "t1"]},
        ],
        "follow_up_questions": [{
            "question": "What was hard about work?", "rationale": "The client said work was hard.",
            "client_turn_ids": ["t2"],
        }],
    })
    monkeypatch.setattr(analysis_worker, "create_analysis_model", lambda: model)

    prepared_audio = wav_bytes(2)
    quote_audio = wav_bytes(0.9)

    def run_ffmpeg(command, **_kwargs):
        source = Path(command[command.index("-i") + 1]).read_bytes()
        destination = Path(command[-1])
        if "-ss" in command:
            assert source == prepared_audio
            assert float(command[command.index("-ss") + 1]) == pytest.approx(0.9)
            assert float(command[command.index("-t") + 1]) == pytest.approx(0.9)
            destination.write_bytes(quote_audio)
        else:
            assert source == UPLOADED_CLIP
            destination.write_bytes(prepared_audio)
        return subprocess.CompletedProcess(command, 0, stdout="", stderr="")

    monkeypatch.setattr(media_worker, "FFmpeg", lambda: FFmpeg(run=run_ffmpeg))

    def publish(*, routing_key, body, properties, mandatory, **_kwargs):
        assert mandatory, f"{routing_key} was published without broker confirmation"
        expected_headers = {"traceparent"}
        if routing_key == QUEUE_ANALYSIS_JOBS:
            expected_headers.add("x-enqueued-at-ms")
            assert properties.headers["x-enqueued-at-ms"] == clock.return_value
        assert set(properties.headers) == expected_headers
        delivery = SimpleNamespace(delivery_tag=len(published_jobs) + len(events) + 1)
        if routing_key == QUEUE_JOB_EVENTS:
            event = JobEventMessage.model_validate_json(body)
            if event.stage == JobStage.WAITING_ROLE_CONFIRMATION:
                assert event.data["transcript_key"] in objects
            if event.stage == JobStage.COMPLETED:
                assert all(key in objects for key in event.data["quote_clips"].values())
            events.append(event)
            event_stages[delivery.delivery_tag] = event.stage
        else:
            message = json.loads(body)
            if routing_key == QUEUE_TRANSCRIBE_JOBS:
                assert objects[message["audio_key"]] == prepared_audio
            published_jobs.append((routing_key, message))
        inbox[routing_key].put((delivery, properties, body))

    def consume_events(queue, *, auto_ack, inactivity_timeout):
        assert queue == QUEUE_JOB_EVENTS and not auto_ack
        while True:
            try:
                yield inbox[queue].get(timeout=0.01)
            except Empty:
                yield None, None, None

    def consume_one_job():
        consumer = worker_channel.basic_consume.call_args.kwargs
        queue = consumer["queue"]
        assert not consumer["auto_ack"]
        method, properties, body = inbox[queue].get_nowait()
        consumer["on_message_callback"](worker_channel, method, properties, body)

    def run_worker(entrypoint, expected_queue):
        assert inbox[expected_queue].qsize() == 1, f"expected one job on {expected_queue}"
        ack_count = worker_channel.basic_ack.call_count
        exporter = InMemorySpanExporter()
        entrypoint(trace_exporter=exporter)
        worker_spans.extend(exporter.get_finished_spans())
        assert worker_channel.basic_consume.call_args.kwargs["queue"] == expected_queue
        assert worker_channel.basic_ack.call_count == ack_count + 1

    def await_events(*stages):
        for expected_stage in stages:
            try:
                actual_stage = acknowledged_events.get(timeout=3)
            except Empty:
                pytest.fail(f"Session API did not acknowledge stage {expected_stage}")
            assert actual_stage == expected_stage

    def ack_event(*, delivery_tag):
        # The event queue is FIFO. ACK is emitted after SQLite commits.
        acknowledged_events.put(event_stages[delivery_tag])

    publisher_channel.basic_publish.side_effect = publish
    worker_channel.start_consuming.side_effect = consume_one_job
    api_channel.consume.side_effect = consume_events
    api_channel.basic_ack.side_effect = ack_event

    manifest = [{"title": "System test clip", "source_type": "media", "media_kind": "clip", "file_field": "clip"}]
    before_restart, after_restart = InMemorySpanExporter(), InMemorySpanExporter()

    def app(exporter):
        return create_app(
            tmp_path / "jobs.sqlite", owner_tokens={"reviewer": "test-reviewer-token", "other": "test-other-token"},
            trace_exporter=exporter,
        )

    with TestClient(app(before_restart)) as client:
        submission = client.post(
            "/sessions", headers={
                **HEADERS,
                "traceparent": "00-0123456789abcdef0123456789abcdef-1234567890abcdef-01",
                "baggage": "owner=private",
            },
            files=[("sessions", (None, json.dumps(manifest))), ("clip", ("clip.mp4", UPLOADED_CLIP, "video/mp4"))],
        )
        assert submission.status_code == 202
        job_id = submission.json()[0]["job_id"]
        session_url = f"/sessions/{job_id}"

        run_worker(media_worker.main, QUEUE_MEDIA_JOBS)
        await_events(JobStage.PROCESSING_MEDIA, JobStage.QUEUED_TRANSCRIPTION)
        assert client.get(session_url, headers=HEADERS).json()["stage"] == "queued_transcription"
        assert client.get(f"{session_url}/transcript", headers=HEADERS).status_code == 409

        run_worker(transcription_worker.main, QUEUE_TRANSCRIBE_JOBS)
        await_events(JobStage.TRANSCRIBING, JobStage.WAITING_ROLE_CONFIRMATION)
        assert client.get(session_url, headers=HEADERS).json()["stage"] == "waiting_role_confirmation"
        transcript = client.get(f"{session_url}/transcript", headers=HEADERS)
        assert transcript.status_code == 200
        assert [turn["speaker"] for turn in transcript.json()] == ["Speaker 0", "Speaker 1"]
        client_turn = transcript.json()[1]
        assert inbox[QUEUE_ANALYSIS_JOBS].empty()

    with TestClient(app(after_restart)) as client:
        confirmation = client.post(f"{session_url}/roles", headers=HEADERS, json={"role_map": ROLE_MAP})
        assert confirmation.status_code == 202
        assert confirmation.json()["stage"] == "queued_analysis"
        assert client.get(session_url, headers=HEADERS).json()["status"] == "waiting"
        clock.return_value += 250
        run_worker(analysis_worker.main, QUEUE_ANALYSIS_JOBS)
        await_events(JobStage.ANALYZING, JobStage.CLIPPING_QUOTES)
        assert client.get(session_url, headers=HEADERS).json()["stage"] == "clipping_quotes"
        assert client.get(f"{session_url}/result", headers=HEADERS).status_code == 409
        assert client.get(f"{session_url}/quotes/quote-1", headers=HEADERS).status_code == 409

        run_worker(media_worker.main, QUEUE_MEDIA_JOBS)
        await_events(JobStage.COMPLETED)
        status = client.get(session_url, headers=HEADERS).json()
        assert (status["job_id"], status["stage"], status["status"]) == (job_id, "completed", "finished")

        response = client.get(f"{session_url}/result", headers=HEADERS)
        assert response.status_code == 200
        result = response.json()
        assert result["job_id"] == job_id
        finding, = result["findings"]
        assert result["topics"] == [{"name": "work", "moments": [finding]}]
        quote, = finding["evidence"]
        assert result["rejected_items"] == [
            {"item_type": "finding", "exchange_index": 0, "item_index": 1, "reason": "therapist_turn"},
        ]
        assert result["follow_up_questions"][0]["evidence"] == [quote]
        assert result["follow_up_questions"][0]["rationale"] == "The client said work was hard."
        assert quote["turn_id"] == client_turn["id"]
        for field in ("speaker", "text", "start_time", "end_time"):
            assert quote[field] == client_turn[field]
        playback = quote["playback"]
        assert playback["type"] == "audio_clip"
        clip = client.get(playback["url"], headers=HEADERS)
        assert clip.status_code == 200
        assert clip.headers["content-type"] == "audio/wav"
        assert clip.content == quote_audio
        assert client.get(playback["url"], headers={"Authorization": "Bearer test-other-token", "X-Owner-ID": "reviewer"}).status_code == 404

    assert [queue for queue, _ in published_jobs] == [
        QUEUE_MEDIA_JOBS, QUEUE_TRANSCRIBE_JOBS, QUEUE_ANALYSIS_JOBS, QUEUE_MEDIA_JOBS,
    ]
    assert all(message["job_id"] == job_id for _, message in published_jobs)
    assert all(event.job_id == job_id for event in events)
    analysis_job = published_jobs[2][1]
    assert analysis_job["role_map"] == ROLE_MAP
    assert analysis_job["transcript_key"] == f"transcripts/{job_id}.json"
    assert analysis_job["audio_key"] == f"audio/{job_id}.wav"
    assert api_channel.basic_reject.call_args_list == []
    assert worker_channel.basic_reject.call_args_list == []
    assert all(deliveries.empty() for deliveries in inbox.values())

    first_api_spans = before_restart.get_finished_spans()
    later_api_spans = after_restart.get_finished_spans()
    submitted, = (span for span in first_api_spans if span.name == "POST /sessions")
    assert f"{submitted.context.trace_id:032x}" != "0123456789abcdef0123456789abcdef"
    confirmed, = (span for span in later_api_spans if span.name == "confirm_roles")
    roles_request, = (span for span in later_api_spans if span.name == "POST /sessions/{job_id}/roles")
    prepared, transcribed, analyzed, clipped = worker_spans
    assert [span.name for span in worker_spans] == ["processing_media", "transcribing", "analyzing", "clipping_quotes"]
    assert [span.attributes.get("job.queue_wait_ms") for span in worker_spans] == [None, None, 250, None]
    assert [
        (span.parent.trace_id, span.parent.span_id)
        for span in (prepared, transcribed, confirmed, analyzed, clipped)
    ] == [
        (span.context.trace_id, span.context.span_id)
        for span in (submitted, prepared, submitted, confirmed, analyzed)
    ]
    assert [link.context for link in confirmed.links] == [roles_request.context]
    span_parents = {
        JobStage.PROCESSING_MEDIA: prepared, JobStage.QUEUED_TRANSCRIPTION: prepared,
        JobStage.TRANSCRIBING: transcribed, JobStage.WAITING_ROLE_CONFIRMATION: transcribed,
        JobStage.ANALYZING: analyzed, JobStage.CLIPPING_QUOTES: analyzed, JobStage.COMPLETED: clipped,
    }
    received = [span for span in (*first_api_spans, *later_api_spans) if span.name == QUEUE_JOB_EVENTS]
    assert [span.attributes["job.stage"] for span in received] == [event.stage for event in events]
    for span in received:
        parent = span_parents[span.attributes["job.stage"]]
        assert (span.parent.trace_id, span.parent.span_id) == (parent.context.trace_id, parent.context.span_id)
    assert {span.context.trace_id for span in (*worker_spans, *received, confirmed)} == {submitted.context.trace_id}

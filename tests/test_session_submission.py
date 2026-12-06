"""Exercise Session API submission and status with SQLite and local transport doubles."""

import json
import sqlite3
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing
from io import BytesIO
from queue import Empty, Queue
from threading import Barrier
from types import SimpleNamespace
from unittest.mock import MagicMock, Mock
from urllib.parse import parse_qs, urlparse

import pika
import pytest
from botocore.exceptions import ClientError
from fastapi.testclient import TestClient
from opentelemetry.sdk.trace.export.in_memory_span_exporter import InMemorySpanExporter

from analysis_worker import __main__ as analysis_worker
from session_api import events_consumer
from session_api.db import apply_job_event
from session_api.main import create_app
from shared import mq, s3
from shared.s3 import S3Storage
from shared.schemas import (
    QUEUE_ANALYSIS_JOBS,
    QUEUE_JOB_EVENTS,
    QUEUE_MEDIA_JOBS,
    AnalysisJobMessage,
    JobEventMessage,
    JobStage,
    JobStatus,
    MediaJobMessage,
)

OWNER_TOKENS = {"reviewer-1": "test-owner-one", "reviewer-2": "test-owner-two"}
OWNER_HEADER = {"Authorization": "Bearer test-owner-one"}
OTHER_OWNER_HEADER = {"Authorization": "Bearer test-owner-two"}
MEDIA = {
    "title": "Full recording",
    "source_type": "media",
    "media_kind": "full",
    "file_field": "recording",
    "start_seconds": 120,
    "duration_seconds": 30,
}
TRANSCRIPT = {
    "title": "Uploaded turns",
    "source_type": "transcript",
    "youtube_url": "https://www.youtube.com/watch?v=7LD8iC4NqXM",
    "excerpt_start_seconds": 220,
    "turns": [
        {"id": "t1", "speaker": "Speaker 0", "text": "How was work?", "start_time": 0, "end_time": 2},
        {"id": "t2", "speaker": "Speaker 1", "text": "I felt good.", "start_time": 2, "end_time": 4},
    ],
    "role_map": {"Speaker 0": "therapist", "Speaker 1": "client"},
}


@pytest.fixture
def setup_api(tmp_path):
    db_path = tmp_path / "jobs.sqlite"
    storage = Mock(spec=S3Storage)
    publish = Mock()
    app = create_app(
        db_path, storage_factory=lambda: storage, publish=publish, event_consumer=None, owner_tokens=OWNER_TOKENS,
    )
    with TestClient(app) as client:
        yield client, db_path, storage, publish


def post_sessions(client, items, *files, headers=OWNER_HEADER):
    return client.post(
        "/sessions",
        headers=headers,
        files=[("sessions", (None, json.dumps(items))), *files],
    )


def read_jobs(db_path):
    with closing(sqlite3.connect(db_path)) as connection:
        connection.row_factory = sqlite3.Row
        return {row["job_id"]: dict(row) for row in connection.execute("SELECT * FROM jobs")}


def test_session_endpoints_require_a_valid_bearer_token(setup_api):
    client, _, storage, publish = setup_api
    for headers in (
        {},
        {"X-Owner-ID": "reviewer-1"},
        {"Authorization": "Basic test-owner-one"},
        {"Authorization": "Bearer"},
        {"Authorization": "Bearer unknown-token"},
    ):
        response = client.get("/sessions", headers=headers)
        assert response.status_code == 401
        assert response.headers["www-authenticate"] == "Bearer"
    assert post_sessions(client, [TRANSCRIPT], headers={}).status_code == 401
    storage.put_json.assert_not_called()
    publish.assert_not_called()


def test_submission_logs_exclude_credentials_and_private_data(setup_api, caplog):
    client, _, storage, _ = setup_api
    caplog.set_level("INFO")
    secret_turn = "Private transcript marker"
    private_url = "https://storage.example/clip.wav?signature=private-marker"
    item = {**TRANSCRIPT, "turns": [{**TRANSCRIPT["turns"][0], "text": secret_turn}, TRANSCRIPT["turns"][1]]}

    assert post_sessions(client, [item]).json()[0]["stage"] == "queued_analysis"
    storage.put_json.side_effect = RuntimeError(f"{OWNER_TOKENS['reviewer-1']} {secret_turn} {private_url}")
    failed = post_sessions(client, [{**item, "excerpt_start_seconds": 221}]).json()[0]

    assert failed["error"] == "Could not store the session input. Please try again."
    assert "Failed to store input" in caplog.text
    for private_value in (OWNER_TOKENS["reviewer-1"], secret_turn, private_url):
        assert private_value not in caplog.text


def test_mixed_batch_routes_valid_items_and_identifies_missing_attachment(tmp_path, monkeypatch):
    db_path = tmp_path / "jobs.sqlite"
    s3_client = Mock()
    connection = Mock()
    channel = connection.channel.return_value
    monkeypatch.setattr(s3.boto3, "client", lambda *args, **kwargs: s3_client)
    monkeypatch.setattr(mq, "connect_with_retry", lambda: connection)
    uploaded = {}
    published = []

    def upload_file(file, _bucket, key):
        uploaded[key] = file.read()

    def put_object(*, Key, Body, **_kwargs):
        uploaded[Key] = Body

    def publish(*, routing_key, body, properties, mandatory, **_kwargs):
        job = json.loads(body)
        key = job.get("media_key") or job["transcript_key"]
        row = read_jobs(db_path)[job["job_id"]]
        published.append((routing_key, job, row, uploaded[key], properties, mandatory))

    s3_client.upload_fileobj.side_effect = upload_file
    s3_client.put_object.side_effect = put_object
    channel.basic_publish.side_effect = publish
    missing_clip = {**MEDIA, "title": "Missing clip", "media_kind": "clip", "file_field": "clip"}
    missing_clip.pop("start_seconds")
    missing_clip.pop("duration_seconds")
    with TestClient(create_app(db_path, event_consumer=None, owner_tokens=OWNER_TOKENS)) as client:
        response = post_sessions(
            client, [MEDIA, TRANSCRIPT, missing_clip], ("recording", ("video.mp4", b"sample", "video/mp4"))
        )

    assert response.status_code == 202
    media, transcript, missing = response.json()
    assert (media["index"], media["status"], media["stage"]) == (0, "waiting", "queued_media")
    assert (transcript["index"], transcript["status"], transcript["stage"]) == (1, "waiting", "queued_analysis")
    assert set(missing) == {"index", "title", "error"}
    assert missing["index"] == 2
    assert missing["title"] == "Missing clip"
    assert "pre-cut clip" in missing["error"] and "'clip'" in missing["error"]

    media_call, analysis_call = published
    media_queue, media_body, media_row, stored_media, media_properties, media_mandatory = media_call
    analysis_queue, analysis_body, transcript_row, stored_transcript, analysis_properties, analysis_mandatory = (
        analysis_call
    )
    assert media_queue == QUEUE_MEDIA_JOBS
    assert MediaJobMessage.model_validate(media_body) == MediaJobMessage(
        job_id=media["job_id"], media_key=f"raw/{media['job_id']}/media",
        media_kind="full", start_seconds=120, duration_seconds=30,
    )
    assert analysis_queue == QUEUE_ANALYSIS_JOBS
    assert AnalysisJobMessage.model_validate(analysis_body) == AnalysisJobMessage(
        job_id=transcript["job_id"], transcript_key=f"transcripts/{transcript['job_id']}.json",
        source_type="transcript", role_map=TRANSCRIPT["role_map"],
        youtube_url=TRANSCRIPT["youtube_url"], excerpt_start_seconds=220,
    )
    assert stored_media == b"sample"
    assert json.loads(stored_transcript) == TRANSCRIPT["turns"]
    assert media_row["media_key"] == media_body["media_key"]
    assert media_row["owner_id"] == "reviewer-1"
    assert transcript_row["transcript_key"] == analysis_body["transcript_key"]
    assert set(read_jobs(db_path)) == {media["job_id"], transcript["job_id"]}
    assert set(uploaded) == {media_body["media_key"], analysis_body["transcript_key"]}
    assert media_properties.delivery_mode == analysis_properties.delivery_mode == pika.DeliveryMode.Persistent
    assert media_mandatory and analysis_mandatory
    assert channel.confirm_delivery.call_count == 2


def test_single_clip_queues_without_cutting_times(setup_api):
    client, _, _, publish = setup_api
    clip = {"title": "Clip", "source_type": "media", "media_kind": "clip", "file_field": "clip"}
    response = post_sessions(client, [clip], ("clip", ("clip.mp4", b"sample", "video/mp4")))

    assert response.status_code == 202
    result, = response.json()
    queue, message = publish.call_args.args
    assert queue == QUEUE_MEDIA_JOBS
    assert message.job_id == result["job_id"]
    assert message.media_kind == "clip"
    assert message.start_seconds == 0
    assert message.duration_seconds is None


def test_media_excerpt_matching_uses_file_cut_and_owner_and_prefers_ready_transcript(setup_api):
    client, db_path, storage, publish = setup_api
    uploaded = []
    storage.upload_fileobj.side_effect = lambda file, _key: uploaded.append(file.read())

    def submit(item, content=b"same media", headers=OWNER_HEADER):
        response = post_sessions(
            client, [item], (item["file_field"], ("test.mp4", content, "video/mp4")), headers=headers,
        )
        assert response.status_code == 202
        result, = response.json()
        return result

    original = submit(MEDIA)
    pending = submit({**MEDIA, "title": "Renamed", "file_field": "another-field"})
    assert pending["excerpt_match"] == {"job_id": original["job_id"], "transcript_ready": False}
    apply_job_event(db_path, JobEventMessage(
        job_id=original["job_id"], stage=JobStage.WAITING_ROLE_CONFIRMATION, status=JobStatus.WAITING,
        data={"transcript_key": "transcripts/ready.json"},
    ))
    repeated = submit({**MEDIA, "title": "Renamed again", "start_seconds": 120.0})
    assert repeated["excerpt_match"] == {"job_id": original["job_id"], "transcript_ready": True}
    assert "excerpt_match" not in submit({**MEDIA, "duration_seconds": 15})
    assert "excerpt_match" not in submit(MEDIA, content=b"different media")
    assert "excerpt_match" not in submit(MEDIA, headers=OTHER_OWNER_HEADER)
    assert original["job_id"] == pending["job_id"] == repeated["job_id"]
    assert uploaded == [b"same media"] * 2 + [b"different media", b"same media"]
    assert publish.call_count == 4
    stored_jobs = read_jobs(db_path)
    assert stored_jobs[original["job_id"]]["excerpt_fingerprint"] == stored_jobs[repeated["job_id"]]["excerpt_fingerprint"]


def test_uploaded_transcript_matching_uses_turns_and_source_without_roles(setup_api):
    client, _, storage, publish = setup_api

    def submit(item):
        response = post_sessions(client, [item])
        assert response.status_code == 202
        result, = response.json()
        return result

    original = submit(TRANSCRIPT)
    repeated = submit({
        **TRANSCRIPT, "title": "Renamed transcript",
        "role_map": {"Speaker 0": "client", "Speaker 1": "therapist"},
    })
    assert repeated["excerpt_match"] == {"job_id": original["job_id"], "transcript_ready": True}
    assert repeated["job_id"] != original["job_id"]
    assert publish.call_args.args[1].transcript_key == f"transcripts/{original['job_id']}.json"
    storage.put_json.assert_called_once()
    assert "excerpt_match" not in submit({**TRANSCRIPT, "excerpt_start_seconds": 221})
    assert "excerpt_match" not in submit({**TRANSCRIPT, "youtube_url": "https://www.youtube.com/watch?v=other"})
    changed_turn = {**TRANSCRIPT["turns"][1], "text": "Different client words."}
    assert "excerpt_match" not in submit({**TRANSCRIPT, "turns": [TRANSCRIPT["turns"][0], changed_turn]})


def test_reanalysis_reuses_media_transcript_and_audio_for_changed_settings(setup_api):
    client, db_path, storage, publish = setup_api
    attachment = ("recording", ("video.mp4", b"same media", "video/mp4"))
    original, = post_sessions(client, [MEDIA], attachment).json()
    job_id = original["job_id"]
    apply_job_event(db_path, JobEventMessage(
        job_id=job_id, stage=JobStage.WAITING_ROLE_CONFIRMATION, status=JobStatus.WAITING,
        data={"transcript_key": "transcripts/ready.json", "audio_key": "audio/ready.wav"},
    ))
    storage.get_json.return_value = TRANSCRIPT["turns"]
    roles = TRANSCRIPT["role_map"]
    assert client.post(
        f"/sessions/{job_id}/roles", json={"role_map": roles}, headers=OWNER_HEADER,
    ).status_code == 202

    same, = post_sessions(client, [MEDIA], attachment).json()
    assert same["job_id"] == job_id
    changed_prompt = {**MEDIA, "analysis_prompt": "Focus on changes in how the client talks about work."}
    revised, = post_sessions(client, [changed_prompt], attachment).json()
    assert revised["job_id"] != job_id and revised["stage"] == "queued_analysis"
    changed_roles = {"Speaker 0": "client", "Speaker 1": "therapist"}
    swapped, = post_sessions(client, [{**MEDIA, "role_map": changed_roles}], attachment).json()
    assert swapped["job_id"] not in (job_id, revised["job_id"])
    assert [call.args[0] for call in publish.call_args_list] == [
        QUEUE_MEDIA_JOBS, QUEUE_ANALYSIS_JOBS, QUEUE_ANALYSIS_JOBS, QUEUE_ANALYSIS_JOBS,
    ]
    prompt_message, roles_message = [call.args[1] for call in publish.call_args_list[2:]]
    assert prompt_message.analysis_prompt == changed_prompt["analysis_prompt"]
    assert roles_message.role_map == changed_roles
    for message in (prompt_message, roles_message):
        assert (message.transcript_key, message.audio_key) == ("transcripts/ready.json", "audio/ready.wav")
    storage.upload_fileobj.assert_called_once()


def test_concurrent_identical_submissions_publish_only_once(setup_api):
    client, db_path, storage, publish = setup_api
    both_uploading = Barrier(2)
    storage.put_json.side_effect = lambda *_args: both_uploading.wait(timeout=3)

    def submit():
        response = post_sessions(client, [TRANSCRIPT])
        assert response.status_code == 202
        return response.json()[0]

    with ThreadPoolExecutor(max_workers=2) as pool:
        first, second = [future.result(timeout=5) for future in (pool.submit(submit), pool.submit(submit))]

    assert first["job_id"] == second["job_id"]
    assert set(read_jobs(db_path)) == {first["job_id"]}
    publish.assert_called_once()
    storage.delete_object.assert_called_once()


def test_submission_spans_distinguish_saved_results_from_pending_jobs_and_reanalysis(tmp_path):
    exporter = InMemorySpanExporter()
    storage = Mock(spec=S3Storage)
    storage.get_json.return_value = TRANSCRIPT["turns"]
    publish = Mock()
    db_path = tmp_path / "jobs.sqlite"
    app = create_app(
        db_path, storage_factory=lambda: storage, publish=publish, event_consumer=None,
        owner_tokens=OWNER_TOKENS, trace_exporter=exporter,
    )
    attachment = ("recording", ("video.mp4", b"same media", "video/mp4"))

    with TestClient(app) as client:
        original, = post_sessions(client, [MEDIA], attachment).raise_for_status().json()
        job_id = original["job_id"]
        pending, = post_sessions(client, [MEDIA], attachment).raise_for_status().json()
        assert pending["job_id"] == job_id
        apply_job_event(db_path, JobEventMessage(
            job_id=job_id, stage=JobStage.WAITING_ROLE_CONFIRMATION, status=JobStatus.WAITING,
            data={"transcript_key": "transcripts/ready.json", "audio_key": "audio/ready.wav"},
        ))
        assert client.post(
            f"/sessions/{job_id}/roles", json={"role_map": TRANSCRIPT["role_map"]}, headers=OWNER_HEADER,
        ).status_code == 202
        apply_job_event(db_path, JobEventMessage(
            job_id=job_id, stage=JobStage.COMPLETED, status=JobStatus.FINISHED,
            data={"result_key": "results/ready.json"},
        ))
        repeat, revised = post_sessions(
            client, [MEDIA, {**MEDIA, "analysis_prompt": "Focus on work."}], attachment,
        ).raise_for_status().json()
        assert repeat["job_id"] == job_id
        assert revised["job_id"] != job_id

    spans = exporter.get_finished_spans()
    cache_spans = [span for span in spans if span.name == "submission.cache"]
    fields = ("submission.item_index", "job.reused", "transcription.cache_hit", "analysis.cache_hit")
    assert [tuple(span.attributes[field] for field in fields) for span in cache_spans] == [
        (0, False, False, False),
        (0, True, False, False),
        (0, True, True, True),
        (1, False, True, False),
    ]
    last_request = [span for span in spans if span.name == "POST /sessions"][-1]
    assert [span.parent for span in cache_spans[-2:]] == [last_request.context] * 2
    assert [call.args[0] for call in publish.call_args_list] == [
        QUEUE_MEDIA_JOBS, QUEUE_ANALYSIS_JOBS, QUEUE_ANALYSIS_JOBS,
    ]


def test_single_transcript_infers_explicit_speaker_roles(setup_api):
    client, _, _, publish = setup_api
    item = {**TRANSCRIPT, "turns": [{**TRANSCRIPT["turns"][1], "speaker": "client"}]}
    item.pop("role_map")
    response = post_sessions(client, [item])

    assert response.status_code == 202
    assert response.json()[0]["stage"] == "queued_analysis"
    queue, message = publish.call_args.args
    assert queue == QUEUE_ANALYSIS_JOBS
    assert message.role_map == {"client": "client"}


def test_publish_failure_is_persisted_without_stopping_batch(setup_api):
    client, db_path, _, publish = setup_api
    publish.side_effect = [pika.exceptions.UnroutableError([]), None]
    other_excerpt = {**TRANSCRIPT, "title": "Second excerpt", "excerpt_start_seconds": 320}
    response = post_sessions(client, [TRANSCRIPT, other_excerpt])

    assert response.status_code == 202
    failed, accepted = response.json()
    assert failed["stage"] == failed["status"] == "failed"
    assert "Could not confirm" in failed["error"]
    assert accepted["status"] == "waiting"
    assert failed["job_id"] != accepted["job_id"]
    rows = read_jobs(db_path)
    assert rows[failed["job_id"]]["status"] == "failed"
    assert rows[failed["job_id"]]["error"] == failed["error"]
    assert rows[accepted["job_id"]]["stage"] == "queued_analysis"


def test_storage_failure_does_not_create_job_or_publish(setup_api):
    client, db_path, storage, publish = setup_api
    storage.put_json.side_effect = OSError("S3 unavailable")
    response = post_sessions(client, [TRANSCRIPT])

    assert response.status_code == 202
    result, = response.json()
    assert "Could not store" in result["error"]
    assert "job_id" not in result
    assert read_jobs(db_path) == {}
    publish.assert_not_called()


@pytest.mark.parametrize(
    ("item", "error"),
    [
        ({**MEDIA, "duration_seconds": None}, "Full media requires"),
        ({**TRANSCRIPT, "role_map": {"Speaker 0": "therapist"}}, "role_map for each speaker"),
        ({**TRANSCRIPT, "turns": [{**TRANSCRIPT["turns"][0], "end_time": -1}]}, "end_time"),
    ],
)
def test_invalid_item_does_not_store_or_publish(setup_api, item, error):
    client, db_path, storage, publish = setup_api
    response = post_sessions(client, [item])

    assert response.status_code == 202
    result, = response.json()
    assert error in result["error"]
    assert "job_id" not in result
    assert read_jobs(db_path) == {}
    assert storage.mock_calls == []
    publish.assert_not_called()


@pytest.mark.parametrize(
    ("item", "files", "stage"),
    [
        (MEDIA, [("recording", ("video.mp4", b"sample", "video/mp4"))], "queued_media"),
        (TRANSCRIPT, [], "queued_analysis"),
    ],
)
def test_get_session_returns_saved_status(setup_api, item, files, stage):
    client, _, _, _ = setup_api
    submission = post_sessions(client, [item], *files)
    assert submission.status_code == 202
    job_id = submission.json()[0]["job_id"]

    response = client.get(f"/sessions/{job_id}", headers=OWNER_HEADER)

    assert response.status_code == 200
    assert response.json() == {
        "job_id": job_id,
        "title": item["title"],
        "source_type": item["source_type"],
        "status": "waiting",
        "stage": stage,
    }


def test_get_session_returns_publish_failure_reason(setup_api):
    client, _, _, publish = setup_api
    publish.side_effect = pika.exceptions.UnroutableError([])
    submission = post_sessions(client, [TRANSCRIPT])
    assert submission.status_code == 202
    failed = submission.json()[0]

    response = client.get(f"/sessions/{failed['job_id']}", headers=OWNER_HEADER)

    assert response.status_code == 200
    assert response.json() == {
        "job_id": failed["job_id"],
        "title": TRANSCRIPT["title"],
        "source_type": "transcript",
        "status": "failed",
        "stage": "failed",
        "error": "Could not confirm that the job was queued.",
    }


def test_list_sessions_returns_only_the_owners_jobs(setup_api):
    client, _, _, _ = setup_api
    other_owner = OTHER_OWNER_HEADER
    first = post_sessions(client, [TRANSCRIPT, {**TRANSCRIPT, "title": "Second excerpt", "excerpt_start_seconds": 221}])
    empty_response = client.get("/sessions", headers=other_owner)
    second = post_sessions(client, [TRANSCRIPT], headers=other_owner)
    assert first.status_code == second.status_code == 202
    first_ids = [item["job_id"] for item in first.json()]
    second_id = second.json()[0]["job_id"]

    response = client.get("/sessions", headers=OWNER_HEADER)
    other_response = client.get("/sessions", headers=other_owner)

    assert response.status_code == other_response.status_code == empty_response.status_code == 200
    assert [item["job_id"] for item in response.json()] == first_ids[::-1]
    assert [item["job_id"] for item in other_response.json()] == [second_id]
    assert empty_response.json() == []


def test_topic_search_returns_only_the_owners_completed_sessions_with_matching_moments(setup_api):
    client, db_path, storage, _ = setup_api
    own_sessions = post_sessions(client, [
        {**TRANSCRIPT, "title": title, "excerpt_start_seconds": 220 + index}
        for index, title in enumerate(("First work session", "Second work session", "Pending session"))
    ]).json()
    other_session, = post_sessions(
        client, [{**TRANSCRIPT, "title": "Other owner's session"}], headers=OTHER_OWNER_HEADER,
    ).json()

    objects = {}
    for session, name, feeling in zip(
        [*own_sessions[:2], other_session], ["Work  stress", "work stress", "Work Stress"],
        ["happiness", "sadness", "frustration"], strict=True,
    ):
        job_id = session["job_id"]
        finding = {
            "id": "finding-1", "topic": name, "feeling": feeling, "kind": "change", "summary": "About work.",
            "evidence": [{
                "turn_id": "t2", "text": "I felt good.", "speaker": "Speaker 1", "start_time": 2, "end_time": 4,
                "playback": {"type": "youtube", "url": "https://www.youtube.com/watch?v=7LD8iC4NqXM&t=222s"},
            }],
        }
        result = {"job_id": job_id, "findings": [finding], "follow_up_questions": []}
        if session != own_sessions[0]:
            result["topics"] = [{"name": name, "moments": [finding]}]
        else:
            finding.pop("feeling")
            finding["kind"] = "happiness"
        key = f"results/{job_id}.json"
        objects[key] = result
        apply_job_event(db_path, JobEventMessage(
            job_id=job_id, stage=JobStage.COMPLETED, status=JobStatus.FINISHED, data={"result_key": key},
        ))
    storage.get_json.side_effect = objects.__getitem__
    path = "/sessions/topics/search"

    assert client.get(path, params={"topic": "Work stress"}).status_code == 401
    assert client.get(path, params={"topic": "  "}, headers=OWNER_HEADER).status_code == 422
    response = client.get(path, params={"topic": "  WORK    stress "}, headers=OWNER_HEADER)
    assert response.status_code == 200
    matches = response.json()
    assert [(item["job_id"], item["title"], item["topic"]) for item in matches] == [
        (own_sessions[1]["job_id"], "Second work session", "work stress"),
        (own_sessions[0]["job_id"], "First work session", "Work stress"),
    ]
    assert [item["moments"][0]["feeling"] for item in matches] == ["sadness", "happiness"]
    assert matches[0]["moments"][0]["evidence"][0]["playback"]["url"].endswith("&t=222s")
    assert [call.args[0] for call in storage.get_json.call_args_list] == [
        f"results/{own_sessions[1]['job_id']}.json", f"results/{own_sessions[0]['job_id']}.json",
    ]
    other = client.get(path, params={"topic": "work stress"}, headers=OTHER_OWNER_HEADER)
    assert [item["job_id"] for item in other.json()] == [other_session["job_id"]]
    assert client.get(path, params={"topic": "work"}, headers=OWNER_HEADER).json() == []
    objects[f"results/{own_sessions[1]['job_id']}.json"]["job_id"] = other_session["job_id"]
    assert client.get(path, params={"topic": "work stress"}, headers=OWNER_HEADER).status_code == 502


def test_get_session_hides_missing_and_other_owners_jobs(setup_api):
    client, _, _, _ = setup_api
    submission = post_sessions(client, [TRANSCRIPT])
    assert submission.status_code == 202
    job_id = submission.json()[0]["job_id"]

    missing = client.get("/sessions/missing", headers=OWNER_HEADER)
    other_owner = client.get(f"/sessions/{job_id}", headers=OTHER_OWNER_HEADER)

    assert missing.status_code == other_owner.status_code == 404
    assert missing.json() == other_owner.json() == {"detail": "Session not found."}


def test_worker_events_update_the_saved_session_in_stage_order(setup_api):
    client, db_path, _, _ = setup_api
    submission = post_sessions(client, [MEDIA], ("recording", ("video.mp4", b"sample", "video/mp4")))
    assert submission.status_code == 202
    job_id = submission.json()[0]["job_id"]
    url = f"/sessions/{job_id}"

    processing = JobEventMessage(job_id=job_id, stage=JobStage.PROCESSING_MEDIA, status=JobStatus.RUNNING)
    apply_job_event(db_path, processing)
    status = client.get(url, headers=OWNER_HEADER).json()
    assert (status["stage"], status["status"]) == ("processing_media", "running")

    ready = JobEventMessage(
        job_id=job_id, stage=JobStage.WAITING_ROLE_CONFIRMATION, status=JobStatus.WAITING,
        data={"transcript_key": "transcripts/session.json"},
    )
    apply_job_event(db_path, ready)
    apply_job_event(db_path, ready)
    apply_job_event(db_path, processing)
    apply_job_event(db_path, processing.model_copy(update={"status": JobStatus.FAILED, "error": "Old failure"}))
    status = client.get(url, headers=OWNER_HEADER).json()
    assert (status["stage"], status["status"]) == ("waiting_role_confirmation", "waiting")
    assert read_jobs(db_path)[job_id]["transcript_key"] == "transcripts/session.json"

    completed = JobEventMessage(
        job_id=job_id, stage=JobStage.COMPLETED, status=JobStatus.FINISHED,
        data={"result_key": "results/session.json"},
    )
    apply_job_event(db_path, completed)
    apply_job_event(db_path, completed.model_copy(update={"job_id": "unknown"}))
    apply_job_event(db_path, JobEventMessage(job_id=job_id, stage=JobStage.FAILED, status=JobStatus.FAILED))
    status = client.get(url, headers=OWNER_HEADER).json()
    assert (status["stage"], status["status"]) == ("completed", "finished")
    jobs = read_jobs(db_path)
    assert set(jobs) == {job_id}
    assert jobs[job_id]["result_key"] == "results/session.json"


def test_worker_failure_reason_is_saved_and_final(setup_api):
    client, db_path, _, _ = setup_api
    submission = post_sessions(client, [TRANSCRIPT])
    assert submission.status_code == 202
    job_id = submission.json()[0]["job_id"]
    failed = JobEventMessage(job_id=job_id, stage=JobStage.FAILED, status=JobStatus.FAILED, error="Analysis unavailable")
    apply_job_event(db_path, failed)
    apply_job_event(
        db_path, JobEventMessage(job_id=job_id, stage=JobStage.ANALYZING, status=JobStatus.RUNNING)
    )

    response = client.get(f"/sessions/{job_id}", headers=OWNER_HEADER)
    assert response.status_code == 200
    status = response.json()
    assert (status["stage"], status["status"], status["error"]) == ("failed", "failed", "Analysis unavailable")


def test_media_transcript_is_available_to_its_owner_when_worker_reports_ready(setup_api):
    client, db_path, storage, _ = setup_api
    submission = post_sessions(client, [MEDIA], ("recording", ("video.mp4", b"sample", "video/mp4")))
    assert submission.status_code == 202
    job_id = submission.json()[0]["job_id"]
    url = f"/sessions/{job_id}/transcript"

    waiting = client.get(url, headers=OWNER_HEADER)
    assert waiting.status_code == 409
    assert waiting.json() == {"detail": "Transcript is not available."}

    transcript_key = f"transcripts/{job_id}.json"
    apply_job_event(
        db_path,
        JobEventMessage(
            job_id=job_id, stage=JobStage.WAITING_ROLE_CONFIRMATION, status=JobStatus.WAITING,
            data={"transcript_key": transcript_key},
        ),
    )
    other_owner = client.get(url, headers=OTHER_OWNER_HEADER)
    unknown = client.get("/sessions/unknown/transcript", headers=OWNER_HEADER)
    assert other_owner.status_code == unknown.status_code == 404
    assert other_owner.json() == unknown.json() == {"detail": "Session not found."}
    storage.get_json.assert_not_called()

    storage.get_json.return_value = TRANSCRIPT["turns"]
    ready = client.get(url, headers=OWNER_HEADER)
    assert ready.status_code == 200
    assert ready.json() == TRANSCRIPT["turns"]
    storage.get_json.assert_called_once_with(transcript_key)


def test_uploaded_transcript_can_be_read_before_analysis(setup_api):
    client, _, storage, _ = setup_api
    submission = post_sessions(client, [TRANSCRIPT])
    assert submission.status_code == 202
    job_id = submission.json()[0]["job_id"]
    storage.get_json.return_value = storage.put_json.call_args.args[1]

    response = client.get(f"/sessions/{job_id}/transcript", headers=OWNER_HEADER)

    assert response.status_code == 200
    assert response.json() == TRANSCRIPT["turns"]
    storage.get_json.assert_called_once_with(f"transcripts/{job_id}.json")


@pytest.mark.parametrize("invalid_content", [False, True])
def test_transcript_storage_errors_return_bad_gateway(setup_api, invalid_content):
    client, _, storage, _ = setup_api
    submission = post_sessions(client, [TRANSCRIPT])
    assert submission.status_code == 202
    job_id = submission.json()[0]["job_id"]
    if invalid_content:
        storage.get_json.return_value = [{"text": "Missing turn metadata"}]
    else:
        storage.get_json.side_effect = ClientError({"Error": {"Code": "NoSuchKey"}}, "GetObject")

    response = client.get(f"/sessions/{job_id}/transcript", headers=OWNER_HEADER)

    assert response.status_code == 502
    assert response.json() == {"detail": "Could not retrieve the stored transcript."}


def test_result_is_available_only_to_the_owner_after_completion(setup_api):
    client, db_path, storage, _ = setup_api
    submission = post_sessions(client, [TRANSCRIPT])
    assert submission.status_code == 202
    job_id = submission.json()[0]["job_id"]
    url = f"/sessions/{job_id}/result"
    result_key = f"results/{job_id}.json"

    waiting = client.get(url, headers=OWNER_HEADER)
    assert waiting.status_code == 409
    assert waiting.json() == {"detail": "Analysis result is not available."}

    apply_job_event(
        db_path,
        JobEventMessage(
            job_id=job_id, stage=JobStage.ANALYZING, status=JobStatus.RUNNING,
            data={"result_key": result_key},
        ),
    )
    assert client.get(url, headers=OWNER_HEADER).status_code == 409

    apply_job_event(
        db_path,
        JobEventMessage(
            job_id=job_id, stage=JobStage.COMPLETED, status=JobStatus.FINISHED,
            data={"result_key": result_key},
        ),
    )
    other_owner = client.get(url, headers=OTHER_OWNER_HEADER)
    unknown = client.get("/sessions/unknown/result", headers=OWNER_HEADER)
    assert other_owner.status_code == unknown.status_code == 404
    assert other_owner.json() == unknown.json() == {"detail": "Session not found."}
    storage.get_json.assert_not_called()

    result = {"findings": [{"topic": "Work", "turn_id": "t2"}], "follow_up_questions": ["What changed?"]}
    storage.get_json.return_value = result
    response = client.get(url, headers=OWNER_HEADER)
    assert response.status_code == 200
    assert response.json() == result
    storage.get_json.assert_called_once_with(result_key)


@pytest.mark.parametrize("problem", ["missing_key", "missing_object", "invalid_content"])
def test_completed_job_result_errors(setup_api, problem):
    client, db_path, storage, _ = setup_api
    submission = post_sessions(client, [TRANSCRIPT])
    assert submission.status_code == 202
    job_id = submission.json()[0]["job_id"]
    result_key = f"results/{job_id}.json"
    apply_job_event(
        db_path,
        JobEventMessage(
            job_id=job_id, stage=JobStage.COMPLETED, status=JobStatus.FINISHED,
            data={} if problem == "missing_key" else {"result_key": result_key},
        ),
    )
    if problem == "missing_object":
        storage.get_json.side_effect = ClientError({"Error": {"Code": "NoSuchKey"}}, "GetObject")
    elif problem == "invalid_content":
        storage.get_json.return_value = ["a result must be a JSON object"]

    response = client.get(f"/sessions/{job_id}/result", headers=OWNER_HEADER)

    if problem == "missing_key":
        assert response.status_code == 409
        assert response.json() == {"detail": "Analysis result is not available."}
        storage.get_json.assert_not_called()
    else:
        assert response.status_code == 502
        assert response.json() == {"detail": "Could not retrieve the stored analysis result."}
        storage.get_json.assert_called_once_with(result_key)


@pytest.fixture
def media_ready_for_roles(setup_api):
    client, db_path, storage, publish = setup_api
    submission = post_sessions(client, [MEDIA], ("recording", ("video.mp4", b"sample", "video/mp4")))
    assert submission.status_code == 202
    job_id = submission.json()[0]["job_id"]
    transcript_key = f"transcripts/{job_id}.json"
    audio_key = f"audio/{job_id}.wav"
    apply_job_event(
        db_path,
        JobEventMessage(
            job_id=job_id, stage=JobStage.WAITING_ROLE_CONFIRMATION, status=JobStatus.WAITING,
            data={"transcript_key": transcript_key, "audio_key": audio_key},
        ),
    )
    storage.get_json.return_value = TRANSCRIPT["turns"]
    publish.reset_mock()
    return client, db_path, storage, publish, job_id, transcript_key, audio_key


def test_role_confirmation_queues_analysis_once(media_ready_for_roles):
    client, db_path, storage, publish, job_id, transcript_key, audio_key = media_ready_for_roles
    url = f"/sessions/{job_id}/roles"
    payload = {"role_map": TRANSCRIPT["role_map"]}
    in_progress = []
    stages_during_publish = []

    def publish_analysis(*_args):
        stages_during_publish.append(read_jobs(db_path)[job_id]["stage"])
        in_progress.append(client.post(url, json=payload, headers=OWNER_HEADER))

    publish.side_effect = publish_analysis
    confirmed = client.post(url, json=payload, headers=OWNER_HEADER)
    repeated = client.post(
        url, json={"role_map": {"Speaker 1": "client", "Speaker 0": "therapist"}}, headers=OWNER_HEADER
    )
    changed = client.post(
        url, json={"role_map": {"Speaker 0": "client", "Speaker 1": "therapist"}}, headers=OWNER_HEADER
    )

    assert confirmed.status_code == repeated.status_code == 202
    assert confirmed.json() == repeated.json()
    assert confirmed.json()["stage"] == "queued_analysis"
    assert confirmed.json()["status"] == "waiting"
    assert changed.status_code == 409
    pending, = in_progress
    assert pending.status_code == 409
    assert stages_during_publish == ["waiting_role_confirmation"]
    publish.assert_called_once_with(
        QUEUE_ANALYSIS_JOBS,
        AnalysisJobMessage(
            job_id=job_id, transcript_key=transcript_key, audio_key=audio_key,
            source_type="media", role_map=TRANSCRIPT["role_map"],
        ),
    )
    assert json.loads(read_jobs(db_path)[job_id]["role_map"]) == TRANSCRIPT["role_map"]
    storage.get_json.assert_called_with(transcript_key)


def test_role_confirmation_rejects_invalid_requests_without_queuing(media_ready_for_roles):
    client, _, storage, publish, job_id, _, _ = media_ready_for_roles
    url = f"/sessions/{job_id}/roles"
    wrong_owner = client.post(url, json={"role_map": TRANSCRIPT["role_map"]}, headers=OTHER_OWNER_HEADER)
    assert wrong_owner.status_code == 404
    storage.get_json.assert_not_called()

    cases = [
        {"Speaker 0": "therapist"},
        {**TRANSCRIPT["role_map"], "Speaker 2": "client"},
        {"Speaker 0": "therapist", "Speaker 1": "observer"},
    ]
    for role_map in cases:
        invalid = client.post(url, json={"role_map": role_map}, headers=OWNER_HEADER)
        assert invalid.status_code == 422
    publish.assert_not_called()

    submission = post_sessions(client, [TRANSCRIPT])
    assert submission.status_code == 202
    publish.reset_mock()
    transcript_job = submission.json()[0]["job_id"]
    wrong_stage = client.post(
        f"/sessions/{transcript_job}/roles", json={"role_map": TRANSCRIPT["role_map"]}, headers=OWNER_HEADER
    )
    assert wrong_stage.status_code == 409
    publish.assert_not_called()


def test_role_confirmation_can_retry_after_failed_publish(media_ready_for_roles):
    client, db_path, _, publish, job_id, _, _ = media_ready_for_roles
    url = f"/sessions/{job_id}/roles"
    payload = {"role_map": TRANSCRIPT["role_map"]}
    publish.side_effect = pika.exceptions.UnroutableError([])

    failed = client.post(url, json=payload, headers=OWNER_HEADER)

    assert failed.status_code == 503
    assert read_jobs(db_path)[job_id]["stage"] == "waiting_role_confirmation"

    def worker_starts_before_confirm(*_args):
        apply_job_event(
            db_path,
            JobEventMessage(job_id=job_id, stage=JobStage.ANALYZING, status=JobStatus.RUNNING),
        )

    publish.side_effect = worker_starts_before_confirm
    retried = client.post(url, json=payload, headers=OWNER_HEADER)
    assert retried.status_code == 202
    assert retried.json()["stage"] == "analyzing"
    assert publish.call_count == 2


def test_media_submission_through_result_with_simulated_workers(tmp_path, monkeypatch):
    publisher_connection = Mock()
    publisher_channel = publisher_connection.channel.return_value
    consumer_connection = MagicMock()
    consumer_channel = consumer_connection.__enter__.return_value.channel.return_value
    monkeypatch.setattr(mq, "connect_with_retry", lambda: publisher_connection)
    monkeypatch.setattr(events_consumer.pika, "BlockingConnection", lambda _parameters: consumer_connection)
    deliveries = Queue()
    acknowledgements = Queue()

    def consume(*_args, **_kwargs):
        while True:
            try:
                tag, body = deliveries.get(timeout=0.01)
            except Empty:
                yield None, None, None
            else:
                yield SimpleNamespace(delivery_tag=tag), None, body

    def deliver_event(tag, event):
        deliveries.put((tag, event.model_dump_json().encode()))
        assert acknowledgements.get(timeout=2) == tag

    consumer_channel.consume.side_effect = consume
    consumer_channel.basic_ack.side_effect = lambda *, delivery_tag: acknowledgements.put(delivery_tag)

    objects = {}
    s3_client = Mock()

    def upload_media(file, _bucket, key):
        objects[key] = file.read()

    s3_client.upload_fileobj.side_effect = upload_media
    s3_client.get_object.side_effect = lambda *, Bucket, Key: {"Body": BytesIO(objects[Key])}
    monkeypatch.setattr(s3.boto3, "client", lambda *_args, **_kwargs: s3_client)

    with TestClient(create_app(tmp_path / "jobs.sqlite", owner_tokens=OWNER_TOKENS)) as client:
        submitted = post_sessions(
            client, [MEDIA], ("recording", ("video.mp4", b"sample", "video/mp4"))
        )
        assert submitted.status_code == 202
        job_id = submitted.json()[0]["job_id"]
        session_url = f"/sessions/{job_id}"
        media_message, = publisher_channel.basic_publish.call_args_list
        assert media_message.kwargs["routing_key"] == QUEUE_MEDIA_JOBS
        media_job = MediaJobMessage.model_validate_json(media_message.kwargs["body"])
        assert media_job.job_id == job_id
        assert objects[media_job.media_key] == b"sample"

        transcript_key = f"transcripts/{job_id}.json"
        audio_key = f"audio/{job_id}.wav"
        objects[transcript_key] = json.dumps(TRANSCRIPT["turns"]).encode()
        objects[audio_key] = b"sample audio"
        deliver_event(
            1,
            JobEventMessage(
                job_id=job_id, stage=JobStage.WAITING_ROLE_CONFIRMATION, status=JobStatus.WAITING,
                data={"transcript_key": transcript_key, "audio_key": audio_key},
            ),
        )
        transcript = client.get(f"{session_url}/transcript", headers=OWNER_HEADER)
        assert transcript.status_code == 200
        assert transcript.json() == TRANSCRIPT["turns"]

        roles = client.post(f"{session_url}/roles", headers=OWNER_HEADER, json={"role_map": TRANSCRIPT["role_map"]})
        assert roles.status_code == 202
        assert roles.json()["stage"] == "queued_analysis"
        _, analysis_message = publisher_channel.basic_publish.call_args_list
        assert analysis_message.kwargs["routing_key"] == QUEUE_ANALYSIS_JOBS
        assert AnalysisJobMessage.model_validate_json(analysis_message.kwargs["body"]) == AnalysisJobMessage(
            job_id=job_id, transcript_key=transcript_key, audio_key=audio_key,
            source_type="media", role_map=TRANSCRIPT["role_map"],
        )

        result_key = f"results/{job_id}.json"
        result = {"findings": [{"topic": "Work", "turn_id": "t2"}], "follow_up_questions": ["What changed?"]}
        objects[result_key] = json.dumps(result).encode()
        deliver_event(
            2,
            JobEventMessage(
                job_id=job_id, stage=JobStage.COMPLETED, status=JobStatus.FINISHED,
                data={"result_key": result_key},
            ),
        )
        status = client.get(session_url, headers=OWNER_HEADER)
        assert status.status_code == 200
        assert (status.json()["job_id"], status.json()["stage"], status.json()["status"]) == (
            job_id, "completed", "finished",
        )
        response = client.get(f"{session_url}/result", headers=OWNER_HEADER)
        assert response.status_code == 200
        assert response.json() == result

    consumer_channel.consume.assert_called_once_with(QUEUE_JOB_EVENTS, auto_ack=False, inactivity_timeout=0.5)


def test_owner_can_save_update_list_and_remove_only_verified_bookmarks(setup_api, caplog):
    client, db_path, storage, _ = setup_api
    caplog.set_level("INFO")
    session, = post_sessions(client, [{
        **TRANSCRIPT, "turns": [TRANSCRIPT["turns"][0], {**TRANSCRIPT["turns"][1], "id": "client/turn"}],
    }]).json()
    job_id = session["job_id"]
    root = f"/sessions/{job_id}/bookmarks"
    path = f"{root}/client%2Fturn"
    assert client.put(path, headers=OWNER_HEADER, json={}).status_code == 409

    quote = {
        "turn_id": "client/turn", "text": "I felt good.", "speaker": "Speaker 1", "start_time": 2, "end_time": 4,
        "playback": {"type": "youtube", "url": "https://www.youtube.com/watch?v=7LD8iC4NqXM&t=222s"},
    }
    storage.get_json.return_value = {
        "job_id": job_id,
        "findings": [{"id": "f1", "kind": "happiness", "topic": "work", "summary": "Work", "evidence": [quote]}],
        "follow_up_questions": [{"id": "q1", "question": "What helped?", "evidence": [quote]}],
    }
    apply_job_event(db_path, JobEventMessage(
        job_id=job_id, stage=JobStage.COMPLETED, status=JobStatus.FINISHED,
        data={"result_key": f"results/{job_id}.json"},
    ))
    storage.get_json.reset_mock()
    assert client.get(root, headers=OWNER_HEADER).json() == []
    assert client.get(root, headers=OTHER_OWNER_HEADER).status_code == 404
    assert client.put(path, headers=OTHER_OWNER_HEADER, json={"note": "other"}).status_code == 404
    assert client.delete(path, headers=OTHER_OWNER_HEADER).status_code == 404
    storage.get_json.assert_not_called()

    assert client.put(f"{root}/unverified-turn", headers=OWNER_HEADER, json={}).status_code == 404
    assert client.put(path, headers=OWNER_HEADER, json={}).status_code == 200
    note = "Private bookmark note"
    updated = client.put(path, headers=OWNER_HEADER, json={"note": note})
    assert updated.status_code == 200
    assert updated.headers["cache-control"] == "private, no-store"
    assert updated.json() == {"job_id": job_id, "turn_id": quote["turn_id"], "note": note, "quote": quote}
    assert client.get(root, headers=OWNER_HEADER).json() == [updated.json()]
    assert note not in caplog.text
    assert client.delete(path, headers=OWNER_HEADER).status_code == 204
    assert client.delete(path, headers=OWNER_HEADER).status_code == 204
    assert client.get(root, headers=OWNER_HEADER).json() == []
    assert client.get(f"/sessions/{job_id}/result", headers=OWNER_HEADER).json()["findings"][0]["evidence"] == [quote]


def test_transcript_submission_through_analysis_worker_to_api_result(tmp_path, monkeypatch):
    worker_connection = MagicMock()
    analysis_channel = worker_connection.__enter__.return_value.channel.return_value
    publisher_channel = worker_connection.channel.return_value
    api_connection = MagicMock()
    event_channel = api_connection.__enter__.return_value.channel.return_value
    monkeypatch.setattr(mq, "connect_with_retry", lambda: worker_connection)
    monkeypatch.setattr(events_consumer.pika, "BlockingConnection", lambda _parameters: api_connection)
    monkeypatch.setattr(analysis_worker, "load_dotenv", Mock())
    monkeypatch.setenv("USE_MOCK_LLM", "true")

    analysis_deliveries = Queue()
    event_deliveries = Queue()
    applied_events = Queue()
    published_events = []

    def publish(*, routing_key, body, properties, mandatory, **_kwargs):
        assert mandatory
        if routing_key == QUEUE_ANALYSIS_JOBS:
            analysis_deliveries.put((body, properties))
        else:
            assert routing_key == QUEUE_JOB_EVENTS
            published_events.append(JobEventMessage.model_validate_json(body))
            event_deliveries.put((len(published_events), body, properties))

    def consume_analysis():
        registration = analysis_channel.basic_consume.call_args.kwargs
        assert registration["queue"] == QUEUE_ANALYSIS_JOBS
        body, properties = analysis_deliveries.get_nowait()
        registration["on_message_callback"](analysis_channel, SimpleNamespace(delivery_tag=1), properties, body)

    def consume_events(*_args, **_kwargs):
        while True:
            try:
                tag, body, properties = event_deliveries.get(timeout=0.01)
            except Empty:
                yield None, None, None
            else:
                yield SimpleNamespace(delivery_tag=tag), properties, body

    publisher_channel.basic_publish.side_effect = publish
    analysis_channel.start_consuming.side_effect = consume_analysis
    event_channel.consume.side_effect = consume_events
    event_channel.basic_ack.side_effect = lambda *, delivery_tag: applied_events.put(delivery_tag)

    objects = {}
    s3_client = Mock()

    def read_object(*, Bucket, Key):
        if Key not in objects:
            raise ClientError({"Error": {"Code": "NoSuchKey"}}, "GetObject")
        return {"Body": BytesIO(objects[Key])}

    def write_object(*, Bucket, Key, Body, ContentType):
        objects[Key] = Body

    s3_client.get_object.side_effect = read_object
    s3_client.put_object.side_effect = write_object
    monkeypatch.setattr(s3.boto3, "client", lambda *_args, **_kwargs: s3_client)

    with TestClient(create_app(tmp_path / "jobs.sqlite", owner_tokens=OWNER_TOKENS)) as client:
        submitted = post_sessions(client, [TRANSCRIPT])
        assert submitted.status_code == 202
        queued, = submitted.json()
        job_id = queued["job_id"]
        assert queued["stage"] == "queued_analysis"

        analysis_worker.main()
        assert [applied_events.get(timeout=2) for _ in range(2)] == [1, 2]
        status = client.get(f"/sessions/{job_id}", headers=OWNER_HEADER)
        result = client.get(f"/sessions/{job_id}/result", headers=OWNER_HEADER)

    assert status.status_code == result.status_code == 200
    assert (status.json()["job_id"], status.json()["stage"], status.json()["status"]) == (
        job_id, "completed", "finished",
    )
    assert [(event.job_id, event.stage) for event in published_events] == [
        (job_id, JobStage.ANALYZING), (job_id, JobStage.COMPLETED),
    ]
    analysis_channel.basic_ack.assert_called_once_with(delivery_tag=1)
    result_key = published_events[-1].data["result_key"]
    assert result_key == f"results/{job_id}.json"
    assert result.json() == json.loads(objects[result_key])
    assert result.json()["job_id"] == job_id
    finding, = result.json()["findings"]
    question, = result.json()["follow_up_questions"]
    quote, = finding["evidence"]
    assert question["evidence"] == [quote]
    assert (quote["turn_id"], quote["text"], quote["start_time"], quote["end_time"]) == ("t2", "I felt good.", 2, 4)
    assert quote["playback"]["type"] == "youtube"
    assert parse_qs(urlparse(quote["playback"]["url"]).query) == {"v": ["7LD8iC4NqXM"], "t": ["222s"]}


def test_queue_publisher_requires_broker_confirmation_for_submissions(monkeypatch):
    connection = Mock()
    channel = connection.channel.return_value
    monkeypatch.setattr(mq, "connect_with_retry", lambda: connection)
    channel.basic_publish.side_effect = pika.exceptions.UnroutableError([])
    message = MediaJobMessage(job_id="job-1", media_key="raw/job-1/media")

    with pytest.raises(pika.exceptions.UnroutableError):
        mq.publish_message(QUEUE_MEDIA_JOBS, message, confirm_delivery=True)

    channel.confirm_delivery.assert_called_once_with()
    assert channel.basic_publish.call_args.kwargs["mandatory"] is True
    assert channel.basic_publish.call_args.kwargs["routing_key"] == QUEUE_MEDIA_JOBS
    connection.close.assert_called_once_with()

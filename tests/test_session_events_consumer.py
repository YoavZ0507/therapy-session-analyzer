"""Test the job-events consumer and SQLite migration without a live broker."""

import sqlite3
from contextlib import closing
from queue import Empty, Queue
from threading import Event
from types import SimpleNamespace
from unittest.mock import MagicMock, Mock

from fastapi.testclient import TestClient

from session_api import db, events_consumer
from session_api.main import create_app
from shared.schemas import QUEUE_JOB_EVENTS, JobEventMessage, JobStage, JobStatus


def test_lifespan_consumes_events_and_acknowledges_after_database_commit(tmp_path, monkeypatch):
    db_path = tmp_path / "jobs.sqlite"
    db.initialize(db_path)
    with closing(sqlite3.connect(db_path)) as connection, connection:
        connection.execute(
            """
            INSERT INTO jobs (job_id, owner_id, title, source_type, stage, status)
            VALUES ('job-1', 'owner', 'Session', 'media', 'queued_media', 'waiting')
            """
        )

    broker = MagicMock()
    channel = broker.__enter__.return_value.channel.return_value
    deliveries = Queue()
    acknowledged = Queue()

    def consume(*_args, **_kwargs):
        while True:
            try:
                tag, body = deliveries.get(timeout=0.01)
            except Empty:
                yield None, None, None
            else:
                yield SimpleNamespace(delivery_tag=tag), None, body

    def acknowledge(*, delivery_tag):
        acknowledged.put((delivery_tag, db.get_job(db_path, "owner", "job-1").stage))

    channel.consume.side_effect = consume
    channel.basic_ack.side_effect = acknowledge
    monkeypatch.setattr(events_consumer.pika, "BlockingConnection", lambda _parameters: broker)
    with TestClient(create_app(db_path, owner_tokens={"owner": "test-owner-token"})) as client:
        deliveries.put((1, b"invalid json"))
        event = JobEventMessage(job_id="job-1", stage=JobStage.PROCESSING_MEDIA, status=JobStatus.RUNNING)
        deliveries.put((2, event.model_dump_json().encode()))
        assert acknowledged.get(timeout=2) == (2, JobStage.PROCESSING_MEDIA)
        response = client.get("/sessions/job-1", headers={"Authorization": "Bearer test-owner-token"})
        assert response.json()["status"] == "running"

    channel.consume.assert_called_once_with(QUEUE_JOB_EVENTS, auto_ack=False, inactivity_timeout=0.5)
    channel.basic_reject.assert_called_once_with(delivery_tag=1, requeue=False)
    channel.basic_ack.assert_called_once_with(delivery_tag=2)
    broker.__exit__.assert_called_once()


def test_database_failure_leaves_delivery_unacknowledged_and_reconnects(tmp_path, monkeypatch):
    stop = Event()
    monkeypatch.setattr(stop, "wait", lambda _timeout: stop.is_set())
    first_broker, second_broker = MagicMock(), MagicMock()
    first_channel = first_broker.__enter__.return_value.channel.return_value
    second_channel = second_broker.__enter__.return_value.channel.return_value
    event = JobEventMessage(job_id="job-1", stage=JobStage.PROCESSING_MEDIA, status=JobStatus.RUNNING)
    body = event.model_dump_json().encode()
    first_channel.consume.return_value = [(SimpleNamespace(delivery_tag=1), None, body)]
    second_channel.consume.return_value = [(SimpleNamespace(delivery_tag=2), None, body)]
    connector = Mock(side_effect=[first_broker, second_broker])
    apply = Mock(side_effect=[sqlite3.OperationalError("database is locked"), None])
    second_channel.basic_ack.side_effect = lambda **_kwargs: stop.set()
    monkeypatch.setattr(events_consumer.pika, "BlockingConnection", connector)
    monkeypatch.setattr(events_consumer, "apply_job_event", apply)
    events_consumer.consume_job_events(tmp_path / "jobs.sqlite", stop)

    assert connector.call_count == apply.call_count == 2
    first_channel.basic_ack.assert_not_called()
    first_channel.basic_reject.assert_not_called()
    first_broker.__exit__.assert_called_once()
    second_channel.basic_ack.assert_called_once_with(delivery_tag=2)


def test_initialize_adds_artifact_and_excerpt_fields_to_existing_database(tmp_path):
    db_path = tmp_path / "jobs.sqlite"
    with closing(sqlite3.connect(db_path)) as connection, connection:
        connection.execute("""
            CREATE TABLE jobs (
                job_id TEXT PRIMARY KEY, owner_id TEXT NOT NULL, title TEXT NOT NULL,
                source_type TEXT NOT NULL, stage TEXT NOT NULL, status TEXT NOT NULL,
                media_key TEXT, transcript_key TEXT, error TEXT
            )
        """)
        connection.execute(
            """
            INSERT INTO jobs (job_id, owner_id, title, source_type, stage, status, transcript_key)
            VALUES ('job-1', 'owner', 'Existing', 'transcript', 'queued_analysis', 'waiting', 'original.json')
            """
        )

    db.initialize(db_path)
    db.initialize(db_path)
    db.apply_job_event(
        db_path,
        JobEventMessage(
            job_id="job-1", stage=JobStage.COMPLETED, status=JobStatus.FINISHED,
            data={"result_key": "result.json"},
        ),
    )

    with closing(sqlite3.connect(db_path)) as connection:
        row = connection.execute(
            "SELECT title, transcript_key, result_key, status, excerpt_fingerprint, traceparent FROM jobs"
        ).fetchone()
    assert row == ("Existing", "original.json", "result.json", "finished", None, None)

"""Exercise the Analysis Worker entry point through a simulated broker."""

from types import SimpleNamespace
from unittest.mock import MagicMock, Mock

import pytest

from analysis_worker import __main__ as worker
from shared import mq
from shared.schemas import (
    QUEUE_ANALYSIS_JOBS,
    QUEUE_JOB_EVENTS,
    AnalysisJobMessage,
    JobEventMessage,
    JobStage,
    JobStatus,
)


@pytest.fixture
def setup_worker(monkeypatch):
    connection = MagicMock()
    channel = connection.__enter__.return_value.channel.return_value
    storage = Mock()
    model = Mock()
    handler = Mock()
    publisher = Mock()
    monkeypatch.setattr(mq, "connect_with_retry", lambda: connection)
    monkeypatch.setattr(worker, "S3Storage", lambda: storage)
    monkeypatch.setattr(worker, "create_analysis_model", lambda: model)
    monkeypatch.setattr(worker, "load_dotenv", Mock())
    monkeypatch.setattr(worker, "process_analysis_job", handler)
    monkeypatch.setattr(worker, "publish_message", publisher)
    return connection, channel, storage, model, handler, publisher


def test_analysis_worker_dispatches_valid_jobs_and_rejects_invalid_messages(setup_worker):
    connection, channel, storage, model, handler, publisher = setup_worker
    job = AnalysisJobMessage(job_id="job-1", source_type="transcript", transcript_key="transcripts/job-1.json")
    event = JobEventMessage(job_id=job.job_id, stage=JobStage.COMPLETED, status=JobStatus.FINISHED)

    def process(parsed_job, *, storage, publish, model):
        publish(QUEUE_JOB_EVENTS, event)
        channel.basic_ack.assert_not_called()

    def deliver_messages():
        consumer = channel.basic_consume.call_args.kwargs
        assert consumer["queue"] == QUEUE_ANALYSIS_JOBS
        assert consumer["auto_ack"] is False
        callback = consumer["on_message_callback"]
        callback(channel, SimpleNamespace(delivery_tag=1), None, b'{"job_id": "missing-fields"}')
        handler.assert_not_called()
        callback(channel, SimpleNamespace(delivery_tag=2), None, job.model_dump_json().encode())

    handler.side_effect = process
    channel.start_consuming.side_effect = deliver_messages

    worker.main()

    assert handler.call_args.args == (job,)
    assert handler.call_args.kwargs["storage"] is storage
    assert handler.call_args.kwargs["model"] is model
    handler.assert_called_once()
    publisher.assert_called_once_with(QUEUE_JOB_EVENTS, event, confirm_delivery=True)
    channel.basic_qos.assert_called_once_with(prefetch_count=1)
    channel.basic_reject.assert_called_once_with(delivery_tag=1, requeue=False)
    channel.basic_ack.assert_called_once_with(delivery_tag=2)
    connection.__exit__.assert_called_once()


def test_handler_error_leaves_the_analysis_message_unacknowledged(setup_worker):
    connection, channel, _, _, handler, _ = setup_worker
    job = AnalysisJobMessage(job_id="job-1", source_type="transcript", transcript_key="transcripts/job-1.json")
    handler.side_effect = ConnectionError("Temporary transport error")

    def deliver_message():
        callback = channel.basic_consume.call_args.kwargs["on_message_callback"]
        callback(channel, SimpleNamespace(delivery_tag=1), None, job.model_dump_json().encode())

    channel.start_consuming.side_effect = deliver_message

    with pytest.raises(ConnectionError, match="Temporary transport error"):
        worker.main()

    handler.assert_called_once()
    channel.basic_ack.assert_not_called()
    channel.basic_reject.assert_not_called()
    connection.__exit__.assert_called_once()

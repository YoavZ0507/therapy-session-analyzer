"""Exercise the Analysis Worker entry point through a simulated broker."""

from types import SimpleNamespace
from unittest.mock import MagicMock, Mock, call

import pika
import pytest
from botocore.exceptions import ClientError
from opentelemetry.sdk.trace.export.in_memory_span_exporter import InMemorySpanExporter

from analysis_worker import __main__ as worker
from analysis_worker.jobs import process_analysis_job
from analysis_worker.llm import MockAnalysisModel, ModelResponseError
from shared import mq
from shared.schemas import (
    QUEUE_ANALYSIS_JOBS,
    QUEUE_JOB_EVENTS,
    AnalysisJobMessage,
    JobEventMessage,
    JobStage,
    JobStatus,
)

JOB = AnalysisJobMessage(
    job_id="job-1", source_type="transcript", transcript_key="transcripts/job-1.json", role_map={"Speaker 0": "client"},
)


def deliver_job(channel, tag, retries=0):
    consumer = channel.basic_consume.call_args.kwargs
    callback = consumer["on_message_callback"]
    callback(
        channel, SimpleNamespace(delivery_tag=tag), SimpleNamespace(headers={"x-retries": retries}),
        JOB.model_dump_json().encode(),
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


def test_transient_handler_failure_is_republished_with_confirmation_before_ack(setup_worker, monkeypatch):
    connection, channel, _, _, handler, _ = setup_worker
    handler.side_effect = [ConnectionError("Temporary transport error"), None]
    retry_publish = Mock(side_effect=lambda *_args, **_kwargs: channel.basic_ack.assert_not_called())
    monkeypatch.setattr(mq, "publish_message", retry_publish)

    def deliver_messages():
        deliver_job(channel, 1)
        deliver_job(channel, 2, retry_publish.call_args.kwargs["headers"]["x-retries"])

    channel.start_consuming.side_effect = deliver_messages

    worker.main()

    assert handler.call_count == 2
    retry_publish.assert_called_once_with(QUEUE_ANALYSIS_JOBS, JOB, headers={"x-retries": 1}, confirm_delivery=True)
    assert channel.basic_ack.call_args_list == [call(delivery_tag=1), call(delivery_tag=2)]
    connection.__exit__.assert_called_once()


def test_analysis_spans_measure_each_attempt_from_its_own_publication(setup_worker, monkeypatch):
    connection, channel, _, _, handler, _ = setup_worker
    publisher = connection.channel.return_value
    exporter = InMemorySpanExporter()
    first_enqueue = 1_800_000_000_000
    clock = Mock(return_value=first_enqueue)
    monkeypatch.setattr(mq, "_unix_time_ms", clock)

    def fail_first_attempt(*_args, **_kwargs):
        clock.return_value = first_enqueue + 200
        raise ConnectionError("Retry after processing")

    def deliver(tag, properties, body):
        # Use the same AMQP integer decoding as a real delivery, including 64-bit timestamps.
        decoded = pika.BasicProperties().decode(b"".join(properties.encode()))
        callback = channel.basic_consume.call_args.kwargs["on_message_callback"]
        callback(channel, SimpleNamespace(delivery_tag=tag), decoded, body)

    def deliver_messages():
        mq.publish_message(QUEUE_ANALYSIS_JOBS, JOB, confirm_delivery=True)
        first = publisher.basic_publish.call_args.kwargs
        assert first["properties"].headers == {"x-enqueued-at-ms": first_enqueue}
        clock.return_value = first_enqueue + 40
        handler.side_effect = fail_first_attempt
        deliver(1, first["properties"], first["body"])

        retry = publisher.basic_publish.call_args.kwargs
        assert retry["properties"].headers == {"x-retries": 1, "x-enqueued-at-ms": first_enqueue + 200}
        assert retry["mandatory"]
        clock.return_value = first_enqueue + 209
        handler.side_effect = None
        deliver(2, retry["properties"], retry["body"])

        for tag, timestamp in enumerate((None, "invalid", True, -1, first_enqueue + 210, first_enqueue + 209), 3):
            headers = {} if timestamp is None else {"x-enqueued-at-ms": timestamp}
            deliver(tag, pika.BasicProperties(headers=headers), first["body"])

    channel.start_consuming.side_effect = deliver_messages
    worker.main(trace_exporter=exporter)

    spans = exporter.get_finished_spans()
    assert [span.name for span in spans] == ["analyzing"] * 8
    assert [span.attributes.get("job.queue_wait_ms") for span in spans] == [40, 9, None, None, None, None, None, 0]
    assert [span.attributes.get("job.enqueued_at_ms") for span in spans] == [
        first_enqueue, first_enqueue + 200, None, None, None, None, None, first_enqueue + 209,
    ]
    assert [span.attributes.get("job.received_at_ms") for span in spans] == [
        first_enqueue + 40, first_enqueue + 209, None, None, None, None, None, first_enqueue + 209,
    ]
    assert channel.basic_ack.call_args_list == [call(delivery_tag=tag) for tag in range(1, 9)]


def test_retry_publish_failure_leaves_original_delivery_unacknowledged(setup_worker, monkeypatch):
    connection, channel, _, _, handler, publisher = setup_worker
    handler.side_effect = ConnectionError("Temporary processing error")
    monkeypatch.setattr(mq, "publish_message", Mock(side_effect=ConnectionError("Retry publish failed")))
    channel.start_consuming.side_effect = lambda: deliver_job(channel, 1)

    with pytest.raises(ConnectionError, match="Retry publish failed"):
        worker.main()

    handler.assert_called_once()
    publisher.assert_not_called()
    channel.basic_ack.assert_not_called()
    connection.__exit__.assert_called_once()


@pytest.mark.parametrize("terminal_publish_fails", [False, True], ids=["confirmed", "unconfirmed"])
def test_attempt_limit_reports_terminal_failure_before_ack(setup_worker, monkeypatch, terminal_publish_fails):
    _, channel, _, _, handler, publisher = setup_worker
    handler.side_effect = ModelResponseError("Provider unavailable")
    retry_publish = Mock()
    monkeypatch.setattr(mq, "publish_message", retry_publish)

    def publish_failure(*_args, **_kwargs):
        assert channel.basic_ack.call_args_list == [call(delivery_tag=1), call(delivery_tag=2)]
        if terminal_publish_fails:
            raise ConnectionError("Broker unavailable")

    def deliver_messages():
        deliver_job(channel, 1)
        deliver_job(channel, 2, retry_publish.call_args.kwargs["headers"]["x-retries"])
        deliver_job(channel, 3, retry_publish.call_args.kwargs["headers"]["x-retries"])

    publisher.side_effect = publish_failure
    channel.start_consuming.side_effect = deliver_messages
    expected_acks = [call(delivery_tag=1), call(delivery_tag=2)]

    if terminal_publish_fails:
        with pytest.raises(worker.EventPublicationError):
            worker.main()
    else:
        worker.main()
        expected_acks.append(call(delivery_tag=3))

    assert handler.call_count == 3
    assert [entry.kwargs["headers"]["x-retries"] for entry in retry_publish.call_args_list] == [1, 2]
    publisher.assert_called_once_with(
        QUEUE_JOB_EVENTS,
        JobEventMessage(
            job_id=JOB.job_id, stage=JobStage.ANALYZING, status=JobStatus.FAILED,
            error="The analysis provider failed after 3 attempts.",
        ),
        confirm_delivery=True,
    )
    assert channel.basic_ack.call_args_list == expected_acks


@pytest.mark.parametrize("retry_budget_exhausted", [False, True], ids=["can-retry", "exhausted"])
def test_completion_event_failure_preserves_the_saved_result(
    setup_worker, monkeypatch, retry_budget_exhausted,
):
    _, channel, storage, model, _, publisher = setup_worker
    saved_objects = {
        JOB.transcript_key: [
            {"id": "t1", "speaker": "Speaker 0", "text": "Work was hard.", "start_time": 1, "end_time": 2},
        ],
    }

    def load_object(key):
        if key not in saved_objects:
            raise ClientError({"Error": {"Code": "NoSuchKey"}}, "GetObject")
        return saved_objects[key]

    storage.get_json.side_effect = load_object
    storage.put_json.side_effect = saved_objects.__setitem__
    model.propose.side_effect = MockAnalysisModel().propose
    monkeypatch.setattr(worker, "process_analysis_job", process_analysis_job)
    retry_publish = Mock()
    monkeypatch.setattr(mq, "publish_message", retry_publish)
    publisher.side_effect = [None, ConnectionError("Completion publish failed"), None]

    def deliver_messages():
        deliver_job(channel, 1, retries=2 if retry_budget_exhausted else 0)
        deliver_job(channel, 2, retry_publish.call_args.kwargs["headers"]["x-retries"])

    channel.start_consuming.side_effect = deliver_messages
    if retry_budget_exhausted:
        with pytest.raises(worker.EventPublicationError):
            worker.main()
        retry_publish.assert_not_called()
        channel.basic_ack.assert_not_called()
        assert publisher.call_count == 2
    else:
        worker.main()
        retry_publish.assert_called_once()
        assert channel.basic_ack.call_args_list == [call(delivery_tag=1), call(delivery_tag=2)]
        assert publisher.call_count == 3
        assert publisher.call_args_list[1] == publisher.call_args_list[2]

    model.propose.assert_called_once()
    storage.put_json.assert_called_once()
    assert publisher.call_args_list[1].args[1].stage == JobStage.COMPLETED
    assert saved_objects[f"results/{JOB.job_id}.json"]["job_id"] == JOB.job_id

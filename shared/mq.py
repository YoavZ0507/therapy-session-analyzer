"""RabbitMQ connection, durable queue declaration, publishing, and retry-aware consumption."""

from __future__ import annotations

import logging
import os
import time
from typing import Callable, Type, TypeVar

import pika
from opentelemetry.context import attach, create_key, detach, get_value, set_value
from pika.adapters.blocking_connection import BlockingChannel
from pydantic import BaseModel, ValidationError

from shared.schemas import ALL_QUEUES, QUEUE_ANALYSIS_JOBS
from shared.tracing import TRACEPARENT, current_traceparent, message_trace_context

logger = logging.getLogger(__name__)
ModelT = TypeVar("ModelT", bound=BaseModel)
ANALYSIS_ENQUEUED_AT = "x-enqueued-at-ms"
_ANALYSIS_QUEUE_TIMING = create_key("analysis_queue_timing")


def _unix_time_ms() -> int:
    return time.time_ns() // 1_000_000


def analysis_queue_timing() -> dict[str, int]:
    timing = get_value(_ANALYSIS_QUEUE_TIMING)
    return timing if isinstance(timing, dict) else {}


def get_connection_parameters() -> pika.ConnectionParameters:
    """Build RabbitMQ ConnectionParameters from environment variables."""
    host = os.getenv("RABBITMQ_HOST", "rabbitmq")
    port = int(os.getenv("RABBITMQ_PORT", "5672"))
    user = os.getenv("RABBITMQ_USER", "guest")
    password = os.getenv("RABBITMQ_PASS", "guest")
    credentials = pika.PlainCredentials(user, password)
    return pika.ConnectionParameters(
        host=host,
        port=port,
        credentials=credentials,
        heartbeat=60,
        blocked_connection_timeout=300,
    )


def connect_with_retry(max_attempts: int = 15, delay_seconds: float = 2.0) -> pika.BlockingConnection:
    """Connect to RabbitMQ with simple fixed-delay retries during container startup."""
    params = get_connection_parameters()
    last_error: Exception | None = None
    for attempt in range(1, max_attempts + 1):
        try:
            return pika.BlockingConnection(params)
        except Exception as exc:  # noqa: BLE001 - retry across transient socket/AMQP startup errors
            last_error = exc
            logger.warning("RabbitMQ connection attempt %s/%s failed: %s", attempt, max_attempts, exc)
            time.sleep(delay_seconds)
    raise RuntimeError(f"Could not connect to RabbitMQ after {max_attempts} attempts") from last_error


def declare_queues(channel: BlockingChannel) -> None:
    """Declare all system queues as durable so messages survive broker/worker restarts."""
    for queue_name in ALL_QUEUES:
        channel.queue_declare(queue=queue_name, durable=True)


def publish_message(
    queue_name: str,
    message: BaseModel,
    *,
    headers: dict[str, int | str] | None = None,
    channel: BlockingChannel | None = None,
    confirm_delivery: bool = False,
) -> None:
    """Publish a Pydantic model as a persistent JSON message to a durable queue."""
    delivery_headers = dict(headers or {})
    delivery_headers.pop(TRACEPARENT, None)
    if (traceparent := current_traceparent()) is not None:
        delivery_headers[TRACEPARENT] = traceparent
    connection = None
    try:
        if channel is None:
            connection = connect_with_retry()
            channel = connection.channel()
            declare_queues(channel)
        if confirm_delivery:
            channel.confirm_delivery()
        body = message.model_dump_json().encode("utf-8")
        if queue_name == QUEUE_ANALYSIS_JOBS:
            delivery_headers[ANALYSIS_ENQUEUED_AT] = _unix_time_ms()
        channel.basic_publish(
            exchange="",
            routing_key=queue_name,
            body=body,
            mandatory=confirm_delivery,
            properties=pika.BasicProperties(
                delivery_mode=pika.DeliveryMode.Persistent,
                content_type="application/json",
                headers=delivery_headers,
            ),
        )
    finally:
        if connection is not None and connection.is_open:
            try:
                connection.close()
            except pika.exceptions.AMQPError:
                logger.warning("Could not close RabbitMQ publisher connection", exc_info=True)


def consume_queue(
    queue_name: str,
    model_cls: Type[ModelT],
    handler: Callable[[ModelT], None],
    *,
    on_permanent_failure: Callable[[ModelT | None, bytes, Exception], None] | None = None,
    max_retries: int = 3,
) -> None:
    """Consume messages with manual acknowledgments and bounded attempts.

    With retries enabled, max_retries is the total number of attempts. A delivery
    is acknowledged after handling, a confirmed retry publish, or terminal
    failure reporting. Unhandled failures leave it available for redelivery.
    """

    def _callback(ch: BlockingChannel, method, properties, body: bytes) -> None:
        received_at = _unix_time_ms() if queue_name == QUEUE_ANALYSIS_JOBS else None
        try:
            parsed = model_cls.model_validate_json(body)
        except ValidationError as exc:
            logger.warning("Rejected invalid message on %s at delivery %s", queue_name, method.delivery_tag)
            if on_permanent_failure is not None:
                on_permanent_failure(None, body, exc)
            ch.basic_reject(delivery_tag=method.delivery_tag, requeue=False)
            return

        context = message_trace_context(properties)
        if received_at is not None and properties is not None:
            enqueued_at = (properties.headers or {}).get(ANALYSIS_ENQUEUED_AT)
            if isinstance(enqueued_at, int) and not isinstance(enqueued_at, bool) and 0 < enqueued_at <= received_at:
                context = set_value(_ANALYSIS_QUEUE_TIMING, {
                    "job.enqueued_at_ms": int(enqueued_at),
                    "job.received_at_ms": received_at,
                    "job.queue_wait_ms": received_at - enqueued_at,
                }, context)
        token = attach(context)
        try:
            process_delivery(ch, method, properties, body, parsed)
        finally:
            detach(token)

    def process_delivery(ch: BlockingChannel, method, properties, body: bytes, parsed: ModelT) -> None:
        try:
            handler(parsed)
        except Exception as exc:  # noqa: BLE001 - worker loop must classify retry vs permanent failure
            if max_retries == 0:
                raise
            headers = dict(properties.headers or {}) if properties is not None else {}
            count = headers.get("x-retries", 0)
            retries = count if type(count) is int and count >= 0 else 0
            logger.warning(
                "Error processing message on %s (attempt %s): %s", queue_name, retries + 1, type(exc).__name__,
            )
            if retries + 1 < max_retries:
                headers["x-retries"] = retries + 1
                publish_message(
                    queue_name,
                    parsed,
                    headers=headers,
                    confirm_delivery=True,
                )
            elif on_permanent_failure is not None:
                on_permanent_failure(parsed, body, exc)
            else:
                raise
        ch.basic_ack(delivery_tag=method.delivery_tag)

    with connect_with_retry() as connection:
        channel = connection.channel()
        declare_queues(channel)
        channel.basic_qos(prefetch_count=1)
        channel.basic_consume(queue=queue_name, on_message_callback=_callback, auto_ack=False)
        logger.info("Listening on queue '%s'", queue_name)
        channel.start_consuming()

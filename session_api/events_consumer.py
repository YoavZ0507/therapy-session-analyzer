"""Consume job.events and acknowledge deliveries after SQLite commits."""

import logging
import sqlite3
from pathlib import Path
from threading import Event

import pika
from opentelemetry.trace import NoOpTracer, Tracer

from shared.mq import declare_queues, get_connection_parameters
from shared.schemas import QUEUE_JOB_EVENTS, JobEventMessage
from shared.tracing import job_span, message_trace_context

from .db import apply_job_event

logger = logging.getLogger(__name__)


def consume_job_events(db_path: Path, stop: Event, *, tracer: Tracer | None = None) -> None:
    tracer = tracer or NoOpTracer()
    parameters = get_connection_parameters()
    parameters.socket_timeout = 3
    parameters.stack_timeout = 5
    parameters.blocked_connection_timeout = 5

    while not stop.is_set():
        try:
            with pika.BlockingConnection(parameters) as connection:
                channel = connection.channel()
                declare_queues(channel)
                channel.basic_qos(prefetch_count=1)
                for method, properties, body in channel.consume(
                    QUEUE_JOB_EVENTS, auto_ack=False, inactivity_timeout=0.5
                ):
                    if stop.is_set():
                        return
                    if method is None:
                        continue
                    try:
                        event = JobEventMessage.model_validate_json(body)
                        with job_span(
                            tracer, event.job_id, event.stage, name=QUEUE_JOB_EVENTS,
                            context=message_trace_context(properties),
                        ):
                            apply_job_event(db_path, event)
                    except ValueError:
                        logger.warning("Rejected invalid job event at delivery %s", method.delivery_tag)
                        channel.basic_reject(delivery_tag=method.delivery_tag, requeue=False)
                    else:
                        channel.basic_ack(delivery_tag=method.delivery_tag)
        except (pika.exceptions.AMQPError, OSError, sqlite3.Error) as exc:
            # Closing the consumer connection requeues any unacknowledged delivery.
            logger.warning("Job event consumer interrupted. Retrying: %s", type(exc).__name__)
        stop.wait(2)

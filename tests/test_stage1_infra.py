"""Integration smoke tests for Stage 1 local Docker infra (RabbitMQ + SeaweedFS).

Run after `docker compose up -d rabbitmq seaweedfs`:
    pytest tests/test_stage1_infra.py
"""

from __future__ import annotations

import socket
import uuid

import pytest

from shared.mq import connect_with_retry, declare_queues, publish_message
from shared.s3 import S3Storage
from shared.schemas import QUEUE_MEDIA_JOBS, MediaJobMessage, MediaKind


def _port_open(host: str, port: int) -> bool:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sock:
        sock.settimeout(0.5)
        return sock.connect_ex((host, port)) == 0


pytestmark = pytest.mark.skipif(
    not (_port_open("localhost", 5672) and _port_open("localhost", 8333)),
    reason="Local Docker RabbitMQ (5672) and SeaweedFS (8333) are not running",
)


def test_seaweedfs_roundtrip_json() -> None:
    storage = S3Storage(endpoint_url="http://localhost:8333")
    key = f"tests/smoke-{uuid.uuid4()}.json"
    payload = {"hello": "seaweedfs", "turns": [{"id": "1", "start_time": 0.0, "end_time": 2.5}]}

    storage.put_json(key, payload)
    loaded = storage.get_json(key)
    assert loaded == payload


def test_rabbitmq_durable_requeue_on_no_ack_then_ack() -> None:
    job_id = f"smoke-{uuid.uuid4()}"
    msg = MediaJobMessage(job_id=job_id, media_key="raw/smoke/clip.mp4", media_kind=MediaKind.CLIP)

    # 1. Publish persistent message
    conn = connect_with_retry(max_attempts=3, delay_seconds=1.0)
    ch = conn.channel()
    declare_queues(ch)
    ch.queue_purge(QUEUE_MEDIA_JOBS)
    publish_message(QUEUE_MEDIA_JOBS, msg, channel=ch)
    conn.close()

    # 2. Fetch without ack and close -> broker must re-queue it
    conn_no_ack = connect_with_retry(max_attempts=3, delay_seconds=1.0)
    ch_no_ack = conn_no_ack.channel()
    method, _, body = ch_no_ack.basic_get(queue=QUEUE_MEDIA_JOBS, auto_ack=False)
    assert method is not None
    assert MediaJobMessage.model_validate_json(body).job_id == job_id
    conn_no_ack.close()

    # 3. Fetch again and ack -> queue becomes empty
    conn_ack = connect_with_retry(max_attempts=3, delay_seconds=1.0)
    ch_ack = conn_ack.channel()
    method2, _, body2 = ch_ack.basic_get(queue=QUEUE_MEDIA_JOBS, auto_ack=False)
    assert method2 is not None
    assert MediaJobMessage.model_validate_json(body2).job_id == job_id
    ch_ack.basic_ack(delivery_tag=method2.delivery_tag)

    empty_check, _, _ = ch_ack.basic_get(queue=QUEUE_MEDIA_JOBS, auto_ack=False)
    assert empty_check is None
    conn_ack.close()

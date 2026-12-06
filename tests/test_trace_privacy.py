"""Check the actual exported Session API spans for private data."""

import json
from unittest.mock import Mock

from fastapi.testclient import TestClient
from opentelemetry.sdk.trace.export.in_memory_span_exporter import InMemorySpanExporter
from opentelemetry.trace import StatusCode

from session_api import db
from session_api.main import create_app
from shared.schemas import JobEventMessage


def test_exported_spans_exclude_credentials_transcripts_and_clip_links(tmp_path, monkeypatch):
    exporter = InMemorySpanExporter()
    db_path = tmp_path / "sessions.sqlite"
    owner_token = "private-test-owner-bearer-token"
    invalid_token = "private-invalid-bearer-token"
    signing_key = "private-test-signing-key-at-least-32-bytes"
    quote_text = "private-test-transcript-text"
    private_youtube_url = "https://www.youtube.com/watch?v=private-test-source"
    headers = {"Authorization": f"Bearer {owner_token}", "Baggage": "user=private-test-baggage"}
    turn = {"id": "t1", "speaker": "client", "text": quote_text, "start_time": 0, "end_time": 1}
    storage = Mock()
    storage.get_json.return_value = [turn]
    storage.get_bytes.return_value = b"private-test-audio-body"
    app = create_app(
        db_path, storage_factory=lambda: storage, publish=Mock(), event_consumer=None,
        owner_tokens={"private-test-owner-id": owner_token}, clip_signing_key=signing_key,
        trace_exporter=exporter,
    )

    with TestClient(app, raise_server_exceptions=False) as client:
        submission = client.post("/sessions", headers=headers, files={"sessions": (None, json.dumps([{
            "title": "private-test-title", "source_type": "transcript", "youtube_url": private_youtube_url,
            "turns": [turn],
        }]))})
        assert submission.status_code == 202
        job_id = submission.json()[0]["job_id"]
        path = f"/sessions/{job_id}"
        assert client.get(f"{path}/transcript", headers=headers).json() == [turn]

        db.apply_job_event(db_path, JobEventMessage(
            job_id=job_id, stage="completed", status="finished",
            data={"result_key": "result", "quote_clips": {"quote-1": "clip"}},
        ))
        link = client.post(f"{path}/quotes/quote-1/link", headers=headers).raise_for_status().json()["url"]
        assert client.get(link).content == b"private-test-audio-body"
        assert client.get(link + "invalid").status_code == 403
        assert client.get(path, headers={"Authorization": f"Bearer {invalid_token}"}).status_code == 401
        assert client.get("/private-test-unmatched-path").status_code == 404

        def unavailable(*_args):
            raise RuntimeError(f"{owner_token} {quote_text} {link}")

        monkeypatch.setattr(db, "get_job", unavailable)
        assert client.get(path, headers=headers).status_code == 500

        exported_spans = exporter.get_finished_spans()
        cache_span, = (span for span in exported_spans if span.name == "submission.cache")
        assert cache_span.attributes == {
            "submission.item_index": 0, "job.reused": False,
            "transcription.cache_hit": False, "analysis.cache_hit": False,
        }
        spans = [span for span in exported_spans if span.name != "submission.cache"]
        assert len(spans) == 8
        assert cache_span.parent == spans[0].context
        expected = [
            ("POST", "/sessions", 202), ("GET", "/sessions/{job_id}/transcript", 200),
            ("POST", "/sessions/{job_id}/quotes/{quote_id}/link", 200),
            ("GET", "/sessions/{job_id}/quotes/{quote_id}/play", 200),
            ("GET", "/sessions/{job_id}/quotes/{quote_id}/play", 403),
            ("GET", "/sessions/{job_id}", 401), ("GET", None, 404), ("GET", "/sessions/{job_id}", 500),
        ]
        for span, (method, route, status) in zip(spans, expected, strict=True):
            attributes = {"http.request.method": method, "http.response.status_code": status}
            if route:
                attributes["http.route"] = route
            assert span.attributes == attributes
            assert span.status.status_code == (StatusCode.ERROR if status == 500 else StatusCode.UNSET)
            assert not span.events
        exported = "\n".join(span.to_json() for span in exported_spans)

    for private_value in (
        owner_token, invalid_token, signing_key, quote_text, private_youtube_url, link, job_id,
        link.rsplit(".", 1)[1], "private-test-owner-id", "private-test-baggage", "private-test-title",
        "private-test-audio-body", "private-test-unmatched-path",
    ):
        assert private_value not in exported

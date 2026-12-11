"""Test the demo rehearsal against local response doubles."""

import io
import json
import wave
from datetime import datetime, timezone
from types import SimpleNamespace
from unittest.mock import Mock

import httpx
import pytest

from scripts import rehearse_demo as demo


def test_rehearsal_checks_trace_caches_playback_and_restart(tmp_path, monkeypatch, capsys):
    media = tmp_path / "rehearsal.wav"
    media.write_bytes(b"rehearsal attachment")
    args = SimpleNamespace(
        media=media, client_speaker="Speaker 1", queue_seconds=0.001, timeout=1, restart_stack=True,
        topic="work", topic_job=["one", "two"],
    )
    job_path = "/sessions/rehearsal"
    quote_path = job_path + "/quotes/q1"
    turns = [
        {"id": "t1", "speaker": "Speaker 0", "text": "How was work?", "start_time": 0, "end_time": 1},
        {"id": "t2", "speaker": "Speaker 1", "text": "Work felt stressful.", "start_time": 1, "end_time": 2},
    ]
    quote = {**turns[1], "turn_id": "t2", "playback": {"type": "audio_clip", "url": quote_path}}
    result = {"job_id": "rehearsal", "findings": [{"evidence": [quote]}], "follow_up_questions": [{"evidence": [quote]}]}
    buffer = io.BytesIO()
    with wave.open(buffer, "wb") as wav:
        wav.setparams((1, 2, 8000, 0, "NONE", "not compressed"))
        wav.writeframes(b"\0\0" * 8000)
    state = "waiting_role_confirmation", "waiting"
    submitted = 0
    saved = []
    logged = {"session-api": [], "analysis-worker": [], "transcription-worker": []}
    commands = []

    def span(service, name, attributes, trace="0xabcdef"):
        logged[service].append(json.dumps({
            "name": name, "context": {"trace_id": trace}, "attributes": attributes,
            "start_time": datetime.now(timezone.utc).isoformat(),
        }, indent=2))

    def compose(*command):
        nonlocal state
        commands.append(command[0])
        if command[0] == "ps":
            return "analysis-worker\n"
        if command[0] == "start":
            state = "completed", "finished"
            span("analysis-worker", "analyzing", {
                "job.id": "rehearsal", "job.enqueued_at_ms": 1000, "job.received_at_ms": 6000,
                "job.queue_wait_ms": 5000,
            })
            span("session-api", "job.events", {"job.id": "rehearsal", "job.stage": "completed"})
        if command[0] == "logs":
            return "\n".join(logged[command[-1]])
        return ""

    def respond(request):
        nonlocal state, submitted
        path, method = request.url.path, request.method
        if path == "/sessions" and method == "GET":
            return httpx.Response(200, json=[])
        if request.headers.get("Authorization") == "Bearer other":
            return httpx.Response(404)
        if path == "/sessions/topics/search":
            return httpx.Response(200, json=[
                {"job_id": job_id, "title": job_id, "moments": [{}]} for job_id in ("one", "two")
            ])
        if path == "/sessions" and method == "POST":
            submitted += 1
            response = {"job_id": "rehearsal"}
            if submitted == 1:
                span("transcription-worker", "transcribing", {"job.id": "rehearsal"})
            else:
                assert b'"Speaker 1": "client"' in request.read()
                response.update(stage="completed", excerpt_match={"transcript_ready": True})
                span("session-api", "submission.cache", {
                    "submission.item_index": 0, "analysis.cache_hit": True, "transcription.cache_hit": True,
                }, trace="0x012345")
            return httpx.Response(202, json=[response])
        if path == job_path:
            return httpx.Response(200, json={"stage": state[0], "status": state[1]})
        if path == job_path + "/transcript":
            return httpx.Response(200, json=turns)
        if path == job_path + "/roles":
            assert json.loads(request.content)["role_map"]["Speaker 1"] == "client"
            state = "queued_analysis", "waiting"
            span("session-api", "confirm_roles", {"job.id": "rehearsal"})
            return httpx.Response(202)
        if path == job_path + "/result":
            return httpx.Response(200, json=result)
        if path == job_path + "/bookmarks/t2":
            item = {"turn_id": "t2", **json.loads(request.content)}
            saved.append(item)
            return httpx.Response(200, json=item)
        if path == job_path + "/bookmarks":
            return httpx.Response(200, json=saved)
        if path == quote_path + "/link":
            return httpx.Response(200, json={"url": f"http://localhost{quote_path}/play?ticket=hidden-ticket"})
        if path == quote_path + "/play":
            assert "Authorization" not in request.headers
            return httpx.Response(200, content=buffer.getvalue())
        pytest.fail(f"Unexpected request: {method} {path}")

    monkeypatch.setattr(demo, "compose", compose)
    options = {"base_url": "http://localhost", "transport": httpx.MockTransport(respond)}
    with (
        httpx.Client(headers={"Authorization": "Bearer owner"}, **options) as owner,
        httpx.Client(headers={"Authorization": "Bearer other"}, **options) as other,
        httpx.Client(**options) as playback,
    ):
        demo.rehearse(args, owner, other, playback)
    assert submitted == 2
    assert commands[:3] == ["ps", "stop", "start"]
    assert commands[-2:] == ["down", "up"]
    output = capsys.readouterr().out
    assert "New Relic job trace ID: abcdef" in output
    assert "New Relic repeat-submission trace ID: 012345" in output
    assert "hidden-ticket" not in output


def test_rehearsal_restarts_worker_when_submission_has_a_cached_excerpt(monkeypatch):
    compose = Mock(return_value="analysis-worker")
    monkeypatch.setattr(demo, "compose", compose)
    monkeypatch.setattr(demo, "submit", lambda *args: {"job_id": "cached", "excerpt_match": {"transcript_ready": True}})
    args = SimpleNamespace(media=None, topic=None)
    with httpx.Client(
        base_url="http://localhost", transport=httpx.MockTransport(lambda request: httpx.Response(200)),
    ) as client, pytest.raises(RuntimeError, match="Use a fresh rehearsal clip"):
        demo.rehearse(args, client, client, client)
    compose.assert_any_call("stop", "analysis-worker")
    assert compose.call_args.args == ("start", "analysis-worker")

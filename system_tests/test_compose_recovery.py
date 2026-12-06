"""Exercise restart recovery with an isolated Docker Compose project."""

import json
import os
import re
import subprocess
import time
import wave
from io import BytesIO
from pathlib import Path
from uuid import uuid4

import httpx
import pytest

ROOT = Path(__file__).resolve().parents[1]
HEADERS = {"Authorization": "Bearer recovery-owner-token"}
OTHER_HEADERS = {"Authorization": "Bearer recovery-other-token", "X-Owner-ID": "recovery-reviewer"}
ROLE_MAP = {"Speaker 0": "therapist", "Speaker 1": "client"}
WAIT_SECONDS = 120

pytestmark = pytest.mark.skipif(
    os.environ.get("RUN_COMPOSE_RECOVERY") != "1",
    reason="Set RUN_COMPOSE_RECOVERY=1 to run the isolated Docker Compose recovery test.",
)


@pytest.fixture
def compose(tmp_path):
    env_file = tmp_path / "compose.env"
    env_file.touch()
    command = [
        "docker", "compose", "--project-name", f"therapy-recovery-{uuid4().hex[:10]}",
        "--env-file", str(env_file), "-f", "compose.yaml", "-f", "system_tests/compose.recovery.yaml",
    ]
    env = {
        **os.environ,
        "RABBITMQ_USER": "guest",
        "RABBITMQ_PASS": "guest",
        "S3_ACCESS_KEY": "admin",
        "S3_SECRET_KEY": "secret",
        "S3_BUCKET": "therapy-recovery",
        "WORKER_TRACE_CONSOLE": "true",
    }

    def run(*args, timeout=120):
        result = subprocess.run(
            [*command, *args], cwd=ROOT, env=env, capture_output=True, timeout=timeout,
        )
        if result.returncode != 0:
            pytest.fail(f"docker compose {' '.join(args)} failed:\n{result.stderr.decode(errors='replace')}")
        return result.stdout

    try:
        yield run
    finally:
        run("down", "--volumes", "--rmi", "local")


def synthetic_video(compose):
    return compose(
        "exec", "-T", "media-worker",
        "ffmpeg", "-v", "error",
        "-f", "lavfi", "-i", "color=s=160x120:d=4:r=10",
        "-f", "lavfi", "-i", "sine=frequency=440:sample_rate=16000:duration=4",
        "-c:v", "mpeg4", "-c:a", "aac", "-movflags", "frag_keyframe+empty_moov",
        "-f", "mp4", "pipe:1",
    )


def wait_for_api(compose):
    address = compose("port", "session-api", "8000").decode().strip()
    api_url = f"http://{address}"
    deadline = time.monotonic() + WAIT_SECONDS
    while time.monotonic() < deadline:
        try:
            if httpx.get(f"{api_url}/openapi.json", timeout=3, trust_env=False).status_code == 200:
                return api_url
        except httpx.RequestError:
            pass
        time.sleep(0.5)
    pytest.fail(f"Session API did not become ready.\n{compose('ps', '--all').decode()}")


def wait_for_stage(client, session_url, expected_stage):
    deadline = time.monotonic() + WAIT_SECONDS
    while time.monotonic() < deadline:
        response = client.get(session_url)
        response.raise_for_status()
        job = response.json()
        if job["stage"] == expected_stage:
            return job
        assert job["status"] != "failed", job
        time.sleep(0.5)
    pytest.fail(f"Expected {expected_stage} for {session_url}. Last state: {job}")


def console_spans(logs):
    decoder = json.JSONDecoder()
    for match in re.finditer(r"(?m)^\{", logs):
        span, _ = decoder.raw_decode(logs, match.start())
        yield span


def test_compose_recovers_same_job_after_worker_and_stack_restart(compose):
    compose("up", "--build", "-d", timeout=600)
    api_url = wait_for_api(compose)
    compose("stop", "analysis-worker")
    video = synthetic_video(compose)

    manifest = [{
        "title": "Compose recovery test", "source_type": "media", "media_kind": "full",
        "file_field": "video", "start_seconds": 1, "duration_seconds": 2,
    }]
    with httpx.Client(base_url=api_url, headers=HEADERS, timeout=10, trust_env=False) as client:
        assert client.get("/sessions").raise_for_status().json() == []
        response = client.post("/sessions", files={
            "sessions": (None, json.dumps(manifest)),
            "video": ("synthetic.mp4", video, "video/mp4"),
        })
        assert response.status_code == 202, response.text
        job, = response.json()
        assert (job["stage"], job["status"]) == ("queued_media", "waiting"), job
        job_id = job["job_id"]
        session_url = f"/sessions/{job_id}"

        waiting = wait_for_stage(client, session_url, "waiting_role_confirmation")
        assert (waiting["job_id"], waiting["status"]) == (job_id, "waiting")
        transcript = client.get(f"{session_url}/transcript").raise_for_status().json()
        assert [turn["speaker"] for turn in transcript] == ["Speaker 0", "Speaker 1"]

        response = client.post(f"{session_url}/roles", json={"role_map": ROLE_MAP})
        assert response.status_code == 202, response.text
        queued = client.get(session_url).raise_for_status().json()
        assert (queued["job_id"], queued["stage"], queued["status"]) == (job_id, "queued_analysis", "waiting")
        queues = compose("exec", "-T", "rabbitmq", "rabbitmqctl", "-q", "list_queues", "name", "messages_ready")
        assert ["analysis.jobs", "1"] in [line.split() for line in queues.decode().splitlines()]

        compose("start", "analysis-worker")
        completed = wait_for_stage(client, session_url, "completed")
        assert (completed["job_id"], completed["status"]) == (job_id, "finished")
        result = client.get(f"{session_url}/result").raise_for_status().json()
        assert result["job_id"] == job_id
        finding, = result["findings"]
        quote, = finding["evidence"]
        question, = result["follow_up_questions"]
        assert question["rationale"] and question["evidence"] == [quote]
        assert quote["turn_id"] == transcript[1]["id"]
        assert quote["text"] == transcript[1]["text"]
        playback = quote["playback"]
        assert playback["type"] == "audio_clip"
        bookmarks_path = f"{session_url}/bookmarks"
        note = "Private recovery bookmark note"
        bookmark = client.put(
            f"{bookmarks_path}/{quote['turn_id']}", json={"note": note},
        ).raise_for_status().json()
        assert bookmark == {"job_id": job_id, "turn_id": quote["turn_id"], "note": note, "quote": quote}
        assert client.get(bookmarks_path, headers=OTHER_HEADERS).status_code == 404
        link_path = f"{playback['url']}/link"
        assert client.post(link_path, headers=OTHER_HEADERS).status_code == 404
        signed_url = client.post(link_path).raise_for_status().json()["url"]
        clip = httpx.get(signed_url, trust_env=False).raise_for_status()
        assert clip.headers["content-type"] == "audio/wav"
        with wave.open(BytesIO(clip.content)) as audio:
            assert audio.getnframes() / audio.getframerate() == pytest.approx(0.9)
        assert client.get("/sessions", headers=OTHER_HEADERS).raise_for_status().json() == []
        for private_path in (session_url, f"{session_url}/transcript", f"{session_url}/result", playback["url"]):
            assert client.get(private_path, headers=OTHER_HEADERS).status_code == 404

    api_logs_before_restart = compose("logs", "--no-color", "--no-log-prefix", "session-api").decode()
    analysis_logs = compose("logs", "--no-color", "--no-log-prefix", "analysis-worker").decode()
    api_spans = list(console_spans(api_logs_before_restart))
    job_api_spans = [span for span in api_spans if span["attributes"].get("job.id") == job_id]
    submission_span, = (span for span in api_spans if span["name"] == "POST /sessions")
    confirmation_span, = (span for span in job_api_spans if span["name"] == "confirm_roles")
    completion_span, = (
        span for span in job_api_spans
        if span["name"] == "job.events" and span["attributes"]["job.stage"] == "completed"
    )
    analysis_span, = (
        span for span in console_spans(analysis_logs)
        if span["name"] == "analyzing" and span["attributes"].get("job.id") == job_id
    )
    assert analysis_span["attributes"]["job.queue_wait_ms"] > 0
    assert confirmation_span["parent_id"] == submission_span["context"]["span_id"]
    assert analysis_span["parent_id"] == confirmation_span["context"]["span_id"]
    assert {
        span["context"]["trace_id"] for span in (submission_span, confirmation_span, analysis_span, completion_span)
    } == {submission_span["context"]["trace_id"]}
    signature = httpx.URL(signed_url).params["ticket"].rsplit(".", 1)[1]
    for service, stages in (
        ("media-worker", ("processing_media", "clipping_quotes")),
        ("transcription-worker", ("transcribing",)),
        ("analysis-worker", ("analyzing",)),
    ):
        worker_logs = analysis_logs if service == "analysis-worker" else compose("logs", "--no-color", service).decode()
        assert f'"service.name": "{service}"' in worker_logs
        assert f'"job.id": "{job_id}"' in worker_logs
        for stage in stages:
            assert f'"job.stage": "{stage}"' in worker_logs
        for private_value in ("recovery-owner-token", quote["text"], signature, note):
            assert private_value not in worker_logs
    compose("down")
    compose("up", "--build", "-d", timeout=600)
    api_url = wait_for_api(compose)
    with httpx.Client(base_url=api_url, headers=HEADERS, timeout=10, trust_env=False) as client:
        assert client.get(session_url).raise_for_status().json() == completed
        assert client.get(f"{session_url}/transcript").raise_for_status().json() == transcript
        assert client.get(f"{session_url}/result").raise_for_status().json() == result
        assert client.get(playback["url"]).raise_for_status().content == clip.content
        saved_bookmark, = client.get(bookmarks_path).raise_for_status().json()
        assert saved_bookmark == bookmark
        bookmark_link = client.post(
            f"{saved_bookmark['quote']['playback']['url']}/link",
        ).raise_for_status().json()["url"]
        assert httpx.get(bookmark_link, trust_env=False).raise_for_status().content == clip.content
        topic_path = "/sessions/topics/search"
        matches = client.get(topic_path, params={"topic": " MOCK  finding "}).raise_for_status().json()
        assert matches == [{
            "job_id": job_id, "title": manifest[0]["title"], "topic": result["topics"][0]["name"],
            "moments": result["topics"][0]["moments"],
        }]
        assert client.get(topic_path, params={"topic": "Mock finding"}, headers=OTHER_HEADERS).raise_for_status().json() == []
        repeated = client.post("/sessions", files={
            "sessions": (None, json.dumps([{**manifest[0], "title": "Same excerpt, different title"}])),
            "video": ("renamed.mp4", video, "video/mp4"),
        })
        assert repeated.status_code == 202
        repeated_job, = repeated.json()
        assert repeated_job["excerpt_match"] == {"job_id": job_id, "transcript_ready": True}
        assert (repeated_job["job_id"], repeated_job["stage"]) == (job_id, "completed")
        revised = client.post("/sessions", files={
            "sessions": (None, json.dumps([{**manifest[0], "analysis_prompt": "Focus on work."}])),
            "video": ("renamed.mp4", video, "video/mp4"),
        }).raise_for_status().json()[0]
        assert revised["job_id"] != job_id
        assert revised["stage"] == "queued_analysis"
        revision_url = f"/sessions/{revised['job_id']}"
        assert client.get(f"{revision_url}/transcript").raise_for_status().json() == transcript
        wait_for_stage(client, revision_url, "completed")
    signed_path = httpx.URL(signed_url).raw_path.decode()
    assert httpx.get(f"{api_url}{signed_path}", trust_env=False).raise_for_status().content == clip.content

    api_logs_after_restart = compose("logs", "--no-color", "session-api").decode()
    for api_logs in (api_logs_before_restart, api_logs_after_restart):
        assert "Application startup complete" in api_logs
        assert '"http.route": "/sessions/{job_id}/quotes/{quote_id}/play"' in api_logs
        for private_value in ("recovery-owner-token", "recovery-other-token", quote["text"], signature, note):
            assert private_value not in api_logs

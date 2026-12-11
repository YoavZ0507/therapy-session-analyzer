"""Rehearse the video demo against a running local Compose stack."""

import argparse
import io
import json
import math
import mimetypes
import os
import re
import subprocess
import sys
import time
import wave
from datetime import datetime, timezone
from pathlib import Path
from urllib.parse import urlsplit

import httpx
from dotenv import dotenv_values


ROOT = Path(__file__).resolve().parents[1]
TRACE_FLAGS = {"SESSION_TRACE_CONSOLE": "true", "WORKER_TRACE_CONSOLE": "true"}
WORKER = "analysis-worker"


def require(condition, message):
    if not condition:
        raise RuntimeError(message)


def compose(*args):
    completed = subprocess.run(
        ["docker", "compose", *args], cwd=ROOT, env={**os.environ, **TRACE_FLAGS},
        capture_output=True, text=True, timeout=180,
    )
    require(completed.returncode == 0, f"Docker Compose {args[0]} failed (exit {completed.returncode}).")
    return completed.stdout


def checked(response, expected=200):
    require(
        response.status_code == expected,
        f"{response.request.method} returned HTTP {response.status_code}, expected {expected}.",
    )
    return response


def submit(client, manifest, file):
    mime = mimetypes.guess_type(file.name)[0] or "application/octet-stream"
    with file.open("rb") as recording:
        response = client.post("/sessions", files={
            "sessions": (None, json.dumps([manifest])), "recording": (file.name, recording, mime),
        })
    item, = checked(response, 202).json()
    require(not item.get("error") and item.get("job_id"), item.get("error") or "Submission returned no job ID.")
    return item


def wait_for_stage(client, path, stage, status, timeout):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        state = checked(client.get(path)).json()
        current = (state["stage"], state["status"])
        require(current[1] != "failed", state.get("error") or f"Job failed at {current[0]}.")
        if current == (stage, status):
            print(f"Job status: {stage} / {status}", flush=True)
            return state
        time.sleep(0.5)
    raise RuntimeError(f"Timed out waiting for {stage} / {status}.")


def confirm_roles(client, path, transcript, client_speaker):
    speakers = sorted({turn["speaker"] for turn in transcript})
    require(len(speakers) == 2, f"Expected two speaker labels. Deepgram returned: {', '.join(speakers)}.")
    print(f"Speaker labels: {', '.join(speakers)}. Review {path}/transcript in Requestly.", flush=True)
    if client_speaker is None:
        choice = input(f"Which speaker is the client? Enter 1 for {speakers[0]} or 2 for {speakers[1]}: ").strip()
        require(choice in ("1", "2"), "Role confirmation cancelled. Choose the client speaker on the next run.")
        client_speaker = speakers[int(choice) - 1]
    require(client_speaker in speakers, f"The selected client speaker is absent. Available labels: {', '.join(speakers)}.")
    roles = {speaker: ("client" if speaker == client_speaker else "therapist") for speaker in speakers}
    checked(client.post(path + "/roles", json={"role_map": roles}), 202)
    return roles


def quote_paths(result, transcript, roles, session_path):
    turns = {turn["id"]: turn for turn in transcript}
    clip_paths = {}
    for kind in ("findings", "follow_up_questions"):
        supported_clip = False
        for item in result[kind]:
            for quote in item["evidence"]:
                turn = turns.get(quote["turn_id"])
                require(
                    turn and roles.get(turn["speaker"]) == "client"
                    and all(quote[field] == turn[field] for field in ("speaker", "text", "start_time", "end_time")),
                    "A citation did not match its original client turn.",
                )
                playback = quote.get("playback") or {}
                if playback.get("type") == "audio_clip":
                    path = playback["url"]
                    require(path.startswith(session_path + "/quotes/"), "Clip route does not belong to the rehearsal job.")
                    clip_paths[path] = quote["turn_id"]
                    supported_clip = True
        if not supported_clip:
            print(f"Recording note: no playable {kind.replace('_', ' ')}. Prepare a fallback session.")
    return clip_paths


def signed_clip(owner, playback, clip_path):
    signed = checked(owner.post(f"{clip_path}/link")).json()
    parsed = urlsplit(signed["url"])
    require(parsed.path == clip_path + "/play" and bool(parsed.query), "The signed route does not match the quote clip.")
    response = checked(playback.get(parsed.path + "?" + parsed.query))
    with wave.open(io.BytesIO(response.content), "rb") as wav:
        require(wav.getnframes() > 0, "Signed playback returned an empty WAV.")
    return response.content


def spans(service, since):
    logs = compose("logs", "--no-color", "--no-log-prefix", "--since", since.isoformat(), service)
    decoder = json.JSONDecoder()
    for match in re.finditer(r"(?m)^\{", logs):
        try:
            record, _ = decoder.raw_decode(logs, match.start())
        except json.JSONDecodeError:
            continue
        if record.get("context") and record.get("attributes") is not None:
            yield record


def capture_traces(job_id, started_at, repeat_started, repeat_finished):
    api_spans = list(spans("session-api", started_at))
    job_spans = [
        span for service in ("transcription-worker", WORKER) for span in spans(service, started_at)
        if span["attributes"].get("job.id") == job_id
    ]
    job_spans.extend(span for span in api_spans if span["attributes"].get("job.id") == job_id)
    for name in ("transcribing", "confirm_roles", "analyzing"):
        require(any(span["name"] == name for span in job_spans), f"Missing {name} span. Check console trace export.")
    completed = any(span["name"] == "job.events" and span["attributes"]["job.stage"] == "completed" for span in job_spans)
    require(completed, "Missing the completion event span.")
    trace_ids = {span["context"]["trace_id"] for span in job_spans}
    require(len(trace_ids) == 1, "The job spans do not share one trace.")
    analysis = [span for span in job_spans if span["name"] == "analyzing"]
    require(any(span["attributes"].get("job.queue_wait_ms", 0) > 0 for span in analysis), "Missing a positive analysis queue wait.")
    for span in analysis:
        attributes = span["attributes"]
        print(
            f"Queue timing: enqueued={attributes.get('job.enqueued_at_ms')} ms, "
            f"received={attributes.get('job.received_at_ms')} ms, wait={attributes.get('job.queue_wait_ms')} ms"
        )
    cache_spans = [
        span for span in api_spans
        if span["name"] == "submission.cache"
        and repeat_started <= datetime.fromisoformat(span["start_time"]) <= repeat_finished
        and span["attributes"].get("submission.item_index") == 0
    ]
    require(len(cache_spans) == 1, "Could not identify exactly one cache span for the repeat submission.")
    cache_span = cache_spans[0]
    require(
        cache_span["attributes"].get("transcription.cache_hit") is True
        and cache_span["attributes"].get("analysis.cache_hit") is True,
        "The repeat submission did not report both cache hits.",
    )
    print("Cache hits: transcription=true, analysis=true")
    print(f"New Relic job trace ID: {next(iter(trace_ids)).removeprefix('0x')}")
    print(f"New Relic repeat-submission trace ID: {cache_span['context']['trace_id'].removeprefix('0x')}")


def rehearse(args, owner, other, playback):
    for client in (owner, other):
        checked(client.get("/sessions"))
    if args.topic:
        search = checked(owner.get("/sessions/topics/search", params={"topic": args.topic})).json()
        sessions = {item["job_id"] for item in search if item.get("title") and item.get("moments")}
        require(set(args.topic_job) <= sessions, "Topic search did not return both prepared sessions with moments.")
        print("Topic search returned both prepared sessions.")
    running = compose("ps", "--status", "running", "--services", WORKER).splitlines()
    require(WORKER in running, "Start analysis-worker before this rehearsal.")
    manifest = {
        "title": f"Video rehearsal {datetime.now(timezone.utc):%Y-%m-%d %H:%M:%S UTC}",
        "source_type": "media", "media_kind": "clip", "file_field": "recording",
    }
    started_at = datetime.now(timezone.utc)
    try:
        compose("stop", WORKER)
        job = submit(owner, manifest, args.media)
        path = f"/sessions/{job['job_id']}"
        print(f"Rehearsal job ID: {job['job_id']}", flush=True)
        require(job.get("excerpt_match") is None, "Use a fresh rehearsal clip with no saved excerpt under this owner.")
        wait_for_stage(owner, path, "waiting_role_confirmation", "waiting", args.timeout)
        transcript = checked(owner.get(path + "/transcript")).json()
        roles = confirm_roles(owner, path, transcript, args.client_speaker)
        wait_for_stage(owner, path, "queued_analysis", "waiting", args.timeout)
        time.sleep(args.queue_seconds)
    finally:
        compose("start", WORKER)

    finished = wait_for_stage(owner, path, "completed", "finished", args.timeout)
    result = checked(owner.get(path + "/result")).json()
    require(result["job_id"] == job["job_id"], "Result belongs to a different job.")
    clips = quote_paths(result, transcript, roles, path)
    require(clips, "The rehearsal result has no playable quote. Try a clip with clearer client evidence.")
    print(f"Verified {len(clips)} distinct playable quotes.")
    clip, turn_id = next(iter(clips.items()))
    bookmarks = f"{path}/bookmarks"
    note = "Synthetic rehearsal bookmark"
    saved = checked(owner.put(f"{bookmarks}/{turn_id}", json={"note": note})).json()
    require(saved["turn_id"] == turn_id and saved["note"] == note, "Bookmark was not saved.")
    require(saved in checked(owner.get(bookmarks)).json(), "Saved bookmark was not returned.")
    audio = signed_clip(owner, playback, clip)
    checked(other.get(path), 404)
    checked(other.post(clip + "/link"), 404)
    print("Second user: HTTP 404 for job status and new clip link.")

    repeat_started = datetime.now(timezone.utc)
    repeat = submit(owner, {**manifest, "role_map": roles}, args.media)
    repeat_finished = datetime.now(timezone.utc)
    require(
        repeat["job_id"] == job["job_id"] and repeat["stage"] == "completed"
        and (repeat.get("excerpt_match") or {}).get("transcript_ready") is True,
        "Repeat submission did not reuse the completed job and ready transcript.",
    )
    capture_traces(job["job_id"], started_at, repeat_started, repeat_finished)

    if args.restart_stack:
        try:
            compose("down")
        finally:
            compose("up", "-d", "--wait")
        require(checked(owner.get(path)).json() == finished, "Job status changed after restarting Compose.")
        require(checked(owner.get(path + "/result")).json() == result, "Saved result changed after restarting Compose.")
        require(saved in checked(owner.get(bookmarks)).json(), "Bookmark did not persist after restarting Compose.")
        require(signed_clip(owner, playback, clip) == audio, "Stored WAV changed after restarting Compose.")
        checked(other.get(path), 404)
        checked(other.post(clip + "/link"), 404)
        print("Compose restart verified: job, result, bookmark, WAV, and owner-only access persisted.")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("media", type=Path, help="fresh pre-cut synthetic or authorized rehearsal audio/video")
    parser.add_argument("--client-speaker", help='client label, for example "Speaker 1"; omit to confirm interactively')
    parser.add_argument("--queue-seconds", type=float, default=5, help="seconds to hold the analysis job in the queue")
    parser.add_argument("--timeout", type=float, default=120, help="maximum seconds to wait for each job stage")
    parser.add_argument("--restart-stack", action="store_true", help="also run Compose down/up and verify persistence")
    parser.add_argument("--topic", help="shared topic to look up in two already completed sessions")
    parser.add_argument("--topic-job", action="append", default=[], help="expected search job ID; pass twice with --topic")
    args = parser.parse_args()
    if not args.media.is_file() or args.media.stat().st_size == 0:
        parser.error("media must be a non-empty file")
    if not all(math.isfinite(value) and value > 0 for value in (args.queue_seconds, args.timeout)):
        parser.error("queue-seconds and timeout must be finite and positive")
    if (args.topic or args.topic_job) and (not args.topic or len(args.topic_job) != 2 or len(set(args.topic_job)) != 2):
        parser.error("--topic requires two distinct --topic-job values")

    settings = {**dotenv_values(ROOT / ".env"), **os.environ}
    tokens = [settings.get("SESSION_USER_1_TOKEN"), settings.get("SESSION_USER_2_TOKEN")]
    require(all(tokens) and tokens[0] != tokens[1], "Set two distinct test user tokens in .env.")
    options = {"base_url": "http://127.0.0.1:8000", "timeout": 15, "trust_env": False}
    with (
        httpx.Client(headers={"Authorization": f"Bearer {tokens[0]}"}, **options) as owner,
        httpx.Client(headers={"Authorization": f"Bearer {tokens[1]}"}, **options) as other,
        httpx.Client(**options) as playback,
    ):
        rehearse(args, owner, other, playback)
    print("Local rehearsal checks passed. Open the printed trace IDs in New Relic to verify remote visibility.")


if __name__ == "__main__":
    try:
        main()
    except (RuntimeError, OSError, EOFError, httpx.RequestError, subprocess.TimeoutExpired, wave.Error) as error:
        message = "Could not reach the local API." if isinstance(error, httpx.RequestError) else str(error)
        sys.exit(f"Rehearsal failed: {message}")

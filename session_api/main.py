"""FastAPI entry point for session submission, status, and artifacts."""

import json
import logging
import os
import sqlite3
from collections.abc import Callable, Mapping
from contextlib import asynccontextmanager
from datetime import datetime, timezone
from functools import partial
from pathlib import Path
from threading import Event, Thread
from typing import Annotated

from botocore.exceptions import BotoCoreError, ClientError
from fastapi import FastAPI, Form, HTTPException, Query, Request, Response
from opentelemetry.sdk.trace.export import SpanExporter
from pydantic import JsonValue, TypeAdapter
from starlette.concurrency import run_in_threadpool

from shared.analysis_results import AnalysisResult, VerifiedQuote, group_topics, normalize_topic
from shared.mq import publish_message
from shared.s3 import S3Storage
from shared.schemas import JobStage, Turn

from . import db
from .auth import OwnerId, load_owner_token_hashes
from .clip_links import issue_clip_ticket, load_clip_signing_key, verify_clip_ticket
from .events_consumer import consume_job_events
from .roles import confirm_roles
from .schemas import (
    Bookmark,
    BookmarkUpdate,
    QuoteClipLink,
    RoleConfirmation,
    SessionStatus,
    SubmissionResult,
    TopicSearchMatch,
    transcript_adapter,
)
from .submission import Publisher, submit_sessions
from .tracing import RequestTracingMiddleware, create_request_tracer_provider

logger = logging.getLogger(__name__)
result_adapter = TypeAdapter(dict[str, JsonValue])


def create_app(
    db_path: Path | None = None,
    *,
    storage_factory: Callable[[], S3Storage] = S3Storage,
    publish: Publisher = partial(publish_message, confirm_delivery=True),
    event_consumer: Callable[[Path, Event], None] | None = consume_job_events,
    owner_tokens: Mapping[str, str] | None = None,
    clip_signing_key: str | None = None,
    trace_exporter: SpanExporter | None = None,
) -> FastAPI:
    db_path = db_path or Path(os.getenv("SESSION_DB_PATH", "sessions.sqlite"))

    @asynccontextmanager
    async def lifespan(app: FastAPI):
        app.state.owner_token_hashes = load_owner_token_hashes(owner_tokens)
        app.state.clip_signing_key = load_clip_signing_key(clip_signing_key)
        await run_in_threadpool(db.initialize, db_path)
        provider = create_request_tracer_provider(trace_exporter)
        app.state.request_tracer = provider.get_tracer(__name__) if provider is not None else None
        stop = Event()
        consumer = None
        try:
            if event_consumer is not None:
                consumer_kwargs = {"tracer": app.state.request_tracer} if event_consumer is consume_job_events else {}
                consumer = Thread(
                    target=event_consumer, args=(db_path, stop), kwargs=consumer_kwargs, name="job-events", daemon=True,
                )
                consumer.start()
            yield
        finally:
            if consumer is not None:
                stop.set()
                await run_in_threadpool(consumer.join, 6)
            if provider is not None:
                await run_in_threadpool(provider.shutdown)

    app = FastAPI(title="Therapy Session Explorer", lifespan=lifespan)
    app.add_middleware(RequestTracingMiddleware)

    @app.post(
        "/sessions",
        status_code=202,
        response_model=list[SubmissionResult],
        response_model_exclude_none=True,
    )
    async def create_sessions(
        request: Request,
        sessions: Annotated[str, Form(media_type="multipart/form-data")],
        owner_id: OwnerId,
    ) -> list[SubmissionResult]:
        if request.headers.get("content-type", "").split(";", 1)[0].lower() != "multipart/form-data":
            raise HTTPException(415, "Submit the sessions manifest and files as multipart/form-data.")
        try:
            items = json.loads(sessions)
        except json.JSONDecodeError as exc:
            raise HTTPException(422, "sessions must contain a valid JSON array.") from exc
        if not isinstance(items, list) or not items:
            raise HTTPException(422, "sessions must be a non-empty JSON array.")
        return await run_in_threadpool(
            submit_sessions, items, await request.form(), owner_id, db_path, storage_factory, publish,
            tracer=app.state.request_tracer,
        )

    @app.get("/sessions", response_model_exclude_none=True)
    def list_sessions(owner_id: OwnerId) -> list[SessionStatus]:
        return db.list_jobs(db_path, owner_id)

    @app.get("/sessions/topics/search", response_model_exclude_none=True)
    def search_session_topics(topic: Annotated[str, Query(min_length=1)], owner_id: OwnerId) -> list[TopicSearchMatch]:
        search_key = normalize_topic(topic)
        if not search_key:
            raise HTTPException(422, "Topic must not be blank.")
        references = db.list_completed_result_references(db_path, owner_id)
        if not references:
            return []

        storage = None
        matches = []
        for reference in references:
            job_id = reference["job_id"]
            try:
                if storage is None:
                    storage = storage_factory()
                result = AnalysisResult.model_validate(storage.get_json(reference["result_key"]))
                if result.job_id != job_id:
                    raise ValueError("Stored result does not match its job.")
            except (BotoCoreError, ClientError, OSError, ValueError) as exc:
                logger.warning("Could not read analysis result for topic search on job %s (%s)", job_id, type(exc).__name__)
                raise HTTPException(502, "Could not retrieve a stored analysis result for topic search.") from exc

            for group in result.topics or group_topics(result.findings):
                if normalize_topic(group.name) == search_key:
                    matches.append(TopicSearchMatch(
                        job_id=job_id, title=reference["title"], topic=group.name,
                        moments=[
                            moment if moment.feeling is not None else moment.model_copy(update={
                                "feeling": moment.kind if moment.kind in ("happiness", "sadness") else "unclear",
                            })
                            for moment in group.moments
                        ],
                    ))
        return matches

    @app.get("/sessions/{job_id}", response_model_exclude_none=True)
    def get_session(job_id: str, owner_id: OwnerId) -> SessionStatus:
        job = db.get_job(db_path, owner_id, job_id)
        if job is None:
            raise HTTPException(404, "Session not found.")
        return job

    @app.get("/sessions/{job_id}/transcript")
    def get_transcript(job_id: str, owner_id: OwnerId) -> list[Turn]:
        reference = db.get_artifact_references(db_path, owner_id, job_id)
        if reference is None:
            raise HTTPException(404, "Session not found.")
        transcript_key = reference["transcript_key"]
        if transcript_key is None:
            raise HTTPException(409, "Transcript is not available.")

        try:
            transcript = storage_factory().get_json(transcript_key)
            return transcript_adapter.validate_python(transcript)
        except (BotoCoreError, ClientError, OSError, ValueError) as exc:
            logger.warning("Could not read transcript for job %s (%s)", job_id, type(exc).__name__)
            raise HTTPException(502, "Could not retrieve the stored transcript.") from exc

    def completed_references(job_id: str, owner_id: str) -> sqlite3.Row:
        reference = db.get_artifact_references(db_path, owner_id, job_id)
        if reference is None:
            raise HTTPException(404, "Session not found.")
        if reference["stage"] != JobStage.COMPLETED or reference["result_key"] is None:
            raise HTTPException(409, "Analysis result is not available.")
        return reference

    @app.get("/sessions/{job_id}/result")
    def get_result(job_id: str, owner_id: OwnerId) -> dict[str, JsonValue]:
        reference = completed_references(job_id, owner_id)
        try:
            result = storage_factory().get_json(reference["result_key"])
            return result_adapter.validate_python(result)
        except (BotoCoreError, ClientError, OSError, ValueError) as exc:
            logger.warning("Could not read analysis result for job %s (%s)", job_id, type(exc).__name__)
            raise HTTPException(502, "Could not retrieve the stored analysis result.") from exc

    def verified_quotes(job_id: str, result_key: str) -> dict[str, VerifiedQuote]:
        try:
            result = AnalysisResult.model_validate(storage_factory().get_json(result_key))
            if result.job_id != job_id:
                raise ValueError("Stored result does not match its job.")
        except (BotoCoreError, ClientError, OSError, ValueError) as exc:
            logger.warning("Could not read bookmark evidence for job %s (%s)", job_id, type(exc).__name__)
            raise HTTPException(502, "Could not retrieve the stored analysis result.") from exc
        quotes: dict[str, VerifiedQuote] = {}
        for item in [*result.findings, *result.follow_up_questions]:
            for evidence in item.evidence:
                quotes.setdefault(evidence.turn_id, evidence)
        return quotes

    @app.get("/sessions/{job_id}/bookmarks", response_model_exclude_none=True)
    def list_session_bookmarks(job_id: str, owner_id: OwnerId, response: Response) -> list[Bookmark]:
        reference = completed_references(job_id, owner_id)
        rows = db.list_bookmarks(db_path, owner_id, job_id)
        response.headers["Cache-Control"] = "private, no-store"
        if not rows:
            return []
        quotes = verified_quotes(job_id, reference["result_key"])
        return [
            Bookmark(job_id=job_id, turn_id=row["turn_id"], note=row["note"], quote=quote)
            for row in rows if (quote := quotes.get(row["turn_id"])) is not None
        ]

    @app.put("/sessions/{job_id}/bookmarks/{turn_id:path}", response_model_exclude_none=True)
    def put_session_bookmark(
        job_id: str, turn_id: str, update: BookmarkUpdate, owner_id: OwnerId, response: Response,
    ) -> Bookmark:
        reference = completed_references(job_id, owner_id)
        quote = verified_quotes(job_id, reference["result_key"]).get(turn_id)
        if quote is None:
            raise HTTPException(404, "Verified quote not found.")
        if not db.save_bookmark(db_path, owner_id, job_id, turn_id, update.note):
            raise HTTPException(404, "Session not found.")
        response.headers["Cache-Control"] = "private, no-store"
        return Bookmark(job_id=job_id, turn_id=turn_id, note=update.note, quote=quote)

    @app.delete("/sessions/{job_id}/bookmarks/{turn_id:path}", status_code=204)
    def delete_session_bookmark(job_id: str, turn_id: str, owner_id: OwnerId) -> Response:
        completed_references(job_id, owner_id)
        db.delete_bookmark(db_path, owner_id, job_id, turn_id)
        return Response(status_code=204)

    def quote_clip_key(job_id: str, quote_id: str, owner_id: str) -> str:
        reference = completed_references(job_id, owner_id)
        clips = json.loads(reference["quote_clips"] or "{}")
        clip_key = clips.get(quote_id)
        if clip_key is None:
            raise HTTPException(404, "Quote clip not found.")
        return clip_key

    def read_quote_clip(job_id: str, quote_id: str, owner_id: str) -> Response:
        clip_key = quote_clip_key(job_id, quote_id, owner_id)
        try:
            audio = storage_factory().get_bytes(clip_key)
        except (BotoCoreError, ClientError, OSError) as exc:
            logger.warning("Could not read quote clip for job %s (%s)", job_id, type(exc).__name__)
            raise HTTPException(502, "Could not retrieve the stored quote clip.") from exc
        return Response(content=audio, media_type="audio/wav", headers={
            "Cache-Control": "private, no-store", "Referrer-Policy": "no-referrer",
        })

    @app.get(
        "/sessions/{job_id}/quotes/{quote_id}",
        response_class=Response,
        responses={200: {"content": {"audio/wav": {}}}},
    )
    def get_quote_clip(job_id: str, quote_id: str, owner_id: OwnerId) -> Response:
        return read_quote_clip(job_id, quote_id, owner_id)

    @app.post("/sessions/{job_id}/quotes/{quote_id}/link")
    def create_quote_link(
        job_id: str, quote_id: str, owner_id: OwnerId, request: Request, response: Response,
    ) -> QuoteClipLink:
        quote_clip_key(job_id, quote_id, owner_id)
        key = app.state.clip_signing_key
        if key is None:
            raise HTTPException(503, "Quote links are not configured.")
        ticket, expires = issue_clip_ticket(key, job_id, quote_id, owner_id)
        url = request.url_for("play_quote_clip", job_id=job_id, quote_id=quote_id).include_query_params(ticket=ticket)
        response.headers["Cache-Control"] = "private, no-store"
        return QuoteClipLink(url=str(url), expires_at=datetime.fromtimestamp(expires, timezone.utc))

    @app.get(
        "/sessions/{job_id}/quotes/{quote_id}/play",
        response_class=Response,
        responses={200: {"content": {"audio/wav": {}}}},
    )
    def play_quote_clip(job_id: str, quote_id: str, ticket: str = "") -> Response:
        key = app.state.clip_signing_key
        if key is None:
            raise HTTPException(503, "Quote links are not configured.")
        owner_id = verify_clip_ticket(key, job_id, quote_id, ticket)
        if owner_id is None:
            raise HTTPException(403, "Invalid or expired quote link.")
        return read_quote_clip(job_id, quote_id, owner_id)

    @app.post("/sessions/{job_id}/roles", status_code=202, response_model_exclude_none=True)
    def confirm_session_roles(job_id: str, owner_id: OwnerId, confirmation: RoleConfirmation) -> SessionStatus:
        return confirm_roles(
            db_path, owner_id, job_id, confirmation, storage_factory, publish, tracer=app.state.request_tracer,
        )

    return app


app = create_app()

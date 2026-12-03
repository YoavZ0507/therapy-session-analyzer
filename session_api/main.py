"""FastAPI entry point for session submission."""

import json
import os
from collections.abc import Callable
from contextlib import asynccontextmanager
from functools import partial
from pathlib import Path
from typing import Annotated

from fastapi import FastAPI, Form, Header, HTTPException, Request
from starlette.concurrency import run_in_threadpool

from shared.mq import publish_message
from shared.s3 import S3Storage

from . import db
from .schemas import SubmissionResult
from .submission import Publisher, submit_sessions


def create_app(
    db_path: Path | None = None,
    *,
    storage_factory: Callable[[], S3Storage] = S3Storage,
    publish: Publisher = partial(publish_message, confirm_delivery=True),
) -> FastAPI:
    db_path = db_path or Path(os.getenv("SESSION_DB_PATH", "sessions.sqlite"))

    @asynccontextmanager
    async def lifespan(_app: FastAPI):
        await run_in_threadpool(db.initialize, db_path)
        yield

    app = FastAPI(title="Therapy Session Explorer", lifespan=lifespan)

    @app.post(
        "/sessions",
        status_code=202,
        response_model=list[SubmissionResult],
        response_model_exclude_none=True,
    )
    async def create_sessions(
        request: Request,
        sessions: Annotated[str, Form(media_type="multipart/form-data")],
        owner_id: Annotated[str, Header(alias="X-Owner-ID", min_length=1)],
    ) -> list[SubmissionResult]:
        if request.headers.get("content-type", "").split(";", 1)[0].lower() != "multipart/form-data":
            raise HTTPException(415, "Submit the sessions manifest and files as multipart/form-data.")
        owner_id = owner_id.strip()
        if not owner_id:
            raise HTTPException(422, "X-Owner-ID must not be blank.")
        try:
            items = json.loads(sessions)
        except json.JSONDecodeError as exc:
            raise HTTPException(422, "sessions must contain a valid JSON array.") from exc
        if not isinstance(items, list) or not items:
            raise HTTPException(422, "sessions must be a non-empty JSON array.")
        return await run_in_threadpool(
            submit_sessions, items, await request.form(), owner_id, db_path, storage_factory, publish
        )

    return app


app = create_app()

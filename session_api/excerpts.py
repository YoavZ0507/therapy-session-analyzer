"""Derive a stable identity from the submitted excerpt and its source."""

import json
import os
from hashlib import file_digest, sha256
from typing import BinaryIO

from dotenv import dotenv_values

from project_models import ANALYSIS_CONTRACT_VERSION, ANALYSIS_LLM_MODEL

from .auth import PROJECT_ENV_FILE
from .schemas import MediaSubmission, TranscriptSubmission


def _fingerprint(parts: tuple[object, ...]) -> str:
    payload = json.dumps(parts, sort_keys=True, separators=(",", ":"), ensure_ascii=False)
    return sha256(payload.encode("utf-8")).hexdigest()


def media_excerpt_fingerprint(submission: MediaSubmission, file: BinaryIO) -> str:
    file.seek(0)
    try:
        media_digest = file_digest(file, "sha256").hexdigest()
    finally:
        file.seek(0)
    return _fingerprint((
        submission.source_type, submission.media_kind, media_digest,
        submission.start_seconds or 0.0, submission.duration_seconds,
    ))


def transcript_excerpt_fingerprint(submission: TranscriptSubmission) -> str:
    return _fingerprint((
        submission.source_type, str(submission.youtube_url), submission.excerpt_start_seconds or 0.0,
        [turn.model_dump(mode="json") for turn in submission.turns],
    ))


def analysis_fingerprint(prompt: str | None) -> str:
    local = dotenv_values(PROJECT_ENV_FILE, interpolate=False)
    mock = os.getenv("USE_MOCK_LLM", local.get("USE_MOCK_LLM") or "true").strip().lower()
    return _fingerprint((ANALYSIS_CONTRACT_VERSION, ANALYSIS_LLM_MODEL, mock, prompt))

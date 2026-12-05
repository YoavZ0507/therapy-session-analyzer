"""Shared Pydantic schemas, queue names, and URL helpers across all 4 services."""

from __future__ import annotations

from enum import Enum
from typing import Any, Optional
from urllib.parse import parse_qs, urlencode, urlparse, urlunparse

from pydantic import BaseModel, Field, model_validator

QUEUE_MEDIA_JOBS = "media.jobs"
QUEUE_TRANSCRIBE_JOBS = "transcribe.jobs"
QUEUE_ANALYSIS_JOBS = "analysis.jobs"
QUEUE_JOB_EVENTS = "job.events"

ALL_QUEUES = (
    QUEUE_MEDIA_JOBS,
    QUEUE_TRANSCRIBE_JOBS,
    QUEUE_ANALYSIS_JOBS,
    QUEUE_JOB_EVENTS,
)


class JobStatus(str, Enum):
    """High-level execution status reported by the Session API."""

    WAITING = "waiting"
    RUNNING = "running"
    FINISHED = "finished"
    FAILED = "failed"


class JobStage(str, Enum):
    """Fine-grained pipeline stage for a session job."""

    QUEUED_MEDIA = "queued_media"
    PROCESSING_MEDIA = "processing_media"
    QUEUED_TRANSCRIPTION = "queued_transcription"
    TRANSCRIBING = "transcribing"
    WAITING_ROLE_CONFIRMATION = "waiting_role_confirmation"
    QUEUED_ANALYSIS = "queued_analysis"
    ANALYZING = "analyzing"
    CLIPPING_QUOTES = "clipping_quotes"
    COMPLETED = "completed"
    FAILED = "failed"


class SourceType(str, Enum):
    """How the session was submitted."""

    MEDIA = "media"
    TRANSCRIPT = "transcript"


class MediaKind(str, Enum):
    """Whether an uploaded media file is the full video or a pre-cut excerpt clip."""

    FULL = "full"
    CLIP = "clip"


class Turn(BaseModel):
    """Single conversational turn normalized to seconds from excerpt start."""

    id: str
    speaker: str
    text: str
    start_time: float = Field(ge=0.0, allow_inf_nan=False)
    end_time: float = Field(ge=0.0, allow_inf_nan=False)

    @model_validator(mode="after")
    def validate_time_range(self) -> "Turn":
        """Ensure end_time is not earlier than start_time."""
        if self.end_time < self.start_time:
            raise ValueError("end_time must be greater than or equal to start_time")
        return self


class QuoteClipRequest(BaseModel):
    """Requested audio slice for a verified quote."""

    quote_id: str
    start_time: float = Field(ge=0.0)
    end_time: float = Field(ge=0.0)


class MediaJobMessage(BaseModel):
    """Media worker job. For clip_quotes, media_key points to the prepared excerpt audio."""

    job_id: str
    action: str = "prepare"  # "prepare" or "clip_quotes"
    media_key: str
    media_kind: MediaKind = MediaKind.CLIP
    start_seconds: float = Field(default=0.0, ge=0.0)
    duration_seconds: Optional[float] = Field(default=None, gt=0.0)
    quote_clips: list[QuoteClipRequest] = Field(default_factory=list)
    result_key: str | None = None


class TranscribeJobMessage(BaseModel):
    """RabbitMQ payload sent to the Deepgram transcription worker."""

    job_id: str
    audio_key: str


class AnalysisJobMessage(BaseModel):
    """RabbitMQ payload sent to the LLM analysis worker."""

    job_id: str
    transcript_key: str
    source_type: SourceType
    role_map: dict[str, str] = Field(default_factory=dict)
    audio_key: Optional[str] = None
    youtube_url: Optional[str] = None
    excerpt_start_seconds: float = Field(default=0.0, ge=0.0)
    analysis_prompt: str | None = None


class JobEventMessage(BaseModel):
    """Progress/completion/failure event published by workers for the API to persist in SQLite."""

    job_id: str
    stage: JobStage
    status: JobStatus
    error: Optional[str] = None
    data: dict[str, Any] = Field(default_factory=dict)


def build_youtube_quote_url(
    youtube_url: str,
    excerpt_start_seconds: float,
    turn_start_seconds: float,
) -> str:
    """Return a YouTube URL pointing to excerpt_start_seconds + turn_start_seconds."""
    total_seconds = max(0, int(round(excerpt_start_seconds + turn_start_seconds)))
    parsed = urlparse(youtube_url)
    query = parse_qs(parsed.query)
    query["t"] = [f"{total_seconds}s"]
    new_query = urlencode(query, doseq=True)
    return urlunparse(parsed._replace(query=new_query))

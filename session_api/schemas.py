"""Request and response contracts for the Session API."""

from datetime import datetime
from typing import Annotated, Literal

from pydantic import BaseModel, Field, HttpUrl, StringConstraints, TypeAdapter, model_validator

from shared.analysis_results import Finding, VerifiedQuote
from shared.schemas import JobStage, JobStatus, MediaKind, SourceType, Turn

NonEmptyText = Annotated[str, StringConstraints(strip_whitespace=True, min_length=1)]
Role = Literal["client", "therapist"]
Seconds = Annotated[float, Field(ge=0, allow_inf_nan=False)]


class SessionSubmission(BaseModel):
    title: NonEmptyText
    analysis_prompt: NonEmptyText | None = None
    role_map: dict[str, Role] | None = None


class MediaSubmission(SessionSubmission):
    source_type: Literal[SourceType.MEDIA]
    media_kind: MediaKind
    file_field: NonEmptyText
    start_seconds: Seconds | None = None
    duration_seconds: float | None = Field(default=None, gt=0, allow_inf_nan=False)

    @model_validator(mode="after")
    def validate_cut(self) -> "MediaSubmission":
        if self.media_kind == MediaKind.FULL and (
            self.start_seconds is None or self.duration_seconds is None
        ):
            raise ValueError("Full media requires start_seconds and duration_seconds.")
        if self.media_kind == MediaKind.CLIP and (
            self.start_seconds not in (None, 0) or self.duration_seconds is not None
        ):
            raise ValueError("A pre-cut clip must be submitted without cutting times.")
        return self


class TranscriptSubmission(SessionSubmission):
    source_type: Literal[SourceType.TRANSCRIPT]
    turns: list[Turn] = Field(min_length=1)
    youtube_url: HttpUrl
    excerpt_start_seconds: Seconds = 0

    @model_validator(mode="after")
    def validate_transcript(self) -> "TranscriptSubmission":
        speakers = {turn.speaker for turn in self.turns}
        if self.role_map is None:
            self.role_map = {role: role for role in ("client", "therapist") if role in speakers}
        if set(self.role_map) != speakers:
            raise ValueError("Provide a role_map for each speaker in the transcript.")
        if len({turn.id for turn in self.turns}) != len(self.turns):
            raise ValueError("Turn IDs must be unique within the transcript.")
        return self


Submission = Annotated[MediaSubmission | TranscriptSubmission, Field(discriminator="source_type")]
submission_adapter = TypeAdapter(Submission)
transcript_adapter = TypeAdapter(list[Turn])


class RoleConfirmation(BaseModel):
    role_map: dict[str, Role] = Field(min_length=1)


class ExcerptMatch(BaseModel):
    job_id: str
    transcript_ready: bool


class SubmissionResult(BaseModel):
    index: int
    title: str | None = None
    job_id: str | None = None
    stage: JobStage | None = None
    status: JobStatus | None = None
    error: str | None = None
    excerpt_match: ExcerptMatch | None = None


class SessionStatus(BaseModel):
    job_id: str
    title: str
    source_type: SourceType
    stage: JobStage
    status: JobStatus
    error: str | None = None


class QuoteClipLink(BaseModel):
    url: str
    expires_at: datetime


class BookmarkUpdate(BaseModel):
    note: str | None = Field(default=None, max_length=1000)


class Bookmark(BaseModel):
    job_id: str
    turn_id: str
    note: str | None = None
    quote: VerifiedQuote


class TopicSearchMatch(BaseModel):
    job_id: str
    title: str
    topic: str
    moments: list[Finding]

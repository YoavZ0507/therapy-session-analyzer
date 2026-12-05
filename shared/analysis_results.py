"""Verified analysis results shared by the Analysis Worker and the Session API."""

from typing import Annotated, Literal

from pydantic import BaseModel, Field

FindingKind = Literal["happiness", "sadness", "change"]
RejectionReason = Literal[
    "no_client_evidence", "missing_turn", "ambiguous_turn", "outside_exchange",
    "therapist_turn", "non_client_turn", "blank_turn",
]
Seconds = Annotated[float, Field(ge=0, allow_inf_nan=False)]



class YouTubePlayback(BaseModel):
    type: Literal["youtube"] = "youtube"
    url: str


class AudioClipPlayback(BaseModel):
    type: Literal["audio_clip"] = "audio_clip"
    url: str


class VerifiedQuote(BaseModel):
    turn_id: str
    text: str
    start_time: Seconds
    end_time: Seconds
    playback: YouTubePlayback | AudioClipPlayback | None = None
    speaker: str | None = None


class Finding(BaseModel):
    id: str
    kind: FindingKind
    topic: str
    summary: str
    evidence: list[VerifiedQuote] = Field(min_length=1)
    feeling: str | None = None


class FollowUpQuestion(BaseModel):
    id: str
    question: str
    evidence: list[VerifiedQuote] = Field(min_length=1)
    rationale: str | None = None


class RejectedItem(BaseModel):
    item_type: Literal["finding", "follow_up_question"]
    exchange_index: int = Field(ge=0)
    item_index: int = Field(ge=0)
    reason: RejectionReason


class TopicMoments(BaseModel):
    name: str
    moments: list[Finding] = Field(min_length=1)


class AnalysisResult(BaseModel):
    job_id: str
    findings: list[Finding]
    follow_up_questions: list[FollowUpQuestion]
    rejected_items: list[RejectedItem] = Field(default_factory=list)
    topics: list[TopicMoments] = Field(default_factory=list)
    follow_up_note: str | None = None


def normalize_topic(name: str) -> str:
    return " ".join(name.split()).casefold()


def group_topics(findings: list[Finding]) -> list[TopicMoments]:
    by_topic: dict[str, list[Finding]] = {}
    for finding in findings:
        by_topic.setdefault(normalize_topic(finding.topic), []).append(finding)
    return [
        TopicMoments(
            name=" ".join(moments[0].topic.split()),
            moments=sorted(moments, key=lambda finding: min(quote.start_time for quote in finding.evidence)),
        )
        for moments in by_topic.values()
    ]

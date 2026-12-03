"""Model proposals and verified analysis results."""

from typing import Annotated, Literal

from pydantic import BaseModel, Field

FindingKind = Literal["happiness", "sadness", "change"]
Seconds = Annotated[float, Field(ge=0, allow_inf_nan=False)]


class QuoteCandidate(BaseModel):
    turn_id: str
    text: str


class FindingCandidate(BaseModel):
    id: str
    kind: FindingKind
    topic: str
    summary: str
    evidence: list[QuoteCandidate]


class FollowUpQuestionCandidate(BaseModel):
    id: str
    question: str
    evidence: list[QuoteCandidate]


class AnalysisProposal(BaseModel):
    findings: list[FindingCandidate]
    follow_up_questions: list[FollowUpQuestionCandidate]


class YouTubePlayback(BaseModel):
    type: Literal["youtube"] = "youtube"
    url: str


class VerifiedQuote(BaseModel):
    turn_id: str
    text: str
    start_time: Seconds
    end_time: Seconds
    playback: YouTubePlayback | None = None


class Finding(BaseModel):
    id: str
    kind: FindingKind
    topic: str
    summary: str
    evidence: list[VerifiedQuote] = Field(min_length=1)


class FollowUpQuestion(BaseModel):
    id: str
    question: str
    evidence: list[VerifiedQuote] = Field(min_length=1)


class AnalysisResult(BaseModel):
    job_id: str
    findings: list[Finding]
    follow_up_questions: list[FollowUpQuestion]

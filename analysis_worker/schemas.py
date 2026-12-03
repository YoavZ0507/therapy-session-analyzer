"""Model proposals and verified analysis results."""

from typing import Annotated, Literal

from pydantic import BaseModel, ConfigDict, Field

FindingKind = Literal["happiness", "sadness", "change"]
Seconds = Annotated[float, Field(ge=0, allow_inf_nan=False)]


class ProposalModel(BaseModel):
    model_config = ConfigDict(extra="forbid")


class QuoteCandidate(ProposalModel):
    turn_id: str
    text: str


class FindingCandidate(ProposalModel):
    id: str
    kind: FindingKind
    topic: str
    summary: str
    evidence: list[QuoteCandidate]


class FollowUpQuestionCandidate(ProposalModel):
    id: str
    question: str
    evidence: list[QuoteCandidate]


class AnalysisProposal(ProposalModel):
    findings: list[FindingCandidate]
    follow_up_questions: list[FollowUpQuestionCandidate]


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

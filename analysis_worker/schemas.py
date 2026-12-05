"""Schema for proposals returned by the analysis model."""

from pydantic import BaseModel, ConfigDict, field_validator

from shared.analysis_results import (
    AnalysisResult as AnalysisResult,
    AudioClipPlayback as AudioClipPlayback,
    Finding as Finding,
    FindingKind as FindingKind,
    FollowUpQuestion as FollowUpQuestion,
    RejectedItem as RejectedItem,
    RejectionReason as RejectionReason,
    Seconds as Seconds,
    TopicMoments as TopicMoments,
    VerifiedQuote as VerifiedQuote,
    YouTubePlayback as YouTubePlayback,
)


class ProposalModel(BaseModel):
    model_config = ConfigDict(extra="forbid")

    @field_validator("topic", "feeling", "question", "rationale", check_fields=False)
    @classmethod
    def require_text(cls, value: str) -> str:
        value = value.strip()
        if not value:
            raise ValueError("Provide nonblank text.")
        return value


class FindingCandidate(ProposalModel):
    topic: str
    feeling: str
    client_turn_ids: list[str]


class FollowUpQuestionCandidate(ProposalModel):
    question: str
    rationale: str
    client_turn_ids: list[str]


class AnalysisProposal(ProposalModel):
    findings: list[FindingCandidate]
    follow_up_questions: list[FollowUpQuestionCandidate]

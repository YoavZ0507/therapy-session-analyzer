"""Turn validated and verified model proposals into stored-result objects."""

from collections.abc import Sequence

from pydantic import ValidationError

from shared.schemas import AnalysisJobMessage, SourceType, Turn, build_youtube_quote_url

from .llm import AnalysisModel, create_analysis_model
from .schemas import (
    AnalysisProposal,
    AnalysisResult,
    Finding,
    FollowUpQuestion,
    QuoteCandidate,
    VerifiedQuote,
    YouTubePlayback,
)
from .verifier import verify_quote


class InvalidAnalysisFormat(RuntimeError):
    """The model exhausted its one format retry."""


def _format_feedback(error: ValidationError) -> str:
    issues = []
    for issue in error.errors(include_input=False, include_context=False, include_url=False)[:5]:
        location = issue["loc"]
        if issue["type"] == "extra_forbidden":
            location = location[:-1]
        path = "".join(f"[{part}]" if isinstance(part, int) else f".{part}" for part in location).lstrip(".")
        description = "Invalid JSON" if issue["type"] == "json_invalid" else issue["msg"]
        issues.append(f"{path or 'response'}: {description}")
    return "; ".join(issues)


def _get_proposal(job: AnalysisJobMessage, turns: Sequence[Turn], model: AnalysisModel) -> AnalysisProposal:
    response = model.propose(turns, job.role_map)
    try:
        return AnalysisProposal.model_validate_json(response, strict=True)
    except ValidationError as error:
        feedback = _format_feedback(error)

    response = model.propose(turns, job.role_map, format_feedback=feedback)
    try:
        return AnalysisProposal.model_validate_json(response, strict=True)
    except ValidationError:
        raise InvalidAnalysisFormat("The analysis model returned an invalid format after one retry.") from None


def analyze(job: AnalysisJobMessage, turns: Sequence[Turn], model: AnalysisModel | None = None) -> AnalysisResult:
    if model is None:
        model = create_analysis_model()
    proposal = _get_proposal(job, turns, model)

    def verify_evidence(candidates: list[QuoteCandidate]) -> list[VerifiedQuote]:
        evidence = []
        for candidate in candidates:
            quote = verify_quote(candidate, turns, job.role_map)
            if quote is None:
                continue
            if job.source_type == SourceType.TRANSCRIPT and job.youtube_url:
                quote.playback = YouTubePlayback(
                    url=build_youtube_quote_url(job.youtube_url, job.excerpt_start_seconds, quote.start_time)
                )
            evidence.append(quote)
        return evidence

    findings = []
    for candidate in proposal.findings:
        evidence = verify_evidence(candidate.evidence)
        if evidence:
            findings.append(Finding(
                id=candidate.id, kind=candidate.kind, topic=candidate.topic,
                summary=candidate.summary, evidence=evidence,
            ))

    follow_up_questions = []
    for candidate in proposal.follow_up_questions:
        evidence = verify_evidence(candidate.evidence)
        if evidence:
            follow_up_questions.append(FollowUpQuestion(
                id=candidate.id, question=candidate.question, evidence=evidence
            ))

    return AnalysisResult(job_id=job.job_id, findings=findings, follow_up_questions=follow_up_questions)

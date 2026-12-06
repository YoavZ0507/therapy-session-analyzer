"""Turn validated and verified model proposals into stored-result objects."""

from collections.abc import Iterator, Sequence

from pydantic import ValidationError

from shared.analysis_results import (
    AnalysisResult,
    Finding,
    FindingKind,
    FollowUpQuestion,
    RejectedItem,
    VerifiedQuote,
    YouTubePlayback,
)
from shared.schemas import AnalysisJobMessage, SourceType, Turn, build_youtube_quote_url

from .llm import AnalysisModel, create_analysis_model
from .schemas import AnalysisProposal
from .verifier import InvalidEvidence, index_transcript, verify_quote

EXCHANGE_TURNS = 8
OVERLAP_TURNS = 2
MAX_FOLLOW_UP_QUESTIONS = 3
INSUFFICIENT_FOLLOW_UP_EVIDENCE = "This excerpt provides too little evidence for a specific follow-up question."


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
    options = {"analysis_prompt": job.analysis_prompt} if job.analysis_prompt is not None else {}
    response = model.propose(turns, job.role_map, **options)
    try:
        return AnalysisProposal.model_validate_json(response, strict=True)
    except ValidationError as error:
        feedback = _format_feedback(error)

    response = model.propose(turns, job.role_map, format_feedback=feedback, **options)
    try:
        return AnalysisProposal.model_validate_json(response, strict=True)
    except ValidationError:
        raise InvalidAnalysisFormat("The analysis model returned an invalid format after one retry.") from None


def _exchanges(turns: Sequence[Turn]) -> Iterator[Sequence[Turn]]:
    ordered_turns = sorted(turns, key=lambda turn: turn.start_time)
    for start in range(0, len(ordered_turns), EXCHANGE_TURNS - OVERLAP_TURNS):
        end = start + EXCHANGE_TURNS
        yield ordered_turns[start:end]
        if end >= len(ordered_turns):
            break


def _legacy_kind(feeling: str) -> FindingKind:
    if feeling == "happiness":
        return "happiness"
    if feeling == "sadness":
        return "sadness"
    return "change"


def _verify_evidence(
    job: AnalysisJobMessage, turns_by_id: dict[str, list[Turn]], exchange_ids: set[str], turn_ids: list[str],
    playback_urls: dict[float, str],
) -> list[VerifiedQuote]:
    if not turn_ids:
        raise InvalidEvidence("no_client_evidence")
    evidence = [verify_quote(turn_id, turns_by_id, job.role_map) for turn_id in dict.fromkeys(turn_ids)]
    if any(quote.turn_id not in exchange_ids for quote in evidence):
        raise InvalidEvidence("outside_exchange")
    if job.source_type == SourceType.TRANSCRIPT and job.youtube_url:
        for quote in evidence:
            url = playback_urls.get(quote.start_time)
            if url is None:
                url = build_youtube_quote_url(job.youtube_url, job.excerpt_start_seconds, quote.start_time)
                playback_urls[quote.start_time] = url
            quote.playback = YouTubePlayback(url=url)
    return evidence


def analyze(job: AnalysisJobMessage, turns: Sequence[Turn], model: AnalysisModel | None = None) -> AnalysisResult:
    if model is None:
        model = create_analysis_model()
    turns_by_id = index_transcript(turns)
    playback_urls: dict[float, str] = {}
    findings = []
    follow_up_questions = []
    rejected_items = []
    seen_findings = set()
    seen_questions = set()
    for exchange_index, exchange in enumerate(_exchanges(turns)):
        proposal = _get_proposal(job, exchange, model)
        exchange_ids = {turn.id for turn in exchange}
        for item_index, candidate in enumerate(proposal.findings):
            try:
                evidence = _verify_evidence(job, turns_by_id, exchange_ids, candidate.client_turn_ids, playback_urls)
            except InvalidEvidence as exc:
                rejected_items.append(RejectedItem(
                    item_type="finding", exchange_index=exchange_index, item_index=item_index, reason=exc.reason,
                ))
                continue
            feeling = candidate.feeling.casefold()
            key = (candidate.topic.casefold(), feeling, frozenset(quote.turn_id for quote in evidence))
            if key in seen_findings:
                continue
            seen_findings.add(key)
            findings.append(Finding(
                id=f"finding-{len(findings) + 1}", kind=_legacy_kind(feeling), topic=candidate.topic,
                summary=f"The reported feeling about {candidate.topic} is {feeling}.",
                evidence=evidence, feeling=feeling,
            ))

        for item_index, candidate in enumerate(proposal.follow_up_questions):
            try:
                evidence = _verify_evidence(job, turns_by_id, exchange_ids, candidate.client_turn_ids, playback_urls)
            except InvalidEvidence as exc:
                rejected_items.append(RejectedItem(
                    item_type="follow_up_question", exchange_index=exchange_index, item_index=item_index,
                    reason=exc.reason,
                ))
                continue
            if job.source_type == SourceType.MEDIA:
                evidence = [quote for quote in evidence if quote.end_time > quote.start_time]
            key = " ".join(candidate.question.split()).casefold()
            if not evidence or key in seen_questions or len(follow_up_questions) >= MAX_FOLLOW_UP_QUESTIONS:
                continue
            seen_questions.add(key)
            follow_up_questions.append(FollowUpQuestion(
                id=f"question-{len(follow_up_questions) + 1}", question=candidate.question,
                rationale=candidate.rationale, evidence=evidence,
            ))

    return AnalysisResult(
        job_id=job.job_id, findings=findings, follow_up_questions=follow_up_questions, rejected_items=rejected_items,
        follow_up_note=None if follow_up_questions else INSUFFICIENT_FOLLOW_UP_EVIDENCE,
    )

"""Verify the analysis citation rules without external services."""

import pytest
from pydantic import ValidationError

from analysis_worker.schemas import AnalysisResult, QuoteCandidate
from analysis_worker.verifier import verify_quote
from shared.schemas import Turn

TURNS = [
    Turn(id="t1", speaker="Speaker 0", text="How was work?", start_time=0, end_time=2),
    Turn(
        id="t2", speaker="Speaker 1", text="This week I felt overwhelmed at work.",
        start_time=15, end_time=19,
    ),
]
ROLES = {"Speaker 0": "therapist", "Speaker 1": "client"}


def test_verified_quote_uses_timing_from_the_original_turn():
    candidate = QuoteCandidate(turn_id="t2", text="I felt overwhelmed at work.")

    quote = verify_quote(candidate, TURNS, ROLES)

    assert quote is not None
    assert quote.model_dump(exclude_none=True) == {
        "turn_id": "t2", "text": "I felt overwhelmed at work.", "start_time": 15, "end_time": 19,
    }


@pytest.mark.parametrize(
    ("turn_id", "text", "turns", "roles"),
    [
        ("t2", "I loved my new job.", TURNS, ROLES),
        ("t1", "How was work?", TURNS, ROLES),
        ("missing", "I felt overwhelmed at work.", TURNS, ROLES),
        ("t2", "I felt overwhelmed at work.", TURNS, {"Speaker 0": "therapist"}),
        ("t2", "I felt overwhelmed at work.", [*TURNS, TURNS[1]], ROLES),
        ("t2", " ", TURNS, ROLES),
    ],
    ids=["invented-text", "therapist", "missing-turn", "unmapped-speaker", "ambiguous-id", "blank-quote"],
)
def test_verifier_rejects_unsupported_quotes(turn_id, text, turns, roles):
    assert verify_quote(QuoteCandidate(turn_id=turn_id, text=text), turns, roles) is None


def test_result_items_require_evidence_but_the_result_can_be_empty():
    empty = AnalysisResult(job_id="job-1", findings=[], follow_up_questions=[])
    assert empty.model_dump() == {"job_id": "job-1", "findings": [], "follow_up_questions": []}

    with pytest.raises(ValidationError) as error:
        AnalysisResult.model_validate(
            {
                "job_id": "job-1",
                "findings": [
                    {"id": "f1", "kind": "sadness", "topic": "Work", "summary": "Work was difficult.", "evidence": []}
                ],
                "follow_up_questions": [{"id": "q1", "question": "What changed?", "evidence": []}],
            }
        )

    assert {issue["loc"] for issue in error.value.errors()} == {
        ("findings", 0, "evidence"),
        ("follow_up_questions", 0, "evidence"),
    }

"""Verify the analysis citation rules without external services."""

import pytest
from pydantic import ValidationError

from analysis_worker.verifier import InvalidEvidence, index_transcript, verify_quote
from shared.analysis_results import AnalysisResult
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
    quote = verify_quote("t2", index_transcript(TURNS), ROLES)

    assert quote.model_dump(exclude_none=True) == {
        "turn_id": "t2", "text": "This week I felt overwhelmed at work.", "start_time": 15, "end_time": 19,
        "speaker": "Speaker 1",
    }


@pytest.mark.parametrize(
    ("turn_id", "turns", "roles", "reason"),
    [
        ("t1", TURNS, ROLES, "therapist_turn"),
        ("missing", TURNS, ROLES, "missing_turn"),
        ("t2", TURNS, {"Speaker 0": "therapist"}, "non_client_turn"),
        ("t2", [*TURNS, TURNS[1]], ROLES, "ambiguous_turn"),
        ("t2", [TURNS[1].model_copy(update={"text": " "})], ROLES, "blank_turn"),
    ],
    ids=["therapist", "missing-turn", "unmapped-speaker", "ambiguous-id", "blank-turn"],
)
def test_verifier_rejects_unsupported_quotes(turn_id, turns, roles, reason):
    with pytest.raises(InvalidEvidence) as error:
        verify_quote(turn_id, index_transcript(turns), roles)
    assert error.value.reason == reason


def test_result_items_require_evidence_but_the_result_can_be_empty():
    previous_result = {"job_id": "job-1", "findings": [], "follow_up_questions": []}
    empty = AnalysisResult.model_validate(previous_result)
    assert empty.model_dump() == {**previous_result, "rejected_items": [], "topics": [], "follow_up_note": None}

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

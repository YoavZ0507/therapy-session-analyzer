"""Check a proposed citation against the original client turn."""

from collections import defaultdict
from collections.abc import Mapping, Sequence

from shared.analysis_results import RejectionReason, VerifiedQuote
from shared.schemas import Turn


class InvalidEvidence(ValueError):
    """A proposed item cannot be supported by its references."""

    def __init__(self, reason: RejectionReason) -> None:
        super().__init__(reason)
        self.reason = reason


def index_transcript(turns: Sequence[Turn]) -> dict[str, list[Turn]]:
    by_id: dict[str, list[Turn]] = defaultdict(list)
    for turn in turns:
        by_id[turn.id].append(turn)
    return by_id


def verify_quote(
    turn_id: str,
    turns_by_id: Mapping[str, list[Turn]],
    role_map: Mapping[str, str],
) -> VerifiedQuote:
    matches = turns_by_id.get(turn_id)
    if not matches:
        raise InvalidEvidence("missing_turn")
    if len(matches) != 1:
        raise InvalidEvidence("ambiguous_turn")

    turn = matches[0]
    role = role_map.get(turn.speaker)
    if role == "therapist":
        raise InvalidEvidence("therapist_turn")
    if role != "client":
        raise InvalidEvidence("non_client_turn")
    if not turn.text.strip():
        raise InvalidEvidence("blank_turn")

    return VerifiedQuote(
        turn_id=turn.id,
        text=turn.text,
        start_time=turn.start_time,
        end_time=turn.end_time,
        speaker=turn.speaker,
    )

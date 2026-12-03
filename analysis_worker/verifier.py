"""Check a proposed citation against the original client turn."""

from collections.abc import Mapping, Sequence

from shared.schemas import Turn

from .schemas import QuoteCandidate, VerifiedQuote


def verify_quote(
    candidate: QuoteCandidate,
    turns: Sequence[Turn],
    role_map: Mapping[str, str],
) -> VerifiedQuote | None:
    matches = [turn for turn in turns if turn.id == candidate.turn_id]
    if len(matches) != 1:
        return None

    turn = matches[0]
    if role_map.get(turn.speaker) != "client" or not candidate.text.strip() or candidate.text not in turn.text:
        return None

    return VerifiedQuote(
        turn_id=turn.id,
        text=candidate.text,
        start_time=turn.start_time,
        end_time=turn.end_time,
    )

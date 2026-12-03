"""Provider interface and local mock for transcript generation."""

from pathlib import Path
from typing import Protocol

from shared.schemas import Turn


class Transcriber(Protocol):
    def transcribe(self, audio_path: Path) -> list[Turn]:
        """Return speaker-labeled turns timed from the start of the audio."""
        ...


class MockTranscriber:
    """Return deterministic turns for a short sample conversation."""

    def transcribe(self, audio_path: Path) -> list[Turn]:
        return [
            Turn(id="t1", speaker="Speaker 0", text="How was work?", start_time=0.0, end_time=0.8),
            Turn(id="t2", speaker="Speaker 1", text="Work was hard.", start_time=0.9, end_time=1.8),
        ]

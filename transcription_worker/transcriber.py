"""Provider adapters for speaker-labeled transcript generation."""

from pathlib import Path
from typing import Protocol

import httpx
from pydantic import BaseModel, Field

from project_models import TRANSCRIPTION_DEEPGRAM_MODEL
from shared.schemas import Turn


class TranscriptionProviderError(RuntimeError):
    """Deepgram could not return a usable transcription response."""


class _DeepgramUtterance(BaseModel):
    speaker: int = Field(ge=0)
    transcript: str = Field(pattern=r"\S")
    start: float
    end: float


class _DeepgramResults(BaseModel):
    utterances: list[_DeepgramUtterance]


class Transcriber(Protocol):
    def transcribe(self, audio_path: Path) -> list[Turn]:
        """Return speaker-labeled turns timed from the start of the audio."""
        ...


class DeepgramTranscriber:
    """Transcribe the prepared WAV using Deepgram's prerecorded audio API."""

    def __init__(self, api_key: str) -> None:
        self.api_key = api_key

    def transcribe(self, audio_path: Path) -> list[Turn]:
        try:
            response = httpx.post(
                "https://api.deepgram.com/v1/listen",
                params={
                    "model": TRANSCRIPTION_DEEPGRAM_MODEL,
                    "diarize_model": "v2",
                    "utterances": "true",
                    "smart_format": "true",
                },
                headers={"Authorization": f"Token {self.api_key}", "Content-Type": "audio/wav"},
                content=audio_path.read_bytes(),
                timeout=45,
            )
            response.raise_for_status()
        except httpx.HTTPStatusError as error:
            raise TranscriptionProviderError(f"Deepgram rejected the request (HTTP {error.response.status_code}).") from None
        except httpx.RequestError:
            raise TranscriptionProviderError("Could not reach Deepgram or the request timed out.") from None

        try:
            results = _DeepgramResults.model_validate(response.json()["results"], strict=True)
            return [
                Turn(
                    id=f"t{index}",
                    speaker=f"Speaker {utterance.speaker}",
                    text=utterance.transcript,
                    start_time=utterance.start,
                    end_time=utterance.end,
                )
                for index, utterance in enumerate(results.utterances, start=1)
            ]
        except (KeyError, TypeError, ValueError):
            raise TranscriptionProviderError("Deepgram returned an invalid transcript.") from None


class MockTranscriber:
    """Return deterministic turns for a short sample conversation."""

    def transcribe(self, audio_path: Path) -> list[Turn]:
        return [
            Turn(id="t1", speaker="Speaker 0", text="How was work?", start_time=0.0, end_time=0.8),
            Turn(id="t2", speaker="Speaker 1", text="Work was hard.", start_time=0.9, end_time=1.8),
        ]

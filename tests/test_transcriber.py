"""Check that mock transcription uses the analysis input contract."""

import json

import httpx
import pytest

from analysis_worker.analysis import analyze
from analysis_worker.jobs import transcript_adapter
from analysis_worker.llm import MockAnalysisModel
from shared.schemas import AnalysisJobMessage
from transcription_worker.__main__ import create_transcriber
from transcription_worker.transcriber import DeepgramTranscriber, MockTranscriber, Transcriber, TranscriptionProviderError


def test_mock_transcript_can_be_loaded_and_analyzed_after_confirming_roles(tmp_path):
    audio = tmp_path / "excerpt.wav"
    audio.write_bytes(b"mock audio")
    transcriber: Transcriber = MockTranscriber()

    turns = transcriber.transcribe(audio)
    stored = json.dumps([turn.model_dump(mode="json") for turn in turns])
    reloaded = transcript_adapter.validate_json(stored)

    assert reloaded == turns
    assert [turn.id for turn in reloaded] == ["t1", "t2"]
    assert [turn.speaker for turn in reloaded] == ["Speaker 0", "Speaker 1"]
    assert [(turn.start_time, turn.end_time) for turn in reloaded] == [(0.0, 0.8), (0.9, 1.8)]

    job = AnalysisJobMessage(
        job_id="job-1", transcript_key="transcripts/job-1.json", source_type="media",
        role_map={"Speaker 0": "therapist", "Speaker 1": "client"},
    )
    result = analyze(job, reloaded, MockAnalysisModel())
    finding, = result.findings
    quote, = finding.evidence
    assert (quote.turn_id, quote.text, quote.start_time, quote.end_time) == ("t2", "Work was hard.", 0.9, 1.8)


@pytest.mark.parametrize("utterance", [
    {"transcript": "Work was hard.", "start": 0.9, "end": 1.8},
    {"speaker": 1, "transcript": "Work was hard.", "start": 1.8, "end": 0.9},
    {"speaker": 1, "transcript": " ", "start": 0.9, "end": 1.8},
])
def test_deepgram_rejects_invalid_turns(tmp_path, monkeypatch, utterance):
    audio = tmp_path / "excerpt.wav"
    audio.write_bytes(b"mock audio")
    transport = httpx.MockTransport(
        lambda request: httpx.Response(200, json={"results": {"utterances": [utterance]}})
    )
    with httpx.Client(transport=transport) as client:
        monkeypatch.setattr(httpx, "post", client.post)
        with pytest.raises(TranscriptionProviderError, match="^Deepgram returned an invalid transcript\\.$"):
            DeepgramTranscriber("test-key").transcribe(audio)


def test_deepgram_rejection_hides_the_provider_response(tmp_path, monkeypatch):
    audio = tmp_path / "excerpt.wav"
    audio.write_bytes(b"mock audio")
    transport = httpx.MockTransport(lambda request: httpx.Response(401, text="private provider details"))
    with httpx.Client(transport=transport) as client:
        monkeypatch.setattr(httpx, "post", client.post)
        with pytest.raises(TranscriptionProviderError) as error:
            DeepgramTranscriber("test-key").transcribe(audio)
    assert str(error.value) == "Deepgram rejected the request (HTTP 401)."


def test_deepgram_real_mode_requires_an_api_key(monkeypatch):
    monkeypatch.setenv("USE_MOCK_DEEPGRAM", "false")
    monkeypatch.delenv("DEEPGRAM_API_KEY", raising=False)

    with pytest.raises(ValueError, match="Set DEEPGRAM_API_KEY in .env"):
        create_transcriber()

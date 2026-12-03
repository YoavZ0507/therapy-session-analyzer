"""Check that mock transcription uses the analysis input contract."""

import json

from analysis_worker.analysis import analyze
from analysis_worker.jobs import transcript_adapter
from analysis_worker.llm import MockAnalysisModel
from shared.schemas import AnalysisJobMessage
from transcription_worker.transcriber import MockTranscriber, Transcriber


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

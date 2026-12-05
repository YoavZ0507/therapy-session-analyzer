"""Exercise the live provider adapters locally using synthetic data and stubbed HTTP."""

import json
import wave

import httpx

from analysis_worker.analysis import analyze
from analysis_worker.llm import create_analysis_model
from project_models import ANALYSIS_LLM_MODEL, TRANSCRIPTION_DEEPGRAM_MODEL
from shared.schemas import AnalysisJobMessage
from transcription_worker.__main__ import create_transcriber


def test_provider_adapters_share_the_transcript_contract(tmp_path, monkeypatch):
    wav = tmp_path / "excerpt.wav"
    with wave.open(str(wav), "wb") as audio:
        audio.setparams((1, 2, 16000, 0, "NONE", "not compressed"))
        audio.writeframes(b"\x00\x00" * 32000)

    role_map = {"Speaker 0": "therapist", "Speaker 1": "client"}
    monkeypatch.setenv("USE_MOCK_DEEPGRAM", "false")
    monkeypatch.setenv("DEEPGRAM_API_KEY", "test-deepgram")
    monkeypatch.setenv("USE_MOCK_LLM", "false")
    monkeypatch.setenv("LLM_API_KEY", "test-openai")
    requests = []
    proposal = {
        "findings": [
            {"topic": "Work", "feeling": "sadness", "client_turn_ids": ["t2"]},
            {"topic": "Work", "feeling": "happiness", "client_turn_ids": ["invented"]},
        ],
        "follow_up_questions": [
            {
                "question": "What was hardest at work?", "rationale": "The client described work as hard.",
                "client_turn_ids": ["t2"],
            },
            {
                "question": "How was work?", "rationale": "The exchange was about work.",
                "client_turn_ids": ["t1"],
            },
        ],
    }

    def respond(request):
        requests.append(request)
        if request.url.host == "api.deepgram.com":
            return httpx.Response(200, json={"results": {"utterances": [
                {"speaker": 0, "transcript": "How was work?", "start": 0.1, "end": 0.8},
                {"speaker": 1, "transcript": "Work was hard.", "start": 0.9, "end": 1.8},
            ]}})
        assert request.url.host == "api.openai.com"
        content = {"findings": []} if len(requests) == 2 else proposal
        return httpx.Response(200, json={"choices": [
            {"finish_reason": "stop", "message": {"content": json.dumps(content)}},
        ]})

    with httpx.Client(transport=httpx.MockTransport(respond)) as client:
        monkeypatch.setattr(httpx, "post", client.post)
        turns = create_transcriber().transcribe(wav)
        job = AnalysisJobMessage(
            job_id="contract-job", transcript_key="transcripts/contract-job.json",
            source_type="media", role_map=role_map,
        )
        result = analyze(job, turns, create_analysis_model())

    deepgram, openai_first, openai_retry = requests
    assert (deepgram.method, deepgram.url.path) == ("POST", "/v1/listen")
    assert dict(deepgram.url.params) == {
        "model": TRANSCRIPTION_DEEPGRAM_MODEL,
        "diarize_model": "v2", "utterances": "true", "smart_format": "true",
    }
    assert deepgram.headers["Authorization"] == "Token test-deepgram"
    assert deepgram.headers["Content-Type"] == "audio/wav"
    assert deepgram.content == wav.read_bytes()
    assert [(turn.id, turn.speaker, turn.text, turn.start_time, turn.end_time) for turn in turns] == [
        ("t1", "Speaker 0", "How was work?", 0.1, 0.8),
        ("t2", "Speaker 1", "Work was hard.", 0.9, 1.8),
    ]

    assert (openai_first.method, openai_first.url.path) == ("POST", "/v1/chat/completions")
    assert openai_first.headers["Authorization"] == "Bearer test-openai"
    first_payload = json.loads(openai_first.content)
    assert first_payload["model"] == ANALYSIS_LLM_MODEL
    assert first_payload["store"] is False
    assert first_payload["response_format"]["type"] == "json_schema"
    assert first_payload["response_format"]["json_schema"]["strict"] is True
    assert json.loads(first_payload["messages"][1]["content"]) == {
        "turns": [
            {"turn_id": "t1", "role": "therapist", "text": "How was work?"},
            {"turn_id": "t2", "role": "client", "text": "Work was hard."},
        ],
    }
    retry_messages = json.loads(openai_retry.content)["messages"]
    assert retry_messages[:-1] == first_payload["messages"]
    assert "follow_up_questions" in retry_messages[-1]["content"]

    finding, = result.findings
    question, = result.follow_up_questions
    assert (finding.topic, finding.feeling, question.question) == ("Work", "sadness", "What was hardest at work?")
    quote, = finding.evidence
    assert question.evidence == [quote]
    assert (quote.turn_id, quote.text, quote.start_time, quote.end_time) == (
        "t2", "Work was hard.", 0.9, 1.8,
    )
    assert quote.speaker == "Speaker 1"
    assert [(item.item_type, item.reason) for item in result.rejected_items] == [
        ("finding", "missing_turn"), ("follow_up_question", "therapist_turn"),
    ]

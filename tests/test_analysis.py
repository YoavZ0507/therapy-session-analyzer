"""Test proposal validation, evidence assembly, and the provider contract offline."""

import json
from unittest.mock import Mock
from urllib.parse import parse_qs, urlparse

import httpx
import pytest

from analysis_worker import llm
from analysis_worker.analysis import InvalidAnalysisFormat, analyze
from analysis_worker.llm import MockAnalysisModel, ModelResponseError, OpenAIAnalysisModel, create_analysis_model
from project_models import ANALYSIS_LLM_MODEL
from shared.schemas import AnalysisJobMessage, Turn

TURNS = [
    Turn(id="t1", speaker="Speaker 0", text="How was work?", start_time=0, end_time=2),
    Turn(id="t2", speaker="Speaker 1", text="I felt overwhelmed at work.", start_time=15, end_time=19),
]
JOB = AnalysisJobMessage(
    job_id="job-1", transcript_key="transcripts/job-1.json", source_type="transcript",
    role_map={"Speaker 0": "therapist", "Speaker 1": "client"},
    youtube_url="https://www.youtube.com/watch?v=7LD8iC4NqXM", excerpt_start_seconds=120,
)
EMPTY_PROPOSAL = '{"findings": [], "follow_up_questions": []}'


def test_mock_analysis_keeps_client_evidence_and_builds_youtube_playback():
    result = analyze(JOB, TURNS, MockAnalysisModel())

    assert result.job_id == JOB.job_id
    finding, = result.findings
    question, = result.follow_up_questions
    quote, = finding.evidence
    assert question.evidence == [quote]
    assert (quote.turn_id, quote.text, quote.start_time, quote.end_time) == ("t2", TURNS[1].text, 15, 19)
    assert quote.playback is not None
    assert parse_qs(urlparse(quote.playback.url).query) == {"v": ["7LD8iC4NqXM"], "t": ["135s"]}


def test_analysis_drops_unverified_items_and_keeps_valid_evidence_in_a_mixed_item():
    proposal = json.loads(MockAnalysisModel().propose(TURNS, JOB.role_map))
    finding, = proposal["findings"]
    invented = {"turn_id": "t2", "text": "I loved my job."}
    therapist = {"turn_id": "t1", "text": TURNS[0].text}
    proposal["findings"].append({**finding, "id": "bad-finding", "evidence": [invented]})
    proposal["follow_up_questions"][0]["evidence"].append(therapist)
    proposal["follow_up_questions"].append({"id": "bad-question", "question": "What changed?", "evidence": [therapist]})
    model = Mock()
    model.propose.return_value = json.dumps(proposal)

    media_job = JOB.model_copy(update={"source_type": "media"})
    result = analyze(media_job, TURNS, model)

    assert [item.id for item in result.findings] == [finding["id"]]
    question, = result.follow_up_questions
    assert [quote.turn_id for quote in question.evidence] == ["t2"]
    assert question.evidence[0].playback is None
    model.propose.assert_called_once()


def test_format_error_gets_one_retry_with_field_feedback():
    corrected = MockAnalysisModel().propose(TURNS, JOB.role_map)
    proposal = json.loads(corrected)
    proposal["findings"][0]["evidence"] = "not an array"
    model = Mock()
    model.propose.side_effect = [json.dumps(proposal), corrected]

    result = analyze(JOB, TURNS, model)

    assert result.findings[0].evidence[0].turn_id == "t2"
    assert model.propose.call_count == 2
    feedback = model.propose.call_args.kwargs["format_feedback"]
    assert "findings[0].evidence" in feedback
    assert "not an array" not in feedback


def test_second_format_error_raises_a_safe_failure():
    model = Mock()
    model.propose.side_effect = ["invalid JSON", '{"findings": [], "unexpected": "model data"}']

    with pytest.raises(InvalidAnalysisFormat, match="invalid format after one retry"):
        analyze(JOB, TURNS, model)

    assert model.propose.call_count == 2


def test_configured_provider_sends_strict_schema_and_retries_truncated_output(tmp_path, monkeypatch):
    requests = []

    def respond(request):
        requests.append(json.loads(request.content))
        assert request.headers["Authorization"] == "Bearer test-key"
        reason = "length" if len(requests) == 1 else "stop"
        return httpx.Response(200, json={
            "choices": [{"finish_reason": reason, "message": {"content": EMPTY_PROPOSAL}}],
        })

    env_path = tmp_path / ".env"
    env_path.write_text("USE_MOCK_LLM=false\nLLM_API_KEY=test-key\nLLM_MODEL=legacy-model\n")
    monkeypatch.setattr(llm, "PROJECT_ENV_FILE", env_path)
    monkeypatch.delenv("USE_MOCK_LLM", raising=False)
    monkeypatch.delenv("LLM_API_KEY", raising=False)
    monkeypatch.setenv("LLM_MODEL", "legacy-environment-model")
    with httpx.Client(transport=httpx.MockTransport(respond)) as http:
        monkeypatch.setattr(llm.httpx, "post", http.post)
        result = analyze(JOB, TURNS)

    assert result.findings == []
    first, second = requests
    assert first["model"] == ANALYSIS_LLM_MODEL
    assert first["store"] is False
    response_format = first["response_format"]
    assert response_format["type"] == "json_schema"
    definition = response_format["json_schema"]
    assert definition["strict"] is True
    schema = definition["schema"]
    for object_schema in [schema, *schema["$defs"].values()]:
        assert object_schema["additionalProperties"] is False
        assert set(object_schema["required"]) == set(object_schema["properties"])
    assert "Invalid JSON" in second["messages"][-1]["content"]


def test_provider_refusal_does_not_enter_the_format_retry(monkeypatch):
    request = Mock(side_effect=lambda *_args, **_kwargs: httpx.Response(
        200,
        request=httpx.Request("POST", "https://api.openai.com/v1/chat/completions"),
        json={"choices": [{"finish_reason": "stop", "message": {"refusal": "declined"}}]},
    ))
    monkeypatch.setattr(llm.httpx, "post", request)

    with pytest.raises(ModelResponseError, match="did not complete"):
        analyze(JOB, TURNS, OpenAIAnalysisModel("test-key", ANALYSIS_LLM_MODEL))

    request.assert_called_once()


def test_provider_selection_defaults_to_mock_and_requires_key_for_real_mode(tmp_path, monkeypatch):
    monkeypatch.setattr(llm, "PROJECT_ENV_FILE", tmp_path / ".env")
    monkeypatch.delenv("USE_MOCK_LLM", raising=False)
    assert isinstance(create_analysis_model(), MockAnalysisModel)

    monkeypatch.setenv("USE_MOCK_LLM", "false")
    monkeypatch.delenv("LLM_API_KEY", raising=False)
    with pytest.raises(ValueError, match="LLM_API_KEY"):
        create_analysis_model()

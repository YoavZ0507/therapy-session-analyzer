"""Test proposal validation, evidence assembly, and the provider contract offline."""

import json
from unittest.mock import Mock
from urllib.parse import parse_qs, urlparse

import httpx
import pytest

from analysis_worker import llm
from analysis_worker.analysis import InvalidAnalysisFormat, analyze
from analysis_worker.llm import MockAnalysisModel, ModelResponseError, OpenRouterAnalysisModel, create_analysis_model
from analysis_worker.schemas import AnalysisProposal
from project_models import ANALYSIS_LLM_MODEL
from shared.schemas import AnalysisJobMessage, Turn, build_youtube_quote_url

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


def test_mock_analysis_keeps_client_evidence_and_builds_youtube_playback(monkeypatch):
    build_url = Mock(wraps=build_youtube_quote_url)
    monkeypatch.setattr("analysis_worker.analysis.build_youtube_quote_url", build_url)
    result = analyze(JOB, TURNS, MockAnalysisModel())

    assert result.job_id == JOB.job_id
    finding, = result.findings
    question, = result.follow_up_questions
    quote, = finding.evidence
    assert question.evidence == [quote]
    assert question.rationale
    assert (quote.turn_id, quote.text, quote.start_time, quote.end_time) == ("t2", TURNS[1].text, 15, 19)
    assert quote.playback is not None
    assert parse_qs(urlparse(quote.playback.url).query) == {"v": ["7LD8iC4NqXM"], "t": ["135s"]}
    build_url.assert_called_once_with(JOB.youtube_url, 120, 15)

    next_job = JOB.model_copy(update={"excerpt_start_seconds": 180})
    next_result = analyze(next_job, TURNS, MockAnalysisModel())
    next_quote = next_result.findings[0].evidence[0]
    assert parse_qs(urlparse(next_quote.playback.url).query)["t"] == ["195s"]
    assert build_url.call_count == 2


def test_analysis_rejects_whole_items_with_bad_references_and_keeps_valid_items():
    proposal = {
        "findings": [
            {"topic": "work", "feeling": "sadness", "client_turn_ids": ["t2"]},
            {"topic": "work", "feeling": "happiness", "client_turn_ids": ["t2", "invented-turn"]},
            {"topic": "work", "feeling": "mixed", "client_turn_ids": []},
        ],
        "follow_up_questions": [
            {"question": "What changed?", "rationale": "The exchange raised a change at work.", "client_turn_ids": ["t2", "t1"]},
            {"question": "What was hardest?", "rationale": "The client described feeling overwhelmed.", "client_turn_ids": ["t2"]},
        ],
    }
    model = Mock()
    model.propose.return_value = json.dumps(proposal)

    media_job = JOB.model_copy(update={"source_type": "media"})
    result = analyze(media_job, TURNS, model)

    finding, = result.findings
    assert (finding.topic, finding.feeling) == ("work", "sadness")
    question, = result.follow_up_questions
    assert question.question == "What was hardest?"
    quote, = finding.evidence
    assert question.evidence == [quote]
    assert (quote.turn_id, quote.speaker, quote.text, quote.start_time, quote.end_time) == (
        "t2", "Speaker 1", TURNS[1].text, 15, 19,
    )
    assert quote.playback is None
    assert [item.model_dump() for item in result.rejected_items] == [
        {"item_type": "finding", "exchange_index": 0, "item_index": 1, "reason": "missing_turn"},
        {"item_type": "finding", "exchange_index": 0, "item_index": 2, "reason": "no_client_evidence"},
        {"item_type": "follow_up_question", "exchange_index": 0, "item_index": 0, "reason": "therapist_turn"},
    ]
    model.propose.assert_called_once()


def test_follow_up_questions_are_deduplicated_and_limited_across_exchanges():
    turns = [
        Turn(id=f"t{index}", speaker=f"Speaker {index % 2}", text=f"Work example {index}",
             start_time=index, end_time=index + 1)
        for index in range(10)
    ]

    def question(text, turn_id):
        return {"question": text, "rationale": "Explore the cited experience at work.", "client_turn_ids": [turn_id]}

    model = Mock()
    model.propose.side_effect = [
        json.dumps({"findings": [], "follow_up_questions": [
            question("What was different about training?", "t1"),
            question("How did closing alone feel?", "t7"),
            question("Were you sad?", "t6"),
        ]}),
        json.dumps({"findings": [], "follow_up_questions": [
            question("  HOW did closing alone feel?  ", "t9"),
            question("What helped during the last shift?", "t9"),
            question("What would you want to change on the next shift?", "t9"),
        ]}),
    ]

    result = analyze(JOB, turns, model)

    assert [item.question for item in result.follow_up_questions] == [
        "What was different about training?", "How did closing alone feel?", "What helped during the last shift?",
    ]
    assert all(item.rationale and item.evidence[0].playback for item in result.follow_up_questions)
    assert result.follow_up_note is None
    assert [item.reason for item in result.rejected_items] == ["therapist_turn"]
    assert model.propose.call_count == 2


@pytest.mark.parametrize("source_type", ["transcript", "media"])
def test_insufficient_evidence_produces_an_explanatory_note(source_type):
    turns = TURNS[:1] if source_type == "transcript" else [
        TURNS[1].model_copy(update={"end_time": TURNS[1].start_time}),
    ]
    job = JOB.model_copy(update={"source_type": source_type})
    result = analyze(job, turns, MockAnalysisModel())

    assert result.follow_up_questions == []
    assert result.follow_up_note == "This excerpt provides too little evidence for a specific follow-up question."


def test_format_error_gets_one_retry_with_field_feedback():
    corrected = MockAnalysisModel().propose(TURNS, JOB.role_map)
    proposal = json.loads(corrected)
    proposal["findings"][0]["client_turn_ids"] = "not an array"
    proposal["follow_up_questions"][0]["rationale"] = "  "
    model = Mock()
    model.propose.side_effect = [json.dumps(proposal), corrected]

    result = analyze(JOB, TURNS, model)

    assert result.findings[0].evidence[0].turn_id == "t2"
    assert model.propose.call_count == 2
    feedback = model.propose.call_args.kwargs["format_feedback"]
    assert "findings[0].client_turn_ids" in feedback
    assert "follow_up_questions[0].rationale" in feedback
    assert "not an array" not in feedback


def test_second_format_error_raises_a_safe_failure():
    model = Mock()
    model.propose.side_effect = ["invalid JSON", '{"findings": [], "unexpected": "model data"}']

    with pytest.raises(InvalidAnalysisFormat, match="invalid format after one retry"):
        analyze(JOB, TURNS, model)

    assert model.propose.call_count == 2


def test_configured_provider_routes_to_free_json_model_and_retries_truncated_output(tmp_path, monkeypatch):
    requests = []

    def respond(request):
        requests.append(json.loads(request.content))
        assert str(request.url) == "https://openrouter.ai/api/v1/chat/completions"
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
        result = analyze(JOB.model_copy(update={"analysis_prompt": "Focus on work."}), TURNS)

    assert result.findings == []
    first, second = requests
    assert first["model"] == ANALYSIS_LLM_MODEL
    assert first["model"].endswith(":free")
    assert first["provider"] == {
        "require_parameters": True, "max_price": {"prompt": 0, "completion": 0, "request": 0},
    }
    assert first["messages"][-1] == {"role": "user", "content": "Focus the analysis on this request. Focus on work."}
    assert second["messages"][:-1] == first["messages"]
    assert first["response_format"] == {"type": "json_object"}
    assert json.loads(first["messages"][0]["content"].splitlines()[-1]) == AnalysisProposal.model_json_schema()
    assert "Invalid JSON" in second["messages"][-1]["content"]


def test_long_transcript_sends_overlapping_exchanges_and_retains_distinct_feelings(monkeypatch):
    sample_text = {
        1: "I loved training people at work.",
        3: "I felt sad closing the shop alone.",
        6: "Were you sad about work?",
        7: "No, mostly frustrated.",
        9: "I felt relieved and worried about going back.",
        11: "My next shift starts at seven.",
    }
    turns = [
        Turn(
            id=f"t{index}", speaker=f"Speaker {index % 2}",
            text=sample_text.get(index, f"Turn {index}"),
            start_time=index, end_time=index + 1,
        )
        for index in range(12)
    ]
    requests = []
    shared_finding = {"topic": "work", "feeling": "frustration", "client_turn_ids": ["t7"]}
    responses = iter([
        [
            {"topic": "work", "feeling": "happiness", "client_turn_ids": ["t1"]},
            {"topic": "work", "feeling": "sadness", "client_turn_ids": ["t3"]},
            shared_finding,
        ],
        [
            shared_finding,
            {"topic": "work", "feeling": "mixed", "client_turn_ids": ["t9"]},
            {"topic": "work", "feeling": "unclear", "client_turn_ids": ["t11"]},
            {"topic": "work", "feeling": "happiness", "client_turn_ids": ["t1"]},
        ],
    ])

    def respond(request):
        payload = json.loads(request.content)
        requests.append(json.loads(payload["messages"][1]["content"]))
        proposal = {"findings": next(responses), "follow_up_questions": []}
        return httpx.Response(200, json={
            "choices": [{"finish_reason": "stop", "message": {"content": json.dumps(proposal)}}],
        })

    with httpx.Client(transport=httpx.MockTransport(respond)) as client:
        monkeypatch.setattr(llm.httpx, "post", client.post)
        result = analyze(JOB, turns[::-1], OpenRouterAnalysisModel("test-key", ANALYSIS_LLM_MODEL))

    assert [[turn["turn_id"] for turn in request["turns"]] for request in requests] == [
        [f"t{index}" for index in range(8)], [f"t{index}" for index in range(6, 12)],
    ]
    assert requests[1]["turns"][:2] == [
        {"turn_id": "t6", "role": "therapist", "text": "Were you sad about work?"},
        {"turn_id": "t7", "role": "client", "text": "No, mostly frustrated."},
    ]
    assert {finding.topic for finding in result.findings} == {"work"}
    assert [(finding.feeling, finding.evidence[0].turn_id) for finding in result.findings] == [
        ("happiness", "t1"), ("sadness", "t3"), ("frustration", "t7"), ("mixed", "t9"), ("unclear", "t11"),
    ]
    rejection, = result.rejected_items
    assert (rejection.exchange_index, rejection.item_index, rejection.reason) == (1, 3, "outside_exchange")


def test_provider_refusal_does_not_enter_the_format_retry(monkeypatch):
    request = Mock(side_effect=lambda *_args, **_kwargs: httpx.Response(
        200,
        request=httpx.Request("POST", "https://openrouter.ai/api/v1/chat/completions"),
        json={"choices": [{"finish_reason": "stop", "message": {"refusal": "declined"}}]},
    ))
    monkeypatch.setattr(llm.httpx, "post", request)

    with pytest.raises(ModelResponseError, match="did not complete"):
        analyze(JOB, TURNS, OpenRouterAnalysisModel("test-key", ANALYSIS_LLM_MODEL))

    request.assert_called_once()


def test_provider_selection_defaults_to_mock_and_requires_key_for_real_mode(tmp_path, monkeypatch):
    monkeypatch.setattr(llm, "PROJECT_ENV_FILE", tmp_path / ".env")
    monkeypatch.delenv("USE_MOCK_LLM", raising=False)
    assert isinstance(create_analysis_model(), MockAnalysisModel)

    monkeypatch.setenv("USE_MOCK_LLM", "false")
    monkeypatch.delenv("LLM_API_KEY", raising=False)
    with pytest.raises(ValueError, match="LLM_API_KEY"):
        create_analysis_model()

    monkeypatch.setenv("LLM_API_KEY", "test-key")
    monkeypatch.setattr(llm, "ANALYSIS_LLM_MODEL", ANALYSIS_LLM_MODEL.removesuffix(":free"))
    with pytest.raises(ValueError, match="must be an OpenRouter :free variant"):
        create_analysis_model()

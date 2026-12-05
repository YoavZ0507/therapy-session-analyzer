"""Exercise one analysis job with local storage and event doubles."""

import json
from unittest.mock import Mock

import pytest
from botocore.exceptions import ClientError

from analysis_worker.jobs import process_analysis_job
from analysis_worker.llm import MockAnalysisModel
from shared.s3 import S3Storage
from shared.schemas import (
    QUEUE_JOB_EVENTS,
    QUEUE_MEDIA_JOBS,
    AnalysisJobMessage,
    JobEventMessage,
    JobStage,
    JobStatus,
    MediaJobMessage,
    QuoteClipRequest,
    SourceType,
)

JOB = AnalysisJobMessage(
    job_id="job-1", transcript_key="transcripts/job-1.json", source_type="transcript",
    role_map={"Speaker 0": "client"},
    youtube_url="https://www.youtube.com/watch?v=7LD8iC4NqXM",
)
RESULT_KEY = "results/job-1.json"
TURNS = [
    {"id": "t1", "speaker": "Speaker 0", "text": "Work was difficult.", "start_time": 2, "end_time": 5},
]


@pytest.fixture
def storage_with_transcript():
    objects = {JOB.transcript_key: TURNS}
    storage = Mock(spec=S3Storage)

    def get_json(key):
        if key not in objects:
            raise ClientError({"Error": {"Code": "NoSuchKey"}}, "GetObject")
        return objects[key]

    storage.get_json.side_effect = get_json
    storage.put_json.side_effect = objects.__setitem__
    return storage, objects


@pytest.mark.parametrize("source_type", [SourceType.TRANSCRIPT, SourceType.MEDIA])
def test_grouped_topic_moments_keep_chronological_order_and_playback(storage_with_transcript, source_type):
    storage, objects = storage_with_transcript
    objects[JOB.transcript_key] = [
        {**TURNS[0], "text": "I loved training a new coworker."},
        {**TURNS[0], "id": "t2", "text": "I was sad when I closed alone.", "start_time": 9, "end_time": 11},
        {**TURNS[0], "id": "t3", "text": "It was nice to help someone learn.", "start_time": 13, "end_time": 15},
    ]
    job = JOB.model_copy(update={"source_type": source_type, "audio_key": "audio/job-1.wav"})
    model = Mock()
    model.propose.return_value = json.dumps({
        "findings": [
            {"topic": "Work  shifts", "feeling": "sadness", "client_turn_ids": ["t2"]},
            {"topic": "work shifts", "feeling": "happiness", "client_turn_ids": ["t3", "t1"]},
        ],
        "follow_up_questions": [],
    })
    publish = Mock()

    process_analysis_job(job, storage, publish, model)

    result = objects[RESULT_KEY]
    topic, = result["topics"]
    assert topic["name"] == "Work shifts"
    earlier, later = topic["moments"]
    assert (earlier["feeling"], later["feeling"]) == ("happiness", "sadness")
    assert [quote["turn_id"] for quote in earlier["evidence"]] == ["t3", "t1"]
    assert (earlier, later) == (result["findings"][1], result["findings"][0])
    quotes = [*earlier["evidence"], *later["evidence"]]
    assert all(quote["speaker"] == "Speaker 0" for quote in quotes)
    if source_type == SourceType.MEDIA:
        assert [quote["playback"]["url"].rsplit("/", 1)[-1] for quote in quotes] == ["quote-2", "quote-3", "quote-1"]
        clip_job = publish.call_args.args[1]
        assert [clip.start_time for clip in clip_job.quote_clips] == [9, 13, 2]
    else:
        assert [quote["playback"]["url"].rsplit("&t=", 1)[-1] for quote in quotes] == ["13s", "2s", "9s"]
    model.propose.assert_called_once()


def test_result_is_saved_before_completion_is_published(storage_with_transcript):
    storage, objects = storage_with_transcript
    recorder = Mock()

    def publish(queue, event):
        if event.stage == JobStage.COMPLETED:
            assert objects[event.data["result_key"]]["job_id"] == event.job_id
        recorder(queue, event)

    process_analysis_job(JOB, storage, publish, MockAnalysisModel())

    started, completed = recorder.call_args_list
    assert started.args == (
        QUEUE_JOB_EVENTS,
        JobEventMessage(job_id=JOB.job_id, stage=JobStage.ANALYZING, status=JobStatus.RUNNING),
    )
    assert completed.args == (
        QUEUE_JOB_EVENTS,
        JobEventMessage(
            job_id=JOB.job_id, stage=JobStage.COMPLETED, status=JobStatus.FINISHED,
            data={"result_key": RESULT_KEY},
        ),
    )
    assert objects[RESULT_KEY]["findings"][0]["evidence"][0]["turn_id"] == "t1"


def test_retry_after_completion_publish_failure_reuses_the_saved_result(storage_with_transcript):
    storage, objects = storage_with_transcript
    model = Mock(wraps=MockAnalysisModel())
    publish = Mock(side_effect=[None, ConnectionError("Broker offline"), None])

    with pytest.raises(ConnectionError):
        process_analysis_job(JOB, storage, publish, model)
    assert RESULT_KEY in objects

    process_analysis_job(JOB, storage, publish, model)

    model.propose.assert_called_once()
    storage.put_json.assert_called_once()
    assert publish.call_count == 3
    assert publish.call_args == publish.call_args_list[1]


@pytest.mark.parametrize("invalid_transcript", [False, True])
def test_terminal_format_error_reports_failure_without_writing_a_result(storage_with_transcript, invalid_transcript):
    storage, objects = storage_with_transcript
    publish = Mock()
    model = Mock()
    model.propose.return_value = "invalid model output"
    if invalid_transcript:
        objects[JOB.transcript_key] = {"unexpected": "object"}

    process_analysis_job(JOB, storage, publish, model)

    storage.put_json.assert_not_called()
    started, failure = publish.call_args_list
    assert started.args[1].status == JobStatus.RUNNING
    queue, event = failure.args
    assert queue == QUEUE_JOB_EVENTS
    assert (event.job_id, event.stage, event.status, event.data) == (
        JOB.job_id, JobStage.ANALYZING, JobStatus.FAILED, {},
    )
    if invalid_transcript:
        assert event.error == "The stored transcript is not a valid list of turns."
        model.propose.assert_not_called()
    else:
        assert event.error == "The analysis model returned an invalid format after one retry."
        assert model.propose.call_count == 2


def test_storage_failure_is_propagated_without_a_completion_event(storage_with_transcript):
    storage, _ = storage_with_transcript
    publish = Mock()
    storage.put_json.side_effect = ClientError({"Error": {"Code": "ServiceUnavailable"}}, "PutObject")

    with pytest.raises(ClientError):
        process_analysis_job(JOB, storage, publish, MockAnalysisModel())

    publish.assert_called_once()
    assert publish.call_args.args[1].status == JobStatus.RUNNING


def test_result_lookup_errors_do_not_start_a_new_analysis(storage_with_transcript):
    storage, _ = storage_with_transcript
    publish = Mock()
    model = Mock()
    storage.get_json.side_effect = ClientError({"Error": {"Code": "AccessDenied"}}, "GetObject")

    with pytest.raises(ClientError):
        process_analysis_job(JOB, storage, publish, model)

    publish.assert_not_called()
    model.propose.assert_not_called()


def test_cached_result_must_belong_to_the_same_job(storage_with_transcript):
    storage, objects = storage_with_transcript
    objects[RESULT_KEY] = {"job_id": "other-job", "findings": [], "follow_up_questions": []}

    process_analysis_job(JOB, storage, Mock(), MockAnalysisModel())

    assert objects[RESULT_KEY]["job_id"] == JOB.job_id
    storage.put_json.assert_called_once()


def test_media_analysis_retries_clip_dispatch_without_reanalyzing_or_finishing(storage_with_transcript):
    storage, objects = storage_with_transcript
    job = JOB.model_copy(update={
        "source_type": SourceType.MEDIA, "audio_key": "audio/job-1.wav",
        "role_map": {"Speaker 0": "client", "Speaker 1": "therapist"},
    })
    objects[JOB.transcript_key] = [*TURNS, {
        "id": "t2", "speaker": "Speaker 0", "text": "I was happy training people.", "start_time": 6, "end_time": 8,
    }, {
        "id": "t3", "speaker": "Speaker 1", "text": "Were you sad about work?", "start_time": 9, "end_time": 10,
    }]
    model = Mock()
    model.propose.return_value = json.dumps({
        "findings": [
            {"topic": "work", "feeling": "unclear", "client_turn_ids": ["t1"]},
            {"topic": "work", "feeling": "sadness", "client_turn_ids": ["t2", "t3"]},
        ],
        "follow_up_questions": [{
            "question": "What was difficult?", "rationale": "The client described difficulties at work.",
            "client_turn_ids": ["t1"],
        }],
    })
    publish = Mock(side_effect=[None, None, ConnectionError("Media queue unavailable"), None, None])

    with pytest.raises(ConnectionError, match="Media queue unavailable"):
        process_analysis_job(job, storage, publish, model)
    process_analysis_job(job, storage, publish, model)

    expected_clip_job = MediaJobMessage(
        job_id=job.job_id, action="clip_quotes", media_key="audio/job-1.wav", result_key=RESULT_KEY,
        quote_clips=[QuoteClipRequest(quote_id="quote-1", start_time=2, end_time=5)],
    )
    assert publish.call_args_list[2].args == publish.call_args_list[4].args == (QUEUE_MEDIA_JOBS, expected_clip_job)
    assert [entry.args[1].stage for entry in publish.call_args_list if entry.args[0] == QUEUE_JOB_EVENTS] == [
        JobStage.ANALYZING, JobStage.CLIPPING_QUOTES, JobStage.CLIPPING_QUOTES,
    ]
    playback = {"type": "audio_clip", "url": "/sessions/job-1/quotes/quote-1"}
    finding, = objects[RESULT_KEY]["findings"]
    assert finding["evidence"][0]["playback"] == playback
    assert objects[RESULT_KEY]["follow_up_questions"][0]["evidence"][0]["playback"] == playback
    assert objects[RESULT_KEY]["follow_up_questions"][0]["rationale"] == "The client described difficulties at work."
    assert objects[RESULT_KEY]["rejected_items"] == [
        {"item_type": "finding", "exchange_index": 0, "item_index": 1, "reason": "therapist_turn"},
    ]
    storage.put_json.assert_called_once()
    model.propose.assert_called_once()

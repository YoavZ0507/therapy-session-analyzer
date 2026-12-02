"""Unit tests for Stage 1 shared schemas and URL helpers (no external services required)."""

import pytest
from pydantic import ValidationError

from shared.schemas import (
    AnalysisJobMessage,
    JobEventMessage,
    JobStage,
    JobStatus,
    MediaJobMessage,
    MediaKind,
    SourceType,
    Turn,
    build_youtube_quote_url,
)


def test_turn_rejects_negative_or_inverted_times() -> None:
    turn = Turn(id="t1", speaker="client", text="I feel stressed at work.", start_time=15.0, end_time=21.5)
    assert turn.end_time == 21.5

    with pytest.raises(ValidationError):
        Turn(id="t2", speaker="client", text="Bad range", start_time=10.0, end_time=5.0)

    with pytest.raises(ValidationError):
        Turn(id="t3", speaker="client", text="Negative", start_time=-1.0, end_time=2.0)


def test_youtube_quote_url_adds_excerpt_offset() -> None:
    # Milestone 2 example: excerpt starts at 02:00 (120s), turn at 00:15 (15s) -> opens at 02:15 (135s).
    url = build_youtube_quote_url("https://www.youtube.com/watch?v=7LD8iC4NqXM", 120.0, 15.0)
    assert "v=7LD8iC4NqXM" in url
    assert "t=135s" in url


def test_queue_messages_preserve_job_id_and_storage_keys() -> None:
    media_msg = MediaJobMessage(
        job_id="job-1",
        media_key="raw/job-1/video.mp4",
        media_kind=MediaKind.FULL,
        start_seconds=298.0,
        duration_seconds=253.0,
    )
    restored_media = MediaJobMessage.model_validate_json(media_msg.model_dump_json())
    assert restored_media.job_id == "job-1"
    assert restored_media.media_key == "raw/job-1/video.mp4"

    analysis_msg = AnalysisJobMessage(
        job_id="job-2",
        transcript_key="transcripts/job-2.json",
        source_type=SourceType.TRANSCRIPT,
        role_map={"Speaker 0": "therapist", "Speaker 1": "client"},
        youtube_url="https://www.youtube.com/watch?v=7LD8iC4NqXM",
        excerpt_start_seconds=220.0,
    )
    assert analysis_msg.role_map["Speaker 1"] == "client"

    event = JobEventMessage(
        job_id="job-1",
        stage=JobStage.FAILED,
        status=JobStatus.FAILED,
        error="Invalid audio stream",
    )
    assert event.status == JobStatus.FAILED

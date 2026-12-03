"""Verify FFmpeg command construction with a simulated process."""

import subprocess
from pathlib import Path
from unittest.mock import Mock

import pytest

from media_worker.ffmpeg import FFmpeg, FFmpegError
from shared.schemas import MediaKind


@pytest.mark.parametrize(
    ("kind", "settings", "cut_args"),
    [
        (MediaKind.FULL, {"start_seconds": 120.5, "duration_seconds": 30.25}, ["-ss", "120.5", "-t", "30.25"]),
        (MediaKind.CLIP, {}, []),
    ],
    ids=["full-recording", "pre-cut-clip"],
)
def test_extract_audio_passes_expected_arguments_and_returns_output(tmp_path, kind, settings, cut_args):
    source = tmp_path / "session recording.mp4"
    destination = tmp_path / "excerpt.wav"

    def create_output(command, **_kwargs):
        Path(command[-1]).write_bytes(b"simulated audio")
        return subprocess.CompletedProcess(command, 0, stdout="", stderr="")

    run = Mock(side_effect=create_output)

    result = FFmpeg(run=run).extract_audio(source, destination, media_kind=kind, **settings)

    assert result == destination
    assert destination.read_bytes() == b"simulated audio"
    run.assert_called_once_with(
        [
            "ffmpeg", "-nostdin", "-hide_banner", "-loglevel", "error", "-n", "-i", str(source), *cut_args,
            "-map", "0:a:0", "-vn", "-ac", "1", "-ar", "16000", "-c:a", "pcm_s16le", "-f", "wav", str(destination),
        ],
        check=True, capture_output=True, text=True,
    )


@pytest.mark.parametrize(
    ("kind", "settings"),
    [
        (MediaKind.FULL, {}),
        (MediaKind.FULL, {"start_seconds": -1, "duration_seconds": 3}),
        (MediaKind.FULL, {"duration_seconds": float("inf")}),
        (MediaKind.FULL, {"duration_seconds": 0}),
        (MediaKind.CLIP, {"start_seconds": 10}),
        (MediaKind.CLIP, {"duration_seconds": 3}),
    ],
)
def test_invalid_cut_is_rejected_before_starting_ffmpeg(tmp_path, kind, settings):
    run = Mock()

    with pytest.raises(ValueError):
        FFmpeg(run=run).extract_audio(tmp_path / "input.mp4", tmp_path / "excerpt.wav", media_kind=kind, **settings)

    run.assert_not_called()


@pytest.mark.parametrize(
    ("failure", "message"),
    [
        (subprocess.CalledProcessError(1, ["ffmpeg"]), "could not extract audio"),
        (FileNotFoundError("ffmpeg"), "executable was not found"),
        (None, "did not produce a non-empty audio file"),
    ],
    ids=["process-failed", "missing-executable", "missing-output"],
)
def test_extract_audio_reports_process_or_output_failure(tmp_path, failure, message):
    run = Mock(side_effect=failure)

    with pytest.raises(FFmpegError, match=message):
        FFmpeg(run=run).extract_audio(tmp_path / "input.mp4", tmp_path / "excerpt.wav", media_kind=MediaKind.CLIP)

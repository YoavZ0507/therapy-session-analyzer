"""Build and run FFmpeg commands for session audio extraction."""

import subprocess
from collections.abc import Callable
from math import isfinite
from pathlib import Path

from shared.schemas import MediaKind


class FFmpegError(RuntimeError):
    """FFmpeg could not produce an audio file."""


def build_audio_command(
    source: Path,
    destination: Path,
    *,
    media_kind: MediaKind,
    start_seconds: float = 0.0,
    duration_seconds: float | None = None,
    executable: str = "ffmpeg",
) -> list[str]:
    command = [executable, "-nostdin", "-hide_banner", "-loglevel", "error", "-n", "-i", str(source.absolute())]
    if media_kind == MediaKind.FULL:
        if not isfinite(start_seconds) or start_seconds < 0:
            raise ValueError("Full media requires a finite, non-negative start_seconds.")
        if duration_seconds is None or not isfinite(duration_seconds) or duration_seconds <= 0:
            raise ValueError("Full media requires a finite, positive duration_seconds.")
        command += ["-ss", str(start_seconds), "-t", str(duration_seconds)]
    elif media_kind == MediaKind.CLIP:
        if start_seconds != 0 or duration_seconds is not None:
            raise ValueError("A pre-cut clip must be processed without cutting times.")
    else:
        raise ValueError("Unsupported media kind.")

    command += [
        "-map", "0:a:0", "-vn", "-ac", "1", "-ar", "16000", "-c:a", "pcm_s16le",
        "-f", "wav", str(destination.absolute()),
    ]
    return command


class FFmpeg:
    def __init__(
        self,
        *,
        executable: str = "ffmpeg",
        run: Callable[..., subprocess.CompletedProcess[str]] = subprocess.run,
    ) -> None:
        self.executable = executable
        self.run = run

    def extract_audio(
        self,
        source: Path,
        destination: Path,
        *,
        media_kind: MediaKind,
        start_seconds: float = 0.0,
        duration_seconds: float | None = None,
    ) -> Path:
        command = build_audio_command(
            source, destination, media_kind=media_kind, start_seconds=start_seconds,
            duration_seconds=duration_seconds, executable=self.executable,
        )
        try:
            self.run(command, check=True, capture_output=True, text=True)
        except FileNotFoundError as exc:
            raise FFmpegError("The FFmpeg executable was not found.") from exc
        except (subprocess.CalledProcessError, OSError) as exc:
            raise FFmpegError("FFmpeg could not extract audio.") from exc

        if not destination.is_file() or destination.stat().st_size == 0:
            raise FFmpegError("FFmpeg did not produce a non-empty audio file.")
        return destination

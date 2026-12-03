"""Build and run FFmpeg commands for session media preparation."""

import subprocess
from collections.abc import Callable
from math import isfinite
from pathlib import Path

from shared.schemas import MediaKind


class FFmpegError(RuntimeError):
    """FFmpeg could not produce the requested media file."""


def _input_command(executable: str, source: Path) -> list[str]:
    return [executable, "-nostdin", "-hide_banner", "-loglevel", "error", "-n", "-i", str(source.absolute())]


def _full_cut(start_seconds: float, duration_seconds: float | None) -> list[str]:
    if not isfinite(start_seconds) or start_seconds < 0:
        raise ValueError("Full media requires a finite, non-negative start_seconds.")
    if duration_seconds is None or not isfinite(duration_seconds) or duration_seconds <= 0:
        raise ValueError("Full media requires a finite, positive duration_seconds.")
    return ["-ss", str(start_seconds), "-t", str(duration_seconds)]


def build_audio_command(
    source: Path,
    destination: Path,
    *,
    media_kind: MediaKind,
    start_seconds: float = 0.0,
    duration_seconds: float | None = None,
    executable: str = "ffmpeg",
) -> list[str]:
    command = _input_command(executable, source)
    if media_kind == MediaKind.FULL:
        command += _full_cut(start_seconds, duration_seconds)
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


def build_excerpt_command(
    source: Path,
    destination: Path,
    *,
    start_seconds: float,
    duration_seconds: float | None,
    executable: str = "ffmpeg",
) -> list[str]:
    return [
        *_input_command(executable, source), *_full_cut(start_seconds, duration_seconds),
        "-map", "0:V:0?", "-map", "0:a:0", "-c:v", "libx264", "-pix_fmt", "yuv420p",
        "-vf", "pad=ceil(iw/2)*2:ceil(ih/2)*2", "-c:a", "aac", "-movflags", "+faststart",
        "-f", "mp4", str(destination.absolute()),
    ]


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
        return self._run_command(command, destination, "extract audio", "audio")

    def cut_excerpt(
        self,
        source: Path,
        destination: Path,
        *,
        start_seconds: float,
        duration_seconds: float | None,
    ) -> Path:
        command = build_excerpt_command(
            source, destination, start_seconds=start_seconds, duration_seconds=duration_seconds,
            executable=self.executable,
        )
        return self._run_command(command, destination, "cut the media excerpt", "media")

    def _run_command(self, command: list[str], destination: Path, operation: str, output_kind: str) -> Path:
        try:
            self.run(command, check=True, capture_output=True, text=True)
        except FileNotFoundError as exc:
            raise FFmpegError("The FFmpeg executable was not found.") from exc
        except (subprocess.CalledProcessError, OSError) as exc:
            raise FFmpegError(f"FFmpeg could not {operation}.") from exc

        if not destination.is_file() or destination.stat().st_size == 0:
            raise FFmpegError(f"FFmpeg did not produce a non-empty {output_kind} file.")
        return destination

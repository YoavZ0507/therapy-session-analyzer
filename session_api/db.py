"""SQLite persistence for submitted jobs."""

import sqlite3
from contextlib import closing
from pathlib import Path

from shared.schemas import JobEventMessage, JobStage, JobStatus

from .schemas import SessionStatus, Submission


STAGE_STATUS = {
    JobStage.QUEUED_MEDIA: JobStatus.WAITING,
    JobStage.PROCESSING_MEDIA: JobStatus.RUNNING,
    JobStage.QUEUED_TRANSCRIPTION: JobStatus.WAITING,
    JobStage.TRANSCRIBING: JobStatus.RUNNING,
    JobStage.WAITING_ROLE_CONFIRMATION: JobStatus.WAITING,
    JobStage.QUEUED_ANALYSIS: JobStatus.WAITING,
    JobStage.ANALYZING: JobStatus.RUNNING,
    JobStage.CLIPPING_QUOTES: JobStatus.RUNNING,
    JobStage.COMPLETED: JobStatus.FINISHED,
}
STAGE_ORDER = {stage: index for index, stage in enumerate(STAGE_STATUS)}


def initialize(path: Path) -> None:
    with closing(sqlite3.connect(path)) as connection, connection:
        connection.execute("BEGIN IMMEDIATE")
        connection.execute("""
            CREATE TABLE IF NOT EXISTS jobs (
                job_id TEXT PRIMARY KEY,
                owner_id TEXT NOT NULL,
                title TEXT NOT NULL,
                source_type TEXT NOT NULL,
                stage TEXT NOT NULL,
                status TEXT NOT NULL,
                media_key TEXT,
                transcript_key TEXT,
                result_key TEXT,
                error TEXT
            )
        """)
        columns = {column[1] for column in connection.execute("PRAGMA table_info(jobs)")}
        if "result_key" not in columns:
            connection.execute("ALTER TABLE jobs ADD COLUMN result_key TEXT")


def insert_job(
    path: Path,
    *,
    job_id: str,
    owner_id: str,
    submission: Submission,
    stage: JobStage,
    media_key: str | None = None,
    transcript_key: str | None = None,
) -> None:
    with closing(sqlite3.connect(path)) as connection, connection:
        connection.execute(
            """
            INSERT INTO jobs
                (job_id, owner_id, title, source_type, stage, status, media_key, transcript_key)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?)
            """,
            (
                job_id, owner_id, submission.title, submission.source_type.value, stage.value,
                JobStatus.WAITING.value, media_key, transcript_key,
            ),
        )


def mark_failed(path: Path, job_id: str, error: str) -> None:
    with closing(sqlite3.connect(path)) as connection, connection:
        connection.execute(
            "UPDATE jobs SET stage = ?, status = ?, error = ? WHERE job_id = ?",
            (JobStage.FAILED.value, JobStatus.FAILED.value, error, job_id),
        )


def apply_job_event(path: Path, event: JobEventMessage) -> None:
    """Apply a worker event without rolling back a newer or terminal stage."""
    failed = event.status == JobStatus.FAILED
    if not failed and STAGE_STATUS.get(event.stage) != event.status:
        raise ValueError("Invalid job stage and status combination.")
    if failed and event.stage == JobStage.COMPLETED:
        raise ValueError("A failed event cannot report the completed stage.")

    transcript_key = event.data.get("transcript_key")
    result_key = event.data.get("result_key")
    for key in (transcript_key, result_key):
        if key is not None and (not isinstance(key, str) or not key.strip()):
            raise ValueError("Job event storage keys must be non-empty strings.")

    with closing(sqlite3.connect(path)) as connection, connection:
        connection.execute("BEGIN IMMEDIATE")
        row = connection.execute("SELECT stage FROM jobs WHERE job_id = ?", (event.job_id,)).fetchone()
        if row is None:
            return
        current_stage = JobStage(row[0])
        if current_stage in (JobStage.COMPLETED, JobStage.FAILED):
            return
        if event.stage != JobStage.FAILED and STAGE_ORDER[event.stage] < STAGE_ORDER[current_stage]:
            return

        next_stage = JobStage.FAILED if failed else event.stage
        error = (event.error or "Worker reported a failure.") if failed else None
        connection.execute(
            """
            UPDATE jobs
            SET stage = ?, status = ?, error = ?,
                transcript_key = COALESCE(transcript_key, ?),
                result_key = COALESCE(result_key, ?)
            WHERE job_id = ?
            """,
            (next_stage.value, event.status.value, error, transcript_key, result_key, event.job_id),
        )


def list_jobs(path: Path, owner_id: str) -> list[SessionStatus]:
    with closing(sqlite3.connect(path)) as connection:
        connection.row_factory = sqlite3.Row
        rows = connection.execute(
            """
            SELECT job_id, title, source_type, stage, status, error
            FROM jobs
            WHERE owner_id = ?
            ORDER BY rowid DESC
            """,
            (owner_id,),
        )
        return [SessionStatus.model_validate(dict(row)) for row in rows]


def get_job(path: Path, owner_id: str, job_id: str) -> SessionStatus | None:
    with closing(sqlite3.connect(path)) as connection:
        connection.row_factory = sqlite3.Row
        row = connection.execute(
            """
            SELECT job_id, title, source_type, stage, status, error
            FROM jobs
            WHERE owner_id = ? AND job_id = ?
            """,
            (owner_id, job_id),
        ).fetchone()
        return SessionStatus.model_validate(dict(row)) if row is not None else None


def get_artifact_references(path: Path, owner_id: str, job_id: str) -> sqlite3.Row | None:
    with closing(sqlite3.connect(path)) as connection:
        connection.row_factory = sqlite3.Row
        return connection.execute(
            "SELECT stage, transcript_key, result_key FROM jobs WHERE owner_id = ? AND job_id = ?",
            (owner_id, job_id),
        ).fetchone()

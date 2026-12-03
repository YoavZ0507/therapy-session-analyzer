"""SQLite persistence for submitted jobs."""

import sqlite3
from contextlib import closing
from pathlib import Path

from shared.schemas import JobStage, JobStatus

from .schemas import Submission


def initialize(path: Path) -> None:
    with closing(sqlite3.connect(path)) as connection, connection:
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
                error TEXT
            )
        """)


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

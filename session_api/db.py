"""SQLite persistence for submitted jobs."""

import json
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
                excerpt_fingerprint TEXT,
                analysis_fingerprint TEXT,
                analysis_prompt TEXT,
                result_key TEXT,
                audio_key TEXT,
                quote_clips TEXT,
                role_map TEXT,
                role_dispatch_until REAL,
                roles_dispatched INTEGER NOT NULL DEFAULT 0,
                traceparent TEXT,
                error TEXT
            )
        """)
        columns = {column[1] for column in connection.execute("PRAGMA table_info(jobs)")}
        additions = {
            "excerpt_fingerprint": "TEXT",
            "analysis_fingerprint": "TEXT",
            "analysis_prompt": "TEXT",
            "result_key": "TEXT",
            "audio_key": "TEXT",
            "quote_clips": "TEXT",
            "role_map": "TEXT",
            "role_dispatch_until": "REAL",
            "roles_dispatched": "INTEGER NOT NULL DEFAULT 0",
            "traceparent": "TEXT",
        }
        for name, definition in additions.items():
            if name not in columns:
                connection.execute(f"ALTER TABLE jobs ADD COLUMN {name} {definition}")
        connection.execute("CREATE INDEX IF NOT EXISTS jobs_owner_excerpt ON jobs (owner_id, excerpt_fingerprint)")
        connection.execute("""
            CREATE TABLE IF NOT EXISTS bookmarks (
                job_id TEXT NOT NULL REFERENCES jobs(job_id),
                turn_id TEXT NOT NULL,
                note TEXT,
                PRIMARY KEY (job_id, turn_id)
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
    excerpt_fingerprint: str | None = None,
    analysis_fingerprint: str | None = None,
    audio_key: str | None = None,
    role_map: dict[str, str] | None = None,
    traceparent: str | None = None,
) -> sqlite3.Row | None:
    with closing(sqlite3.connect(path)) as connection, connection:
        connection.row_factory = sqlite3.Row
        connection.execute("BEGIN IMMEDIATE")
        if excerpt_fingerprint is not None and analysis_fingerprint is not None:
            match = _matching_analysis(
                connection, owner_id, excerpt_fingerprint, analysis_fingerprint, submission.role_map,
            )
            if match is not None:
                return match
        connection.execute(
            """
            INSERT INTO jobs
                (job_id, owner_id, title, source_type, stage, status, media_key, transcript_key,
                 excerpt_fingerprint, analysis_fingerprint, analysis_prompt, audio_key, role_map, roles_dispatched,
                 traceparent)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            """,
            (
                job_id, owner_id, submission.title, submission.source_type.value, stage.value,
                JobStatus.WAITING.value, media_key, transcript_key, excerpt_fingerprint, analysis_fingerprint,
                submission.analysis_prompt, audio_key, json.dumps(role_map, sort_keys=True) if role_map else None,
                int(stage == JobStage.QUEUED_ANALYSIS and submission.source_type == "media"),
                traceparent,
            ),
        )
        return None


def _matching_analysis(
    connection: sqlite3.Connection, owner_id: str, excerpt: str, analysis: str,
    role_map: dict[str, str] | None,
) -> sqlite3.Row | None:
    roles = json.dumps(role_map, sort_keys=True) if role_map is not None else None
    return connection.execute(
        """
        SELECT job_id, title, stage, status, transcript_key, result_key
        FROM jobs
        WHERE owner_id = ? AND excerpt_fingerprint = ? AND analysis_fingerprint = ?
          AND (? IS NULL OR role_map = ?) AND status != ?
        ORDER BY rowid
        LIMIT 1
        """,
        (owner_id, excerpt, analysis, roles, roles, JobStatus.FAILED.value),
    ).fetchone()


def find_matching_analysis(
    path: Path, owner_id: str, excerpt: str, analysis: str, role_map: dict[str, str] | None,
) -> sqlite3.Row | None:
    with closing(sqlite3.connect(path)) as connection:
        connection.row_factory = sqlite3.Row
        return _matching_analysis(connection, owner_id, excerpt, analysis, role_map)


def find_matching_excerpt(path: Path, owner_id: str, fingerprint: str) -> sqlite3.Row | None:
    with closing(sqlite3.connect(path)) as connection:
        connection.row_factory = sqlite3.Row
        return connection.execute(
            """
            SELECT job_id, transcript_key, audio_key, role_map
            FROM jobs
            WHERE owner_id = ? AND excerpt_fingerprint = ?
              AND (transcript_key IS NOT NULL OR status != ?)
            ORDER BY (transcript_key IS NOT NULL AND (source_type = 'transcript' OR audio_key IS NOT NULL)) DESC,
                     transcript_key IS NOT NULL DESC, role_map IS NOT NULL DESC, rowid
            LIMIT 1
            """,
            (owner_id, fingerprint, JobStatus.FAILED.value),
        ).fetchone()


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
    audio_key = event.data.get("audio_key")
    quote_clips = event.data.get("quote_clips") if event.stage == JobStage.COMPLETED else None
    for key in (transcript_key, result_key, audio_key):
        if key is not None and (not isinstance(key, str) or not key.strip()):
            raise ValueError("Job event storage keys must be non-empty strings.")
    if quote_clips is not None and (
        not isinstance(quote_clips, dict)
        or any(
            not isinstance(key, str) or not key.strip() or not isinstance(value, str) or not value.strip()
            for key, value in quote_clips.items()
        )
    ):
        raise ValueError("Completed quote clips must map quote IDs to storage keys.")
    quote_clips_json = json.dumps(quote_clips) if quote_clips is not None else None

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
                result_key = COALESCE(result_key, ?),
                audio_key = COALESCE(audio_key, ?),
                quote_clips = COALESCE(quote_clips, ?)
            WHERE job_id = ?
            """,
            (
                next_stage.value, event.status.value, error, transcript_key, result_key, audio_key,
                quote_clips_json, event.job_id,
            ),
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


def list_completed_result_references(path: Path, owner_id: str) -> list[sqlite3.Row]:
    with closing(sqlite3.connect(path)) as connection:
        connection.row_factory = sqlite3.Row
        return connection.execute(
            """
            SELECT job_id, title, result_key
            FROM jobs
            WHERE owner_id = ? AND stage = ? AND result_key IS NOT NULL
            ORDER BY rowid DESC
            """,
            (owner_id, JobStage.COMPLETED.value),
        ).fetchall()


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
            "SELECT stage, transcript_key, result_key, quote_clips FROM jobs WHERE owner_id = ? AND job_id = ?",
            (owner_id, job_id),
        ).fetchone()


def list_bookmarks(path: Path, owner_id: str, job_id: str) -> list[sqlite3.Row]:
    with closing(sqlite3.connect(path)) as connection:
        connection.row_factory = sqlite3.Row
        return connection.execute(
            """
            SELECT bookmarks.turn_id, bookmarks.note
            FROM bookmarks JOIN jobs USING (job_id)
            WHERE jobs.owner_id = ? AND jobs.job_id = ?
            ORDER BY bookmarks.rowid
            """,
            (owner_id, job_id),
        ).fetchall()


def save_bookmark(path: Path, owner_id: str, job_id: str, turn_id: str, note: str | None) -> bool:
    with closing(sqlite3.connect(path)) as connection, connection:
        cursor = connection.execute(
            """
            INSERT INTO bookmarks (job_id, turn_id, note)
            SELECT job_id, ?, ? FROM jobs WHERE owner_id = ? AND job_id = ?
            ON CONFLICT (job_id, turn_id) DO UPDATE SET note = excluded.note
            """,
            (turn_id, note, owner_id, job_id),
        )
        return cursor.rowcount == 1


def delete_bookmark(path: Path, owner_id: str, job_id: str, turn_id: str) -> None:
    with closing(sqlite3.connect(path)) as connection, connection:
        connection.execute(
            """
            DELETE FROM bookmarks
            WHERE job_id = ? AND turn_id = ?
              AND EXISTS (SELECT 1 FROM jobs WHERE jobs.job_id = bookmarks.job_id AND jobs.owner_id = ?)
            """,
            (job_id, turn_id, owner_id),
        )


def get_role_confirmation_job(path: Path, owner_id: str, job_id: str) -> sqlite3.Row | None:
    with closing(sqlite3.connect(path)) as connection:
        connection.row_factory = sqlite3.Row
        return connection.execute(
            """
            SELECT job_id, title, source_type, stage, status, error,
                   transcript_key, audio_key, role_map, roles_dispatched, analysis_prompt, traceparent
            FROM jobs WHERE owner_id = ? AND job_id = ?
            """,
            (owner_id, job_id),
        ).fetchone()


def claim_role_dispatch(path: Path, job_id: str, role_map: str, now: float, until: float) -> bool:
    """Reserve one publication attempt without holding a database lock during network I/O."""
    with closing(sqlite3.connect(path)) as connection, connection:
        cursor = connection.execute(
            """
            UPDATE jobs SET role_map = ?, role_dispatch_until = ?
            WHERE job_id = ? AND stage = ? AND roles_dispatched = 0
              AND (role_map IS NULL OR role_map = ?)
              AND (role_dispatch_until IS NULL OR role_dispatch_until <= ?)
            """,
            (role_map, until, job_id, JobStage.WAITING_ROLE_CONFIRMATION.value, role_map, now),
        )
        return cursor.rowcount == 1


def finish_role_dispatch(path: Path, job_id: str, until: float, *, confirmed: bool) -> None:
    with closing(sqlite3.connect(path)) as connection, connection:
        connection.execute(
            """
            UPDATE jobs
            SET role_dispatch_until = NULL, roles_dispatched = ?,
                stage = CASE WHEN ? AND stage = ? THEN ? ELSE stage END
            WHERE job_id = ? AND role_dispatch_until = ?
            """,
            (
                confirmed, confirmed, JobStage.WAITING_ROLE_CONFIRMATION.value,
                JobStage.QUEUED_ANALYSIS.value, job_id, until,
            ),
        )

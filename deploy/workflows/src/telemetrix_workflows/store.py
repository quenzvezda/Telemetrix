"""Analysis results and watermarks in TimescaleDB (ADR-0023, ADR-0024)."""

from __future__ import annotations

import math
from collections.abc import Iterator, Sequence
from contextlib import contextmanager
from datetime import datetime, timedelta, timezone
from typing import Any
from uuid import UUID

import psycopg
from telemetrix_query import ConnectionFailedError, ConnectionSettings, SchemaMismatchError

from .outliers import TagSummary
from .windows import Window

MIGRATION = "deploy/sql/migrations/005_analysis.sql"
# A run waiting for another run's window gives up instead of hanging; the task then retries.
_SESSION_OPTIONS = "-c TimeZone=UTC -c lock_timeout=60s -c statement_timeout=90s"

# The hash only decides who waits for whom: a collision costs time, never correctness.
LOCK_WINDOW = "SELECT pg_advisory_xact_lock(hashtextextended(%s, 0))"
CLAIM_ASSET = "SELECT pg_try_advisory_lock(hashtextextended(%s, 0))"

READ_WATERMARK = """
SELECT processed_until FROM analysis_watermark
WHERE analysis = %s AND asset_id = %s AND window_seconds = %s"""

ADVANCE_WATERMARK = """
INSERT INTO analysis_watermark AS stored (analysis, asset_id, window_seconds, processed_until)
VALUES (%s, %s, %s, %s)
ON CONFLICT (analysis, asset_id, window_seconds) DO UPDATE
SET processed_until = GREATEST(stored.processed_until, excluded.processed_until), updated_at = now()"""

UPSERT_RESULT = """
INSERT INTO tag_window_analysis (
    analysis, tag_id, window_start, window_seconds, good_count, uncertain_count, bad_count, null_count,
    min_value, max_value, mean_value, median_value, mad_value, outlier_count, outlier_threshold,
    analysis_version, flow_run_id)
VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
ON CONFLICT (analysis, tag_id, window_start, window_seconds) DO UPDATE
SET good_count = excluded.good_count, uncertain_count = excluded.uncertain_count,
    bad_count = excluded.bad_count, null_count = excluded.null_count,
    min_value = excluded.min_value, max_value = excluded.max_value, mean_value = excluded.mean_value,
    median_value = excluded.median_value, mad_value = excluded.mad_value,
    outlier_count = excluded.outlier_count, outlier_threshold = excluded.outlier_threshold,
    analysis_version = excluded.analysis_version, flow_run_id = excluded.flow_run_id, computed_at = now()"""


class ResultStore:
    """Writes one analysis with one window length. Use as a context manager; not thread-safe."""

    def __init__(self, connection: psycopg.Connection[Any], *, analysis: str, version: str, run_id: UUID,
                 length: timedelta) -> None:
        self._connection = connection
        self._analysis = analysis
        self._version = version
        self._run_id = run_id
        self._seconds = int(length.total_seconds())

    @classmethod
    def open(cls, settings: ConnectionSettings, **identity: Any) -> ResultStore:
        """Connect as the workflow login. The SDK's own sessions are read-only, so writes need this one."""
        try:
            connection = psycopg.connect(
                settings.conninfo, password=settings.password, autocommit=True, options=_SESSION_OPTIONS,
                connect_timeout=max(2, math.ceil(settings.connect_timeout)),
                application_name=settings.application_name)
        except psycopg.Error as error:
            message = str(error).strip()
            if settings.password:
                message = message.replace(settings.password, "***")
            raise ConnectionFailedError(f"cannot connect to {settings.describe()}: {message}") from None
        try:
            row = connection.execute("SELECT to_regclass('tag_window_analysis') IS NOT NULL "
                                     "AND to_regclass('analysis_watermark') IS NOT NULL").fetchone()
            if not (row and row[0]):
                raise SchemaMismatchError(f"the analysis tables do not exist; review and apply {MIGRATION}")
            return cls(connection, **identity)
        except BaseException:
            connection.close()
            raise

    def __enter__(self) -> ResultStore:
        return self

    def __exit__(self, *_: object) -> None:
        self._connection.close()

    def claim(self, asset_id: str) -> bool:
        """Become the only scheduled run for the Asset until this store is closed; False if another run is.

        PostgreSQL drops the claim with the connection, so a killed run cannot block the next one.
        """
        row = self._connection.execute(CLAIM_ASSET, (f"{self._analysis}|{asset_id}|{self._seconds}",)).fetchone()
        return bool(row and row[0])

    def watermark(self, asset_id: str) -> datetime | None:
        row = self._connection.execute(READ_WATERMARK, (self._analysis, asset_id, self._seconds)).fetchone()
        return row[0].astimezone(timezone.utc) if row else None

    @contextmanager
    def locked(self, asset_id: str, window: Window) -> Iterator[None]:
        """One transaction that owns the window. Read the Measurements inside it, not before."""
        key = f"{self._analysis}|{asset_id}|{window.start.isoformat()}|{self._seconds}"
        with self._connection.transaction():
            self._connection.execute(LOCK_WINDOW, (key,))
            yield

    def save(self, window: Window, summaries: Sequence[TagSummary]) -> None:
        with self._connection.cursor() as cursor:
            cursor.executemany(UPSERT_RESULT, [
                (self._analysis, s.tag_id, window.start, self._seconds, s.good_count, s.uncertain_count,
                 s.bad_count, s.null_count, s.min_value, s.max_value, s.mean_value, s.median_value, s.mad_value,
                 s.outlier_count, s.outlier_threshold, self._version, self._run_id)
                for s in summaries])

    def advance(self, asset_id: str, until: datetime) -> None:
        """Move the watermark forward; it never moves back."""
        self._connection.execute(ADVANCE_WATERMARK, (self._analysis, asset_id, self._seconds, until))

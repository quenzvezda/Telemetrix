"""What ResultStore sends to the database. Whether PostgreSQL accepts it is for the container tests."""

from contextlib import contextmanager
from datetime import datetime, timedelta, timezone
from uuid import UUID

import psycopg
import pytest

from telemetrix_query import ConnectionFailedError, ConnectionSettings, SchemaMismatchError
from telemetrix_workflows import ResultStore, TagSummary, Window
from telemetrix_workflows import store as store_module

START = datetime(2026, 12, 1, 10, tzinfo=timezone.utc)
WINDOW = Window(START, timedelta(minutes=5))
IDENTITY = {"analysis": "outlier-summary", "version": "1", "run_id": UUID(int=7), "length": timedelta(minutes=5)}
SETTINGS = ConnectionSettings(conninfo="host=db.invalid user=workflows", password="s3cret-value")


class Connection:
    """Records statements, checks their parameter count and answers with prepared rows."""

    def __init__(self, *rows):
        self.rows = list(rows)
        self.log = []
        self.closed = False

    def execute(self, sql, params=()):
        assert sql.count("%s") == len(params)
        self.log.append((sql, tuple(params)))
        return self

    def executemany(self, sql, rows):
        for params in rows:
            self.execute(sql, params)

    def fetchone(self):
        return self.rows.pop(0) if self.rows else None

    @contextmanager
    def cursor(self):
        yield self

    @contextmanager
    def transaction(self):
        self.log.append("begin")
        yield
        self.log.append("commit")

    def close(self):
        self.closed = True


def test_window_is_locked_and_written_in_one_transaction():
    connection = Connection()
    store = ResultStore(connection, **IDENTITY)
    summary = TagSummary(4, 9, 1, 2, 1, 1.0, 2.0, 1.5, 1.4, 0.1, None, 3.5)

    with store.locked("Pump01", WINDOW):
        store.save(WINDOW, [summary])
        store.advance("Pump01", WINDOW.end)

    begin, lock, result, watermark, commit = connection.log
    assert (begin, commit) == ("begin", "commit")
    assert lock == (store_module.LOCK_WINDOW, ("outlier-summary|Pump01|2026-12-01T10:00:00+00:00|300",))
    assert result == (store_module.UPSERT_RESULT,
                      ("outlier-summary", 4, START, 300, 9, 1, 2, 1, 1.0, 2.0, 1.5, 1.4, 0.1, None, 3.5, "1",
                       UUID(int=7)))
    assert watermark == (store_module.ADVANCE_WATERMARK, ("outlier-summary", "Pump01", 300, WINDOW.end))


def test_result_columns_match_their_values():
    # Guards against a column added to the list but not to the update, which would keep stale values.
    insert, update = store_module.UPSERT_RESULT.split("DO UPDATE")
    columns = [c.strip() for c in insert.split("(", 1)[1].split(")", 1)[0].split(",")]
    key = {"analysis", "tag_id", "window_start", "window_seconds"}

    assert len(columns) == insert.count("%s")
    assert {c for c in columns if f"{c} = excluded.{c}" in update} == set(columns) - key


def test_claim_is_per_analysis_asset_and_window_length():
    connection = Connection((True,), (False,))
    store = ResultStore(connection, **IDENTITY)

    assert [store.claim("Pump01"), store.claim("Pump01")] == [True, False]
    # Outside a transaction, so that it lasts as long as the connection.
    assert connection.log == [(store_module.CLAIM_ASSET, ("outlier-summary|Pump01|300",))] * 2


def test_watermark_is_utc():
    local = START.astimezone(timezone(timedelta(hours=7)))

    assert ResultStore(Connection((local,)), **IDENTITY).watermark("Pump01").tzinfo is timezone.utc
    assert ResultStore(Connection(), **IDENTITY).watermark("Pump01") is None


def test_missing_migration_is_named(monkeypatch):
    connection = Connection((False,))
    monkeypatch.setattr(psycopg, "connect", lambda *_, **__: connection)

    with pytest.raises(SchemaMismatchError, match="005_analysis.sql"):
        ResultStore.open(SETTINGS, **IDENTITY)
    assert connection.closed


def test_connection_error_never_shows_the_password(monkeypatch):
    def refuse(*_, password, **__):
        raise psycopg.OperationalError(f"connection failed with {password}")

    monkeypatch.setattr(psycopg, "connect", refuse)

    with pytest.raises(ConnectionFailedError, match="host=db.invalid") as error:
        ResultStore.open(SETTINGS, **IDENTITY)
    assert "s3cret-value" not in str(error.value)
    assert error.value.__cause__ is None and error.value.__suppress_context__


def test_store_closes_its_connection():
    connection = Connection()

    with ResultStore(connection, **IDENTITY):
        pass

    assert connection.closed

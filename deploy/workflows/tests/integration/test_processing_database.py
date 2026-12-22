"""Scheduled runs and backfills against TimescaleDB, as the `workflows` login (ADR-0023, ADR-0024)."""

import re
import threading
import time
import warnings
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
from datetime import datetime, timedelta, timezone
from pathlib import Path
from uuid import UUID, uuid4

import psycopg
import pytest
from psycopg.rows import dict_row

from telemetrix_query import connect
from telemetrix_workflows import ResultStore, WindowPolicy, backfill_asset, backfill_windows, process_asset

pytestmark = pytest.mark.integration

FIVE = timedelta(minutes=5)
POLICY = WindowPolicy()
FLOW_RATE, MOTOR, LEVEL = 2, 4, 6  # Tag ids seeded by init.sql: two of Pump01, one of Tank01
# Relative to today, because the retention job of migration 001 drops old Measurements also during the tests.
DAY = datetime.now(timezone.utc).replace(hour=0, minute=0, second=0, microsecond=0) - timedelta(days=5)


def at(hour: int, minute: int = 0, second: int = 0) -> datetime:
    return DAY + timedelta(hours=hour, minutes=minute, seconds=second)


@pytest.fixture
def open_run(database, admin):
    """What one task of the flow holds: an SDK client and a result store."""

    @contextmanager
    def open_run(run_id: UUID | None = None):
        settings = database.settings()
        with connect(settings) as telemetry, ResultStore.open(
                settings, analysis="outlier-summary", version="1", run_id=run_id or uuid4(),
                length=POLICY.length) as store:
            yield telemetry, store

    return open_run


@pytest.fixture
def scheduled(open_run):
    def scheduled(now: datetime, asset_id: str = "Pump01", run_id: UUID | None = None):
        with open_run(run_id) as (telemetry, store):
            return process_asset(telemetry, store, asset_id, now, POLICY)

    return scheduled


@pytest.fixture
def backfill(open_run):
    def backfill(start: datetime, end: datetime, asset_id: str = "Pump01", run_id: UUID | None = None):
        with open_run(run_id) as (telemetry, store):
            return backfill_asset(telemetry, store, asset_id, backfill_windows(start, end, at(24), POLICY))

    return backfill


def insert(admin, tag_id: int, *times: datetime, value: float | None = 1.0, quality: int = 0) -> None:
    with admin.cursor() as cursor:
        cursor.executemany("INSERT INTO measurement(time, tag_id, value, quality, batch_id) "
                           "VALUES (%s, %s, %s, %s, gen_random_uuid())", [(t, tag_id, value, quality) for t in times])


def results(admin, tag_id: int = MOTOR) -> list[dict]:
    with admin.cursor(row_factory=dict_row) as cursor:
        return cursor.execute("SELECT * FROM tag_window_analysis WHERE tag_id = %s ORDER BY window_start",
                              (tag_id,)).fetchall()


def starts(admin, tag_id: int = MOTOR) -> list[datetime]:
    return [row["window_start"] for row in results(admin, tag_id)]


def watermark(admin, asset_id: str = "Pump01") -> datetime | None:
    row = admin.execute("SELECT processed_until FROM analysis_watermark WHERE asset_id = %s", (asset_id,)).fetchone()
    return row[0] if row else None


def terminate(admin, store: ResultStore) -> None:
    """End the store's session as if its process had been killed."""
    pid = store._connection.info.backend_pid
    assert admin.execute("SELECT pg_terminate_backend(%s, 5000)", (pid,)).fetchone() == (True,)


class Intercepted:
    """An SDK client that calls `on_read(rows)` after each window it has read."""

    def __init__(self, telemetry, on_read):
        self._telemetry, self._on_read = telemetry, on_read
        self.measurements = telemetry.measurements

    def iter_measurements(self, *args, **filters):
        rows = list(self._telemetry.iter_measurements(*args, **filters))
        self._on_read(rows)
        return iter(rows)


def test_statistics_are_stored_with_their_run(admin, scheduled):
    for n in range(20):
        insert(admin, MOTOR, at(9, 55, n), value=50 + n % 5)
    insert(admin, MOTOR, at(9, 55, 30), value=100)
    insert(admin, MOTOR, at(9, 55, 31), value=999, quality=2)
    insert(admin, MOTOR, at(9, 55, 32), value=None, quality=2)
    insert(admin, MOTOR, at(9, 55, 33), value=51, quality=1)
    insert(admin, FLOW_RATE, at(9, 55), at(9, 56), value=7)
    run_id = uuid4()

    report = scheduled(at(10, 2), run_id=run_id)

    [motor], [flow_rate] = results(admin, MOTOR), results(admin, FLOW_RATE)
    assert (motor["good_count"], motor["uncertain_count"], motor["bad_count"], motor["null_count"]) == (21, 1, 2, 1)
    assert (motor["min_value"], motor["max_value"], motor["median_value"], motor["mad_value"]) == (50, 100, 52, 1)
    assert motor["mean_value"] == pytest.approx((20 * 52 + 100) / 21)
    assert (motor["outlier_count"], motor["outlier_threshold"]) == (1, 3.5)
    assert (motor["analysis"], motor["analysis_version"], motor["flow_run_id"]) == ("outlier-summary", "1", run_id)
    assert motor["window_seconds"] == 300 and motor["computed_at"] > at(24)
    # Too few Good values: unknown, not zero.
    assert (flow_rate["good_count"], flow_rate["outlier_count"]) == (2, None)
    assert (report.results, report.outliers) == (2, 1)


def test_window_includes_its_start_and_excludes_its_end(admin, scheduled):
    insert(admin, MOTOR, at(9, 50), at(9, 55))

    scheduled(at(10, 2))

    assert [(r["window_start"], r["good_count"]) for r in results(admin)] == [(at(9, 50), 1), (at(9, 55), 1)]


def test_every_window_missed_during_downtime_is_processed(admin, scheduled):
    insert(admin, MOTOR, at(5, 56))
    scheduled(at(6, 2))
    insert(admin, MOTOR, *(at(6) + n * FIVE for n in range(48)))

    report = scheduled(at(10, 2))

    assert (report.new, report.watermark, watermark(admin)) == (48, at(10), at(10))
    assert starts(admin) == [at(5, 55) + n * FIVE for n in range(49)]


def test_ingestion_outage_longer_than_the_lookback(admin, scheduled):
    insert(admin, MOTOR, at(7, 56))
    scheduled(at(8, 2))
    idle = scheduled(at(11, 2))
    assert (idle.new, watermark(admin)) == (0, at(8))

    insert(admin, MOTOR, *(at(8) + n * FIVE for n in range(36)))  # the buffered Batches arrive
    scheduled(at(11, 7))

    assert starts(admin) == [at(7, 55) + n * FIVE for n in range(37)]
    assert watermark(admin) == at(11)


def test_lagging_asset_does_not_lose_windows(admin, scheduled):
    insert(admin, MOTOR, at(7, 56), at(9, 56))
    insert(admin, LEVEL, at(7, 56))
    for asset_id in ("Pump01", "Tank01"):
        scheduled(at(10, 2), asset_id)
    assert (watermark(admin, "Pump01"), watermark(admin, "Tank01")) == (at(10), at(8))

    insert(admin, LEVEL, at(8, 1), at(9, 56))
    scheduled(at(10, 7), "Tank01")

    assert starts(admin, LEVEL) == [at(7, 55), at(8), at(9, 55)]
    assert watermark(admin, "Tank01") == at(10)


def test_late_measurement_inside_the_lookback_updates_the_result(admin, scheduled):
    insert(admin, MOTOR, at(9, 31), at(9, 56))
    scheduled(at(10, 2))
    insert(admin, MOTOR, at(9, 32))

    scheduled(at(10, 7))

    assert [r["good_count"] for r in results(admin)] == [2, 1]
    assert watermark(admin) == at(10)


def test_killed_run_leaves_whole_windows_and_the_next_run_continues(admin, open_run, scheduled):
    insert(admin, MOTOR, *(at(9, 10) + n * FIVE for n in range(10)))
    reads = []

    with open_run() as (telemetry, store):
        def kill_during_the_fourth_window(rows):
            reads.append(rows)
            if len(reads) == 4:
                terminate(admin, store)

        with pytest.raises(psycopg.OperationalError):
            process_asset(Intercepted(telemetry, kill_during_the_fourth_window), store, "Pump01", at(10, 2), POLICY)

    assert (starts(admin), watermark(admin)) == ([at(9, 10), at(9, 15), at(9, 20)], at(9, 25))

    report = scheduled(at(10, 2))

    assert (report.skipped, report.new, watermark(admin)) == (False, 7, at(10))
    assert starts(admin) == [at(9, 10) + n * FIVE for n in range(10)]


def test_run_that_waited_for_the_window_sees_the_newer_measurements(admin, open_run):
    insert(admin, MOTOR, at(9, 56), at(9, 57))
    first_has_read, release = threading.Event(), threading.Event()
    first_run, second_run = uuid4(), uuid4()

    def hold(_rows):
        first_has_read.set()
        assert release.wait(30)

    def scheduled_run():
        with open_run(first_run) as (telemetry, store):
            return process_asset(Intercepted(telemetry, hold), store, "Pump01", at(10, 2), POLICY)

    def backfill_run():
        with open_run(second_run) as (telemetry, store):
            return backfill_asset(telemetry, store, "Pump01", backfill_windows(at(9, 55), at(10), at(24), POLICY))

    with ThreadPoolExecutor(2) as pool:
        try:
            first = pool.submit(scheduled_run)
            assert first_has_read.wait(30)
            second = pool.submit(backfill_run)
            wait_for_advisory_lock_queue(admin)
            insert(admin, MOTOR, at(9, 58))  # after the first run has read the window
            assert results(admin) == []
        finally:
            release.set()
        assert (first.result(30).new, second.result(30).recomputed) == (1, 1)

    [result] = results(admin)
    assert (result["good_count"], result["flow_run_id"]) == (3, second_run)
    assert watermark(admin) == at(10)


def wait_for_advisory_lock_queue(admin) -> None:
    deadline = time.monotonic() + 30
    while not admin.execute("SELECT EXISTS (SELECT FROM pg_locks WHERE locktype = 'advisory' AND NOT granted)"
                            ).fetchone()[0]:
        assert time.monotonic() < deadline, "the second run did not wait for the window"
        time.sleep(0.05)


def test_claim_blocks_only_the_same_asset_and_ends_with_the_session(admin, open_run, scheduled):
    insert(admin, MOTOR, at(9, 56))
    insert(admin, LEVEL, at(9, 56))

    with open_run() as (_, other_run):
        assert other_run.claim("Pump01")
        assert scheduled(at(10, 2)).skipped
        assert results(admin) == []
        assert scheduled(at(10, 2), "Tank01").new == 1

        terminate(admin, other_run)
        assert scheduled(at(10, 2)).new == 1


def test_repeated_backfill_replaces_results_and_keeps_the_watermark(admin, scheduled, backfill):
    insert(admin, MOTOR, at(6, 1), at(6, 6), at(9, 56))
    insert(admin, LEVEL, at(6, 1))
    scheduled(at(10, 2))
    admin.execute("DELETE FROM tag_window_analysis")
    last = uuid4()

    backfill(at(6), at(6, 10))
    once = starts(admin)
    backfill(at(6), at(6, 10), run_id=last)

    assert once == starts(admin) == [at(6), at(6, 5)]
    assert {r["flow_run_id"] for r in results(admin)} == {last}
    assert results(admin, LEVEL) == []  # another Asset
    assert watermark(admin) == at(10)


def test_backfill_without_a_watermark_does_not_create_one(admin, backfill):
    insert(admin, MOTOR, at(6, 1))

    backfill(at(6), at(6, 5))

    assert (starts(admin), watermark(admin)) == ([at(6)], None)


def test_backfill_keeps_the_result_of_a_window_without_measurements(admin, backfill):
    insert(admin, MOTOR, at(6, 1))
    backfill(at(6), at(6, 5))
    before = results(admin)
    admin.execute("DELETE FROM measurement")

    report = backfill(at(6), at(6, 5))

    assert (report.empty, report.results) == (1, 0)
    assert results(admin) == before


def test_workflow_login_reads_without_a_privilege_warning(database):
    with warnings.catch_warnings():
        warnings.simplefilter("error")
        with connect(database.settings()) as telemetry:
            assert telemetry.capabilities.can_write is False


def test_documented_queries_run_as_a_reader(database, admin, scheduled):
    now = datetime.now(timezone.utc)
    insert(admin, MOTOR, now - timedelta(minutes=20))
    scheduled(now)
    readme = (Path(__file__).resolve().parents[2] / "README.md").read_text(encoding="utf-8")
    queries = [q for q in re.findall(r"```sql\n(.*?)```", readme, re.DOTALL) if q.startswith("SELECT")]

    with database.reader() as reader:
        rows = [reader.execute(query).fetchall() for query in queries]

    assert [len(r) for r in rows] == [1, 1]

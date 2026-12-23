from contextlib import contextmanager
from datetime import datetime, timedelta, timezone
from uuid import UUID

import pytest

from telemetrix_query import Measurement, Page, Quality
from telemetrix_workflows import WindowPolicy, backfill_asset, backfill_windows, process_asset

UTC = timezone.utc
FIVE = timedelta(minutes=5)
POLICY = WindowPolicy()


def at(hour: int, minute: int = 0, second: int = 0, day: int = 1) -> datetime:
    return datetime(2026, 12, day, hour, minute, second, tzinfo=UTC)


class Telemetry:
    """Stored Measurements of one Tag per Asset, with the SDK's half-open intervals and order."""

    def __init__(self):
        self.rows: list[Measurement] = []
        self.on_read = lambda: None

    def add(self, asset_id: str, *times: datetime, value: float = 1.0) -> None:
        tag_id = {"Pump01": 4, "Tank01": 6}[asset_id]
        self.rows += [Measurement(t, tag_id, "Plant01", "Line01", asset_id, "Tag", None, value, Quality.GOOD,
                                  UUID(int=1), t) for t in times]

    def _select(self, start, end, asset_id):
        return sorted((m for m in self.rows if m.asset_id == asset_id and start <= m.time < end),
                      key=lambda m: (m.time, m.tag_id))

    def measurements(self, start, end, *, asset_id, limit):
        return Page(self._select(start, end, asset_id)[:limit], None)

    def iter_measurements(self, start, end, *, asset_id):
        self.on_read()
        return iter(self._select(start, end, asset_id))


class Store:
    """Results and watermarks with all-or-nothing transactions."""

    def __init__(self):
        self.results = {}
        self.watermarks = {}
        self.owned = None
        self.claimed_elsewhere = set()
        self.before_commit = lambda window: None

    def claim(self, asset_id):
        return asset_id not in self.claimed_elsewhere

    def watermark(self, asset_id):
        return self.watermarks.get(asset_id)

    @contextmanager
    def locked(self, asset_id, window):
        before = dict(self.results), dict(self.watermarks)
        self.owned = (asset_id, window.start)
        try:
            yield
            self.before_commit(window)
        except BaseException:
            self.results, self.watermarks = before
            raise
        finally:
            self.owned = None

    def save(self, window, summaries):
        assert self.owned is not None
        for summary in summaries:
            self.results[summary.tag_id, window.start] = summary

    def advance(self, asset_id, until):
        assert self.owned is not None
        self.watermarks[asset_id] = max(until, self.watermarks.get(asset_id, until))


@pytest.fixture
def telemetry():
    return Telemetry()


@pytest.fixture
def store():
    return Store()


def starts(store: Store, tag_id: int = 4) -> list[datetime]:
    return sorted(start for tag, start in store.results if tag == tag_id)


def test_every_window_missed_during_downtime_is_processed(telemetry, store):
    telemetry.add("Pump01", *(at(6) + n * FIVE for n in range(48)))
    store.watermarks["Pump01"] = at(6)

    report = process_asset(telemetry, store, "Pump01", at(10, 2), POLICY)

    assert (report.new, report.results, report.watermark) == (48, 48, at(10))
    assert starts(store) == [at(6) + n * FIVE for n in range(48)]


def test_late_measurement_updates_a_result_inside_the_lookback(telemetry, store):
    telemetry.add("Pump01", at(9, 31), at(9, 56))
    process_asset(telemetry, store, "Pump01", at(10, 2), POLICY)
    telemetry.add("Pump01", at(9, 32))

    process_asset(telemetry, store, "Pump01", at(10, 7), POLICY)

    assert store.results[4, at(9, 30)].good_count == 2
    assert store.watermarks["Pump01"] == at(10)


def test_measurement_older_than_the_lookback_needs_a_backfill(telemetry, store):
    telemetry.add("Pump01", at(8, 1), at(9, 56))
    process_asset(telemetry, store, "Pump01", at(10, 2), POLICY)
    telemetry.add("Pump01", at(8, 2))

    process_asset(telemetry, store, "Pump01", at(10, 7), POLICY)
    assert store.results[4, at(8)].good_count == 1

    backfill_asset(telemetry, store, "Pump01", backfill_windows(at(8), at(8, 5), at(10, 7), POLICY))
    assert store.results[4, at(8)].good_count == 2


def test_outage_longer_than_the_lookback_is_recovered_without_a_backfill(telemetry, store):
    telemetry.add("Pump01", at(10, 1))
    for hour in (10, 11, 12, 13, 14):
        process_asset(telemetry, store, "Pump01", at(hour, 7), POLICY)
    assert store.watermarks["Pump01"] == at(10, 5)

    # The buffered Batches arrive, including the rest of the window the outage cut short.
    telemetry.add("Pump01", at(10, 4), *(at(10, 6) + n * FIVE for n in range(56)))
    process_asset(telemetry, store, "Pump01", at(15, 2), POLICY)

    assert store.results[4, at(10)].good_count == 2
    assert starts(store) == [at(10) + n * FIVE for n in range(57)]


def test_a_lagging_asset_is_not_passed_by_a_current_one(telemetry, store):
    telemetry.add("Pump01", at(6, 1))
    telemetry.add("Tank01", *(at(6, 1) + n * FIVE for n in range(48)))
    for asset_id in ("Pump01", "Tank01"):
        process_asset(telemetry, store, asset_id, at(10, 2), POLICY)
    assert (store.watermarks["Pump01"], store.watermarks["Tank01"]) == (at(6, 5), at(10))

    telemetry.add("Pump01", *(at(6, 6) + n * FIVE for n in range(47)))
    process_asset(telemetry, store, "Pump01", at(10, 2), POLICY)

    assert len(starts(store, tag_id=4)) == 48


def test_a_crash_between_windows_loses_and_duplicates_nothing(telemetry, store):
    telemetry.add("Pump01", *(at(9, 1) + n * FIVE for n in range(10)))
    store.watermarks["Pump01"] = at(9)

    def crash(window):
        if window.start == at(9, 20):
            raise ConnectionError("killed before the commit")

    store.before_commit = crash
    with pytest.raises(ConnectionError):
        process_asset(telemetry, store, "Pump01", at(10, 2), POLICY)
    # The result and the watermark of the unfinished window are both rolled back.
    assert store.watermarks["Pump01"] == at(9, 20)
    assert starts(store)[-1] == at(9, 15)

    store.before_commit = lambda window: None
    process_asset(telemetry, store, "Pump01", at(10, 2), POLICY)

    assert starts(store) == [at(9) + n * FIVE for n in range(10)]
    assert all(result.good_count == 1 for result in store.results.values())


def test_measurements_are_read_while_the_window_is_locked(telemetry, store):
    # This order is what makes the last of two overlapping runs see the newest data.
    owners = []
    telemetry.on_read = lambda: owners.append(store.owned)
    telemetry.add("Pump01", at(9, 51), at(9, 56))
    store.watermarks["Pump01"] = at(9, 55)

    process_asset(telemetry, store, "Pump01", at(10, 2), WindowPolicy(lookback=FIVE))

    assert owners == [("Pump01", at(9, 50)), ("Pump01", at(9, 55))]


def test_asset_claimed_by_another_scheduled_run_is_skipped(telemetry, store):
    telemetry.add("Pump01", at(9, 1), at(9, 56))
    store.watermarks["Pump01"] = at(9, 5)
    store.claimed_elsewhere.add("Pump01")

    report = process_asset(telemetry, store, "Pump01", at(10, 2), POLICY)

    assert (report.skipped, report.new, report.watermark) == (True, 0, at(9, 5))
    assert store.results == {}


def test_backfill_does_not_wait_for_a_scheduled_run(telemetry, store):
    telemetry.add("Pump01", at(8, 1))
    store.claimed_elsewhere.add("Pump01")

    backfill_asset(telemetry, store, "Pump01", backfill_windows(at(8), at(8, 5), at(10), POLICY))

    assert starts(store) == [at(8)]


def test_repeated_run_changes_nothing(telemetry, store):
    telemetry.add("Pump01", at(9, 1), at(9, 56))
    process_asset(telemetry, store, "Pump01", at(10, 2), POLICY)
    before = dict(store.results), dict(store.watermarks)

    report = process_asset(telemetry, store, "Pump01", at(10, 2), POLICY)

    assert (store.results, store.watermarks) == before
    assert report.new == 0


def test_repeated_backfill_leaves_results_and_watermark_alone(telemetry, store):
    telemetry.add("Pump01", *(at(8, 1) + n * FIVE for n in range(6)))
    store.watermarks["Pump01"] = at(9)
    windows = backfill_windows(at(8), at(8, 30), at(10), POLICY)

    backfill_asset(telemetry, store, "Pump01", windows)
    first = dict(store.results)
    report = backfill_asset(telemetry, store, "Pump01", windows)

    assert len(first) == 6 and store.results == first
    assert store.watermarks == {"Pump01": at(9)}
    assert (report.recomputed, report.empty) == (6, 0)


def test_backfill_does_not_create_a_watermark(telemetry, store):
    telemetry.add("Pump01", at(8, 1))

    backfill_asset(telemetry, store, "Pump01", backfill_windows(at(8), at(8, 5), at(10), POLICY))

    assert store.watermarks == {}


def test_window_without_measurements_keeps_its_result(telemetry, store):
    telemetry.add("Pump01", at(8, 1))
    windows = backfill_windows(at(8), at(8, 5), at(10), POLICY)
    backfill_asset(telemetry, store, "Pump01", windows)
    kept = dict(store.results)
    telemetry.rows.clear()

    report = backfill_asset(telemetry, store, "Pump01", windows)

    assert store.results == kept
    assert report.empty == 1


def test_backfill_covers_whole_windows_and_skips_open_ones():
    windows = backfill_windows(at(9, 52), at(12), at(10, 6), POLICY)

    assert [w.start for w in windows] == [at(9, 50), at(9, 55)]


def test_backfill_end_is_excluded():
    assert [w.start for w in backfill_windows(at(9), at(9, 5), at(10), POLICY)] == [at(9)]


def test_backfill_accepts_any_offset():
    local = timezone(timedelta(hours=7))

    windows = backfill_windows(datetime(2026, 12, 1, 16, tzinfo=local), datetime(2026, 12, 1, 16, 5, tzinfo=local),
                               at(10), POLICY)

    assert [w.start for w in windows] == [at(9)]


def test_backfill_beyond_retention_names_the_earliest_start():
    now = at(10, 2, day=31)
    # 30 days before is 10:02 on the 1st; the window that contains it may be partly expired.
    with pytest.raises(ValueError, match="earliest allowed start is 2026-12-01T10:05:00"):
        backfill_windows(at(10), at(11), now, POLICY)

    assert backfill_windows(at(10, 5), at(10, 10), now, POLICY)[0].start == at(10, 5)


def test_backfill_retention_can_be_changed():
    now = at(10, day=31)

    assert backfill_windows(at(10), at(10, 5), now, POLICY, retention=timedelta(days=60))


@pytest.mark.parametrize(("start", "end", "message"), [
    (datetime(2026, 12, 1, 9), at(10), "start has no time zone"),
    (at(9), datetime(2026, 12, 1, 10), "end has no time zone"),
    (at(9), at(9), "must be after start"),
])
def test_invalid_backfill_interval_is_rejected(start, end, message):
    with pytest.raises(ValueError, match=message):
        backfill_windows(start, end, at(12), POLICY)

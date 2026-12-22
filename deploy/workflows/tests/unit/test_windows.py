from datetime import datetime, timedelta, timezone

import pytest

from telemetrix_workflows import Window, WindowPolicy, lookback_windows, new_windows, window_at

UTC = timezone.utc
FIVE = timedelta(minutes=5)
POLICY = WindowPolicy()


def at(hour: int, minute: int = 0, second: int = 0, day: int = 1) -> datetime:
    return datetime(2026, 12, day, hour, minute, second, tzinfo=UTC)


class Stored:
    """The source timestamps in the database, and the intervals that were asked for."""

    def __init__(self, *times: datetime):
        self.times = list(times)
        self.asked: list[tuple[datetime, datetime]] = []

    def first(self, start: datetime, end: datetime) -> datetime | None:
        self.asked.append((start, end))
        return min((t for t in self.times if start <= t < end), default=None)


def run(stored: Stored, watermark: datetime | None, now: datetime, policy: WindowPolicy = POLICY):
    """Process new windows as the flow does; returns their starts and the new watermark."""
    starts = []
    for window in new_windows(watermark, now, policy, stored.first):
        starts.append(window.start)
        watermark = window.end
    return starts, watermark


def test_window_includes_its_start_and_excludes_its_end():
    assert window_at(at(10, 5), FIVE) == Window(at(10, 5), FIVE)
    assert window_at(at(10, 10) - timedelta(microseconds=1), FIVE).start == at(10, 5)
    assert window_at(at(10, 10), FIVE).start == at(10, 10)


def test_windows_are_aligned_in_utc_whatever_the_offset():
    local = datetime(2026, 12, 1, 17, 7, tzinfo=timezone(timedelta(hours=7)))

    assert window_at(local, FIVE) == Window(at(10, 5), FIVE)


def test_window_before_the_epoch():
    assert window_at(datetime(1969, 12, 31, 23, 59, tzinfo=UTC), FIVE).end == datetime(1970, 1, 1, tzinfo=UTC)


def test_naive_time_is_rejected():
    with pytest.raises(ValueError, match="no time zone"):
        window_at(datetime(2026, 12, 1), FIVE)


@pytest.mark.parametrize(("now", "horizon"), [
    (at(10, 6, 59), at(10, 0)),
    (at(10, 7), at(10, 5)),
    (at(10, 11, 59), at(10, 5)),
])
def test_window_is_ready_once_the_settle_delay_has_passed(now, horizon):
    assert POLICY.horizon(now) == horizon


def test_new_windows_stop_at_the_horizon():
    stored = Stored(at(10, 1), at(10, 6), at(10, 11))

    assert run(stored, at(10), at(10, 12)) == ([at(10), at(10, 5)], at(10, 10))


def test_first_run_starts_a_configured_period_back():
    stored = Stored(at(8), at(9, 30), at(9, 59))
    policy = WindowPolicy(initial=timedelta(hours=1))

    starts, _ = run(stored, None, at(10, 2), policy)

    assert starts == [at(9, 30), at(9, 55)]
    assert stored.asked[0] == (at(9), at(10))


def test_nothing_stored_leaves_an_asset_without_a_watermark():
    assert run(Stored(), None, at(10, 2)) == ([], None)


def test_trailing_empty_windows_do_not_move_the_watermark():
    stored = Stored(at(10, 1))

    assert run(stored, at(10), at(14)) == ([at(10)], at(10, 5))


def test_empty_windows_between_measurements_are_passed():
    stored = Stored(at(10, 1), at(10, 46))

    assert run(stored, at(10), at(11)) == ([at(10), at(10, 45)], at(10, 50))


def test_workflow_downtime_is_caught_up():
    stored = Stored(*(at(6) + n * FIVE for n in range(48)))

    starts, watermark = run(stored, at(6), at(10, 2))

    assert len(starts) == 48
    assert watermark == at(10)


def test_ingestion_outage_longer_than_the_lookback_skips_nothing():
    # Samples stop reaching the database at 10:03 and are stored only at 15:00.
    stored = Stored(at(10, 1))
    _, watermark = run(stored, at(10), at(10, 7))
    for hour in (11, 12, 13, 14):
        _, watermark = run(stored, watermark, at(hour))
    assert watermark == at(10, 5)

    stored.times += [at(10, 4)] + [at(10, 5) + n * FIVE for n in range(57)]
    recomputed = [w.start for w in lookback_windows(watermark, at(15, 2), POLICY)]
    starts, watermark = run(stored, watermark, at(15, 2))

    assert at(10) in recomputed  # the window the outage cut short
    assert starts == [at(10, 5) + n * FIVE for n in range(57)]
    assert watermark == at(14, 50)


def test_run_limit_is_continued_by_the_next_run():
    stored = Stored(*(at(6) + n * FIVE for n in range(5)))
    policy = WindowPolicy(max_new_windows=3)

    first, watermark = run(stored, at(6), at(10), policy)
    second, watermark = run(stored, watermark, at(10), policy)

    assert first == [at(6), at(6, 5), at(6, 10)]
    assert second == [at(6, 15), at(6, 20)]
    assert watermark == at(6, 25)


def test_next_window_is_looked_up_only_when_needed():
    stored = Stored(at(10, 1), at(10, 6))
    windows = new_windows(at(10), at(11), POLICY, stored.first)

    next(windows)

    assert len(stored.asked) == 1


def test_lookback_covers_the_hour_before_the_watermark():
    windows = list(lookback_windows(at(10), at(10, 2), POLICY))

    assert [windows[0].start, windows[-1].end, len(windows)] == [at(9), at(10), 12]


def test_lookback_includes_a_window_it_only_partly_covers():
    policy = WindowPolicy(lookback=timedelta(minutes=7))

    assert [w.start for w in lookback_windows(at(10), at(10, 2), policy)] == [at(9, 50), at(9, 55)]


def test_no_lookback():
    assert list(lookback_windows(None, at(10), POLICY)) == []
    assert list(lookback_windows(at(10), at(10, 2), WindowPolicy(lookback=timedelta(0)))) == []


def test_lookback_never_passes_the_horizon():
    # The settle delay was raised after the watermark had been written.
    policy = WindowPolicy(settle=timedelta(minutes=30))

    windows = list(lookback_windows(at(10), at(10, 2), policy))

    assert windows[-1].end == at(9, 30)
    assert run(Stored(at(9, 45)), at(10), at(10, 2), policy) == ([], at(10))


@pytest.mark.parametrize(("change", "message"), [
    ({"length": timedelta(0)}, "length"),
    ({"length": timedelta(seconds=1.5)}, "length"),
    ({"settle": timedelta(seconds=-1)}, "settle"),
    ({"lookback": timedelta(seconds=-1)}, "lookback"),
    ({"initial": timedelta(minutes=4)}, "initial"),
    ({"max_new_windows": 0}, "max_new_windows"),
])
def test_invalid_policy_is_rejected(change, message):
    with pytest.raises(ValueError, match=message):
        WindowPolicy(**change)

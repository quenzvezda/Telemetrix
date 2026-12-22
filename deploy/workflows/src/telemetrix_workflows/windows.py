"""Which windows a scheduled run processes for one Asset (ADR-0023). Pure: no clock, no database."""

from __future__ import annotations

from collections.abc import Callable, Iterator
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone

EPOCH = datetime(1970, 1, 1, tzinfo=timezone.utc)

FirstMeasurement = Callable[[datetime, datetime], datetime | None]
"""Source timestamp of the earliest Measurement in `start <= time < end`, or None."""


@dataclass(frozen=True, slots=True)
class Window:
    """Source time `start <= time < end`, aligned to the epoch."""

    start: datetime
    length: timedelta

    @property
    def end(self) -> datetime:
        return self.start + self.length


@dataclass(frozen=True, slots=True)
class WindowPolicy:
    length: timedelta = timedelta(minutes=5)
    settle: timedelta = timedelta(minutes=2)
    """How long after its end a window is left alone, so that in-flight Batches are stored."""
    lookback: timedelta = timedelta(hours=1)
    """How far before the watermark windows are recomputed for late Measurements."""
    initial: timedelta = timedelta(hours=24)
    """How far back an Asset without a watermark starts."""
    max_new_windows: int = 288
    """New windows per Asset and run; the next run continues from the watermark."""

    def __post_init__(self) -> None:
        # The length is stored in whole seconds as part of the result's key.
        if self.length < timedelta(seconds=1) or self.length % timedelta(seconds=1):
            raise ValueError(f"length must be a positive number of whole seconds, got {self.length}")
        for name in ("settle", "lookback"):
            if getattr(self, name) < timedelta(0):
                raise ValueError(f"{name} must not be negative, got {getattr(self, name)}")
        if self.initial < self.length:
            raise ValueError(f"initial must cover at least one window of {self.length}, got {self.initial}")
        if self.max_new_windows < 1:
            raise ValueError(f"max_new_windows must be at least 1, got {self.max_new_windows}")

    def horizon(self, now: datetime) -> datetime:
        """The end of the last window that ended at least `settle` ago."""
        return window_at(now - self.settle, self.length).start


def window_at(time: datetime, length: timedelta) -> Window:
    """The window that contains `time`."""
    if time.utcoffset() is None:
        raise ValueError(f"time has no time zone: {time.isoformat()}")
    # Integer division of timedeltas is exact, also before the epoch.
    return Window(EPOCH + (time - EPOCH) // length * length, length)


def lookback_windows(watermark: datetime | None, now: datetime, policy: WindowPolicy) -> Iterator[Window]:
    """Already processed windows to recompute, oldest first. Relative to the watermark, not to `now`."""
    if watermark is None:
        return
    end = min(watermark, policy.horizon(now))
    window = window_at(watermark - policy.lookback, policy.length)
    while window.end <= end:
        yield window
        window = Window(window.end, policy.length)


def new_windows(watermark: datetime | None, now: datetime, policy: WindowPolicy,
                first_measurement: FirstMeasurement) -> Iterator[Window]:
    """Windows after the watermark that hold Measurements, oldest first, at most `max_new_windows`.

    The caller moves the watermark to `window.end` as it processes each one. Windows without
    Measurements are never yielded, so those at the end of the stored data leave the watermark
    where it is. The next window is looked up only when it is asked for.
    """
    horizon = policy.horizon(now)
    position = window_at(horizon - policy.initial, policy.length).start if watermark is None else watermark
    for _ in range(policy.max_new_windows):
        if position >= horizon:
            return
        found = first_measurement(position, horizon)
        if found is None:
            return
        window = window_at(found, policy.length)
        yield window
        position = window.end

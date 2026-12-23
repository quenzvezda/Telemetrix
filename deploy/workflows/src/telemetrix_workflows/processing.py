"""Processes the windows of one Asset: scheduled runs and backfills (ADR-0023)."""

from __future__ import annotations

from collections.abc import Iterable, Iterator
from contextlib import AbstractContextManager
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from typing import Protocol

from telemetrix_query import Measurement, Page

from .outliers import TagSummary, summarise
from .windows import Window, WindowPolicy, lookback_windows, new_windows, window_at

RAW_RETENTION = timedelta(days=30)
"""Raw Measurements older than this may be gone (migration 001)."""


class Telemetry(Protocol):
    """The part of `telemetrix_query.TelemetrixClient` that processing needs."""

    def measurements(self, start: datetime, end: datetime, *, asset_id: str, limit: int) -> Page[Measurement]: ...

    def iter_measurements(self, start: datetime, end: datetime, *, asset_id: str) -> Iterator[Measurement]: ...


class Results(Protocol):
    """The part of `ResultStore` that processing needs."""

    def claim(self, asset_id: str) -> bool: ...

    def watermark(self, asset_id: str) -> datetime | None: ...

    def locked(self, asset_id: str, window: Window) -> AbstractContextManager[None]: ...

    def save(self, window: Window, summaries: list[TagSummary]) -> None: ...

    def advance(self, asset_id: str, until: datetime) -> None: ...


@dataclass(slots=True)
class AssetReport:
    """What one run did for one Asset."""

    asset_id: str
    skipped: bool = False
    """Another scheduled run was already processing the Asset."""
    recomputed: int = 0
    """Windows inside the lookback, or the windows of a backfill."""
    new: int = 0
    """Windows after the watermark."""
    empty: int = 0
    """Recomputed windows that held no Measurements and were left as they are."""
    results: int = 0
    outliers: int = 0
    watermark: datetime | None = None


def process_asset(telemetry: Telemetry, store: Results, asset_id: str, now: datetime,
                  policy: WindowPolicy) -> AssetReport:
    """Recompute the lookback, then process new windows and move the watermark.

    Skips the Asset when another scheduled run is processing it. That only saves work: overlapping
    runs are safe because every window is locked on its own.
    """
    if not store.claim(asset_id):
        return AssetReport(asset_id, skipped=True, watermark=store.watermark(asset_id))
    watermark = store.watermark(asset_id)
    report = AssetReport(asset_id, watermark=watermark)
    for window in lookback_windows(watermark, now, policy):
        _process_window(telemetry, store, window, report, advance=False)
        report.recomputed += 1

    def first_measurement(start: datetime, end: datetime) -> datetime | None:
        page = telemetry.measurements(start, end, asset_id=asset_id, limit=1)
        return page.items[0].time if page.items else None

    for window in new_windows(watermark, now, policy, first_measurement):
        _process_window(telemetry, store, window, report, advance=True)
        report.new += 1
    return report


def backfill_windows(start: datetime, end: datetime, now: datetime, policy: WindowPolicy,
                     retention: timedelta = RAW_RETENTION) -> list[Window]:
    """The closed windows that overlap `start <= time < end`, oldest first."""
    for name, value in (("start", start), ("end", end)):
        if value.utcoffset() is None:
            raise ValueError(f"{name} has no time zone; add an offset, for example {value.isoformat()}Z")
    if end <= start:
        raise ValueError(f"end ({end.isoformat()}) must be after start ({start.isoformat()})")
    # A window that is partly expired would replace a complete result with a partial one.
    oldest = window_at(now - retention, policy.length)
    earliest = oldest.start if oldest.start == now - retention else oldest.end
    window = window_at(start, policy.length)
    if window.start < earliest:
        raise ValueError(f"start is beyond the raw retention of {retention.days} days; the earliest allowed start "
                         f"is {earliest.astimezone(timezone.utc).isoformat()}")
    horizon = policy.horizon(now)
    windows = []
    while window.start < end and window.end <= horizon:
        windows.append(window)
        window = Window(window.end, policy.length)
    return windows


def backfill_asset(telemetry: Telemetry, store: Results, asset_id: str, windows: Iterable[Window]) -> AssetReport:
    """Recompute the given windows. The watermark is neither used nor changed."""
    report = AssetReport(asset_id, watermark=store.watermark(asset_id))
    for window in windows:
        _process_window(telemetry, store, window, report, advance=False)
        report.recomputed += 1
    return report


def _process_window(telemetry: Telemetry, store: Results, window: Window, report: AssetReport, *,
                    advance: bool) -> None:
    # Reading inside the lock means a run that waited sees at least the data of the run before it.
    with store.locked(report.asset_id, window):
        summaries = summarise(telemetry.iter_measurements(window.start, window.end, asset_id=report.asset_id))
        if summaries:
            store.save(window, summaries)
        if advance:
            store.advance(report.asset_id, window.end)
    # Counted only after the commit.
    if not summaries:
        report.empty += 1
    report.results += len(summaries)
    report.outliers += sum(s.outlier_count or 0 for s in summaries)
    if advance:
        report.watermark = window.end

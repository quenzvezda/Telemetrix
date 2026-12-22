"""Outlier and Quality summary of the Measurements of one window. Pure: no database."""

from __future__ import annotations

from collections import defaultdict
from collections.abc import Iterable
from dataclasses import dataclass
from statistics import fmean, median

from telemetrix_query import Measurement, Quality

OUTLIER_THRESHOLD = 3.5
MINIMUM_VALUES = 10
# Scales the median absolute deviation to a standard deviation for normally distributed values.
MAD_SCALE = 0.6745


@dataclass(frozen=True, slots=True)
class TagSummary:
    tag_id: int
    good_count: int
    uncertain_count: int
    bad_count: int
    null_count: int
    """Measurements without a value; each is also counted under its Quality."""
    min_value: float | None
    max_value: float | None
    mean_value: float | None
    median_value: float | None
    mad_value: float | None
    """Median absolute deviation from the median."""
    outlier_count: int | None
    """None when there is not enough evidence, which is different from zero outliers."""
    outlier_threshold: float


def summarise(measurements: Iterable[Measurement], threshold: float = OUTLIER_THRESHOLD) -> list[TagSummary]:
    """One summary per Tag that has Measurements, ordered by Tag id. Statistics use Good values only."""
    if not threshold > 0:
        raise ValueError(f"threshold must be positive, got {threshold}")
    by_tag: defaultdict[int, list[Measurement]] = defaultdict(list)
    for measurement in measurements:
        by_tag[measurement.tag_id].append(measurement)
    return [_summarise_tag(tag_id, by_tag[tag_id], threshold) for tag_id in sorted(by_tag)]


def _summarise_tag(tag_id: int, measurements: list[Measurement], threshold: float) -> TagSummary:
    qualities = [m.quality for m in measurements]
    values = [m.value for m in measurements if m.quality is Quality.GOOD and m.value is not None]
    middle = median(values) if values else None
    mad = median(abs(value - middle) for value in values) if values else None
    outliers = None
    if len(values) >= MINIMUM_VALUES and mad:
        outliers = sum(MAD_SCALE * abs(value - middle) / mad > threshold for value in values)
    return TagSummary(
        tag_id=tag_id,
        good_count=qualities.count(Quality.GOOD),
        uncertain_count=qualities.count(Quality.UNCERTAIN),
        bad_count=qualities.count(Quality.BAD),
        null_count=sum(m.value is None for m in measurements),
        min_value=min(values, default=None),
        max_value=max(values, default=None),
        mean_value=fmean(values) if values else None,
        median_value=middle,
        mad_value=mad,
        outlier_count=outliers,
        outlier_threshold=threshold,
    )

from datetime import datetime, timezone
from uuid import UUID

import pytest

from telemetrix_query import Measurement, Quality
from telemetrix_workflows import summarise

TIME = datetime(2026, 12, 1, 10, tzinfo=timezone.utc)
VARYING = [49.0, 49.5, 50.0, 50.5, 51.0, 49.2, 49.8, 50.2, 50.8, 50.0]


def measurement(value: float | None, quality: Quality = Quality.GOOD, tag_id: int = 4) -> Measurement:
    return Measurement(TIME, tag_id, "Plant01", "Line01", "Pump01", f"Tag{tag_id}", None, value, quality,
                       UUID(int=1), TIME)


def summary(*measurements: Measurement):
    [result] = summarise(measurements)
    return result


def test_statistics_of_good_values():
    result = summary(*map(measurement, [1.0, 2.0, 3.0, 4.0, 10.0]))

    assert (result.min_value, result.max_value, result.mean_value) == (1.0, 10.0, 4.0)
    assert (result.median_value, result.mad_value) == (3.0, 1.0)


def test_one_value_far_outside_the_others_is_an_outlier():
    assert summary(*map(measurement, [*VARYING, 90.0])).outlier_count == 1


def test_outliers_are_found_on_both_sides():
    assert summary(*map(measurement, [*VARYING, 90.0, 5.0])).outlier_count == 2


def test_normal_variation_has_zero_outliers():
    assert summary(*map(measurement, VARYING)).outlier_count == 0


def test_score_equal_to_the_threshold_is_not_an_outlier():
    # Median 0 and deviation 1, so a value of 10 scores exactly 6.745.
    values = [-1.0, 1.0, -1.0, 1.0, -1.0, 1.0, 0.0, 0.0, 0.0, 10.0, -1.0]
    measurements = [measurement(value) for value in values]

    assert summarise(measurements, threshold=6.745)[0].outlier_count == 0
    assert summarise(measurements, threshold=6.744)[0].outlier_count == 1


def test_ten_good_values_are_enough_and_nine_are_not():
    assert summary(*map(measurement, [*VARYING[:9], 90.0])).outlier_count == 1

    result = summary(*map(measurement, [*VARYING[:8], 90.0]))
    assert result.outlier_count is None
    assert result.max_value == 90.0


@pytest.mark.parametrize("values", [[1.0] * 20, [1.0] * 19 + [0.0]])
def test_zero_deviation_gives_no_outlier_count(values):
    result = summary(*map(measurement, values))

    assert result.mad_value == 0
    assert result.outlier_count is None


def test_bad_and_uncertain_values_are_counted_but_not_used():
    good = summary(*map(measurement, VARYING))
    mixed = summary(*map(measurement, VARYING), measurement(999.0, Quality.BAD),
                    measurement(-999.0, Quality.UNCERTAIN))

    assert (mixed.good_count, mixed.uncertain_count, mixed.bad_count) == (10, 1, 1)
    assert (mixed.min_value, mixed.max_value) == (good.min_value, good.max_value)
    assert (mixed.mean_value, mixed.median_value) == (good.mean_value, good.median_value)


def test_null_values_are_counted_with_their_quality():
    result = summary(measurement(5.0), measurement(None), measurement(None, Quality.BAD))

    assert (result.good_count, result.bad_count, result.null_count) == (2, 1, 2)
    assert result.mean_value == 5.0


def test_tag_without_good_values_has_no_statistics():
    result = summary(measurement(None, Quality.BAD))

    assert result.bad_count == 1
    assert (result.min_value, result.max_value, result.mean_value, result.median_value, result.mad_value,
            result.outlier_count) == (None,) * 6


def test_tags_are_summarised_separately_and_in_order():
    results = summarise([measurement(1.0, tag_id=7), measurement(2.0, tag_id=2), measurement(3.0, tag_id=7)])

    assert [(r.tag_id, r.good_count) for r in results] == [(2, 1), (7, 2)]


def test_no_measurements_give_no_summaries():
    assert summarise([]) == []


@pytest.mark.parametrize("threshold", [0, -1, float("nan")])
def test_invalid_threshold_is_rejected(threshold):
    with pytest.raises(ValueError, match="threshold"):
        summarise([], threshold)

# Owner: Sai
# Status: implemented; runs on hand-built histories with a local Spark session.
# Implement regression tests for forecast timing.
# Input: Tiny hand-calculated store-item histories.
# Output: Tests for modeling/features.py and baselines.py.
# Run: python -m pytest checks/test_features.py   (from the repository root)

from __future__ import annotations

from datetime import date, timedelta
from functools import lru_cache

from pyspark.sql import DataFrame, SparkSession, functions as F

from modeling.baselines import forecast_four_week_mean, forecast_last_week
from modeling.features import align_store_item_weeks, build_features

WEEKLY_SCHEMA = "retailer string, store_id string, item_id string, week_start date, weekly_units double"
COVERAGE_SCHEMA = "retailer string, store_id string, week_start date, covered_days int"
FIRST_MONDAY = date(2024, 1, 1)


def week(index: int) -> date:
    return FIRST_MONDAY + timedelta(weeks=index)


@lru_cache(maxsize=1)
def spark() -> SparkSession:
    return (
        SparkSession.builder.master("local[1]")
        .appName("test_features")
        .config("spark.sql.shuffle.partitions", "2")
        .getOrCreate()
    )


ACTIVITY_SCHEMA = "retailer string, store_id string, item_id string, week_start date, item_active boolean"


def full_coverage(weekly_rows, overrides=()):
    """store_weeks rows: 7 covered days for every store-week with sales, unless overridden.

    The real store_weeks table covers every store-week, so tests default to full coverage
    and override only the weeks a test is about.
    """
    rows = {(r[0], r[1], r[3]): 7 for r in weekly_rows}
    rows.update({(r[0], r[1], r[2]): r[3] for r in overrides})
    return [(retailer, store, wk, days) for (retailer, store, wk), days in rows.items()]


def feature_frame(weekly_rows, coverage_rows=(), activity_rows=None) -> DataFrame:
    s = spark()
    weekly_rows = list(weekly_rows)
    activity = None
    if activity_rows is not None:
        activity = s.createDataFrame(list(activity_rows), ACTIVITY_SCHEMA)
    panel = align_store_item_weeks(
        s.createDataFrame(weekly_rows, WEEKLY_SCHEMA),
        s.createDataFrame(full_coverage(weekly_rows, coverage_rows), COVERAGE_SCHEMA),
        item_activity=activity,
    )
    return build_features(panel)


def by_key(features: DataFrame) -> dict:
    """Return build_features output keyed by (store_id, week_start)."""
    return {(r.store_id, r.week_start): r for r in features.collect()}


def series(store: str, values, item: str = "I1", skip=()):
    """Weekly rows for one store-item; indices in skip get no sales row."""
    return [
        ("walmart", store, item, week(i), float(v))
        for i, v in enumerate(values)
        if i not in skip
    ]


def test_lags_are_store_specific() -> None:
    """Check that two stores selling the same item retain independent sales histories."""
    store_a = [10, 20, 30, 40, 50, 60]
    store_b = [100, 200, 300, 400, 500, 600]
    out = by_key(feature_frame(series("S1", store_a) + series("S2", store_b)))

    a = out[("S1", week(4))]
    assert (a.Lag1, a.Lag2, a.Mean4, a.weekly_units, a.eligible) == (40.0, 30.0, 25.0, 50.0, True)

    b = out[("S2", week(4))]
    assert (b.Lag1, b.Lag2, b.Mean4, b.weekly_units, b.eligible) == (400.0, 300.0, 250.0, 500.0, True)


def test_missing_week_preserves_calendar_lag() -> None:
    """Check a hand-calculated series with a missing week and its first eligible four-week
    forecast."""
    # Week 3 has no sales row and only 2 covered days, so it is unknown, not zero.
    values = [10, 20, 30, 0, 50, 60, 70, 80, 90]
    out = by_key(
        feature_frame(
            series("S1", values, skip={3}),
            [("walmart", "S1", week(3), 2)],
        )
    )

    gap = out[("S1", week(3))]
    assert gap.units_known is False and gap.weekly_units is None and gap.eligible is False

    # Lag1 at week 4 points at the unknown week 3; Lag2 is still calendar week 2 (30), not a shifted row.
    w4 = out[("S1", week(4))]
    assert (w4.Lag1, w4.Lag2, w4.Mean4) == (None, 30.0, None)

    # Weeks 5 and 6 still include the unknown week 3 in their lags or four-week window.
    assert out[("S1", week(5))].Lag2 is None and out[("S1", week(5))].Mean4 is None
    assert out[("S1", week(6))].Mean4 is None

    # Week 8 is the first week whose four preceding calendar weeks (4..7) are all known.
    first = out[("S1", week(8))]
    assert (first.Lag1, first.Lag2, first.Mean4, first.weekly_units) == (80.0, 70.0, 65.0, 90.0)
    assert first.eligible is True
    for i in range(4, 8):
        assert out[("S1", week(i))].eligible is False


def test_zero_fill_requires_full_coverage_and_active_item() -> None:
    """A week with no sales row is zero only when coverage is 7 days and the item is active.
    Every other absent week stays unknown, and omitting activity never zero-fills."""
    # Each store has sales in weeks 0,1,2,4; week 3 has no sales row.
    values = [10, 20, 30, 0, 50]
    weekly = series("S1", values, skip={3}) + series("S2", values, skip={3}) + series("S3", values, skip={3})
    coverage = [
        ("walmart", "S1", week(3), 7),  # full coverage, active  -> zero
        ("walmart", "S2", week(3), 7),  # full coverage, inactive -> unknown
        ("walmart", "S3", week(3), 6),  # partial coverage, active -> unknown
    ]
    activity = [
        ("walmart", "S1", "I1", week(3), True),
        ("walmart", "S2", "I1", week(3), False),
        ("walmart", "S3", "I1", week(3), True),
    ]
    out = by_key(feature_frame(weekly, coverage, activity))

    zero = out[("S1", week(3))]
    assert (zero.units_known, zero.weekly_units) == (True, 0.0)
    for store in ("S2", "S3"):
        gap = out[(store, week(3))]
        assert (gap.units_known, gap.weekly_units) == (False, None), store

    # Without an activity table, even full coverage does not create a zero.
    no_activity = by_key(feature_frame(weekly, coverage))
    assert no_activity[("S1", week(3))].units_known is False


def test_partial_coverage_week_with_sales_is_incomplete() -> None:
    """Recorded sales in a week with fewer than 7 covered days may be a partial sum, so the
    week is incomplete: never a target and never inside a lag or the four-week mean."""
    values = [10, 20, 30, 40, 50, 60, 70, 80, 90]
    out = by_key(feature_frame(series("S1", values), [("walmart", "S1", week(2), 5)]))

    partial = out[("S1", week(2))]
    assert (partial.coverage_status, partial.units_known, partial.weekly_units, partial.eligible) == (
        "incomplete", False, None, False)

    assert out[("S1", week(3))].Lag1 is None  # Lag1 would be the partial week 2
    assert out[("S1", week(4))].Lag2 is None
    assert out[("S1", week(6))].Mean4 is None  # weeks 2..5 include the partial week

    # Week 7 is the first week whose four preceding weeks (3..6) are all complete.
    first = out[("S1", week(7))]
    assert (first.Lag1, first.Lag2, first.Mean4, first.eligible) == (70.0, 60.0, 55.0, True)


def test_target_sales_do_not_change_predictors() -> None:
    """Change the target-week sales and verify that its predictors and baseline forecasts
    stay identical."""
    base = [10, 20, 30, 40, 50, 60, 70]
    changed = [10, 20, 30, 40, 50, 60, 7000]  # only the target week (index 6) differs
    original_df = feature_frame(series("S1", base))
    altered_df = feature_frame(series("S1", changed))
    original = by_key(original_df)
    altered = by_key(altered_df)

    predictors = ("Lag1", "Lag2", "Mean4", "forecast_origin", "eligible")
    for i in range(7):
        key = ("S1", week(i))
        assert [getattr(original[key], p) for p in predictors] == [
            getattr(altered[key], p) for p in predictors
        ], f"predictors changed for week {i}"

    assert original[("S1", week(6))].weekly_units == 70.0
    assert altered[("S1", week(6))].weekly_units == 7000.0

    # Baseline forecasts for the target week must not move when only its sales change.
    for forecast in (forecast_last_week, forecast_four_week_mean):
        before = forecast(original_df, "run-x").filter(F.col("target_week") == week(6)).collect()
        after = forecast(altered_df, "run-x").filter(F.col("target_week") == week(6)).collect()
        assert [r.predicted_units for r in before] == [r.predicted_units for r in after]


def test_baselines_match_hand_calculation_on_eligible_rows() -> None:
    """Check both baselines against hand-computed forecasts on the same eligible rows."""
    features = feature_frame(series("S1", [10, 20, 30, 40, 50, 60, 70]))

    last = {r.target_week: r for r in forecast_last_week(features, "run-x").collect()}
    mean = {r.target_week: r for r in forecast_four_week_mean(features, "run-x").collect()}

    # Eligible targets are weeks 4, 5 and 6 (each has four known preceding weeks).
    assert sorted(last) == sorted(mean) == [week(4), week(5), week(6)]
    assert [last[week(i)].predicted_units for i in (4, 5, 6)] == [40.0, 50.0, 60.0]
    assert [mean[week(i)].predicted_units for i in (4, 5, 6)] == [25.0, 35.0, 45.0]

    row = last[week(5)]
    assert (row.method, row.run_id, row.forecast_origin) == ("last_week", "run-x", week(5) - timedelta(days=1))
    assert mean[week(5)].method == "four_week_average"

# Owner: Sai
# Status: implemented; regression-tested in checks/test_features.py.
# Create one feature row per store-item forecast week.
# Input: Weekly sales (prepare.py output), weekly store coverage (store_weeks) and item activity.
# Output: one row per aligned store-item week with the target, forecast cutoff, inputs and an eligibility flag.
# Rules: series are aligned to Monday weeks before any lag is computed, so a missing week
# never shifts a lag. A week counts as known only when it has all seven days covered: either
# recorded sales, or no sales row with an active item (zero-filled). Recorded sales with fewer
# than seven covered days are incomplete, and absent weeks otherwise are unknown; both are kept
# as rows and excluded from every predictor and from the target. Lags are calendar-based
# (7 and 14 days back), and Mean4 averages the four preceding calendar weeks, requiring all
# four to be known.

from __future__ import annotations

from datetime import date

from pyspark.sql import DataFrame, Window, functions as F

KEYS = ["retailer", "store_id", "item_id"]
FULL_COVERAGE_DAYS = 7


def _require_unique(df: DataFrame, keys: list[str], label: str) -> None:
    if df.groupBy(*keys).count().filter(F.col("count") > 1).limit(1).count():
        raise ValueError(f"{label} has duplicate keys for {keys}")


def align_store_item_weeks(
    weekly: DataFrame,
    store_days: DataFrame,
    item_activity: DataFrame | None = None,
) -> DataFrame:
    """Align each active series to Mondays and use coverage evidence to distinguish zero
    sales from unknown weeks.

    weekly: retailer, store_id, item_id, week_start (Monday), weekly_units.
    store_days: the weekly store_weeks table, retailer, store_id, week_start (Monday),
    covered_days (0-7), from the data owner.
    item_activity: weekly boolean flag keyed by retailer, store_id, item_id, week_start
    (Monday), item_active. Each flag must be determined only from information available by
    that week's forecast cutoff (the Sunday before a target Monday), so no flag can carry
    target-week information into a predictor. This function cannot verify that from the
    table alone; it is the data owner's responsibility.
    Each series runs from its first to its last observed week. coverage_status is one of:
    observed (sales row and covered_days == 7), incomplete (sales row but fewer than 7 covered
    days or no coverage row, so the sum may be partial), zero_filled (no sales row,
    covered_days == 7 and item_active true) or unknown (no sales row otherwise). Only observed
    and zero_filled weeks are known; incomplete and unknown weeks are kept as rows but never
    used as a target or a lag, per docs/data_notes.md. When item_activity is omitted, no week
    is zero-filled.
    Returns retailer, store_id, item_id, week_start, weekly_units (null unless known),
    units_known and coverage_status, with one row per series week.
    """
    if weekly.filter(F.dayofweek("week_start") != 2).limit(1).count():
        raise ValueError("weekly.week_start must contain Monday dates only")
    observed = weekly.select(
        *KEYS, "week_start", F.col("weekly_units").cast("double").alias("observed_units")
    )
    coverage = store_days.select(
        "retailer", "store_id", "week_start", F.col("covered_days").cast("int")
    )
    _require_unique(observed, KEYS + ["week_start"], "weekly")
    _require_unique(coverage, ["retailer", "store_id", "week_start"], "store_days")
    activity = None
    if item_activity is not None:
        activity = item_activity.select(*KEYS, "week_start", F.col("item_active").cast("boolean"))
        _require_unique(activity, KEYS + ["week_start"], "item_activity")

    span = observed.groupBy(*KEYS).agg(
        F.min("week_start").alias("first_week"), F.max("week_start").alias("last_week")
    )
    grid = span.select(
        *KEYS,
        F.explode(
            F.sequence("first_week", "last_week", F.expr("INTERVAL 1 WEEK"))
        ).alias("week_start"),
    )
    panel = (
        grid.join(observed, KEYS + ["week_start"], "left")
        .join(coverage, ["retailer", "store_id", "week_start"], "left")
    )
    if activity is not None:
        panel = panel.join(activity, KEYS + ["week_start"], "left")
    else:
        panel = panel.withColumn("item_active", F.lit(None).cast("boolean"))
    # Null-safe: missing coverage or activity never counts as evidence of a complete week.
    full_week = F.coalesce(F.col("covered_days") == FULL_COVERAGE_DAYS, F.lit(False))
    observed_row = F.col("observed_units").isNotNull()
    zero_fill = ~observed_row & full_week & F.coalesce(F.col("item_active"), F.lit(False))
    status = (
        F.when(observed_row & full_week, "observed")
        .when(observed_row, "incomplete")  # recorded sales, but under 7 covered days
        .when(zero_fill, "zero_filled")
        .otherwise("unknown")
    )
    with_status = panel.withColumn("coverage_status", status)
    known = F.col("coverage_status").isin("observed", "zero_filled")
    return with_status.select(
        *KEYS,
        "week_start",
        F.when(known, F.coalesce("observed_units", F.lit(0.0))).alias("weekly_units"),
        known.alias("units_known"),
        "coverage_status",
    )


def build_features(panel: DataFrame) -> DataFrame:
    """Construct Lag1, Lag2 and Mean4 from preceding calendar weeks and retain
    weekly_units separately as the target.

    Output columns: retailer, store_id, item_id, week_start, forecast_origin (the Sunday
    before week_start, the information cutoff), Lag1, Lag2, Mean4, weekly_units (target),
    units_known, eligible. eligible is true only when the target is known and Lag1, Lag2
    and Mean4 are all present. Ineligible rows are kept so drops can be counted; see
    report_dropped_rows.
    """
    # Range frames on a day-number key make lags calendar-based, not row-based.
    with_day = (
        panel.withColumn("day", F.datediff("week_start", F.lit("1970-01-01")))
        .withColumn(
            "known_units",
            F.when(F.col("units_known"), F.col("weekly_units")),
        )
    )
    by_series = Window.partitionBy(*KEYS).orderBy("day")
    lag1 = by_series.rangeBetween(-7, -7)
    lag2 = by_series.rangeBetween(-14, -14)
    last_four = by_series.rangeBetween(-28, -7)
    features = (
        with_day.withColumn("Lag1", F.first("known_units").over(lag1))
        .withColumn("Lag2", F.first("known_units").over(lag2))
        .withColumn(
            "Mean4",
            F.when(
                F.count("known_units").over(last_four) == 4,
                F.avg("known_units").over(last_four),
            ),
        )
        .withColumn("forecast_origin", F.date_sub("week_start", 1))
        .withColumn(
            "eligible",
            F.col("units_known")
            & F.col("Lag1").isNotNull()
            & F.col("Lag2").isNotNull()
            & F.col("Mean4").isNotNull(),
        )
    )
    return features.select(
        *KEYS,
        "week_start",
        "forecast_origin",
        "Lag1",
        "Lag2",
        "Mean4",
        "weekly_units",
        "units_known",
        "coverage_status",
        "eligible",
    )


def report_dropped_rows(features: DataFrame) -> DataFrame:
    """Count rows by retailer and reason they are not eligible for training or scoring.

    Reasons: unknown_target (any non-known target), incomplete_target (recorded sales with
    fewer than 7 covered days), missing_lag1, missing_lag2, missing_mean4. Also counts
    zero_filled rows. A row can have more than one reason, so counts do not sum to the total.
    """
    return features.groupBy("retailer").agg(
        F.count("*").alias("total_rows"),
        F.sum(F.when(F.col("eligible"), 1).otherwise(0)).alias("eligible_rows"),
        F.sum(F.when(F.col("coverage_status") == "zero_filled", 1).otherwise(0)).alias("zero_filled_rows"),
        F.sum(F.when(~F.col("units_known"), 1).otherwise(0)).alias("unknown_target"),
        F.sum(F.when(F.col("coverage_status") == "incomplete", 1).otherwise(0)).alias("incomplete_target"),
        F.sum(F.when(F.col("Lag1").isNull(), 1).otherwise(0)).alias("missing_lag1"),
        F.sum(F.when(F.col("Lag2").isNull(), 1).otherwise(0)).alias("missing_lag2"),
        F.sum(F.when(F.col("Mean4").isNull(), 1).otherwise(0)).alias("missing_mean4"),
    )


def assign_splits(
    features: DataFrame,
    *,
    validation_start: date,
    test_start: date,
) -> DataFrame:
    """Label each target week for one retailer; each supplied boundary begins its
    respective evaluation split.

    Adds a split column: train before validation_start, validation from validation_start
    up to test_start, and test from test_start onward.
    """
    if validation_start >= test_start:
        raise ValueError("validation_start must be before test_start")
    return features.withColumn(
        "split",
        F.when(F.col("week_start") < F.lit(validation_start), "train")
        .when(F.col("week_start") < F.lit(test_start), "validation")
        .otherwise("test"),
    )

# Owner: Sai
# Status: implemented; covered by checks/test_features.py.
# Produce last-week and four-week-average forecasts.
# Input: The exact eligible feature rows used for trained models.
# Output: Two sets of predictions using the shared forecast fields.
# Both baselines score the same eligible rows: the rows where build_features set eligible = true.

from __future__ import annotations

from pyspark.sql import DataFrame, functions as F

LAST_WEEK = "last_week"
FOUR_WEEK_AVERAGE = "four_week_average"


def _forecasts(features: DataFrame, run_id: str, source: str, method: str) -> DataFrame:
    return (
        features.filter(F.col("eligible"))
        .select(
            "retailer",
            "store_id",
            "item_id",
            F.col("week_start").alias("target_week"),
            "forecast_origin",
            F.lit(method).alias("method"),
            F.lit(run_id).alias("run_id"),
            F.col(source).cast("double").alias("predicted_units"),
        )
    )


def forecast_last_week(features: DataFrame, run_id: str) -> DataFrame:
    """Use Lag1 on the eligible score rows and emit the forecast contract with method and
    run ID."""
    return _forecasts(features, run_id, "Lag1", LAST_WEEK)


def forecast_four_week_mean(features: DataFrame, run_id: str) -> DataFrame:
    """Use Mean4 on the same eligible keys and emit the shared schema with method
    four_week_average."""
    return _forecasts(features, run_id, "Mean4", FOUR_WEEK_AVERAGE)

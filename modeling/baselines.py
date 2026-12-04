# Owner: Sai
# Status: starter file; implementation pending.
# Produce last-week and four-week-average forecasts.
# Input: The exact eligible feature rows used for trained models.
# Output: Two sets of predictions using the shared forecast fields.
# TODO: Use only preceding completed weeks. Check a hand-calculated example and score both methods on identical rows.

from __future__ import annotations

from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from pyspark.sql import DataFrame


def forecast_last_week(features: DataFrame, run_id: str) -> DataFrame:
    """Use Lag1 on the eligible score rows and emit the forecast contract with method and
    run ID."""
    raise NotImplementedError("forecast_last_week is a project starter.")


def forecast_four_week_mean(features: DataFrame, run_id: str) -> DataFrame:
    """Use Mean4 on the same eligible keys and emit the shared schema with method
    four_week_average."""
    raise NotImplementedError("forecast_four_week_mean is a project starter.")

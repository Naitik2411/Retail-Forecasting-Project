# Owner: Sai
# Status: starter file; implementation pending.
# Create one feature row per eligible store-item forecast week.
# Input: Weekly sales, store-day coverage and config/experiment.json.
# Output: data/features/<retailer>/ with the target, forecast cutoff and inputs.
# TODO: Align series to calendar weeks before shifting. Compute Lag1, Lag2 and the previous four-week mean. Retain unknowns and report dropped rows.

from __future__ import annotations

from datetime import date
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from pyspark.sql import DataFrame


def align_store_item_weeks(weekly: DataFrame, store_days: DataFrame) -> DataFrame:
    """Align each active series to Mondays and use coverage evidence to distinguish zero
    sales from unknown weeks."""
    raise NotImplementedError("align_store_item_weeks is a project starter.")


def build_features(panel: DataFrame) -> DataFrame:
    """Construct Lag1, Lag2 and Mean4 from preceding calendar weeks and retain
    weekly_units separately as the target."""
    raise NotImplementedError("build_features is a project starter.")


def assign_splits(
    features: DataFrame,
    *,
    validation_start: date,
    test_start: date,
) -> DataFrame:
    """Label each target week for one retailer; each supplied boundary begins its
    respective evaluation split."""
    raise NotImplementedError("assign_splits is a project starter.")

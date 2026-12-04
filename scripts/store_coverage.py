# Owner: Pradyumna
# Status: starter file; implementation pending.
# Determine which store dates have observable sales coverage.
# Input: Raw daily sales, calendar dates and available Favorita store transaction counts.
# Output: data/store_days/ keyed by retailer, store_id and date.
# TODO: Distinguish unknown coverage from a trading day with no item sales. Record the rule Sai should use for inactive items and missing weeks.

from __future__ import annotations

from pathlib import Path
from typing import Optional, TYPE_CHECKING

if TYPE_CHECKING:
    from pyspark.sql import DataFrame


def build_store_days(
    daily: DataFrame,
    calendar: DataFrame,
    retailer: str,
    transactions: Optional[DataFrame] = None,
) -> DataFrame:
    """Return retailer/store/date coverage using observed activity; preserve unknown
    trading status."""
    raise NotImplementedError("build_store_days is a project starter.")


def write_store_days(store_days: DataFrame, destination: Path) -> None:
    """Validate unique store dates and persist coverage as Parquet for feature
    preparation."""
    raise NotImplementedError("write_store_days is a project starter.")

# Owner: Pradyumna
# Status: starter file; implementation pending.
# Replay one held-out store-week in chronological order for the demo.
# Input: A bounded historical sample and the schema in docs/contracts.md.
# Output: Daily sale events on Kafka topic sales.daily.
# TODO: Use stable event IDs, preserve original sale dates and provide an explicit replay window. Carry decimal units and returns.

from __future__ import annotations

from datetime import date
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from pyspark.sql import DataFrame


def build_events(
    daily: DataFrame,
    *,
    retailer: str,
    store_id: str,
    week_start: date,
) -> DataFrame:
    """Build daily sale events for one closed store-week with stable event IDs, dates and
    signed decimal units."""
    raise NotImplementedError("build_events is a project starter.")


def publish_events(
    events: DataFrame,
    bootstrap_servers: str,
    topic: str = "sales.daily",
) -> int:
    """Publish the bounded sample in business-date order and return the number of
    acknowledged events."""
    raise NotImplementedError("publish_events is a project starter.")

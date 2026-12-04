# Owner: Pradyumna
# Status: starter file; implementation pending.
# Aggregate replayed events with Spark Structured Streaming.
# Input: Kafka sales.daily events and a persistent checkpoint.
# Output: data/replay/ and results/replay_check.csv.
# TODO: Validate events, deduplicate by event ID and compare closed-week totals with batch output. Prove that replaying the same sample twice leaves totals unchanged.

from __future__ import annotations

from pathlib import Path
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from pyspark.sql import DataFrame, SparkSession
    from pyspark.sql.streaming import StreamingQuery


def read_sales_events(
    spark: SparkSession,
    bootstrap_servers: str,
    topic: str = "sales.daily",
) -> DataFrame:
    """Decode Kafka sales events and validate identifiers, original business dates and
    quantities."""
    raise NotImplementedError("read_sales_events is a project starter.")


def start_weekly_replay(
    events: DataFrame,
    checkpoint_dir: Path,
    output_dir: Path,
) -> StreamingQuery:
    """Start a checkpointed query that deduplicates event IDs and persists replay totals
    outside training history."""
    raise NotImplementedError("start_weekly_replay is a project starter.")


def compare_replay_totals(replayed: DataFrame, batch: DataFrame) -> DataFrame:
    """Reconcile closed-week totals for the same replay scope and expose mismatched or
    missing keys."""
    raise NotImplementedError("compare_replay_totals is a project starter.")

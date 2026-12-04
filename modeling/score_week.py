# Owner: Sai
# Status: starter file; implementation pending.
# Produce next-week forecasts for a specified cutoff.
# Input: Saved model or baseline manifest and history available by the forecast origin.
# Output: data/predictions/<run_id>/ following docs/contracts.md.
# TODO: Rebuild the training features in the saved order. Support a baseline winner and reject any post-cutoff input used as a feature.

from __future__ import annotations

from datetime import date
from pathlib import Path
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from pyspark.sql import DataFrame


def score_week(
    features: DataFrame,
    model_dir: Path,
    *,
    target_week: date,
    forecast_origin: date,
    run_id: str,
) -> DataFrame:
    """Score one target Monday using the saved feature order and cutoff-safe inputs for a
    trained or baseline winner."""
    raise NotImplementedError("score_week is a project starter.")


def write_predictions(predictions: DataFrame, destination: Path) -> None:
    """Validate contract fields and unique forecast keys before writing the run-specific
    Parquet output."""
    raise NotImplementedError("write_predictions is a project starter.")


def main() -> None:
    """Read the scheduled run arguments, load features and the saved method, and publish
    predictions for one week."""
    raise NotImplementedError("main is a project starter.")


if __name__ == "__main__":
    main()

# Owner: Sai
# Status: starter file; implementation pending.
# Measure one-week-ahead errors and explain large misses.
# Input: Actual weekly units and predictions with method, split and run ID.
# Output: results/metrics.csv and results/figures/{model_comparison,forecast_examples}.png.
# TODO: Verify a one-to-one key match. Report row count, MAE, RMSE and improvement over the four-week average per retailer. Score the frozen winner on the held-out test weeks.
# Group evaluation task (Sai): implement the matched validation ablation specified
# in docs/group_requirements.md. Report pooled and per-week paired MAE differences
# and coverage in results/ablation.csv. Freeze selection before final test scoring.

from __future__ import annotations

from pathlib import Path
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from pyspark.sql import DataFrame


def match_actuals(predictions: DataFrame, actuals: DataFrame) -> DataFrame:
    """Join each forecast to a unique retailer/store/item/week actual and report coverage
    or duplicate keys."""
    raise NotImplementedError("match_actuals is a project starter.")


def summarize_errors(scored: DataFrame, *, by_week: bool = False) -> DataFrame:
    """Return counts, MAE, RMSE and improvement over the four-week benchmark by retailer,
    split and method."""
    raise NotImplementedError("summarize_errors is a project starter.")


def compare_feature_sets(lags_only: DataFrame, lags_and_mean: DataFrame) -> DataFrame:
    """Check matched validation rows and run settings, then report paired MAE changes by
    week and overall."""
    raise NotImplementedError("compare_feature_sets is a project starter.")


def write_evaluation(
    metrics: DataFrame,
    ablation: DataFrame,
    scored: DataFrame,
    results_dir: Path,
) -> None:
    """Write metrics.csv, ablation.csv and the forecast-example and model-comparison
    figures with labeled splits."""
    raise NotImplementedError("write_evaluation is a project starter.")

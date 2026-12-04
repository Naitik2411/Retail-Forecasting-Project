# Owner: Sai
# Status: starter file; implementation pending.
# Fit and select forecasting methods separately for both retailers.
# Input: Training/validation features, baselines and experiment settings.
# Output: models/<retailer>/<run_id>/ including model_manifest.json.
# TODO: Fit Ridge regression and random forest. Compare validation MAE against baselines; freeze the winning method, feature order, settings and cutoff before final testing.

from __future__ import annotations

from pathlib import Path
from typing import Mapping, Optional, Sequence, TYPE_CHECKING

if TYPE_CHECKING:
    from pyspark.ml import PipelineModel
    from pyspark.sql import DataFrame


def fit_ridge(
    training: DataFrame,
    feature_columns: Sequence[str],
    *,
    regularization: float,
) -> PipelineModel:
    """Fit an L2-regularized Spark regression pipeline using the ordered features and
    weekly_units target."""
    raise NotImplementedError("fit_ridge is a project starter.")


def fit_random_forest(
    training: DataFrame,
    feature_columns: Sequence[str],
    *,
    num_trees: int,
    seed: int,
) -> PipelineModel:
    """Fit a seeded Spark forest using the same eligible training rows as the
    corresponding Ridge experiment."""
    raise NotImplementedError("fit_random_forest is a project starter.")


def select_winner(validation_metrics: DataFrame) -> str:
    """Select a method and configuration ID for one retailer by validation MAE, including
    baseline candidates."""
    raise NotImplementedError("select_winner is a project starter.")


def save_winner(
    destination: Path,
    model: Optional[PipelineModel],
    manifest: Mapping[str, object],
) -> None:
    """Save method, features, cutoff and run ID in model_manifest.json alongside the
    fitted pipeline, if applicable."""
    raise NotImplementedError("save_winner is a project starter.")

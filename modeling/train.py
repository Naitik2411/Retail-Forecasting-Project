# Owner: Sai
# Status: implemented; covered by checks/test_modeling.py (synthetic fixtures).
# Fit and select forecasting methods separately for both retailers.
# Input: Training/validation features, baselines and experiment settings.
# Output: models/<retailer>/<run_id>/ including model_manifest.json.
# Rules: callers pass eligible training rows (build_features eligible = true), so every
# candidate trains on the same rows. The winner is chosen by validation MAE only, and a
# saved run is immutable: save_winner refuses to overwrite an existing manifest.

from __future__ import annotations

import json
from pathlib import Path
from typing import Mapping, Optional, Sequence, TYPE_CHECKING

from pyspark.sql import functions as F

if TYPE_CHECKING:
    from pyspark.ml import PipelineModel
    from pyspark.sql import DataFrame

LABEL = "weekly_units"
MANIFEST_NAME = "model_manifest.json"
REQUIRED_MANIFEST_KEYS = ("run_id", "method", "features", "cutoff")


def _training_frame(training: DataFrame, feature_columns: Sequence[str]) -> DataFrame:
    """Keep the ordered features and the label (as double); reject empty input."""
    columns = list(feature_columns)
    if not columns:
        raise ValueError("feature_columns must not be empty")
    data = training.select(*columns, F.col(LABEL).cast("double").alias(LABEL))
    if data.limit(1).count() == 0:
        raise ValueError("training data is empty")
    return data


def fit_ridge(
    training: DataFrame,
    feature_columns: Sequence[str],
    *,
    regularization: float,
) -> PipelineModel:
    """Fit an L2-regularized Spark regression pipeline using the ordered features and
    weekly_units target.

    The pipeline is a VectorAssembler (handleInvalid="error", so a null feature fails
    loudly) followed by LinearRegression with elasticNetParam 0 (pure L2). The caller
    passes eligible training rows; an empty frame raises ValueError.
    """
    from pyspark.ml import Pipeline
    from pyspark.ml.feature import VectorAssembler
    from pyspark.ml.regression import LinearRegression

    data = _training_frame(training, feature_columns)
    assembler = VectorAssembler(
        inputCols=list(feature_columns), outputCol="features", handleInvalid="error"
    )
    regression = LinearRegression(
        featuresCol="features",
        labelCol=LABEL,
        regParam=regularization,
        elasticNetParam=0.0,
    )
    return Pipeline(stages=[assembler, regression]).fit(data)


def fit_random_forest(
    training: DataFrame,
    feature_columns: Sequence[str],
    *,
    num_trees: int,
    seed: int,
    max_depth: int = 5,
) -> PipelineModel:
    """Fit a seeded Spark forest using the same eligible training rows as the
    corresponding Ridge experiment.

    Uses the same assembler as fit_ridge, then RandomForestRegressor with the given
    numTrees, seed and maxDepth. An empty frame raises ValueError.
    """
    from pyspark.ml import Pipeline
    from pyspark.ml.feature import VectorAssembler
    from pyspark.ml.regression import RandomForestRegressor

    data = _training_frame(training, feature_columns)
    assembler = VectorAssembler(
        inputCols=list(feature_columns), outputCol="features", handleInvalid="error"
    )
    forest = RandomForestRegressor(
        featuresCol="features",
        labelCol=LABEL,
        numTrees=num_trees,
        seed=seed,
        maxDepth=max_depth,
    )
    return Pipeline(stages=[assembler, forest]).fit(data)


def select_winner(validation_metrics: DataFrame) -> str:
    """Select a method and configuration ID for one retailer by validation MAE, including
    baseline candidates.

    validation_metrics has config_id and mae, and optionally split and retailer. When a
    split column exists only split == "validation" rows count. Raises ValueError when no
    rows remain, any mae is null, or more than one retailer is present. The lowest mae
    wins; ties go to the smallest config_id. Returns the config_id.
    """
    rows = validation_metrics
    if "split" in rows.columns:
        rows = rows.filter(F.col("split") == "validation")
    if "retailer" in rows.columns:
        retailers = [r[0] for r in rows.select("retailer").distinct().collect()]
        if len(retailers) > 1:
            raise ValueError(f"select_winner expects one retailer, got {sorted(map(str, retailers))}")
    candidates = rows.select("config_id", "mae").collect()
    if not candidates:
        raise ValueError("no validation metrics to select from")
    if any(row["mae"] is None for row in candidates):
        raise ValueError("validation metrics contain a null mae")
    best = min(candidates, key=lambda row: (row["mae"], row["config_id"]))
    return best["config_id"]


def save_winner(
    destination: Path,
    model: Optional[PipelineModel],
    manifest: Mapping[str, object],
) -> None:
    """Save method, features, cutoff and run ID in model_manifest.json alongside the
    fitted pipeline, if applicable.

    The manifest must contain run_id, method, features and cutoff (ValueError otherwise).
    A frozen run is immutable: FileExistsError if destination/model_manifest.json already
    exists. The pipeline (when model is not None) is saved to destination/pipeline first
    and the manifest last, so a manifest marks a complete run. The written manifest adds
    has_pipeline and renders dates as ISO strings.
    """
    missing = [key for key in REQUIRED_MANIFEST_KEYS if key not in manifest]
    if missing:
        raise ValueError(f"manifest is missing required keys: {missing}")
    destination = Path(destination)
    manifest_path = destination / MANIFEST_NAME
    if manifest_path.exists():
        raise FileExistsError(f"{manifest_path} already exists; saved runs are immutable")
    destination.mkdir(parents=True, exist_ok=True)
    if model is not None:
        model.write().save(str(destination / "pipeline"))
    record = dict(manifest)
    record["has_pipeline"] = model is not None
    with manifest_path.open("w", encoding="utf-8") as handle:
        json.dump(record, handle, indent=2, sort_keys=True, default=str)
        handle.write("\n")

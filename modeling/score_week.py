# Owner: Sai
# Status: implemented; covered by checks/test_modeling.py (synthetic fixtures).
# Produce next-week forecasts for a specified cutoff.
# Input: Saved model or baseline manifest and history available by the forecast origin.
# Output: data/predictions/<run_id>/ following docs/contracts.md.
# Rules: only Lag1, Lag2 and Mean4 may be used as features, only the manifest's features are
# selected (weekly_units, units_known, eligible and coverage_status are never read), and the
# horizon is one week: forecast_origin is the Sunday before the target Monday. Any later row,
# a manifest cutoff after the origin or a disallowed feature raises ValueError. This module
# imports neither pandas nor matplotlib, and pyspark.ml only when a trained model scores.

from __future__ import annotations

import argparse
import json
from datetime import date, timedelta
from pathlib import Path
from typing import TYPE_CHECKING, Iterable

from pyspark.sql import functions as F

if TYPE_CHECKING:
    from pyspark.sql import Column, DataFrame

ALLOWED_FEATURES = ("Lag1", "Lag2", "Mean4")
BASELINE_SOURCES = {"last_week": "Lag1", "four_week_average": "Mean4"}
CONTRACT_COLUMNS = (
    "retailer",
    "store_id",
    "item_id",
    "target_week",
    "forecast_origin",
    "method",
    "run_id",
    "predicted_units",
)
SCORE_KEY = ("retailer", "store_id", "item_id")
CONTRACT_KEY = ("retailer", "store_id", "item_id", "target_week", "method", "run_id")
TEXT_COLUMNS = ("retailer", "store_id", "item_id", "method", "run_id")


def _load_manifest(model_dir: Path) -> dict:
    with (Path(model_dir) / "model_manifest.json").open(encoding="utf-8") as handle:
        manifest = json.load(handle)
    if not isinstance(manifest, dict):
        raise ValueError("model_manifest.json must contain a JSON object")
    return manifest


def _check_manifest(manifest: dict, forecast_origin: date) -> tuple[str, list[str]]:
    method = manifest.get("method")
    if not isinstance(method, str) or not method.strip():
        raise ValueError("manifest method must be a non-empty string")
    features = manifest.get("features")
    if not isinstance(features, list) or not features:
        raise ValueError("manifest features must be a non-empty list")
    disallowed = [name for name in features if name not in ALLOWED_FEATURES]
    if disallowed:
        raise ValueError(f"manifest features {disallowed} are not allowed; use only {list(ALLOWED_FEATURES)}")
    if len(set(features)) != len(features):
        raise ValueError(f"manifest features contain duplicates: {features}")
    try:
        cutoff = date.fromisoformat(str(manifest.get("cutoff")))
    except ValueError as error:
        raise ValueError(f"manifest cutoff must be an ISO date, got {manifest.get('cutoff')!r}") from error
    if cutoff > forecast_origin:
        raise ValueError(f"manifest cutoff {cutoff} is after forecast_origin {forecast_origin}")
    if method in BASELINE_SOURCES and BASELINE_SOURCES[method] not in features:
        raise ValueError(f"baseline {method} needs {BASELINE_SOURCES[method]} in manifest features")
    return method, list(features)


def score_week(
    features: DataFrame,
    model_dir: Path,
    *,
    target_week: date,
    forecast_origin: date,
    run_id: str,
) -> DataFrame:
    """Score one target Monday using the saved feature order and cutoff-safe inputs for a
    trained or baseline winner.

    features need retailer, store_id, item_id, week_start, forecast_origin and the
    manifest's features; weekly_units, units_known, eligible and coverage_status are never
    read, so they may already be dropped. model_dir holds model_manifest.json (method,
    features, cutoff and optionally retailer) and, for a trained winner, the saved
    pipeline. ValueError when target_week is not a Monday, forecast_origin is not the day
    before it, the manifest has no features, a feature outside ALLOWED_FEATURES or a cutoff
    after forecast_origin, features hold a row with week_start after target_week or
    forecast_origin after the given origin, a row's retailer differs from the manifest's,
    or a store-item appears twice. Rows are scored when week_start equals target_week,
    forecast_origin equals the given origin and every manifest feature is non-null.
    Returns CONTRACT_COLUMNS: a baseline winner copies its BASELINE_SOURCES column, a
    trained winner uses the saved pipeline's prediction.
    """
    model_dir = Path(model_dir)
    if target_week.weekday() != 0:
        raise ValueError(f"target_week {target_week} is not a Monday")
    if forecast_origin != target_week - timedelta(days=1):
        raise ValueError(
            f"forecast_origin {forecast_origin} must be the day before target_week {target_week}"
        )
    manifest = _load_manifest(model_dir)
    method, feature_names = _check_manifest(manifest, forecast_origin)
    expected_retailer = manifest.get("retailer")
    needed = list(SCORE_KEY) + ["week_start", "forecast_origin"] + feature_names
    missing = [name for name in needed if name not in features.columns]
    if missing:
        raise ValueError(f"features are missing columns {missing}")

    inputs = features.select(*needed)
    guards = [
        F.max("week_start").alias("latest_week"),
        F.max("forecast_origin").alias("latest_origin"),
    ]
    if expected_retailer is not None:
        guards.append(
            F.sum(F.when(F.col("retailer").isNull() | (F.col("retailer") != F.lit(expected_retailer)), 1).otherwise(0)).alias("wrong_retailer")
        )
    found = inputs.agg(*guards).first()
    if found["latest_week"] is not None and found["latest_week"] > target_week:
        raise ValueError(f"features contain week_start {found['latest_week']} after target_week {target_week}")
    if found["latest_origin"] is not None and found["latest_origin"] > forecast_origin:
        raise ValueError(
            f"features contain forecast_origin {found['latest_origin']} after {forecast_origin}"
        )
    if expected_retailer is not None and found["wrong_retailer"]:
        raise ValueError(f"features contain rows for a retailer other than {expected_retailer!r}")

    rows = inputs.filter(
        (F.col("week_start") == F.lit(target_week))
        & (F.col("forecast_origin") == F.lit(forecast_origin))
    )
    for name in feature_names:
        rows = rows.filter(F.col(name).isNotNull())
    if rows.groupBy(*SCORE_KEY).count().filter(F.col("count") > 1).limit(1).count():
        raise ValueError(f"features have more than one row per {list(SCORE_KEY)} for {target_week}")

    if method in BASELINE_SOURCES:
        predicted = rows.select(*SCORE_KEY, F.col(BASELINE_SOURCES[method]).cast("double").alias("predicted_units"))
    else:
        pipeline_dir = model_dir / "pipeline"
        if not pipeline_dir.is_dir():
            raise ValueError(f"{method} is a trained method but {pipeline_dir} does not exist")
        from pyspark.ml import PipelineModel

        model = PipelineModel.load(str(pipeline_dir))
        assembler_inputs = list(model.stages[0].getInputCols()) if hasattr(model.stages[0], "getInputCols") else None
        if assembler_inputs != feature_names:
            raise ValueError(
                f"saved pipeline uses features {assembler_inputs}, manifest lists {feature_names}"
            )
        predicted = model.transform(rows).select(
            *SCORE_KEY, F.col("prediction").cast("double").alias("predicted_units")
        )
    return predicted.select(
        *SCORE_KEY,
        F.lit(target_week).cast("date").alias("target_week"),
        F.lit(forecast_origin).cast("date").alias("forecast_origin"),
        F.lit(method).alias("method"),
        F.lit(run_id).alias("run_id"),
        "predicted_units",
    )


def _count_where(conditions: Iterable[Column]) -> Column:
    """Count the rows where any boolean condition is true (null counts as false)."""
    flagged = None
    for condition in conditions:
        condition = F.coalesce(condition, F.lit(False))
        flagged = condition if flagged is None else (flagged | condition)
    return F.sum(F.when(flagged, 1).otherwise(0))


def write_predictions(predictions: DataFrame, destination: Path) -> None:
    """Validate contract fields and unique forecast keys before writing the run-specific
    Parquet output.

    ValueError unless the columns are exactly CONTRACT_COLUMNS, there is at least one row,
    no value is null or a blank identifier, every target_week is a Monday, forecast_origin
    is before target_week, predicted_units is finite and the contract key (retailer,
    store_id, item_id, target_week, method, run_id) is unique. Writes with
    mode "errorifexists", so an existing destination raises instead of being overwritten.
    """
    columns = list(predictions.columns)
    if len(columns) != len(CONTRACT_COLUMNS) or set(columns) != set(CONTRACT_COLUMNS):
        raise ValueError(f"predictions must have exactly the columns {list(CONTRACT_COLUMNS)}, got {columns}")
    units = F.col("predicted_units")
    checks = {
        "null values": _count_where(F.col(name).isNull() for name in CONTRACT_COLUMNS),
        "blank identifiers": _count_where(F.trim(F.col(name)) == "" for name in TEXT_COLUMNS),
        "target_week not a Monday": _count_where([F.dayofweek("target_week") != 2]),
        "forecast_origin not before target_week": _count_where([F.col("forecast_origin") >= F.col("target_week")]),
        "non-finite predicted_units": _count_where(
            [F.isnan(units) | (units == float("inf")) | (units == float("-inf"))]
        ),
    }
    found = predictions.agg(F.count(F.lit(1)).alias("rows"), *[expr.alias(name) for name, expr in checks.items()]).first()
    if not found["rows"]:
        raise ValueError("predictions are empty")
    bad = [f"{found[name]} rows with {name}" for name in checks if found[name]]
    if bad:
        raise ValueError("invalid predictions: " + "; ".join(bad))
    if predictions.groupBy(*CONTRACT_KEY).count().filter(F.col("count") > 1).limit(1).count():
        raise ValueError(f"predictions have duplicate keys for {list(CONTRACT_KEY)}")
    predictions.select(*CONTRACT_COLUMNS).write.mode("errorifexists").parquet(str(destination))


def main() -> None:
    """Read the scheduled run arguments, load features and the saved method, and publish
    predictions for one week.

    Reads <data-dir>/features/<retailer>, keeps the rows for the target Monday and its
    Sunday cutoff (as app/weekly_job.py does) without weekly_units, units_known or
    eligible, scores them with the release under <models-dir>/<retailer>/<release>, and
    writes the predictions to --output (default <data-dir>/predictions/<run-id>).
    """
    parser = argparse.ArgumentParser(description="Score one target week with a frozen model release")
    parser.add_argument("--retailer", required=True, choices=("walmart", "favorita"))
    parser.add_argument("--target-week", required=True, type=date.fromisoformat, help="Target Monday (ISO date)")
    parser.add_argument("--release", required=True, help="Model directory name under <models-dir>/<retailer>/")
    parser.add_argument("--run-id", help="Default: <retailer>-<release>-<target-week>, as in app/weekly_job.py")
    parser.add_argument("--data-dir", type=Path, default=Path("data"))
    parser.add_argument("--models-dir", type=Path, default=Path("models"))
    parser.add_argument("--output", type=Path, help="Default: <data-dir>/predictions/<run-id>")
    args = parser.parse_args()
    run_id = args.run_id or f"{args.retailer}-{args.release}-{args.target_week}"
    output = args.output or args.data_dir / "predictions" / run_id
    origin = args.target_week - timedelta(days=1)

    from pyspark.sql import SparkSession

    spark = SparkSession.builder.master("local[2]").appName("score-week").getOrCreate()
    try:
        features = spark.read.parquet(str(args.data_dir / "features" / args.retailer)).filter(
            (F.col("retailer") == args.retailer)
            & (F.col("week_start") == F.lit(args.target_week))
            & (F.col("forecast_origin") == F.lit(origin))
        ).drop("weekly_units", "units_known", "eligible")
        predictions = score_week(
            features,
            args.models_dir / args.retailer / args.release,
            target_week=args.target_week,
            forecast_origin=origin,
            run_id=run_id,
        )
        write_predictions(predictions, output)
        count = spark.read.parquet(str(output)).count()
        print(f"{args.retailer} {args.target_week}: wrote {count} predictions to {output} (run_id {run_id})")
    finally:
        spark.stop()


if __name__ == "__main__":
    main()

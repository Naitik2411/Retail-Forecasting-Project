# Owner: Sai
# Status: implemented; covered end to end by checks/test_modeling.py on synthetic Parquet.
# Run the full per-retailer forecasting experiment and write the evidence for the report.
# Input: data/weekly/<retailer>, data/store_weeks/<retailer>, data/item_activity/<retailer>
# Parquet (Pradyumna's handoff tables) and config/experiment.json.
# Output: data/features/<retailer> (derived features with split), models/<retailer>/<run_id>/
# (frozen winner and model_manifest.json) and results/{metrics,ablation,eligibility}.csv plus
# results/figures/{model_comparison,forecast_examples}.png.
# Rules: every candidate trains on the same eligible train rows and is compared on the same
# eligible validation rows; the winner is chosen on validation MAE only, refit on train plus
# validation, frozen (manifest cutoff = day before test_start) and only then scored on the
# test weeks against the two baselines.
# Run: python -m modeling.run_experiment --run-id <base>   (from the repository root).
# For the full data start Spark with enough driver memory, for example
# PYSPARK_SUBMIT_ARGS="--driver-memory 8g pyspark-shell".

from __future__ import annotations

import argparse
import json
import sys
from dataclasses import dataclass
from datetime import date, datetime, timedelta, timezone
from functools import reduce
from itertools import chain
from pathlib import Path
from typing import TYPE_CHECKING, Any, Mapping, Optional, Sequence

from pyspark import StorageLevel
from pyspark.sql import DataFrame, functions as F

from modeling.baselines import FOUR_WEEK_AVERAGE, LAST_WEEK, forecast_four_week_mean, forecast_last_week
from modeling.evaluate import compare_feature_sets, match_actuals, summarize_errors, write_csv, write_evaluation
from modeling.features import align_store_item_weeks, assign_splits, build_features, report_dropped_rows
from modeling.train import fit_random_forest, fit_ridge, save_winner, select_winner

if TYPE_CHECKING:
    from pyspark.ml import PipelineModel
    from pyspark.sql import SparkSession

KEYS = ["retailer", "store_id", "item_id"]
ELIGIBILITY_COLUMNS = [
    "retailer",
    "split",
    "total_rows",
    "eligible_rows",
    "zero_filled_rows",
    "unknown_target",
    "incomplete_target",
    "missing_lag1",
    "missing_lag2",
    "missing_mean4",
    "eligible_stores",
    "eligible_items",
    "eligible_weeks",
]


@dataclass(frozen=True)
class Candidate:
    config_id: str
    method: str
    features: tuple[str, ...]


def candidates(config: Mapping[str, Any]) -> list[Candidate]:
    """The six candidates: two baselines and Ridge and random forest on each feature set."""
    lags_only = tuple(config["validation_ablation"]["lags_only"])
    lags_and_mean = tuple(config["validation_ablation"]["lags_and_mean"])
    return [
        Candidate(LAST_WEEK, LAST_WEEK, ("Lag1",)),
        Candidate(FOUR_WEEK_AVERAGE, FOUR_WEEK_AVERAGE, ("Mean4",)),
        Candidate("ridge_lags_only", "ridge", lags_only),
        Candidate("ridge_lags_and_mean", "ridge", lags_and_mean),
        Candidate("random_forest_lags_only", "random_forest", lags_only),
        Candidate("random_forest_lags_and_mean", "random_forest", lags_and_mean),
    ]


def load_config(path: Path) -> dict:
    with Path(path).open(encoding="utf-8") as handle:
        return json.load(handle)


def _log(message: str) -> None:
    print(message, file=sys.stderr, flush=True)


def _materialize(df: DataFrame) -> DataFrame:
    """Turn a small result frame into local data so later steps never recompute its lineage."""
    return df.sparkSession.createDataFrame(df.collect(), df.schema)


def _settings(candidate: Candidate, config: Mapping[str, Any]) -> dict[str, Any]:
    if candidate.method == "ridge":
        return {"regularization": config["models"]["ridge"]["regularization"]}
    if candidate.method == "random_forest":
        forest = config["models"]["random_forest"]
        return {"num_trees": forest["num_trees"], "max_depth": forest["max_depth"]}
    return {}


def _fit(candidate: Candidate, rows: DataFrame, config: Mapping[str, Any]) -> Optional[PipelineModel]:
    if candidate.method == "ridge":
        return fit_ridge(rows, candidate.features, regularization=config["models"]["ridge"]["regularization"])
    if candidate.method == "random_forest":
        forest = config["models"]["random_forest"]
        return fit_random_forest(
            rows,
            candidate.features,
            num_trees=forest["num_trees"],
            seed=config["seed"],
            max_depth=forest["max_depth"],
        )
    return None


def _predict(
    candidate: Candidate,
    model: Optional[PipelineModel],
    rows: DataFrame,
    run_id: str,
    split: str,
) -> DataFrame:
    """Contract-shaped predictions on eligible rows, plus split and config_id columns."""
    if candidate.method == LAST_WEEK:
        predictions = forecast_last_week(rows, run_id)
    elif candidate.method == FOUR_WEEK_AVERAGE:
        predictions = forecast_four_week_mean(rows, run_id)
    else:
        needed = KEYS + ["week_start", "forecast_origin"] + list(candidate.features)
        predictions = model.transform(rows.select(*needed)).select(
            *KEYS,
            F.col("week_start").alias("target_week"),
            "forecast_origin",
            F.lit(candidate.method).alias("method"),
            F.lit(run_id).alias("run_id"),
            F.col("prediction").cast("double").alias("predicted_units"),
        )
    return predictions.withColumn("split", F.lit(split)).withColumn("config_id", F.lit(candidate.config_id))


def _with_config_id(metrics: DataFrame, run_to_config: Mapping[str, str]) -> DataFrame:
    mapping = F.create_map(*[F.lit(x) for x in chain.from_iterable(run_to_config.items())])
    labelled = metrics.withColumn("config_id", mapping[F.col("run_id")])
    rest = [c for c in labelled.columns if c not in ("retailer", "split", "config_id", "method", "run_id")]
    return labelled.select("retailer", "split", "config_id", "method", "run_id", *rest)


def _eligibility(features: DataFrame) -> DataFrame:
    """Dropped-row reasons plus eligible rows and distinct stores, items and weeks, for the
    whole retailer ("all") and for each split."""
    parts = []
    for split in (None, "train", "validation", "test"):
        subset = features if split is None else features.filter(F.col("split") == split)
        counts = subset.groupBy("retailer").agg(
            F.countDistinct(F.when(F.col("eligible"), F.col("store_id"))).alias("eligible_stores"),
            F.countDistinct(F.when(F.col("eligible"), F.col("item_id"))).alias("eligible_items"),
            F.countDistinct(F.when(F.col("eligible"), F.col("week_start"))).alias("eligible_weeks"),
        )
        parts.append(
            report_dropped_rows(subset)
            .join(counts, "retailer")
            .withColumn("split", F.lit(split or "all"))
            .select(*ELIGIBILITY_COLUMNS)
        )
    return _materialize(reduce(DataFrame.unionByName, parts))


def _read(spark: SparkSession, data_dir: Path, table: str, retailer: str) -> DataFrame:
    return spark.read.parquet(str(data_dir / table / retailer)).filter(F.col("retailer") == retailer)


def _run_retailer(
    spark: SparkSession,
    retailer: str,
    config: Mapping[str, Any],
    data_dir: Path,
    models_dir: Path,
    base_run_id: str,
    persisted: list,
) -> dict[str, Any]:
    split_dates = config["splits"][retailer]
    validation_start = date.fromisoformat(split_dates["validation_start"])
    test_start = date.fromisoformat(split_dates["test_start"])
    release = f"{base_run_id}-{retailer}"
    destination = models_dir / retailer / release
    if (destination / "model_manifest.json").exists():
        raise FileExistsError(f"{destination} already holds a frozen run; choose a new --run-id")

    _log(f"[{retailer}] building features")
    panel = align_store_item_weeks(
        _read(spark, data_dir, "weekly", retailer),
        _read(spark, data_dir, "store_weeks", retailer),
        _read(spark, data_dir, "item_activity", retailer),
    )
    split_features = assign_splits(
        build_features(panel), validation_start=validation_start, test_start=test_start
    )
    features_path = data_dir / "features" / retailer
    split_features.write.mode("overwrite").parquet(str(features_path))
    features = spark.read.parquet(str(features_path)).persist(StorageLevel.MEMORY_AND_DISK)
    persisted.append(features)

    eligibility = _eligibility(features)
    eligible_rows = {
        row["split"]: row["eligible_rows"] for row in eligibility.select("split", "eligible_rows").collect()
    }
    eligible = features.filter(F.col("eligible"))
    train_rows = eligible.filter(F.col("split") == "train")
    validation_rows = eligible.filter(F.col("split") == "validation")
    test_rows = eligible.filter(F.col("split") == "test")
    for name, rows in (("train", train_rows), ("validation", validation_rows), ("test", test_rows)):
        if not eligible_rows.get(name):
            raise ValueError(f"{retailer} has no eligible {name} rows; check the split dates and data")

    # Validation: every candidate trains on the same eligible train rows and is scored on
    # the same eligible validation rows.
    candidate_list = candidates(config)
    by_id = {c.config_id: c for c in candidate_list}
    run_to_config = {f"{base_run_id}-{retailer}-{c.config_id}": c.config_id for c in candidate_list}
    validation_predictions = []
    for candidate in candidate_list:
        _log(f"[{retailer}] validating {candidate.config_id}")
        model = _fit(candidate, train_rows, config)
        run_id = f"{base_run_id}-{retailer}-{candidate.config_id}"
        validation_predictions.append(_predict(candidate, model, validation_rows, run_id, "validation"))
    validation_union = reduce(DataFrame.unionByName, validation_predictions).persist(StorageLevel.MEMORY_AND_DISK)
    persisted.append(validation_union)
    # Actuals are the feature rows of the same split: identical matches, a smaller join.
    validation_scored = match_actuals(
        validation_union, features.filter(F.col("split") == "validation")
    ).persist(StorageLevel.MEMORY_AND_DISK)
    persisted.append(validation_scored)
    validation_metrics = _with_config_id(summarize_errors(validation_scored), run_to_config)

    ablation_parts = []
    for method in ("ridge", "random_forest"):
        ablation_parts.append(
            compare_feature_sets(
                validation_scored.filter(F.col("config_id") == f"{method}_lags_only"),
                validation_scored.filter(F.col("config_id") == f"{method}_lags_and_mean"),
            )
        )
    ablation = reduce(DataFrame.unionByName, ablation_parts)

    # Selection happens on validation only; the winner is frozen before any test scoring.
    winner_id = select_winner(validation_metrics)
    winner = by_id[winner_id]
    validation_mae = {r["config_id"]: r["mae"] for r in validation_metrics.collect()}
    _log(f"[{retailer}] winner {winner_id}; freezing and scoring the test weeks")
    frozen_model = None
    if winner.method in ("ridge", "random_forest"):
        refit_rows = eligible.filter(F.col("split").isin("train", "validation"))
        frozen_model = _fit(winner, refit_rows, config)
    manifest = {
        "retailer": retailer,
        "run_id": release,
        "release": release,
        "method": winner.method,
        "config_id": winner.config_id,
        "features": list(winner.features),
        "cutoff": test_start - timedelta(days=1),
        "validation_start": validation_start,
        "test_start": test_start,
        "settings": _settings(winner, config),
        "seed": config["seed"],
        "selection_metric": config["selection_metric"],
        "validation_mae": validation_mae,
        "eligible_rows": {name: eligible_rows[name] for name in ("train", "validation", "test")},
        "training_splits": ["train", "validation"] if frozen_model is not None else [],
        "spark_version": spark.version,
        "created_at": datetime.now(timezone.utc).isoformat(timespec="seconds"),
    }
    save_winner(destination, frozen_model, manifest)

    # Test: the frozen winner and both baselines on the same eligible test rows.
    test_specs = [(winner, release, frozen_model)]
    for baseline_id in (FOUR_WEEK_AVERAGE, LAST_WEEK):
        if baseline_id != winner.config_id:
            test_specs.append((by_id[baseline_id], f"{base_run_id}-{retailer}-{baseline_id}", None))
    test_predictions = [_predict(c, model, test_rows, run_id, "test") for c, run_id, model in test_specs]
    test_union = reduce(DataFrame.unionByName, test_predictions).persist(StorageLevel.MEMORY_AND_DISK)
    persisted.append(test_union)
    test_scored = match_actuals(test_union, features.filter(F.col("split") == "test")).persist(
        StorageLevel.MEMORY_AND_DISK
    )
    persisted.append(test_scored)
    test_metrics = _with_config_id(
        summarize_errors(test_scored), {run_id: c.config_id for c, run_id, _ in test_specs}
    )

    scored = validation_scored.unionByName(test_scored)
    test_by_config = {r["config_id"]: r for r in test_metrics.collect()}
    return {
        "metrics": _materialize(validation_metrics.unionByName(test_metrics)),
        "ablation": _materialize(ablation),
        "eligibility": eligibility,
        "scored": scored,
        "summary": {
            "retailer": retailer,
            "winner": winner.config_id,
            "method": winner.method,
            "release": release,
            "model_dir": destination,
            "validation_mae": validation_mae[winner.config_id],
            "test_mae": test_by_config[winner.config_id]["mae"],
            "test_improvement_vs_four_week": test_by_config[winner.config_id]["improvement_vs_four_week"],
        },
    }


def run(
    spark: SparkSession,
    *,
    config: Mapping[str, Any],
    retailers: Optional[Sequence[str]] = None,
    data_dir: Path = Path("data"),
    models_dir: Path = Path("models"),
    results_dir: Path = Path("results"),
    run_id: Optional[str] = None,
) -> dict[str, dict[str, Any]]:
    """Run the experiment for each retailer and write the results.

    config is the parsed experiment.json; retailers defaults to config["retailers"]. The
    frozen run for each retailer is saved to models_dir/<retailer>/<run_id>-<retailer>/.
    Returns one summary dict per retailer (winner, validation MAE, test MAE and test
    improvement over the four-week average).
    """
    data_dir, models_dir, results_dir = Path(data_dir), Path(models_dir), Path(results_dir)
    retailers = list(retailers or config["retailers"])
    unknown = [r for r in retailers if r not in config["splits"]]
    if unknown:
        raise ValueError(f"no split dates in the config for {unknown}")
    base_run_id = run_id or datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
    if Path(base_run_id).name != base_run_id or base_run_id in {"", ".", ".."}:
        raise ValueError(f"run_id {base_run_id!r} must be a plain name, not a path")
    persisted: list = []
    results = []
    try:
        for retailer in retailers:
            results.append(_run_retailer(spark, retailer, config, data_dir, models_dir, base_run_id, persisted))
        write_evaluation(
            reduce(DataFrame.unionByName, [r["metrics"] for r in results]),
            reduce(DataFrame.unionByName, [r["ablation"] for r in results]),
            reduce(DataFrame.unionByName, [r["scored"] for r in results]),
            results_dir,
        )
        write_csv(reduce(DataFrame.unionByName, [r["eligibility"] for r in results]), results_dir / "eligibility.csv")
    finally:
        for frame in persisted:
            frame.unpersist()
    return {r["summary"]["retailer"]: r["summary"] for r in results}


def _format(value: Optional[float]) -> str:
    return "n/a" if value is None else f"{value:.4f}"


def main(argv: Optional[Sequence[str]] = None) -> None:
    parser = argparse.ArgumentParser(description="Run the per-retailer forecasting experiment")
    parser.add_argument("--retailer", action="append", help="Repeatable; default: the config's retailers")
    parser.add_argument("--data-dir", type=Path, default=Path("data"))
    parser.add_argument("--models-dir", type=Path, default=Path("models"))
    parser.add_argument("--results-dir", type=Path, default=Path("results"))
    parser.add_argument("--config", type=Path, default=Path("config/experiment.json"))
    parser.add_argument("--run-id", help="Base run ID; default: UTC timestamp such as 20261209T153000Z")
    args = parser.parse_args(argv)

    from pyspark.sql import SparkSession

    spark = SparkSession.builder.master("local[*]").appName("run-experiment").getOrCreate()
    try:
        summaries = run(
            spark,
            config=load_config(args.config),
            retailers=args.retailer,
            data_dir=args.data_dir,
            models_dir=args.models_dir,
            results_dir=args.results_dir,
            run_id=args.run_id,
        )
    finally:
        spark.stop()
    for retailer, s in summaries.items():
        print(
            f"{retailer}: winner {s['winner']} ({s['release']}), validation MAE {_format(s['validation_mae'])}, "
            f"test MAE {_format(s['test_mae'])}, test improvement vs four-week average "
            f"{_format(s['test_improvement_vs_four_week'])}"
        )


if __name__ == "__main__":
    main()

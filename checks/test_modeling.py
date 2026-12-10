# Owner: Sai
# Status: implemented; runs on synthetic two-retailer histories with a local Spark session.
# Test training, evaluation, scoring and the experiment runner.
# Input: Synthetic weekly sales, store coverage and item activity built in this file; no data files.
# Output: Tests for modeling/train.py, evaluate.py, score_week.py and run_experiment.py.
# Run: python -m pytest checks/test_modeling.py   (from the repository root)

from __future__ import annotations

import csv
import json
import math
import os
import subprocess
import sys
from datetime import date, timedelta
from functools import lru_cache
from pathlib import Path

import pytest
from pyspark.errors import AnalysisException
from pyspark.sql import DataFrame, SparkSession, functions as F

from app.load_forecasts import read_forecasts, validate_forecast
from modeling import run_experiment
from modeling.evaluate import (
    compare_feature_sets,
    match_actuals,
    summarize_errors,
    write_csv,
)
from modeling.features import align_store_item_weeks, assign_splits, build_features
from modeling.score_week import (
    BASELINE_SOURCES,
    CONTRACT_COLUMNS,
    score_week,
    write_predictions,
)
from modeling.train import fit_random_forest, fit_ridge, save_winner, select_winner

REPO = Path(__file__).resolve().parents[1]
FIRST_MONDAY = date(2024, 1, 1)
WEEKS = 40
VALIDATION_INDEX = 28  # train weeks 0-27, validation 28-33, test 34-39
TEST_INDEX = 34
RETAILERS = {"walmart": 0.0, "favorita": 120.0}
STORES = ("S1", "S2", "S3")
ITEMS = ("I1", "I2")
FEATURES_ALL = ["Lag1", "Lag2", "Mean4"]
CONFIG_IDS = [
    "last_week",
    "four_week_average",
    "ridge_lags_only",
    "ridge_lags_and_mean",
    "random_forest_lags_only",
    "random_forest_lags_and_mean",
]

WEEKLY_SCHEMA = "retailer string, store_id string, item_id string, week_start date, weekly_units double"
COVERAGE_SCHEMA = "retailer string, store_id string, week_start date, covered_days int"
ACTIVITY_SCHEMA = "retailer string, store_id string, item_id string, week_start date, item_active boolean"


def week(index: int) -> date:
    return FIRST_MONDAY + timedelta(weeks=index)


@lru_cache(maxsize=1)
def spark() -> SparkSession:
    return (
        SparkSession.builder.master("local[1]")
        .appName("test_modeling")
        .config("spark.sql.shuffle.partitions", "2")
        .config("spark.ui.enabled", "false")
        .getOrCreate()
    )


def frame(rows, schema: str) -> DataFrame:
    return spark().createDataFrame(rows, schema)


# ---------------------------------------------------------------------------
# Synthetic data: level + trend + seasonal pattern, full store coverage.
# ---------------------------------------------------------------------------


def synthetic_units(retailer: str, store: str, item: str, i: int) -> float:
    s, it = STORES.index(store) + 1, ITEMS.index(item) + 1
    base = RETAILERS[retailer] + 40 + 7 * s + 12 * it
    bump = 3 if (s * it + i) % 5 == 0 else 0
    return round(base + 0.9 * i + 8 * math.sin(2 * math.pi * i / 6) + bump, 1)


def synthetic_tables(retailer: str) -> tuple[list, list, list]:
    weekly = [
        (retailer, s, it, week(i), synthetic_units(retailer, s, it, i))
        for s in STORES
        for it in ITEMS
        for i in range(WEEKS)
    ]
    coverage = [(retailer, s, week(i), 7) for s in STORES for i in range(WEEKS)]
    activity = [(retailer, s, it, week(i), True) for s in STORES for it in ITEMS for i in range(WEEKS)]
    return weekly, coverage, activity


@lru_cache(maxsize=None)
def synthetic_features(retailer: str) -> DataFrame:
    weekly, coverage, activity = synthetic_tables(retailer)
    panel = align_store_item_weeks(
        frame(weekly, WEEKLY_SCHEMA), frame(coverage, COVERAGE_SCHEMA), frame(activity, ACTIVITY_SCHEMA)
    )
    features = assign_splits(
        build_features(panel), validation_start=week(VALIDATION_INDEX), test_start=week(TEST_INDEX)
    )
    return features.cache()


def eligible_split(retailer: str, split: str) -> DataFrame:
    return synthetic_features(retailer).filter(F.col("eligible") & (F.col("split") == split))


def write_synthetic_data(data_dir: Path) -> None:
    for retailer in RETAILERS:
        weekly, coverage, activity = synthetic_tables(retailer)
        frame(weekly, WEEKLY_SCHEMA).write.parquet(str(data_dir / "weekly" / retailer))
        frame(coverage, COVERAGE_SCHEMA).write.parquet(str(data_dir / "store_weeks" / retailer))
        frame(activity, ACTIVITY_SCHEMA).write.parquet(str(data_dir / "item_activity" / retailer))


def experiment_config() -> dict:
    return {
        "seed": 7,
        "selection_metric": "MAE",
        "retailers": list(RETAILERS),
        "splits": {
            r: {
                "validation_start": week(VALIDATION_INDEX).isoformat(),
                "test_start": week(TEST_INDEX).isoformat(),
            }
            for r in RETAILERS
        },
        "models": {
            "ridge": {"regularization": 0.1},
            "random_forest": {"num_trees": 5, "max_depth": 3},
        },
        "validation_ablation": {
            "lags_only": ["Lag1", "Lag2"],
            "lags_and_mean": ["Lag1", "Lag2", "Mean4"],
        },
    }


def score_inputs(retailer: str = "walmart", target_index: int = 30) -> DataFrame:
    """The rows weekly_job passes to score_week: one target week, target columns dropped."""
    target = week(target_index)
    return (
        synthetic_features(retailer)
        .filter(
            (F.col("week_start") == F.lit(target))
            & (F.col("forecast_origin") == F.lit(target - timedelta(days=1)))
        )
        .drop("weekly_units", "units_known", "eligible")
    )


def write_manifest(directory: Path, **overrides) -> Path:
    manifest = {
        "retailer": "walmart",
        "run_id": "release-1",
        "method": "four_week_average",
        "features": ["Mean4"],
        "cutoff": (week(30) - timedelta(days=1)).isoformat(),
    }
    manifest.update(overrides)
    directory.mkdir(parents=True, exist_ok=True)
    (directory / "model_manifest.json").write_text(json.dumps(manifest), encoding="utf-8")
    return directory


def score(inputs: DataFrame, model_dir: Path, target_index: int = 30, **kwargs) -> DataFrame:
    target = week(target_index)
    settings = {
        "target_week": target,
        "forecast_origin": target - timedelta(days=1),
        "run_id": "run-x",
    }
    settings.update(kwargs)
    return score_week(inputs, model_dir, **settings)


def by_store_item(df: DataFrame, column: str) -> dict:
    return {(r["store_id"], r["item_id"]): r[column] for r in df.collect()}


# ---------------------------------------------------------------------------
# train.py
# ---------------------------------------------------------------------------

METRIC_SCHEMA = "retailer string, split string, config_id string, mae double"


def test_select_winner_picks_lowest_validation_mae_including_baselines() -> None:
    rows = [
        ("walmart", "validation", "ridge_lags_only", 3.0),
        ("walmart", "validation", "four_week_average", 2.5),
        ("walmart", "validation", "random_forest_lags_only", 2.5),
        ("walmart", "validation", "last_week", 4.0),
        ("walmart", "test", "last_week", 0.1),  # test rows must never influence selection
    ]
    # Tie at 2.5 goes to the smaller config_id; the baseline wins here.
    assert select_winner(frame(rows, METRIC_SCHEMA)) == "four_week_average"

    rows[1] = ("walmart", "validation", "four_week_average", 2.6)
    assert select_winner(frame(rows, METRIC_SCHEMA)) == "random_forest_lags_only"

    rows.append(("walmart", "validation", "ridge_lags_and_mean", 1.9))
    assert select_winner(frame(rows, METRIC_SCHEMA)) == "ridge_lags_and_mean"

    plain = frame([("b", 2.0), ("a", 2.0), ("c", 3.0)], "config_id string, mae double")
    assert select_winner(plain) == "a"


def test_select_winner_rejects_bad_input() -> None:
    two_retailers = [
        ("walmart", "validation", "ridge_lags_only", 3.0),
        ("favorita", "validation", "last_week", 2.0),
    ]
    with pytest.raises(ValueError, match="one retailer"):
        select_winner(frame(two_retailers, METRIC_SCHEMA))
    with pytest.raises(ValueError, match="null mae"):
        select_winner(frame([("walmart", "validation", "last_week", None)], METRIC_SCHEMA))
    with pytest.raises(ValueError, match="no validation metrics"):
        select_winner(frame([("walmart", "test", "last_week", 1.0)], METRIC_SCHEMA))


def test_ridge_and_forest_fit_and_predict_with_the_saved_feature_order() -> None:
    train = eligible_split("walmart", "train")
    validation = eligible_split("walmart", "validation")
    models = {
        "ridge": fit_ridge(train, FEATURES_ALL, regularization=0.1),
        "forest": fit_random_forest(train, FEATURES_ALL, num_trees=5, seed=7, max_depth=3),
    }
    n_validation = validation.count()
    assert n_validation == len(STORES) * len(ITEMS) * (TEST_INDEX - VALIDATION_INDEX)
    for model in models.values():
        predictions = model.transform(validation)
        assert predictions.count() == n_validation
        assert predictions.filter(F.col("prediction").isNull() | F.isnan("prediction")).count() == 0
        assert list(model.stages[0].getInputCols()) == FEATURES_ALL

    two_features = fit_ridge(train, ["Lag1", "Lag2"], regularization=0.1)
    assert list(two_features.stages[0].getInputCols()) == ["Lag1", "Lag2"]
    assert models["ridge"].stages[1].getRegParam() == 0.1
    assert models["ridge"].stages[1].getElasticNetParam() == 0.0
    assert len(models["forest"].stages[1].trees) == 5


def test_same_seed_gives_identical_forest_predictions() -> None:
    train = eligible_split("walmart", "train")
    validation = eligible_split("walmart", "validation").orderBy("store_id", "item_id", "week_start")

    def predictions(seed: int) -> list:
        model = fit_random_forest(train, FEATURES_ALL, num_trees=5, seed=seed, max_depth=3)
        return [r["prediction"] for r in model.transform(validation).collect()]

    assert predictions(7) == predictions(7)


def test_fitting_on_empty_training_rows_raises() -> None:
    empty = eligible_split("walmart", "train").filter(F.lit(False))
    with pytest.raises(ValueError, match="empty"):
        fit_ridge(empty, FEATURES_ALL, regularization=0.1)
    with pytest.raises(ValueError, match="empty"):
        fit_random_forest(empty, FEATURES_ALL, num_trees=5, seed=7)


def test_save_winner_baseline_and_trained_runs_are_immutable(tmp_path: Path) -> None:
    manifest = {
        "run_id": "r1",
        "method": "last_week",
        "features": ["Lag1"],
        "cutoff": date(2024, 7, 7),
    }
    baseline_dir = tmp_path / "walmart" / "r1"
    save_winner(baseline_dir, None, manifest)
    saved = json.loads((baseline_dir / "model_manifest.json").read_text(encoding="utf-8"))
    assert saved["has_pipeline"] is False
    assert saved["cutoff"] == "2024-07-07"
    assert (saved["run_id"], saved["method"], saved["features"]) == ("r1", "last_week", ["Lag1"])
    assert not (baseline_dir / "pipeline").exists()
    with pytest.raises(FileExistsError):
        save_winner(baseline_dir, None, manifest)

    from pyspark.ml import PipelineModel

    model = fit_ridge(eligible_split("walmart", "train"), FEATURES_ALL, regularization=0.1)
    trained_dir = tmp_path / "walmart" / "r2"
    save_winner(trained_dir, model, {**manifest, "run_id": "r2", "method": "ridge", "features": FEATURES_ALL})
    assert (trained_dir / "pipeline").is_dir()
    assert json.loads((trained_dir / "model_manifest.json").read_text(encoding="utf-8"))["has_pipeline"] is True
    assert list(PipelineModel.load(str(trained_dir / "pipeline")).stages[0].getInputCols()) == FEATURES_ALL
    with pytest.raises(FileExistsError):
        save_winner(trained_dir, model, {**manifest, "run_id": "r2"})

    incomplete = tmp_path / "walmart" / "r3"
    with pytest.raises(ValueError, match="cutoff"):
        save_winner(incomplete, None, {"run_id": "r3", "method": "last_week", "features": ["Lag1"]})
    assert not incomplete.exists()


# ---------------------------------------------------------------------------
# evaluate.py
# ---------------------------------------------------------------------------

PREDICTION_SCHEMA = (
    "retailer string, store_id string, item_id string, target_week date, forecast_origin date, "
    "method string, run_id string, predicted_units double, split string"
)
ACTUAL_SCHEMA = (
    "retailer string, store_id string, item_id string, week_start date, weekly_units double, "
    "units_known boolean"
)


def prediction(store: str, wk: date, value: float, method: str = "ridge", run_id: str = "r1") -> tuple:
    return ("walmart", store, "I1", wk, wk - timedelta(days=1), method, run_id, value, "validation")


def test_match_actuals_flags_unmatched_and_rejects_duplicate_keys() -> None:
    w1, w2 = week(0), week(1)
    predictions = frame(
        [prediction("S1", w1, 10.0), prediction("S2", w1, 20.0), prediction("S1", w2, 30.0)],
        PREDICTION_SCHEMA,
    )
    actuals = frame(
        [
            ("walmart", "S1", "I1", w1, 12.0, True),
            ("walmart", "S2", "I1", w1, 25.0, False),  # unknown week: never an actual
            ("walmart", "S1", "I1", w2, 0.0, True),  # a known zero is a real actual
            ("walmart", "S1", "I2", w1, 99.0, True),  # another item: no effect
        ],
        ACTUAL_SCHEMA,
    )
    matched = match_actuals(predictions, actuals)
    assert matched.columns == predictions.columns + ["actual_units", "matched"]
    rows = {(r["store_id"], r["target_week"]): r for r in matched.collect()}
    assert (rows[("S1", w1)]["actual_units"], rows[("S1", w1)]["matched"]) == (12.0, True)
    assert (rows[("S1", w2)]["actual_units"], rows[("S1", w2)]["matched"]) == (0.0, True)
    assert (rows[("S2", w1)]["actual_units"], rows[("S2", w1)]["matched"]) == (None, False)
    assert matched.count() == 3

    duplicated = frame([prediction("S1", w1, 10.0), prediction("S1", w1, 11.0)], PREDICTION_SCHEMA)
    with pytest.raises(ValueError, match="predictions have duplicate keys"):
        match_actuals(duplicated, actuals)
    # The same store-item-week under another method or run is a different key.
    other = frame([prediction("S1", w1, 10.0), prediction("S1", w1, 11.0, run_id="r2")], PREDICTION_SCHEMA)
    assert match_actuals(other, actuals).count() == 2

    duplicate_actuals = frame(
        [("walmart", "S1", "I1", w1, 12.0, True), ("walmart", "S1", "I1", w1, 13.0, True)], ACTUAL_SCHEMA
    )
    with pytest.raises(ValueError, match="actuals have duplicate keys"):
        match_actuals(predictions, duplicate_actuals)
    # Without units_known, rows with a null target are not actuals either.
    bare = frame([("walmart", "S1", "I1", w1, None)], "retailer string, store_id string, item_id string, week_start date, weekly_units double")
    assert [r["matched"] for r in match_actuals(predictions.limit(1), bare).collect()] == [False]


SCORED_SCHEMA = (
    "retailer string, split string, method string, run_id string, target_week date, "
    "predicted_units double, actual_units double, matched boolean"
)


def scored_fixture() -> DataFrame:
    w1, w2 = week(0), week(1)
    rows = [
        # Four-week-average benchmark: errors 2 and 5 on matched rows, one unmatched row.
        ("walmart", "validation", "four_week_average", "fwa", w1, 10.0, 12.0, True),
        ("walmart", "validation", "four_week_average", "fwa", w2, 20.0, 15.0, True),
        ("walmart", "validation", "four_week_average", "fwa", w2, 5.0, None, False),
        # Ridge: errors 1 and 2 on the same matched rows.
        ("walmart", "validation", "ridge", "rg", w1, 11.0, 12.0, True),
        ("walmart", "validation", "ridge", "rg", w2, 17.0, 15.0, True),
        ("walmart", "validation", "ridge", "rg", w2, 6.0, None, False),
        # The test split has no benchmark run at all.
        ("walmart", "test", "ridge", "rg-test", w1, 1.0, 2.0, True),
    ]
    return frame(rows, SCORED_SCHEMA)


def test_summarize_errors_matches_hand_calculation() -> None:
    summary = {
        (r["split"], r["method"]): r
        for r in summarize_errors(scored_fixture()).collect()
    }
    fwa = summary[("validation", "four_week_average")]
    assert (fwa["rows"], fwa["scored_rows"]) == (3, 2)
    assert fwa["coverage"] == pytest.approx(2 / 3)
    assert fwa["mae"] == pytest.approx(3.5)
    assert fwa["rmse"] == pytest.approx(math.sqrt(14.5))
    assert fwa["improvement_vs_four_week"] == 0.0

    ridge = summary[("validation", "ridge")]
    assert (ridge["rows"], ridge["scored_rows"]) == (3, 2)
    assert ridge["mae"] == pytest.approx(1.5)
    assert ridge["rmse"] == pytest.approx(math.sqrt(2.5))
    assert ridge["improvement_vs_four_week"] == pytest.approx(1 - 1.5 / 3.5)

    test = summary[("test", "ridge")]
    assert (test["rows"], test["scored_rows"], test["coverage"], test["mae"]) == (1, 1, 1.0, 1.0)
    assert test["improvement_vs_four_week"] is None
    assert len(summary) == 3


def test_summarize_errors_by_week_uses_the_same_week_benchmark() -> None:
    weekly = {
        (r["method"], r["target_week"]): r
        for r in summarize_errors(scored_fixture().filter(F.col("split") == "validation"), by_week=True).collect()
    }
    w1, w2 = week(0), week(1)
    assert weekly[("ridge", w1)]["mae"] == pytest.approx(1.0)
    assert weekly[("ridge", w1)]["improvement_vs_four_week"] == pytest.approx(1 - 1.0 / 2.0)
    # Week 2: one matched and one unmatched row each; benchmark error 5, ridge error 2.
    assert (weekly[("ridge", w2)]["rows"], weekly[("ridge", w2)]["scored_rows"]) == (2, 1)
    assert weekly[("ridge", w2)]["coverage"] == pytest.approx(0.5)
    assert weekly[("ridge", w2)]["improvement_vs_four_week"] == pytest.approx(1 - 2.0 / 5.0)
    assert weekly[("four_week_average", w2)]["improvement_vs_four_week"] == 0.0


def test_summarize_errors_requires_split_and_one_benchmark_run() -> None:
    with pytest.raises(ValueError, match="split"):
        summarize_errors(scored_fixture().drop("split"))
    second_benchmark = scored_fixture().unionByName(
        frame(
            [("walmart", "validation", "four_week_average", "fwa-2", week(0), 1.0, 1.0, True)],
            SCORED_SCHEMA,
        )
    )
    with pytest.raises(ValueError, match="four_week_average"):
        summarize_errors(second_benchmark)


PAIR_SCHEMA = (
    "retailer string, store_id string, item_id string, target_week date, forecast_origin date, "
    "method string, run_id string, predicted_units double, split string, actual_units double, "
    "matched boolean"
)


def pair_side(run_id: str, predictions: dict, method: str = "ridge", retailer: str = "walmart") -> DataFrame:
    """predictions: {(store, week): predicted}; actuals are 10 and 20 in week 1, 30 and 40 in week 2."""
    actual = {("S1", week(0)): 10.0, ("S2", week(0)): 20.0, ("S1", week(1)): 30.0, ("S2", week(1)): 40.0}
    rows = [
        (retailer, store, "I1", wk, wk - timedelta(days=1), method, run_id, value, "validation", actual[(store, wk)], True)
        for (store, wk), value in predictions.items()
    ]
    # Rows that must not influence the comparison: a test-split row and an unmatched row.
    rows.append((retailer, "S1", "I1", week(9), week(9) - timedelta(days=1), method, run_id, 1.0, "test", 2.0, True))
    return frame(rows, PAIR_SCHEMA)


def test_compare_feature_sets_pairs_rows_and_reports_week_and_overall() -> None:
    a = pair_side("run-a", {("S1", week(0)): 12.0, ("S2", week(0)): 18.0, ("S1", week(1)): 33.0, ("S2", week(1)): 36.0})
    b = pair_side("run-b", {("S1", week(0)): 11.0, ("S2", week(0)): 19.0, ("S1", week(1)): 34.0, ("S2", week(1)): 36.0})
    a = a.unionByName(
        frame(
            [("walmart", "S9", "I1", week(0), week(0) - timedelta(days=1), "ridge", "run-a", 5.0, "validation", None, False)],
            PAIR_SCHEMA,
        )
    )  # unmatched rows are ignored, so they need not exist on the other side
    out = compare_feature_sets(a, b)
    assert out.columns == [
        "retailer", "model", "run_id_a", "run_id_b", "feature_set_a", "feature_set_b", "period",
        "rows", "mae_a", "rmse_a", "mae_b", "rmse_b", "mae_delta", "weeks", "weeks_b_better",
    ]
    rows = out.collect()
    assert [r["period"] for r in rows] == [week(0).isoformat(), week(1).isoformat(), "overall"]
    for r in rows:
        assert (r["retailer"], r["model"], r["run_id_a"], r["run_id_b"]) == ("walmart", "ridge", "run-a", "run-b")
        assert (r["feature_set_a"], r["feature_set_b"]) == ("lags_only", "lags_and_mean")

    first, second, overall = rows
    assert (first["rows"], first["mae_a"], first["mae_b"], first["mae_delta"]) == (2, 2.0, 1.0, -1.0)
    assert (first["rmse_a"], first["rmse_b"]) == (pytest.approx(2.0), pytest.approx(1.0))
    assert (second["rows"], second["mae_a"], second["mae_b"], second["mae_delta"]) == (2, 3.5, 4.0, 0.5)
    assert second["rmse_a"] == pytest.approx(math.sqrt(12.5))
    assert second["rmse_b"] == pytest.approx(4.0)
    assert (first["weeks"], first["weeks_b_better"]) == (None, None)

    assert overall["rows"] == 4
    assert overall["mae_a"] == pytest.approx(2.75)
    assert overall["mae_b"] == pytest.approx(2.5)
    assert overall["mae_delta"] == pytest.approx(-0.25)
    assert overall["rmse_a"] == pytest.approx(math.sqrt(33 / 4))
    assert overall["rmse_b"] == pytest.approx(math.sqrt(34 / 4))
    assert (overall["weeks"], overall["weeks_b_better"]) == (2, 1)


def test_compare_feature_sets_rejects_mismatched_sides() -> None:
    full = {("S1", week(0)): 12.0, ("S2", week(0)): 18.0, ("S1", week(1)): 33.0, ("S2", week(1)): 36.0}
    a = pair_side("run-a", full)
    with pytest.raises(ValueError, match="identical"):
        compare_feature_sets(a, pair_side("run-b", {k: v for k, v in full.items() if k != ("S2", week(1))}))
    with pytest.raises(ValueError, match="different run_ids"):
        compare_feature_sets(a, pair_side("run-a", full))
    with pytest.raises(ValueError, match="same method"):
        compare_feature_sets(a, pair_side("run-b", full, method="random_forest"))
    with pytest.raises(ValueError, match="one shared retailer"):
        compare_feature_sets(a, pair_side("run-b", full, retailer="favorita"))
    with pytest.raises(ValueError, match="exactly one run_id"):
        compare_feature_sets(a.unionByName(pair_side("run-c", full)), pair_side("run-b", full))
    with pytest.raises(ValueError, match="exactly one method"):
        compare_feature_sets(a.filter(F.lit(False)), pair_side("run-b", full))


def test_write_csv_uses_iso_dates_header_and_a_deterministic_order(tmp_path: Path) -> None:
    df = frame(
        [("b", date(2024, 1, 8), 1.5, None, True), ("a", date(2024, 1, 1), 0.25, 3, False)],
        "name string, wk date, value double, count int, flag boolean",
    )
    path = tmp_path / "out" / "table.csv"
    write_csv(df, path)
    assert path.read_text(encoding="utf-8").splitlines() == [
        "name,wk,value,count,flag",
        "a,2024-01-01,0.25,3,false",
        "b,2024-01-08,1.5,,true",
    ]


# ---------------------------------------------------------------------------
# score_week.py
# ---------------------------------------------------------------------------


def test_baseline_winner_scores_the_matching_source_column(tmp_path: Path) -> None:
    inputs = score_inputs()
    expected = {"last_week": "Lag1", "four_week_average": "Mean4"}
    assert BASELINE_SOURCES == expected
    for method, source in expected.items():
        model_dir = write_manifest(tmp_path / method, method=method, features=[source])
        out = score(inputs, model_dir)
        assert out.columns == list(CONTRACT_COLUMNS)
        assert dict(out.dtypes) == {
            "retailer": "string", "store_id": "string", "item_id": "string", "target_week": "date",
            "forecast_origin": "date", "method": "string", "run_id": "string", "predicted_units": "double",
        }
        rows = out.collect()
        assert len(rows) == len(STORES) * len(ITEMS)
        assert {(r["retailer"], r["target_week"], r["forecast_origin"], r["method"], r["run_id"]) for r in rows} == {
            ("walmart", week(30), week(30) - timedelta(days=1), method, "run-x")
        }
        assert by_store_item(out, "predicted_units") == by_store_item(inputs, source)


def test_score_week_never_reads_the_target_and_drops_rows_missing_a_feature(tmp_path: Path) -> None:
    model_dir = write_manifest(tmp_path / "m", method="last_week", features=["Lag1"])
    plain = score(score_inputs(), model_dir)
    with_target = synthetic_features("walmart").filter(
        (F.col("week_start") == F.lit(week(30))) & (F.col("forecast_origin") == F.lit(week(30) - timedelta(days=1)))
    ).withColumn("weekly_units", F.lit(1e9))
    assert by_store_item(score(with_target, model_dir), "predicted_units") == by_store_item(plain, "predicted_units")

    holey = score_inputs().withColumn(
        "Lag1", F.when((F.col("store_id") == "S1") & (F.col("item_id") == "I1"), None).otherwise(F.col("Lag1"))
    )
    out = score(holey, model_dir)
    assert out.count() == len(STORES) * len(ITEMS) - 1
    assert ("S1", "I1") not in by_store_item(out, "predicted_units")


def test_trained_winner_scores_with_the_saved_pipeline(tmp_path: Path) -> None:
    train = eligible_split("walmart", "train")
    for method, features in (("ridge", FEATURES_ALL), ("random_forest", ["Lag1", "Lag2"])):
        model = (
            fit_ridge(train, features, regularization=0.1)
            if method == "ridge"
            else fit_random_forest(train, features, num_trees=5, seed=7, max_depth=3)
        )
        model_dir = tmp_path / method
        manifest = {
            "retailer": "walmart", "run_id": "release-1", "method": method, "features": features,
            "cutoff": (week(30) - timedelta(days=1)).isoformat(),
        }
        save_winner(model_dir, model, manifest)
        inputs = score_inputs()
        expected = by_store_item(model.transform(inputs).withColumnRenamed("prediction", "predicted_units"), "predicted_units")
        out = score(inputs, model_dir)
        assert out.columns == list(CONTRACT_COLUMNS)
        got = by_store_item(out, "predicted_units")
        assert got.keys() == expected.keys() and len(got) == len(STORES) * len(ITEMS)
        for key, value in expected.items():
            assert got[key] == pytest.approx(value)
        assert {r["method"] for r in out.collect()} == {method}


def test_score_week_rejects_leaky_or_inconsistent_inputs(tmp_path: Path) -> None:
    inputs = score_inputs()
    good = write_manifest(tmp_path / "good")
    assert score(inputs, good).count() == len(STORES) * len(ITEMS)

    with pytest.raises(ValueError, match="day before"):
        score(inputs, good, forecast_origin=week(30) - timedelta(days=2))
    with pytest.raises(ValueError, match="not a Monday"):
        score(inputs, good, target_week=week(30) + timedelta(days=1), forecast_origin=week(30))

    future = synthetic_features("walmart").filter(F.col("week_start") <= F.lit(week(32))).drop("weekly_units", "units_known", "eligible")
    with pytest.raises(ValueError, match="after target_week"):
        score(future, good)
    late_origin = inputs.withColumn("forecast_origin", F.date_add("forecast_origin", 1))
    with pytest.raises(ValueError, match="forecast_origin"):
        score(late_origin, good)

    leaky = write_manifest(tmp_path / "leaky", features=["Lag1", "weekly_units"])
    with pytest.raises(ValueError, match="not allowed"):
        score(inputs, leaky)
    with pytest.raises(ValueError, match="non-empty"):
        score(inputs, write_manifest(tmp_path / "empty", features=[]))
    with pytest.raises(ValueError, match="cutoff"):
        score(inputs, write_manifest(tmp_path / "late", cutoff=week(30).isoformat()))
    with pytest.raises(ValueError, match="retailer"):
        score(inputs, write_manifest(tmp_path / "other", retailer="favorita"))
    with pytest.raises(ValueError, match="more than one row"):
        score(inputs.unionByName(inputs), good)
    with pytest.raises(ValueError, match="missing columns"):
        score(inputs.drop("Mean4"), good)
    trained_without_pipeline = write_manifest(tmp_path / "nopipe", method="ridge", features=FEATURES_ALL)
    with pytest.raises(ValueError, match="pipeline"):
        score(inputs, trained_without_pipeline)

    # A cutoff equal to the origin is the latest one allowed.
    on_the_day = write_manifest(tmp_path / "ok", cutoff=(week(30) - timedelta(days=1)).isoformat())
    assert score(inputs, on_the_day).count() == len(STORES) * len(ITEMS)


def test_write_predictions_validates_the_contract_before_writing(tmp_path: Path) -> None:
    valid = score(score_inputs(), write_manifest(tmp_path / "m"))
    invalid = {
        "run_id": valid.drop("run_id"),
        "extra column": valid.withColumn("extra", F.lit(1)),
        "duplicate key": valid.unionByName(valid),
        "not a Monday": valid.withColumn("target_week", F.date_add("target_week", 1)),
        "origin": valid.withColumn("forecast_origin", F.col("target_week")),
        "null": valid.withColumn("predicted_units", F.lit(None).cast("double")),
        "NaN": valid.withColumn("predicted_units", F.lit(float("nan"))),
        "infinity": valid.withColumn("predicted_units", F.lit(float("inf"))),
        "blank": valid.withColumn("store_id", F.lit(" ")),
        "empty": valid.filter(F.lit(False)),
    }
    for label, frame_ in invalid.items():
        with pytest.raises(ValueError):
            write_predictions(frame_, tmp_path / f"bad-{label}")
        assert not (tmp_path / f"bad-{label}").exists(), label

    destination = tmp_path / "predictions" / "run-x"
    write_predictions(valid, destination)
    written = spark().read.parquet(str(destination))
    assert sorted(written.columns) == sorted(CONTRACT_COLUMNS)
    assert written.count() == len(STORES) * len(ITEMS)
    with pytest.raises(AnalysisException):
        write_predictions(valid, destination)


def test_score_week_cli_baseline_needs_no_ml_pandas_or_plotting(tmp_path: Path) -> None:
    data_dir, models_dir = tmp_path / "data", tmp_path / "models"
    synthetic_features("walmart").write.parquet(str(data_dir / "features" / "walmart"))
    write_manifest(models_dir / "walmart" / "base-1", method="last_week", features=["Lag1"])
    script = (
        "import sys\n"
        "import modeling.score_week as m\n"
        "early = [n for n in ('pandas', 'matplotlib', 'pyspark.ml') if n in sys.modules]\n"
        "assert not early, early\n"
        "m.main()\n"
        # Spark 4 itself may pull in pandas while starting a session; ml and plotting stay out.
        "late = [n for n in ('matplotlib', 'pyspark.ml') if n in sys.modules]\n"
        "assert not late, late\n"
    )
    result = run_python(
        ["-c", script, "--retailer", "walmart", "--target-week", week(30).isoformat(), "--release", "base-1",
         "--data-dir", str(data_dir), "--models-dir", str(models_dir)]
    )
    assert result.returncode == 0, result.stderr[-3000:]
    output = data_dir / "predictions" / f"walmart-base-1-{week(30)}"
    records = [validate_forecast(r) for r in read_forecasts(output)]
    assert len(records) == len(STORES) * len(ITEMS)
    assert {r["run_id"] for r in records} == {f"walmart-base-1-{week(30)}"}
    lag1 = by_store_item(score_inputs(), "Lag1")
    assert {(r["store_id"], r["item_id"]): float(r["predicted_units"]) for r in records} == lag1


def run_python(args: list[str]) -> subprocess.CompletedProcess:
    env = dict(os.environ, PYSPARK_PYTHON=sys.executable, PYTHONPATH=str(REPO))
    return subprocess.run([sys.executable, *args], cwd=REPO, env=env, capture_output=True, text=True, timeout=600)


# ---------------------------------------------------------------------------
# run_experiment.py
# ---------------------------------------------------------------------------


def read_csv_rows(path: Path) -> list[dict]:
    with path.open(encoding="utf-8", newline="") as handle:
        return list(csv.DictReader(handle))


def test_candidates_follow_the_real_config() -> None:
    config = run_experiment.load_config(REPO / "config" / "experiment.json")
    listed = run_experiment.candidates(config)
    assert [c.config_id for c in listed] == CONFIG_IDS
    assert {c.config_id: c.features for c in listed}["ridge_lags_and_mean"] == ("Lag1", "Lag2", "Mean4")
    assert config["models"]["random_forest"]["max_depth"] and config["selection_metric"] == "MAE"


def test_experiment_end_to_end_then_scoring_a_test_week(tmp_path: Path) -> None:
    data_dir, models_dir, results_dir = tmp_path / "data", tmp_path / "models", tmp_path / "results"
    write_synthetic_data(data_dir)
    summaries = run_experiment.run(
        spark(),
        config=experiment_config(),
        data_dir=data_dir,
        models_dir=models_dir,
        results_dir=results_dir,
        run_id="t1",
    )
    assert set(summaries) == set(RETAILERS)

    n_series = len(STORES) * len(ITEMS)
    weeks_in = {"train": VALIDATION_INDEX - 4, "validation": TEST_INDEX - VALIDATION_INDEX, "test": WEEKS - TEST_INDEX}
    metrics = read_csv_rows(results_dir / "metrics.csv")
    ablation = read_csv_rows(results_dir / "ablation.csv")
    eligibility = read_csv_rows(results_dir / "eligibility.csv")

    for retailer in RETAILERS:
        summary = summaries[retailer]
        mine = [r for r in metrics if r["retailer"] == retailer]
        validation = {r["config_id"]: r for r in mine if r["split"] == "validation"}
        test = {r["config_id"]: r for r in mine if r["split"] == "test"}
        assert sorted(validation) == sorted(CONFIG_IDS)
        assert summary["winner"] in test and "four_week_average" in test and len(test) in (2, 3)
        assert float(validation[summary["winner"]]["mae"]) == min(float(r["mae"]) for r in validation.values())
        assert float(test[summary["winner"]]["mae"]) == pytest.approx(summary["test_mae"])
        assert test["four_week_average"]["improvement_vs_four_week"] == "0.0"
        for row in validation.values():
            assert (int(row["rows"]), int(row["scored_rows"]), float(row["coverage"])) == (
                n_series * weeks_in["validation"], n_series * weeks_in["validation"], 1.0
            )
        for row in test.values():
            assert int(row["rows"]) == n_series * weeks_in["test"]

        # Ablation: one row per validation week plus an overall row, per model.
        validation_weeks = [week(i).isoformat() for i in range(VALIDATION_INDEX, TEST_INDEX)]
        for model in ("ridge", "random_forest"):
            pair = [r for r in ablation if r["retailer"] == retailer and r["model"] == model]
            assert [r["period"] for r in pair] == validation_weeks + ["overall"]
            overall = pair[-1]
            assert (overall["weeks"], overall["rows"]) == (str(len(validation_weeks)), str(n_series * len(validation_weeks)))
            assert float(overall["mae_a"]) == pytest.approx(float(validation[f"{model}_lags_only"]["mae"]))
            assert float(overall["mae_b"]) == pytest.approx(float(validation[f"{model}_lags_and_mean"]["mae"]))
            assert float(overall["mae_delta"]) == pytest.approx(float(overall["mae_b"]) - float(overall["mae_a"]))
            assert overall["feature_set_a"] == "lags_only" and overall["feature_set_b"] == "lags_and_mean"
            assert overall["run_id_a"] != overall["run_id_b"]

        # Eligibility: Mean4 needs four known weeks, so each series starts at week index 4.
        by_split = {r["split"]: r for r in eligibility if r["retailer"] == retailer}
        assert set(by_split) == {"all", "train", "validation", "test"}
        assert int(by_split["all"]["total_rows"]) == n_series * WEEKS
        assert int(by_split["all"]["eligible_rows"]) == n_series * (WEEKS - 4)
        for split, count in weeks_in.items():
            assert int(by_split[split]["eligible_rows"]) == n_series * count
            assert int(by_split[split]["eligible_weeks"]) == count
            assert (int(by_split[split]["eligible_stores"]), int(by_split[split]["eligible_items"])) == (len(STORES), len(ITEMS))

        features = spark().read.parquet(str(data_dir / "features" / retailer))
        assert "split" in features.columns and features.count() == n_series * WEEKS

        release = f"t1-{retailer}"
        manifest = json.loads((models_dir / retailer / release / "model_manifest.json").read_text(encoding="utf-8"))
        assert [p.name for p in (models_dir / retailer).iterdir()] == [release]
        assert (manifest["retailer"], manifest["run_id"], manifest["release"]) == (retailer, release, release)
        assert manifest["config_id"] == summary["winner"] and manifest["method"] == summary["method"]
        assert manifest["cutoff"] == (week(TEST_INDEX) - timedelta(days=1)).isoformat()
        assert manifest["seed"] == 7 and set(manifest["validation_mae"]) == set(CONFIG_IDS)
        assert manifest["has_pipeline"] is (summary["method"] in ("ridge", "random_forest"))
        assert (models_dir / retailer / release / "pipeline").is_dir() is manifest["has_pipeline"]
        assert set(manifest["features"]) <= {"Lag1", "Lag2", "Mean4"}

    for name in ("model_comparison.png", "forecast_examples.png"):
        assert (results_dir / "figures" / name).read_bytes()[:8] == b"\x89PNG\r\n\x1a\n"

    # A frozen run is never overwritten.
    with pytest.raises(FileExistsError):
        run_experiment.run(
            spark(), config=experiment_config(), data_dir=data_dir, models_dir=models_dir,
            results_dir=tmp_path / "again", run_id="t1",
        )

    # Score the first test week from the written features and the frozen release.
    target = week(TEST_INDEX)
    result = run_python(
        ["-m", "modeling.score_week", "--retailer", "walmart", "--target-week", target.isoformat(),
         "--release", "t1-walmart", "--data-dir", str(data_dir), "--models-dir", str(models_dir)]
    )
    assert result.returncode == 0, result.stderr[-3000:]
    run_id = f"walmart-t1-walmart-{target}"
    records = [validate_forecast(r) for r in read_forecasts(data_dir / "predictions" / run_id)]
    assert len(records) == n_series
    assert {(r["retailer"], r["target_week"], r["forecast_origin"], r["run_id"], r["method"]) for r in records} == {
        ("walmart", target, target - timedelta(days=1), run_id, summaries["walmart"]["method"])
    }
    assert len({(r["store_id"], r["item_id"]) for r in records}) == n_series


def test_a_baseline_winner_is_frozen_without_a_pipeline_and_scored_once(tmp_path: Path, monkeypatch) -> None:
    data_dir, models_dir, results_dir = tmp_path / "data", tmp_path / "models", tmp_path / "results"
    write_synthetic_data(data_dir)
    monkeypatch.setattr(run_experiment, "select_winner", lambda metrics: "last_week")
    summaries = run_experiment.run(
        spark(), config=experiment_config(), retailers=["walmart"], data_dir=data_dir,
        models_dir=models_dir, results_dir=results_dir, run_id="bl",
    )
    assert set(summaries) == {"walmart"} and summaries["walmart"]["winner"] == "last_week"

    release_dir = models_dir / "walmart" / "bl-walmart"
    manifest = json.loads((release_dir / "model_manifest.json").read_text(encoding="utf-8"))
    assert (manifest["method"], manifest["features"], manifest["has_pipeline"]) == ("last_week", ["Lag1"], False)
    assert not (release_dir / "pipeline").exists()

    # The winner baseline is scored once on the test weeks, next to the other baseline.
    test_rows = [r for r in read_csv_rows(results_dir / "metrics.csv") if r["split"] == "test"]
    assert {(r["config_id"], r["run_id"]) for r in test_rows} == {
        ("last_week", "bl-walmart"), ("four_week_average", "bl-walmart-four_week_average")
    }

    target = week(TEST_INDEX)
    features = (
        spark().read.parquet(str(data_dir / "features" / "walmart"))
        .filter((F.col("week_start") == F.lit(target)) & (F.col("forecast_origin") == F.lit(target - timedelta(days=1))))
        .drop("weekly_units", "units_known", "eligible")
    )
    out = score_week(features, release_dir, target_week=target, forecast_origin=target - timedelta(days=1), run_id="bl-run")
    assert by_store_item(out, "predicted_units") == by_store_item(features, "Lag1")

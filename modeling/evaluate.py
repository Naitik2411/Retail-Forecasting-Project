# Owner: Sai
# Status: implemented; covered by checks/test_modeling.py (synthetic fixtures).
# Measure one-week-ahead errors and explain large misses.
# Input: Actual weekly units and predictions with method, split and run ID.
# Output: results/metrics.csv, results/ablation.csv and results/figures/{model_comparison,forecast_examples}.png.
# Rules: match_actuals joins on the unique contract key and flags unmatched forecasts rather
# than dropping them; summarize_errors reports counts, coverage, MAE, RMSE and improvement over
# the four-week average by retailer, split and run; compare_feature_sets pairs the lags-only and
# lags-plus-mean runs on identical validation rows. The matched validation ablation is specified
# in docs/group_requirements.md. Selection is frozen before the held-out test is scored.
# CSVs are written with the csv module (single file, ISO dates, deterministic sort); matplotlib
# is imported only when figures are drawn.

from __future__ import annotations

import csv
from datetime import date, datetime, timedelta
from pathlib import Path
from typing import TYPE_CHECKING, Any, Iterable

from pyspark.sql import Window, functions as F

if TYPE_CHECKING:
    from pyspark.sql import DataFrame

FOUR_WEEK_AVERAGE = "four_week_average"
PREDICTION_KEY = ["retailer", "store_id", "item_id", "target_week", "method", "run_id"]
ACTUAL_KEY = ["retailer", "store_id", "item_id", "week_start"]
PAIR_KEY = ["retailer", "store_id", "item_id", "target_week"]
FEATURE_SET_A = "lags_only"
FEATURE_SET_B = "lags_and_mean"
ABLATION_SCHEMA = (
    "retailer string, model string, run_id_a string, run_id_b string, "
    "feature_set_a string, feature_set_b string, period string, rows long, "
    "mae_a double, rmse_a double, mae_b double, rmse_b double, mae_delta double, "
    "weeks long, weeks_b_better long"
)


def _has_duplicates(df: DataFrame, keys: list[str]) -> bool:
    return bool(df.groupBy(*keys).count().filter(F.col("count") > 1).limit(1).count())


def match_actuals(predictions: DataFrame, actuals: DataFrame) -> DataFrame:
    """Join each forecast to a unique retailer/store/item/week actual and report coverage
    or duplicate keys.

    actuals are feature rows (retailer, store_id, item_id, week_start, weekly_units and
    optionally units_known); only rows with a known, non-null weekly_units are used.
    Raises ValueError for a duplicate prediction key (retailer, store_id, item_id,
    target_week, method, run_id) or a duplicate actual key (retailer, store_id, item_id,
    week_start). Every prediction row and column is kept; actual_units (double) and
    matched (boolean) are added, with matched false and actual_units null where no actual
    exists for target_week == week_start.
    """
    if _has_duplicates(predictions, PREDICTION_KEY):
        raise ValueError(f"predictions have duplicate keys for {PREDICTION_KEY}")
    known = actuals.filter(F.col("weekly_units").isNotNull())
    if "units_known" in actuals.columns:
        known = known.filter(F.col("units_known"))
    if _has_duplicates(known, ACTUAL_KEY):
        raise ValueError(f"actuals have duplicate keys for {ACTUAL_KEY}")
    actual = known.select(
        "retailer",
        "store_id",
        "item_id",
        F.col("week_start").alias("target_week"),
        F.col("weekly_units").cast("double").alias("actual_units"),
        F.lit(True).alias("_actual_found"),
    )
    joined = predictions.join(actual, PAIR_KEY, "left").withColumn(
        "matched", F.coalesce(F.col("_actual_found"), F.lit(False))
    )
    return joined.select(*predictions.columns, "actual_units", "matched")


def summarize_errors(scored: DataFrame, *, by_week: bool = False) -> DataFrame:
    """Return counts, MAE, RMSE and improvement over the four-week benchmark by retailer,
    split and method.

    scored is match_actuals output with a split column (ValueError otherwise). Groups are
    retailer, split, method and run_id (plus target_week when by_week). Columns: rows,
    scored_rows (matched), coverage = scored_rows / rows, mae and rmse over matched rows,
    and improvement_vs_four_week = 1 - mae / benchmark mae, where the benchmark is the
    four_week_average run of the same retailer and split (and target_week when by_week).
    It is 0.0 for four_week_average itself and null when there is no benchmark, the
    benchmark MAE is zero or the group has no matched rows. A benchmark group with more
    than one four_week_average run raises ValueError. The result is small (one row per
    group), computed in one pass and returned sorted by the group keys.
    """
    if "split" not in scored.columns:
        raise ValueError("scored must have a split column")
    keys = ["retailer", "split", "method", "run_id"] + (["target_week"] if by_week else [])
    bench_keys = ["retailer", "split"] + (["target_week"] if by_week else [])
    diff = F.col("predicted_units") - F.col("actual_units")
    hit = F.coalesce(F.col("matched"), F.lit(False))
    grouped = scored.groupBy(*keys).agg(
        F.count(F.lit(1)).alias("rows"),
        F.sum(F.when(hit, 1).otherwise(0)).alias("scored_rows"),
        F.avg(F.when(hit, F.abs(diff))).alias("mae"),
        F.sqrt(F.avg(F.when(hit, diff * diff))).alias("rmse"),
    )
    collected = grouped.collect()
    benchmarks: dict[tuple, list[Any]] = {}
    for row in collected:
        if row["method"] == FOUR_WEEK_AVERAGE:
            benchmarks.setdefault(tuple(row[k] for k in bench_keys), []).append(row["mae"])
    for key, maes in benchmarks.items():
        if len(maes) > 1:
            raise ValueError(f"more than one {FOUR_WEEK_AVERAGE} run for {dict(zip(bench_keys, key))}")

    def improvement(row) -> float | None:
        if row["method"] == FOUR_WEEK_AVERAGE:
            return 0.0
        bench = benchmarks.get(tuple(row[k] for k in bench_keys), [None])[0]
        if bench is None or bench == 0 or row["mae"] is None:
            return None
        return 1.0 - row["mae"] / bench

    ordered = sorted(collected, key=lambda r: tuple(r[k] for k in keys))
    out_rows = [
        tuple(r[k] for k in keys)
        + (
            r["rows"],
            r["scored_rows"],
            r["scored_rows"] / r["rows"],
            r["mae"],
            r["rmse"],
            improvement(r),
        )
        for r in ordered
    ]
    key_fields = {f.name: f.dataType.simpleString() for f in grouped.schema if f.name in keys}
    key_schema = ", ".join(f"{k} {key_fields[k]}" for k in keys)
    schema = (
        f"{key_schema}, rows long, scored_rows long, coverage double, mae double, "
        "rmse double, improvement_vs_four_week double"
    )
    return scored.sparkSession.createDataFrame(out_rows, schema)


def compare_feature_sets(lags_only: DataFrame, lags_and_mean: DataFrame) -> DataFrame:
    """Check matched validation rows and run settings, then report paired MAE changes by
    week and overall.

    Both inputs are match_actuals outputs for one model type; only split == "validation"
    and matched rows are used. ValueError unless each side has exactly one method and the
    two are equal, each side has exactly one run_id and the two differ, there is a single
    shared retailer, and both sides cover identical (retailer, store_id, item_id,
    target_week) keys. Output has one row per validation week plus an "overall" row (last)
    with columns retailer, model, run_id_a, run_id_b, feature_set_a, feature_set_b, period,
    rows, mae_a, rmse_a, mae_b, rmse_b, mae_delta (B minus A, paired on identical rows),
    weeks and weeks_b_better (the latter two only on the overall row).
    """
    sides = []
    for label, frame in (("lags_only", lags_only), ("lags_and_mean", lags_and_mean)):
        rows = frame.filter((F.col("split") == "validation") & F.coalesce(F.col("matched"), F.lit(False)))
        facts = rows.agg(
            F.collect_set("method").alias("methods"),
            F.collect_set("run_id").alias("run_ids"),
            F.collect_set("retailer").alias("retailers"),
        ).first()
        if len(facts["methods"]) != 1:
            raise ValueError(f"{label} must have exactly one method on matched validation rows, got {sorted(facts['methods'])}")
        if len(facts["run_ids"]) != 1:
            raise ValueError(f"{label} must have exactly one run_id on matched validation rows, got {sorted(facts['run_ids'])}")
        sides.append((rows, facts))
    (rows_a, facts_a), (rows_b, facts_b) = sides
    if facts_a["methods"] != facts_b["methods"]:
        raise ValueError("the two sides must use the same method")
    if facts_a["run_ids"] == facts_b["run_ids"]:
        raise ValueError("the two sides must have different run_ids")
    retailers = set(facts_a["retailers"]) | set(facts_b["retailers"])
    if len(retailers) != 1:
        raise ValueError(f"expected one shared retailer, got {sorted(retailers)}")
    keys_a = rows_a.select(*PAIR_KEY)
    keys_b = rows_b.select(*PAIR_KEY)
    if keys_a.exceptAll(keys_b).limit(1).count() or keys_b.exceptAll(keys_a).limit(1).count():
        raise ValueError("the two sides must cover identical retailer, store, item and week keys")

    side_a = rows_a.select(
        *PAIR_KEY,
        F.col("predicted_units").alias("pred_a"),
        F.col("actual_units").alias("actual_a"),
    )
    side_b = rows_b.select(
        *PAIR_KEY,
        F.col("predicted_units").alias("pred_b"),
        F.col("actual_units").alias("actual_b"),
    )
    paired = side_a.join(side_b, PAIR_KEY, "inner")
    if paired.filter(F.col("actual_a") != F.col("actual_b")).limit(1).count():
        raise ValueError("the two sides disagree on actual_units for the same key")
    err_a = F.abs(F.col("pred_a") - F.col("actual_a"))
    err_b = F.abs(F.col("pred_b") - F.col("actual_b"))
    stats = (
        paired.rollup("target_week")
        .agg(
            F.count(F.lit(1)).alias("rows"),
            F.avg(err_a).alias("mae_a"),
            F.sqrt(F.avg(err_a * err_a)).alias("rmse_a"),
            F.avg(err_b).alias("mae_b"),
            F.sqrt(F.avg(err_b * err_b)).alias("rmse_b"),
            F.grouping("target_week").alias("is_overall"),
        )
        .collect()
    )
    (retailer,) = retailers
    (model,) = facts_a["methods"]
    (run_a,) = facts_a["run_ids"]
    (run_b,) = facts_b["run_ids"]
    weekly = sorted((r for r in stats if not r["is_overall"]), key=lambda r: r["target_week"])
    overall = next(r for r in stats if r["is_overall"])
    head = (retailer, model, run_a, run_b, FEATURE_SET_A, FEATURE_SET_B)

    def values(r) -> tuple:
        return (r["rows"], r["mae_a"], r["rmse_a"], r["mae_b"], r["rmse_b"], r["mae_b"] - r["mae_a"])

    out_rows = [head + (r["target_week"].isoformat(),) + values(r) + (None, None) for r in weekly]
    better = sum(1 for r in weekly if r["mae_b"] - r["mae_a"] < 0)
    out_rows.append(head + ("overall",) + values(overall) + (len(weekly), better))
    return lags_only.sparkSession.createDataFrame(out_rows, ABLATION_SCHEMA)


def _cell(value: object) -> str:
    if value is None:
        return ""
    if isinstance(value, bool):
        return "true" if value else "false"
    if isinstance(value, (date, datetime)):
        return value.isoformat()
    return str(value)


def write_csv(df: DataFrame, path: Path) -> None:
    """Write df to one CSV file with a header row, ISO dates and rows sorted by every
    column in order, so repeated runs give identical bytes. Collects the frame to the
    driver, so use it for result tables only."""
    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    rows = df.orderBy(*df.columns).collect()
    with path.open("w", encoding="utf-8", newline="") as handle:
        writer = csv.writer(handle, lineterminator="\n")
        writer.writerow(df.columns)
        for row in rows:
            writer.writerow([_cell(value) for value in row])


def _pyplot():
    import matplotlib

    matplotlib.use("Agg")
    import matplotlib.pyplot as plt

    return plt


def _label(row: dict, columns: Iterable[str]) -> str:
    return row["config_id"] if "config_id" in columns and row["config_id"] else row["method"]


def _plot_model_comparison(metrics: DataFrame, path: Path) -> None:
    columns = metrics.columns
    rows = [r.asDict() for r in metrics.filter(F.col("split").isin("validation", "test")).collect()]
    retailers = sorted({r["retailer"] for r in rows})
    if not retailers:
        raise ValueError("metrics has no validation or test rows to plot")
    plt = _pyplot()
    fig, axes = plt.subplots(
        1, len(retailers), figsize=(max(6.0, 1.6 * 6) * len(retailers), 5.5), squeeze=False
    )
    colors = {"validation": "#4C78A8", "test": "#F58518"}
    for ax, retailer in zip(axes[0], retailers):
        mae: dict[tuple[str, str], float] = {}
        for r in rows:
            if r["retailer"] == retailer and r["mae"] is not None:
                mae[(_label(r, columns), r["split"])] = r["mae"]
        configs = sorted(
            {label for label, _ in mae},
            key=lambda c: (mae.get((c, "validation"), float("inf")), c),
        )
        width = 0.38
        for offset, split in ((-width / 2, "validation"), (width / 2, "test")):
            for i, config in enumerate(configs):
                value = mae.get((config, split))
                if value is None:
                    continue
                ax.bar(i + offset, value, width, color=colors[split])
                ax.text(i + offset, value, f"{value:.2f}", ha="center", va="bottom", fontsize=7)
        handles = [plt.Rectangle((0, 0), 1, 1, color=colors[s]) for s in ("validation", "test")]
        ax.legend(handles, ["validation", "test"], title="split")
        ax.set_xticks(range(len(configs)))
        ax.set_xticklabels(configs, rotation=30, ha="right")
        ax.set_ylabel("MAE (units per store-item week)")
        ax.set_title(f"{retailer}: one-week-ahead MAE by candidate")
    fig.suptitle("Model comparison: validation versus held-out test MAE (lower is better)")
    fig.tight_layout()
    fig.savefig(path, dpi=150)
    plt.close(fig)


def _pick_examples(scored: DataFrame) -> DataFrame:
    """One store-item per retailer: most matched rows, then highest mean actual, then ids."""
    usable = scored.filter(F.col("split").isin("validation", "test") & F.col("matched"))
    ranking = Window.partitionBy("retailer").orderBy(
        F.col("matched_rows").desc(),
        F.col("mean_actual").desc(),
        F.col("store_id").asc(),
        F.col("item_id").asc(),
    )
    return (
        usable.groupBy("retailer", "store_id", "item_id")
        .agg(F.count(F.lit(1)).alias("matched_rows"), F.avg("actual_units").alias("mean_actual"))
        .withColumn("rank", F.row_number().over(ranking))
        .filter(F.col("rank") == 1)
        .select("retailer", "store_id", "item_id")
    )


def _plot_forecast_examples(scored: DataFrame, path: Path) -> None:
    columns = scored.columns
    chosen = _pick_examples(scored)
    label_col = "config_id" if "config_id" in columns else "method"
    selected = (
        scored.filter(F.col("split").isin("validation", "test") & F.col("matched"))
        .join(F.broadcast(chosen), ["retailer", "store_id", "item_id"], "inner")
        .select(
            "retailer",
            "store_id",
            "item_id",
            "split",
            "target_week",
            "method",
            "run_id",
            F.col(label_col).alias("label"),
            "predicted_units",
            "actual_units",
        )
        .collect()
    )
    retailers = sorted({r["retailer"] for r in selected})
    if not retailers:
        raise ValueError("scored has no matched validation or test rows to plot")
    plt = _pyplot()
    fig, axes = plt.subplots(len(retailers), 1, figsize=(12.5, 4.6 * len(retailers)), squeeze=False)
    for ax, retailer in zip(axes[:, 0], retailers):
        rows = sorted(
            (r for r in selected if r["retailer"] == retailer),
            key=lambda r: (r["target_week"], r["label"], r["run_id"]),
        )
        store, item = rows[0]["store_id"], rows[0]["item_id"]
        actual = {r["target_week"]: r["actual_units"] for r in rows}
        weeks = sorted(actual)
        ax.plot(weeks, [actual[w] for w in weeks], color="black", marker="o", markersize=3, linewidth=1.6, label="actual")
        test_weeks = sorted({r["target_week"] for r in rows if r["split"] == "test"})
        test_labels = sorted({r["label"] for r in rows if r["split"] == "test"})
        for label in test_labels:
            series = {r["target_week"]: r["predicted_units"] for r in rows if r["label"] == label}
            ordered = sorted(series)
            ax.plot(ordered, [series[w] for w in ordered], marker="s", markersize=3, linewidth=1.1, label=label)
        if test_weeks:
            half_week = timedelta(days=3.5)
            ax.axvspan(test_weeks[0] - half_week, test_weeks[-1] + half_week, color="grey", alpha=0.18)
            ax.text(
                test_weeks[0], 1.0, " test period", transform=ax.get_xaxis_transform(),
                va="top", ha="left", fontsize=9,
            )
            ax.text(
                weeks[0], 1.0, " validation period", transform=ax.get_xaxis_transform(),
                va="top", ha="left", fontsize=9,
            )
        ax.set_title(f"{retailer}: store {store}, item {item}")
        ax.set_xlabel("target week (Monday)")
        ax.set_ylabel("weekly units")
        ax.legend(loc="upper left", bbox_to_anchor=(1.01, 1.0), fontsize=8)
        for tick in ax.get_xticklabels():
            tick.set_rotation(30)
            tick.set_ha("right")
    fig.suptitle("Example one-week-ahead forecasts, validation and test weeks")
    fig.tight_layout()
    fig.savefig(path, dpi=150)
    plt.close(fig)


def write_evaluation(
    metrics: DataFrame,
    ablation: DataFrame,
    scored: DataFrame,
    results_dir: Path,
) -> None:
    """Write metrics.csv, ablation.csv and the forecast-example and model-comparison
    figures with labeled splits.

    Writes results_dir/metrics.csv and ablation.csv (every column of the frames given,
    including config_id when present) and results_dir/figures/model_comparison.png (grouped
    validation and test MAE bars per candidate, one panel per retailer) and
    forecast_examples.png (one deterministically chosen store-item per retailer, actuals and
    the predictions of every candidate scored in the test split, test weeks shaded).
    scored is match_actuals output with split (and optionally config_id) for the validation
    and test weeks. matplotlib is imported here, not at module load.
    """
    results_dir = Path(results_dir)
    write_csv(metrics, results_dir / "metrics.csv")
    write_csv(ablation, results_dir / "ablation.csv")
    figures = results_dir / "figures"
    figures.mkdir(parents=True, exist_ok=True)
    _plot_model_comparison(metrics, figures / "model_comparison.png")
    _plot_forecast_examples(scored, figures / "forecast_examples.png")

"""Run Sai's unchanged experiment and retain its scored rows for planner verification."""
import argparse
from functools import reduce
from pathlib import Path

from pyspark.sql import DataFrame, SparkSession, functions as F
from modeling.run_experiment import _run_retailer, load_config
from modeling.evaluate import write_csv, write_evaluation
from app.replenishment import compare_policies, simulate_inventory


def train(spark, retailer, run_id, root):
    """Persist a retailer's evaluated forecasts before releasing its training caches."""
    retained = []
    try:
        result = _run_retailer(spark, retailer, load_config(Path("config/experiment.json")),
                               Path("data"), Path("models"), run_id, retained)
        for name in ("metrics", "ablation", "eligibility", "scored"):
            result[name].write.mode("errorifexists").parquet(str(root / retailer / name))
        print(result["summary"], flush=True)
    finally:
        for frame in retained:
            frame.unpersist()


def finish(spark, run_id, root):
    """Combine both full-data experiments and compare the matched test-week policies."""
    retailers = ("walmart", "favorita")
    def read(name):
        return reduce(DataFrame.unionByName, [spark.read.parquet(str(root / r / name)) for r in retailers])
    observed = read("scored")
    output = Path("results")
    write_evaluation(read("metrics"), read("ablation"), observed, output)
    write_csv(read("eligibility"), output / "eligibility.csv")
    rows = observed.filter(F.col("split") == "test")
    if rows.filter(~F.col("matched")).take(1):
        raise ValueError("Unmatched held-out actuals")
    winner = rows.filter(F.col("run_id") == F.concat_ws("-", F.lit(run_id), F.col("retailer")))
    baseline = rows.filter(F.col("method") == "four_week_average")
    actuals = winner.select("retailer", "store_id", "item_id",
                            F.col("target_week").alias("week_start"), F.col("actual_units").alias("weekly_units"))
    config = load_config(Path("config/inventory.json"))
    sims = [simulate_inventory(actuals, data, config).cache() for data in (baseline, winner)]
    try:
        comparison = compare_policies(*sims).withColumn("data_scope", F.lit("full eligible held-out weeks"))
        write_csv(comparison, output / "inventory_comparison.csv")
    finally:
        for sim in sims:
            sim.unpersist()


def verify_publication(spark, run_id, root):
    """Replay a historical publication per retailer and compare the planner with held-out scores."""
    import csv
    from datetime import date
    from math import isclose
    import os
    import psycopg
    from app.weekly_job import publish_week
    from app.dashboard import load_planner_view
    from app.load_forecasts import upsert_history

    checks = []
    with psycopg.connect(host=os.environ["PGHOST"], user=os.environ["POSTGRES_USER"],
                         dbname=os.environ["POSTGRES_DB"], password=os.environ["POSTGRES_PASSWORD"]) as db:
        for retailer, store, monday in [("walmart", "CA_1", "2016-05-16"), ("favorita", "1", "2017-08-07")]:
            target = date.fromisoformat(monday)
            release = f"{run_id}-{retailer}"
            scored = spark.read.parquet(str(root / retailer / "scored"))
            row = (scored.filter((F.col("run_id") == release) & (F.col("split") == "test") &
                                 (F.col("store_id") == store) & (F.col("target_week") == target))
                   .orderBy("item_id").first())
            if row is None:
                raise ValueError(f"No matched example for {retailer}/{store}/{monday}")
            history = (spark.read.parquet(f"data/weekly/{retailer}")
                       .filter((F.col("store_id") == store) & (F.col("item_id") == row.item_id)))
            upsert_history(db, (r.asDict() for r in history.toLocalIterator()))
            args = (db, spark, retailer, target, release, Path("data"), Path("models"))
            publish_week(*args)
            if publish_week(*args) != 0:
                raise ValueError("Repeat publication inserted additional rows")
            key = dict(retailer=retailer, store_id=store, item_id=row.item_id, target_week=target,
                       method=row.method, run_id=f"{retailer}-{release}-{target}")
            view = load_planner_view(db, key)
            shown = float(view["forecast"]["predicted_units"])
            if not view["history"] or not isclose(shown, row.predicted_units, rel_tol=1e-9, abs_tol=1e-8):
                raise ValueError(f"Planner handoff mismatch for {key}")
            checks.append(dict(**key, experiment_prediction=row.predicted_units, planner_prediction=shown,
                               actual_units=row.actual_units, prior_weeks_shown=len(view["history"])))
    with Path("results/planner_verification.csv").open("w", newline="") as out:
        writer = csv.DictWriter(out, checks[0].keys())
        writer.writeheader()
        writer.writerows(checks)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("step", choices=["walmart", "favorita", "finish", "verify"])
    parser.add_argument("run_id")
    args = parser.parse_args()
    if not args.run_id or Path(args.run_id).name != args.run_id or args.run_id in {".", ".."}:
        parser.error("run_id must be one directory name")
    root = Path("data/predictions") / args.run_id
    spark = SparkSession.builder.appName("retail-planner-handoff").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    try:
        if args.step == "finish":
            finish(spark, args.run_id, root)
        elif args.step == "verify":
            verify_publication(spark, args.run_id, root)
        else:
            train(spark, args.step, args.run_id, root)
    finally:
        spark.stop()

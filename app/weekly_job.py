"""Publish a frozen retailer model's next-week scores to PostgreSQL."""
from __future__ import annotations

import argparse
from datetime import date, datetime, timedelta, timezone
import logging
import os
from pathlib import Path
import time

from app.load_forecasts import upsert_forecasts


def publish_week(db, spark, retailer, target_week, release, data_root, model_root):
    """Score once per retailer, target Monday and immutable model release."""
    from pyspark.sql import functions as F
    from modeling.score_week import score_week

    if target_week.weekday() != 0 or Path(release).name != release or release in {"", ".", ".."}:
        raise ValueError("Expected a Monday and a model release directory name")
    cutoff = target_week - timedelta(days=1)
    run = f"{retailer}-{release}-{target_week}"
    with db.transaction():
        db.execute("SELECT pg_advisory_xact_lock(hashtextextended(%s, 0))", (run,))
        if db.execute("SELECT 1 FROM weekly_publications WHERE run_id=%s", (run,)).fetchone():
            return 0
        features = spark.read.parquet(str(data_root / "features" / retailer)).filter(
            (F.col("retailer") == retailer) & (F.col("week_start") == F.lit(target_week))
            & (F.col("forecast_origin") == F.lit(cutoff))).drop("weekly_units", "units_known", "eligible")
        predictions = score_week(features, model_root / retailer / release, target_week=target_week,
                                 forecast_origin=cutoff, run_id=run)
        def rows():
            for row in predictions.toLocalIterator():
                record = row.asDict()
                if (record["retailer"], record["target_week"], record["forecast_origin"], record["run_id"]) != (
                        retailer, target_week, cutoff, run):
                    raise ValueError("Scorer returned an unexpected retailer, week, cutoff or run")
                yield record
        count = upsert_forecasts(db, rows())
        if not count:
            raise ValueError(f"No predictions for {run}")
        unique = db.execute("SELECT count(DISTINCT (store_id,item_id)) FROM forecasts WHERE run_id=%s",
                            (run,)).fetchone()[0]
        if unique != count:
            raise ValueError(f"Expected one prediction per item and store in {run}")
        db.execute("INSERT INTO weekly_publications (run_id, forecast_count) VALUES (%s,%s)", (run,count))
        return count


def main():
    import psycopg
    from pyspark.sql import SparkSession
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--once", action="store_true")
    parser.add_argument("--week", type=date.fromisoformat, help="Explicit target Monday for a one-off run")
    args = parser.parse_args()
    if args.week and not args.once:
        parser.error("--week requires --once")
    spark = SparkSession.builder.master("local[2]").appName("weekly-planner").getOrCreate()
    try:
        while True:
            today = datetime.now(timezone.utc).date()
            target = args.week or today - timedelta(days=today.weekday())
            for retailer in ("walmart", "favorita"):
                try:
                    with psycopg.connect(host=os.environ["PGHOST"], user=os.environ["POSTGRES_USER"],
                                         dbname=os.environ["POSTGRES_DB"], password=os.environ["POSTGRES_PASSWORD"]) as db:
                        count = publish_week(db, spark, retailer, target, os.environ[retailer.upper()+"_RELEASE"],
                                             Path("data"), Path("models"))
                        print(f"{retailer} {target}: {count} new forecasts", flush=True)
                except Exception:
                    if args.once:
                        raise
                    logging.exception("Publication failed for %s %s; retry in one hour", retailer, target)
            if args.once:
                break
            time.sleep(3600)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()

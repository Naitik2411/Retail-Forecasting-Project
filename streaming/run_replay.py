"""Publish and consume the same held-out store-week twice; audit both runs."""
from __future__ import annotations

import argparse
import csv
import re
import sys
from datetime import date, timedelta
from decimal import localcontext
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from prepare import favorita_daily, walmart_daily
from streaming.replay_sales import build_events, publish_events
from streaming.aggregate_sales import read_sales_events, start_weekly_replay, weekly_totals, compare_replay_totals


def main() -> None:
    from pyspark.sql import SparkSession, functions as F
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("retailer", choices=["walmart", "favorita"])
    parser.add_argument("store_id")
    parser.add_argument("week_start", type=date.fromisoformat)
    parser.add_argument("--data-dir", type=Path, default=Path("data"))
    parser.add_argument("--bootstrap", default="kafka:9092")
    parser.add_argument("--topic", default="sales.daily")
    parser.add_argument("--output", type=Path, default=Path("results/replay_check.csv"))
    args = parser.parse_args()
    if args.week_start.weekday() != 0 or not re.fullmatch(r"[A-Za-z0-9_-]+", args.store_id):
        parser.error("Use a Monday date and an alphanumeric store ID")
    base = args.data_dir / "replay" / args.retailer / args.store_id / args.week_start.isoformat()
    if base.exists():
        raise FileExistsError(f"Replay output exists: {base}. Archive it before a new demo.")
    spark = SparkSession.builder.appName("retail-replay-demo").getOrCreate()
    try:
        spark.conf.set("spark.sql.ansi.enabled", True)
        batch = spark.read.parquet(str(args.data_dir / "weekly" / args.retailer))
        max_week = batch.agg(F.max("week_start")).first()[0]
        if max_week is None or not max_week - timedelta(weeks=11) <= args.week_start <= max_week:
            raise ValueError("Select a week in the final 12 observed calendar weeks; coordinate cutoff with Sai")
        expected = batch.filter((F.col("retailer") == args.retailer) &
                                (F.col("store_id") == args.store_id) &
                                (F.col("week_start") == args.week_start))
        expected_keys = expected.count()
        if expected_keys == 0:
            raise ValueError("No observed batch rows for the selected store-week")
        read = walmart_daily if args.retailer == "walmart" else favorita_daily
        daily = read(spark, args.data_dir / "raw" / args.retailer)
        events = build_events(daily, retailer=args.retailer, store_id=args.store_id,
                              week_start=args.week_start).persist()
        expected_events = events.count()
        if expected_events == 0:
            raise ValueError("Empty replay scope")
        base.mkdir(parents=True)
        checkpoints = base / "checkpoint"
        unique_events = base / "events"
        reports = []
        all_pass = True
        for attempt in (1, 2):
            sent = publish_events(events, args.bootstrap, args.topic)
            source = read_sales_events(spark, args.bootstrap, args.topic)
            scope = source.filter((F.col("retailer") == args.retailer) &
                                  (F.col("store_id") == args.store_id) &
                                  F.col("business_date").between(args.week_start, args.week_start + timedelta(days=6)))
            query = start_weekly_replay(scope, checkpoints, unique_events)
            query.awaitTermination()
            persisted = spark.read.parquet(str(unique_events))
            count = persisted.count()
            totals = weekly_totals(persisted)
            totals.write.mode("errorifexists").parquet(str(base / f"weekly_attempt_{attempt}"))
            comparison = compare_replay_totals(totals, expected)
            stats = comparison.agg(F.count("*").alias("keys"),
                                   F.sum(F.when(F.col("match"), 0).otherwise(1)).alias("mismatches"),
                                   F.sum("replayed_units").alias("replayed_units"),
                                   F.sum("batch_units").alias("batch_units")).first()
            passed = sent == expected_events and count == expected_events and stats["keys"] == expected_keys and stats["mismatches"] == 0
            all_pass &= passed
            comparison.write.mode("errorifexists").parquet(str(base / f"comparison_attempt_{attempt}"))
            with localcontext() as context:
                context.prec = 39
                batch_units, replayed_units = stats.batch_units, stats.replayed_units
                difference = replayed_units - batch_units if batch_units is not None and replayed_units is not None else None
            report = dict(retailer=args.retailer, store_id=args.store_id, week_start=args.week_start,
                          attempt=attempt, published=sent, expected_events=expected_events,
                          unique_events=count, expected_keys=expected_keys, **stats.asDict(),
                          difference=difference, passed=passed)
            reports.append(report)
            print(report, flush=True)
        args.output.parent.mkdir(parents=True, exist_ok=True)
        tmp = args.output.with_suffix(".tmp")
        with tmp.open("w", newline="", encoding="utf-8") as stream:
            writer = csv.DictWriter(stream, fieldnames=list(reports[0]))
            writer.writeheader()
            writer.writerows(reports)
        tmp.replace(args.output)
        if not all_pass:
            raise SystemExit("Replay reconciliation failed; see CSV and per-key comparisons")
    finally:
        spark.stop()


if __name__ == "__main__":
    main()

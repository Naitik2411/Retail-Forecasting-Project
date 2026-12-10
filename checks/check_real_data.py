"""Audit real weekly Parquet and independently reconcile selected raw weeks."""
from __future__ import annotations

import argparse
import csv as csv_module
import sys
from datetime import date, timedelta
from pathlib import Path
from typing import Sequence, TYPE_CHECKING

if TYPE_CHECKING:
    from pyspark.sql import DataFrame

KEYS = ["retailer", "store_id", "item_id", "week_start"]


def audit_weekly_keys(weekly: DataFrame) -> DataFrame:
    from pyspark.sql import functions as F
    invalid = F.col("week_start").isNull() | (F.dayofweek("week_start") != 2)
    null_key = F.lit(False)
    for key in KEYS:
        null_key = null_key | F.col(key).isNull()
    summary = weekly.groupBy("retailer").agg(
        F.count("*").alias("weekly_rows"), F.countDistinct("store_id").alias("stores"),
        F.countDistinct("item_id").alias("items"),
        F.countDistinct("week_start").alias("weeks"),
        F.min("week_start").alias("min_week_start"), F.max("week_start").alias("max_week_start"),
        F.sum(F.when(invalid, 1).otherwise(0)).alias("invalid_week_starts"),
        F.sum(F.when(null_key, 1).otherwise(0)).alias("null_keys"),
        F.sum(F.when(F.col("weekly_units").isNull(), 1).otherwise(0)).alias("null_quantities"),
        F.sum(F.when(F.col("weekly_units") == 0, 1).otherwise(0)).alias("zero_weeks"),
        F.sum(F.when(F.col("weekly_units") < 0, 1).otherwise(0)).alias("negative_weeks"),
        F.sum(F.when(F.col("weekly_units") != F.floor("weekly_units"), 1).otherwise(0)).alias("fractional_weeks"))
    dup = (weekly.groupBy(*KEYS).count().filter(F.col("count") > 1).groupBy("retailer")
           .agg(F.sum(F.col("count") - 1).alias("duplicate_keys")))
    return summary.join(dup, "retailer", "left").fillna({"duplicate_keys": 0})


def compare_weekly_keys(daily: DataFrame, weekly: DataFrame, retailer: str,
                        first_week: date, last_week: date) -> DataFrame:
    """Count missing and unexpected store-item weeks across the entire retained horizon."""
    from pyspark.sql import functions as F
    expected = (daily.withColumn("week_start", F.date_trunc("week", "date").cast("date"))
                .filter(F.col("week_start").between(first_week, last_week))
                .withColumn("retailer", F.lit(retailer)).select(*KEYS).distinct()
                .withColumn("in_raw", F.lit(True)))
    actual = weekly.select(*KEYS).distinct().withColumn("in_batch", F.lit(True))
    return expected.join(actual, KEYS, "full").agg(
        F.count_if(F.col("in_batch").isNull()).alias("missing_keys"),
        F.count_if(F.col("in_raw").isNull()).alias("unexpected_keys"))


def reconcile_week(daily: DataFrame, weekly: DataFrame, *, retailer: str,
                   store_id: str, item_id: str, week_start: date) -> DataFrame:
    from pyspark.sql import functions as F
    if week_start.weekday() != 0:
        raise ValueError("week_start must be Monday")
    raw = (daily.filter((F.col("store_id") == store_id) & (F.col("item_id") == item_id))
           .withColumn("date", F.to_date("date"))
           .filter(F.col("date").between(week_start, week_start + timedelta(days=6)))
           .agg(F.count("*").alias("raw_rows"),
                F.sum(F.col("units").cast("decimal(24,6)")).alias("raw_units")))
    batch = (weekly.filter((F.col("retailer") == retailer) & (F.col("store_id") == store_id) &
                           (F.col("item_id") == item_id) & (F.col("week_start") == week_start))
             .agg(F.count("*").alias("batch_rows"), F.sum("weekly_units").alias("batch_units")))
    difference = F.col("raw_units").cast("decimal(37,6)") - F.col("batch_units").cast("decimal(37,6)")
    return (raw.crossJoin(batch).withColumn("difference", difference)
            .withColumn("match", (F.col("raw_rows") > 0) & (F.col("batch_rows") == 1) &
                        F.coalesce(F.col("raw_units") == F.col("batch_units"), F.lit(False)))
            .select(F.lit(retailer).alias("retailer"), F.lit(store_id).alias("store_id"),
                    F.lit(item_id).alias("item_id"), F.lit(week_start).alias("week_start"), "*"))


def write_quality_report(checks: Sequence[DataFrame], destination: Path) -> None:
    """Collect only bounded summary rows, never entire raw or weekly datasets."""
    if not checks:
        raise ValueError("No checks")
    records = []
    for check in checks:
        rows = check.take(1001)
        if len(rows) > 1000:
            raise ValueError("Quality report expects summary tables only")
        records.extend(r.asDict() for r in rows)
    if not records:
        raise ValueError("No quality results")
    columns = list(dict.fromkeys(key for row in records for key in row))
    destination.parent.mkdir(parents=True, exist_ok=True)
    tmp = destination.with_suffix(".tmp")
    with tmp.open("w", newline="", encoding="utf-8") as out:
        writer = csv_module.DictWriter(out, fieldnames=columns)
        writer.writeheader()
        writer.writerows(records)
    tmp.replace(destination)


def main() -> None:
    sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
    from prepare import walmart_daily, favorita_daily
    from pyspark.sql import SparkSession, functions as F
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--data-dir", type=Path, default=Path("data"))
    parser.add_argument("--output", type=Path, default=Path("results/data_quality.csv"))
    parser.add_argument("--retailer", choices=["walmart", "favorita", "both"], default="both")
    args = parser.parse_args()
    spark = SparkSession.builder.appName("real-data-audit").getOrCreate()
    try:
        spark.conf.set("spark.sql.ansi.enabled", True)
        reports = []
        failed = False
        for retailer in (["walmart", "favorita"] if args.retailer == "both" else [args.retailer]):
            read = walmart_daily if retailer == "walmart" else favorita_daily
            # Reuse the source rows for key and sample checks after measuring
            # raw bounds. Spark spills cache partitions to disk when needed.
            daily = read(spark, args.data_dir / "raw" / retailer).persist()
            weekly = spark.read.parquet(str(args.data_dir / "weekly" / retailer))
            bounds = daily.agg(F.min(F.to_date("date")).alias("raw_min_date"),
                               F.max(F.to_date("date")).alias("raw_max_date"),
                               F.count("*").alias("raw_daily_rows"),
                               F.sum(F.when(F.col("units").cast("decimal(24,6)") < 0, 1).otherwise(0)).alias("raw_negative_rows"),
                               F.sum(F.when(F.col("units").cast("decimal(24,6)") != F.floor(F.col("units").cast("decimal(24,6)")), 1).otherwise(0)).alias("raw_fractional_rows")).first()
            if bounds.raw_min_date is None:
                raise ValueError(f"{retailer}: empty input")
            lo = bounds.raw_min_date + timedelta(days=(-bounds.raw_min_date.weekday()) % 7)
            hi = bounds.raw_max_date - timedelta(days=(bounds.raw_max_date.weekday() + 1) % 7)
            hi -= timedelta(days=6)
            summary = audit_weekly_keys(weekly).withColumn("check", F.lit("weekly_keys"))
            for key, value in bounds.asDict().items():
                summary = summary.withColumn(key, F.lit(value))
            boundary_weeks = weekly.filter(~F.col("week_start").between(lo, hi)).select("week_start").distinct().count()
            summary = summary.withColumn("partial_boundary_weeks", F.lit(boundary_weeks))
            summary = summary.crossJoin(compare_weekly_keys(daily, weekly, retailer, lo, hi))
            rows = summary.collect()
            if len(rows) != 1 or rows[0].retailer != retailer:
                raise ValueError(f"{retailer}: unexpected or empty weekly population")
            row = rows[0]
            print(f"{retailer}: {row.min_week_start} to {row.max_week_start}, {row.weekly_rows} rows")
            failed |= any(row[k] != 0 for k in ["duplicate_keys", "null_keys", "null_quantities", "invalid_week_starts", "partial_boundary_weeks", "missing_keys", "unexpected_keys"])
            reports.append(spark.createDataFrame(rows, summary.schema))
            # Select deterministic keys from the observed batch, one first and one
            # last complete week, plus a zero or negative example if available.
            first = weekly.orderBy("week_start", "store_id", "item_id").first()
            last = weekly.orderBy(F.desc("week_start"), "store_id", "item_id").first()
            special = weekly.filter(F.col("weekly_units") <= 0).orderBy("week_start", "store_id", "item_id").first()
            seen = set()
            for item in (first, last, special):
                if item is None:
                    continue
                key = (item.store_id, item.item_id, item.week_start)
                if key in seen:
                    continue
                seen.add(key)
                check = reconcile_week(daily, weekly, retailer=retailer, store_id=key[0],
                                       item_id=key[1], week_start=key[2]).withColumn("check", F.lit("sample_reconciliation"))
                record = check.first()
                failed |= not bool(record.match)
                reports.append(spark.createDataFrame([record], check.schema))
            daily.unpersist()
        write_quality_report(reports, args.output)
        if failed:
            raise SystemExit("Data audit failed; inspect the generated report")
        print(f"Audit passed for selected scope: {args.output}")
    finally:
        spark.stop()


if __name__ == "__main__":
    main()

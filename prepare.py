# Owner: Pradyumna. Maintain CSV-to-Parquet weekly preparation and its validation rules.
"""Aggregate competition CSVs to observed store-item weeks with PySpark."""
import argparse
import re
from pathlib import Path

from pyspark.sql import DataFrame, SparkSession, functions as F


def csv(spark: SparkSession, path: Path) -> DataFrame:
    """Read a headered competition CSV as string columns using Spark's fail-fast mode."""
    return spark.read.options(header=True, mode="FAILFAST").csv(str(path))


def walmart_daily(spark: SparkSession, folder: Path) -> DataFrame:
    """Map M5 day columns to unique calendar dates and return daily store-item units."""
    sales = csv(spark, folder / "sales_train_evaluation.csv")
    days = [name for name in sales.columns if re.fullmatch(r"d_\d+", name)]
    if not days:
        raise ValueError("Expected daily sales columns such as d_1")
    # Read dates from the competition calendar, never infer them from column order.
    calendar = csv(spark, folder / "calendar.csv").select("d", "date")
    mapping = calendar.filter(F.col("d").isin(days))
    dates = mapping.collect()
    if (len(dates) != len(days) or {r.d for r in dates} != set(days)
            or None in {r.date for r in dates} or len({r.date for r in dates}) != len(days)):
        raise ValueError("Expected one distinct calendar date per sales day")
    long_sales = sales.unpivot(["store_id", "item_id"], days, "d", "units")
    return long_sales.join(F.broadcast(mapping), "d").select("store_id", "item_id", "date", "units")


def favorita_daily(spark: SparkSession, folder: Path) -> DataFrame:
    """Select store, item, date and signed quantity from Favorita's item-level train.csv."""
    return csv(spark, folder / "train.csv").select(
        F.col("store_nbr").alias("store_id"), F.col("item_nbr").alias("item_id"),
        "date", F.col("unit_sales").alias("units")
    )


def weekly_sales(daily: DataFrame, retailer: str) -> DataFrame:
    """Sum observed store-item sales in Monday–Sunday weeks within the input date bounds.

    Reject an empty dataset or null required fields and preserve decimal units.
    """
    records = daily.withColumn("date", F.to_date("date")).withColumn(
        "units", F.col("units").cast("decimal(24,6)")
    )
    # A missing/invalid sale must not silently disappear from a sum.
    invalid = "date IS NULL OR units IS NULL OR store_id IS NULL OR item_id IS NULL"
    bounds = records.agg(F.min("date"), F.max("date"), F.count_if(F.expr(invalid))).first()
    first, last, invalid_count = bounds
    if first is None or invalid_count:
        raise ValueError(f"{retailer}: empty input or invalid required values ({invalid_count})")
    dated = records.withColumn("week_start", F.date_trunc("week", "date").cast("date"))
    complete = dated.filter(
        (F.col("week_start") >= F.lit(first)) & (F.date_add("week_start", 6) <= F.lit(last))
    )
    return complete.groupBy("store_id", "item_id", "week_start").agg(
        F.sum("units").alias("weekly_units")
    ).select(F.lit(retailer).alias("retailer"), "store_id", "item_id", "week_start", "weekly_units")


def main() -> None:
    """Read CLI arguments, write one retailer's weekly Parquet and close the Spark session."""
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("retailer", choices=["walmart", "favorita"])
    parser.add_argument("source", type=Path, help="Directory containing extracted CSVs")
    parser.add_argument("output", help="New Parquet directory")
    args = parser.parse_args()
    spark = SparkSession.builder.appName("weekly-retail-sales").getOrCreate()
    try:
        spark.conf.set("spark.sql.ansi.enabled", True)
        read = walmart_daily if args.retailer == "walmart" else favorita_daily
        weekly_sales(read(spark, args.source), args.retailer).write.mode("errorifexists").parquet(args.output)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()

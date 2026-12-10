"""Store-day reporting evidence and causal weekly item activity (Pradyumna)."""
from __future__ import annotations

import argparse
import sys
from pathlib import Path
from typing import Optional, TYPE_CHECKING

if TYPE_CHECKING:
    from pyspark.sql import DataFrame


def build_store_days(daily: DataFrame, calendar: DataFrame, retailer: str,
                     transactions: Optional[DataFrame] = None) -> DataFrame:
    """Covered means observable reporting, not proof the store was open.

    M5: explicit rows (including zeros). Favorita: any recorded item row or
    positive transaction count. No evidence is unknown (covered=False).
    """
    from pyspark.sql import functions as F
    if retailer not in {"walmart", "favorita"}:
        raise ValueError(retailer)
    rows = daily.select(F.col("store_id").cast("string").alias("store_id"),
                        F.to_date("date").alias("date"))
    evidence = rows.dropna().distinct()
    stores = evidence.select("store_id").distinct()
    if transactions is not None:
        if retailer != "favorita":
            raise ValueError("Transactions evidence is Favorita-specific")
        store_col = "store_nbr" if "store_nbr" in transactions.columns else "store_id"
        tx = transactions.select(F.col(store_col).cast("string").alias("store_id"),
                                 F.to_date("date").alias("date"),
                                 F.col("transactions").cast("long").alias("transactions"))
        stores = stores.union(tx.select("store_id").dropna()).distinct()
        evidence = evidence.union(tx.filter(F.col("transactions") > 0)
                                  .select("store_id", "date").dropna()).distinct()
    bounds = rows.agg(F.min("date").alias("lo"), F.max("date").alias("hi"))
    # Limit to the observed sales horizon; generate missing calendar days even
    # if the provided calendar contains gaps. Reject an empty or incomplete calendar.
    provided = calendar.select(F.to_date("date").alias("date")).dropna().distinct()
    days = bounds.select(F.explode(F.sequence("lo", "hi")).alias("date"))
    if not days.take(1):
        raise ValueError("No daily sales dates")
    if days.join(provided, "date", "left_anti").take(1):
        raise ValueError("Calendar does not span all dates in the sales horizon")
    return (stores.crossJoin(days)
            .join(evidence.withColumn("covered", F.lit(True)), ["store_id", "date"], "left")
            .fillna({"covered": False})
            .select(F.lit(retailer).alias("retailer"), "store_id", "date", "covered"))


def build_store_weeks(store_days: DataFrame) -> DataFrame:
    """One row per retailer/store/complete week, including zero covered days."""
    from pyspark.sql import functions as F
    return (store_days.withColumn("week_start", F.date_trunc("week", "date").cast("date"))
            .groupBy("retailer", "store_id", "week_start")
            .agg(F.countDistinct("date").alias("calendar_days"),
                 F.countDistinct(F.when(F.col("covered"), F.col("date"))).alias("covered_days"))
            .filter(F.col("calendar_days") == 7)
            .select("retailer", "store_id", "week_start", F.col("covered_days").cast("int")))


def build_item_activity(daily: DataFrame, store_weeks: DataFrame, retailer: str) -> DataFrame:
    """Introduction proxy: prior positive sale for M5, prior recorded row for Favorita.

    Before introduction (or missing key), activity is False. A prior row does
    not prove continued availability; no future end-of-life date is inferred.
    """
    from pyspark.sql import functions as F
    if retailer == "walmart":
        daily = daily.filter(F.col("units").cast("decimal(24,6)") > 0)
    starts = (daily.select(F.col("store_id").cast("string").alias("store_id"),
                           F.col("item_id").cast("string").alias("item_id"),
                           F.to_date("date").alias("date"))
              .dropna().groupBy("store_id", "item_id")
              .agg(F.min("date").alias("first_seen"))
              .withColumn("first_week", F.date_trunc("week", "first_seen").cast("date")))
    weeks = store_weeks.filter(F.col("retailer") == retailer)
    limits = weeks.groupBy("store_id").agg(F.min("week_start").alias("lo"), F.max("week_start").alias("hi"))
    # Avoid a cross join across all stores/items/weeks. No rows before first
    # observed week; downstream must interpret absent flags as False.
    series = starts.join(limits, "store_id").withColumn("start", F.greatest("first_week", "lo"))
    return (series.filter(F.col("start") <= F.col("hi"))
            .withColumn("week_start", F.explode(F.sequence("start", "hi", F.expr("INTERVAL 7 DAYS"))))
            .join(weeks.select("store_id", "week_start"), ["store_id", "week_start"], "inner")
            .select(F.lit(retailer).alias("retailer"), "store_id", "item_id", "week_start",
                    (F.col("first_seen") < F.col("week_start")).alias("item_active")))


def _write_unique(frame: DataFrame, destination: Path, keys: list[str]) -> None:
    from pyspark.sql import functions as F
    if frame.filter(" OR ".join(f"{k} IS NULL" for k in keys)).take(1):
        raise ValueError(f"Null key in {destination}")
    if frame.groupBy(*keys).count().filter(F.col("count") != 1).take(1):
        raise ValueError(f"Duplicate key in {destination}")
    frame.write.mode("errorifexists").parquet(str(destination))


def write_store_days(store_days: DataFrame, destination: Path) -> None:
    _write_unique(store_days, destination, ["retailer", "store_id", "date"])


def main() -> None:
    sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
    from prepare import csv, favorita_daily, walmart_daily
    from pyspark.sql import SparkSession, functions as F
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("retailer", choices=["walmart", "favorita"])
    parser.add_argument("source", type=Path)
    parser.add_argument("--data-dir", type=Path, default=Path("data"))
    args = parser.parse_args()
    spark = SparkSession.builder.appName("store-coverage").getOrCreate()
    try:
        spark.conf.set("spark.sql.ansi.enabled", True)
        read = walmart_daily if args.retailer == "walmart" else favorita_daily
        daily = read(spark, args.source)
        # Coverage needs only reporting dates. Reuse this small relation across
        # calendar validation, bounds and coverage joins.
        reporting_days = daily.select("store_id", "date").distinct().persist()
        if args.retailer == "walmart":
            calendar = csv(spark, args.source / "calendar.csv")
            tx = None
        else:
            calendar = reporting_days.agg(F.min(F.to_date("date")).alias("lo"), F.max(F.to_date("date")).alias("hi")).select(F.explode(F.sequence("lo", "hi")).alias("date"))
            path = args.source / "transactions.csv"
            tx = csv(spark, path) if path.is_file() else None
        store_days = build_store_days(reporting_days, calendar, args.retailer, tx)
        write_store_days(store_days, args.data_dir / "store_days" / args.retailer)
        reporting_days.unpersist()
        persisted = spark.read.parquet(str(args.data_dir / "store_days" / args.retailer))
        weeks = build_store_weeks(persisted)
        _write_unique(weeks, args.data_dir / "store_weeks" / args.retailer,
                      ["retailer", "store_id", "week_start"])
        activity = build_item_activity(daily, weeks, args.retailer)
        # Uniqueness follows from groupBy(first_seen) and unique store-week keys.
        activity.write.mode("errorifexists").parquet(str(args.data_dir / "item_activity" / args.retailer))
        print(f"Coverage written for {args.retailer}")
    finally:
        spark.stop()


if __name__ == "__main__":
    main()

from __future__ import annotations

from decimal import Decimal, ROUND_CEILING
from typing import Mapping, TYPE_CHECKING

if TYPE_CHECKING:
    from pyspark.sql import DataFrame


def suggest_order(
    predicted_units: Decimal,
    on_hand: Decimal,
    incoming_receipts: Decimal,
    *,
    lead_time_days: int,
    review_period_days: int,
    order_increment: Decimal,
) -> Decimal:
    """Project stock at delivery and round the nonnegative order to the item increment;
    preserve raw forecasts for scoring."""
    if not 0 <= lead_time_days <= review_period_days:
        raise ValueError("Lead time must be within the planning period.")
    if order_increment <= 0:
        raise ValueError("Order increment must be positive.")
    if on_hand < 0 or incoming_receipts < 0:
        raise ValueError("Stock and incoming receipts must be nonnegative.")

    zero = Decimal(0)
    demand = max(predicted_units, zero)
    # Keep the numerator in unit-days until rounding to a pack. Dividing by
    # seven first can turn an exact one-pack need into 1.000...001 packs.
    stock_at_delivery = max(zero, 7 * (on_hand + incoming_receipts) - demand * lead_time_days)
    shortage = max(zero, demand * (review_period_days - lead_time_days) - stock_at_delivery)
    increments = (shortage / (7 * order_increment)).to_integral_value(rounding=ROUND_CEILING)
    return increments * order_increment



SERIES = ["retailer", "store_id", "item_id"]
WEEK = SERIES + ["target_week"]


def order_increment(config, retailer, item_id):
    """Override pack size by retailer:item when a product's ordering unit is known."""
    return Decimal(str(config["item_increments"].get(f"{retailer}:{item_id}", config["default_increment"])))


def simulate_series(group, config):
    """Carry stock between consecutive weeks; restart each observed segment after gaps."""
    from datetime import timedelta
    key, records = group
    retailer, store, item, method, run = key
    records = sorted(records, key=lambda r: r.target_week)
    lead = config["lead_time_days"]
    increment = order_increment(config, retailer, item)
    zero = Decimal(0)
    receipts = Decimal(str(config["incoming_receipts"]))
    for initial in config["initial_stocks"]:
        prior = None
        stock = Decimal(str(initial))
        for r in records:
            if r.weekly_units is None or r.predicted_units is None:
                raise ValueError(f"Missing actual or forecast for {key} {r.target_week}")
            if prior == r.target_week or r.target_week.weekday() != 0:
                raise ValueError(f"Duplicate or non-Monday target for {key} {r.target_week}")
            restart = prior is None or r.target_week != prior + timedelta(days=7)
            if restart:
                stock = Decimal(str(initial))
            actual = Decimal(str(r.weekly_units))
            prediction = Decimal(str(r.predicted_units))
            if not actual.is_finite() or not prediction.is_finite():
                raise ValueError("Actual and predicted units must be finite")
            order = suggest_order(prediction, stock, receipts, lead_time_days=lead,
                                  review_period_days=7, order_increment=increment)
            stock += receipts
            unmet = zero
            stock_sum = zero
            for day in range(7):
                if day == lead:
                    stock += order
                # Allocate the day's share; absorb decimal division residual on Sunday.
                daily = actual / 7 if day < 6 else actual - 6 * (actual / 7)
                unmet += max(zero, daily - stock)
                stock = max(zero, stock - daily)
                stock_sum += stock
            if lead == 7:
                stock += order
            yield (*key, r.target_week, float(initial), float(actual), float(order),
                   float(unmet), float(stock_sum / 7), restart)
            prior = r.target_week


def simulate_inventory(history: DataFrame, predictions: DataFrame, config: Mapping[str, object]) -> DataFrame:
    """Run one forecast policy on weekly observations for each stock scenario."""
    from pyspark.sql import functions as F
    if (config["review_period_days"] != 7 or not config["initial_stocks"]
            or len(set(config["initial_stocks"])) != len(config["initial_stocks"])
            or min(config["initial_stocks"]) < 0):
        raise ValueError("Expected a weekly policy and distinct nonnegative starting stocks")
    actual = history.select(*SERIES, F.col("week_start").alias("target_week"), "weekly_units")
    forecast = predictions.select(*WEEK, "method", "run_id", "predicted_units", "forecast_origin")
    invalid = (F.col("forecast_origin").isNull() | (F.col("forecast_origin") >= F.col("target_week")))
    if forecast.filter(invalid).take(1) or forecast.dropna(subset=WEEK + ["run_id", "method"]).count() != forecast.count():
        raise ValueError("Invalid forecast key or cutoff")
    # A comparison input represents one policy trajectory per retailer.
    if forecast.select("retailer", "method", "run_id").distinct().groupBy("retailer").count().filter("count > 1").take(1):
        raise ValueError("Supply one method and evaluation run per retailer per policy")
    joined = forecast.join(actual, WEEK, "left")
    keys = SERIES + ["method", "run_id"]
    grouped = joined.rdd.map(lambda r: (tuple(r[k] for k in keys), r)).groupByKey()
    schema = ("retailer string, store_id string, item_id string, method string, run_id string, "
              "target_week date, initial_stock double, actual_units double, ordered_units double, "
              "unmet_units double, mean_daily_stock double, segment_start boolean")
    return history.sparkSession.createDataFrame(grouped.flatMap(lambda g: simulate_series(g, config)), schema)


def compare_policies(baseline: DataFrame, winner: DataFrame) -> DataFrame:
    """Summarize each policy only when every scenario, actual and forecast week matches."""
    from pyspark.sql import functions as F
    keys = WEEK + ["initial_stock", "actual_units"]
    b, w = baseline.select(*keys), winner.select(*keys)
    if not b.take(1) or b.exceptAll(w).take(1) or w.exceptAll(b).take(1):
        raise ValueError("Policies require the same nonempty store-item weeks, actuals and scenarios")
    both = baseline.withColumn("policy", F.lit("baseline")).unionByName(
        winner.withColumn("policy", F.lit("selected")))
    return both.groupBy("retailer", "method", "run_id", "policy", "initial_stock").agg(
        F.count("*").alias("product_weeks"), F.sum(F.col("segment_start").cast("int")).alias("segments"),
        F.sum("ordered_units").alias("ordered_units"), F.sum("unmet_units").alias("simulated_unmet_units"),
        F.avg("mean_daily_stock").alias("average_end_of_day_units"))


def main():
    """Compare two scored Parquet runs and write a small, labeled CSV report."""
    import argparse
    import csv
    import json
    from pathlib import Path
    from pyspark.sql import SparkSession
    parser = argparse.ArgumentParser(description=__doc__)
    for field in ("history", "baseline", "selected", "output"):
        parser.add_argument(field)
    parser.add_argument("--config", default="config/inventory.json")
    parser.add_argument("--scope", required=True, help="Describe the retailer, population and evaluation period")
    args = parser.parse_args()
    spark = SparkSession.builder.appName("inventory-comparison").getOrCreate()
    try:
        config = json.loads(Path(args.config).read_text())
        history = spark.read.parquet(args.history)
        policies = [simulate_inventory(history, spark.read.parquet(path), config).cache()
                    for path in (args.baseline, args.selected)]
        rows = [dict(data_scope=args.scope, **r.asDict()) for r in
                compare_policies(*policies).orderBy("retailer", "initial_stock", "policy").collect()]
        dest = Path(args.output)
        dest.parent.mkdir(parents=True, exist_ok=True)
        import tempfile
        with tempfile.NamedTemporaryFile("w", dir=dest.parent, newline="", delete=False) as out:
            writer = csv.DictWriter(out, rows[0].keys())
            writer.writeheader()
            writer.writerows(rows)
        Path(out.name).replace(dest)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()

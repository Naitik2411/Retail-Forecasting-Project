"""Validate, deduplicate and reconcile a bounded Spark Kafka replay."""
from __future__ import annotations

from pathlib import Path
from typing import TYPE_CHECKING

from streaming.replay_sales import EVENT_COLUMNS, event_id_column

if TYPE_CHECKING:
    from pyspark.sql import DataFrame, SparkSession
    from pyspark.sql.streaming import StreamingQuery

KEYS = ["retailer", "store_id", "item_id", "week_start"]


def decode_sales_events(messages: DataFrame) -> DataFrame:
    """Decode JSON strings in value and fail on malformed or inconsistent events."""
    from pyspark.sql import functions as F, types as T
    schema = T.StructType([
        T.StructField("event_id", T.StringType()),
        T.StructField("retailer", T.StringType()),
        T.StructField("store_id", T.StringType()),
        T.StructField("item_id", T.StringType()),
        T.StructField("business_date", T.DateType()),
        T.StructField("units", T.DecimalType(34, 6)),
    ])
    parsed = (messages.select(F.from_json(F.col("value").cast("string"), schema,
                                         {"mode": "FAILFAST", "dateFormat": "yyyy-MM-dd"}).alias("event"))
              .select("event.*"))
    valid = (F.col("retailer").isin("walmart", "favorita") &
             (F.length(F.trim("store_id")) > 0) &
             (F.length(F.trim("item_id")) > 0) &
             F.col("business_date").isNotNull() & F.col("units").isNotNull() &
             (F.col("event_id") == event_id_column()))
    # Invalid messages fail the query instead of silently dropping sales.
    return (parsed.withColumn("units", F.when(valid, F.col("units")).otherwise(
                F.raise_error(F.lit("Invalid sales.daily event")).cast("decimal(34,6)")))
            .select(*EVENT_COLUMNS))


def read_sales_events(spark: SparkSession, bootstrap_servers: str,
                      topic: str = "sales.daily") -> DataFrame:
    messages = (spark.readStream.format("kafka")
                .option("kafka.bootstrap.servers", bootstrap_servers)
                .option("subscribe", topic).option("startingOffsets", "earliest")
                .option("failOnDataLoss", "true").load())
    return decode_sales_events(messages)


def start_weekly_replay(events: DataFrame, checkpoint_dir: Path,
                        output_dir: Path) -> StreamingQuery:
    """Persist unique daily events, with checkpointed ID state.

    No watermark: the bounded historical demo must deduplicate even a second
    replay of old dates. This is not an unbounded production retention policy.
    Read the persisted events and call weekly_totals after the query finishes.
    """
    return (events.dropDuplicates(["event_id"]).writeStream.format("parquet")
            .outputMode("append").option("checkpointLocation", str(checkpoint_dir))
            .trigger(availableNow=True).start(str(output_dir)))


def weekly_totals(events: DataFrame) -> DataFrame:
    from pyspark.sql import functions as F
    return (events.withColumn("week_start", F.date_trunc("week", "business_date").cast("date"))
            .groupBy(*KEYS).agg(F.sum("units").alias("weekly_units")))


def compare_replay_totals(replayed: DataFrame, batch: DataFrame) -> DataFrame:
    """Full outer join: a missing key is a mismatch even if the other total is zero."""
    from pyspark.sql import functions as F
    left = replayed.groupBy(*KEYS).agg(F.count("*").alias("replay_rows"),
                                      F.sum("weekly_units").alias("replayed_units"))
    right = batch.groupBy(*KEYS).agg(F.count("*").alias("batch_rows"),
                                    F.sum("weekly_units").alias("batch_units"))
    # Weekly sums fit the preparation schema (34,6). Widening both to 38
    # before subtraction could otherwise reduce Spark's decimal scale.
    difference = (F.col("replayed_units").cast("decimal(34,6)") -
                  F.col("batch_units").cast("decimal(34,6)"))
    return (left.join(right, KEYS, "full").withColumn("difference", difference)
            .withColumn("match", F.coalesce(
                (F.col("replay_rows") == 1) & (F.col("batch_rows") == 1) &
                (F.col("replayed_units") == F.col("batch_units")), F.lit(False))))

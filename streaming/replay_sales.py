"""Build and publish immutable, signed daily sale events (Pradyumna)."""
from __future__ import annotations

from datetime import date, timedelta
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from pyspark.sql import DataFrame

EVENT_KEYS = ["retailer", "store_id", "item_id", "business_date"]
EVENT_COLUMNS = ["event_id", *EVENT_KEYS, "units"]


def event_id_column():
    """Stable hash of the canonical daily business key (same on replay)."""
    from pyspark.sql import functions as F
    return F.sha2(F.to_json(F.struct(*EVENT_KEYS)), 256)


def build_events(daily: DataFrame, *, retailer: str, store_id: str,
                 week_start: date) -> DataFrame:
    from pyspark.sql import functions as F
    if retailer not in {"walmart", "favorita"} or not store_id or week_start.weekday() != 0:
        raise ValueError("Choose a valid retailer, store and Monday week_start")
    # Daily rows can include multiple source records for one item/day.
    # Aggregate them before assigning one stable ID to the business key.
    scoped = (daily.filter(F.col("store_id") == store_id)
              .select(F.col("store_id").cast("string"), F.col("item_id").cast("string"),
                      F.to_date("date").alias("business_date"),
                      F.col("units").cast("decimal(24,6)").alias("units"))
              .filter(F.col("business_date").between(week_start, week_start + timedelta(days=6))))
    invalid = scoped.filter("item_id IS NULL OR trim(item_id) = '' OR units IS NULL")
    if invalid.take(1):
        raise ValueError("Invalid daily record in replay scope")
    return (scoped.withColumn("retailer", F.lit(retailer)).groupBy(*EVENT_KEYS)
            .agg(F.sum("units").alias("units"))
            .withColumn("event_id", event_id_column()).select(*EVENT_COLUMNS))


def publish_events(events: DataFrame, bootstrap_servers: str, topic: str = "sales.daily") -> int:
    """Publish in business-date/item order with acknowledgements.

    Uses the Kafka Java client bundled with the Spark Kafka connector.
    Exactly one partition is required for global replay order. No Python
    Kafka client or driver-wide collect is needed.
    """
    from pyspark.sql import functions as F
    if not bootstrap_servers or not topic:
        raise ValueError("Broker and topic are required")
    jvm = events.sparkSession._jvm
    props = jvm.java.util.Properties()
    for key, value in {
        "bootstrap.servers": bootstrap_servers, "acks": "all",
        "enable.idempotence": "true",
        "key.serializer": "org.apache.kafka.common.serialization.StringSerializer",
        "value.serializer": "org.apache.kafka.common.serialization.StringSerializer",
        "max.block.ms": "30000", "request.timeout.ms": "30000",
        "delivery.timeout.ms": "60000",
    }.items():
        props.setProperty(key, value)
    producer = jvm.org.apache.kafka.clients.producer.KafkaProducer(props)
    pending = []
    acknowledged = 0

    def drain():
        nonlocal acknowledged
        for future in pending:
            future.get(60, jvm.java.util.concurrent.TimeUnit.SECONDS)
            acknowledged += 1
        pending.clear()

    try:
        if producer.partitionsFor(topic).size() != 1:
            raise ValueError("Replay topic must have exactly one partition")
        records = (events.orderBy("business_date", "item_id", "event_id")
                   .select("event_id", F.to_json(F.struct(*EVENT_COLUMNS)).alias("payload")))
        for row in records.toLocalIterator():
            record = jvm.org.apache.kafka.clients.producer.ProducerRecord(topic, row.event_id, row.payload)
            pending.append(producer.send(record))
            if len(pending) >= 256:
                drain()
        drain()
        producer.flush()
        return acknowledged
    finally:
        producer.close()

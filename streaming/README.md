# Bounded historical replay — Pradyumna

This is a local demonstration, not a live retailer feed. Select one real held-out store-week after Sai freezes the forecast for that week. The script requires the final 12 observed calendar weeks and verifies the store-week has batch rows. Confirm actual cutoff with Sai.

## Kafka setup
Naitik's existing compose.yaml remains unchanged. Use the optional streaming overlay from the repository root:

    docker compose -f compose.yaml -f streaming/compose.kafka.yaml up -d --wait kafka
    docker compose -f compose.yaml -f streaming/compose.kafka.yaml exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:9092 --create --if-not-exists --topic sales.daily --partitions 1 --replication-factor 1

If the shared team Compose later defines its own Kafka broker, coordinate which service/listener to use; don't run conflicting brokers. No Kafka Python dependency is needed: the producer uses the Spark connector's Java Kafka client. Spark 3.5.3 needs the matching Scala 2.12 connector; the initial Maven package download needs network access.

## Run
Example command (the store/date are illustrative, not verified against real Parquet; replace with an agreed scored case):

    docker compose -f compose.yaml -f streaming/compose.kafka.yaml run --rm prepare --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.3 --conf spark.jars.ivy=/tmp/retail-ivy streaming/run_replay.py walmart CA_1 2016-05-16

Use --bootstrap kafka:9092 and --topic sales.daily defaults unless the team's broker differs. The demo publishes the entire observed store-week twice, consumes both attempts with the same checkpoint, and checks every store-item-week against the batch Parquet. A nonzero exit means verification failed. Use --output for separate retailer result CSVs.

## Event schema
- event_id: SHA-256 of canonical JSON of retailer, store_id, item_id and business_date
- retailer, store_id, item_id: strings
- business_date: original ISO date
- units: signed decimal with six fractional digits

Multiple source records for a daily business key are summed before publishing. This is an immutable closed-week event contract, not a correction protocol. Publisher orders by date and item and requires one Kafka partition. The consumer validates payloads, uses checkpointed dropDuplicates(event_id), persists unique daily rows in Parquet, and aggregates closed weeks from those rows. No event-time watermark is used because a duplicate historical replay must still be recognized; state is limited to the bounded demo scope.

## Evidence
- data/replay/<retailer>/<store_id>/<week_start>/checkpoint: persistent Spark offsets and dedup state
- events/: persisted unique daily events
- weekly_attempt_1/ and weekly_attempt_2/: weekly totals
- comparison_attempt_1/ and comparison_attempt_2/: per-key reconciliations
- results/replay_check.csv: both attempt summaries with published, expected and unique event counts; mismatches; signed totals; passed status

The second attempt must leave unique event counts and every total unchanged. Missing keys are mismatches even when a counterpart is zero. Preserve the same checkpoint and events paths through the two attempts. For a new demo, archive the old scope directory first. Do not delete shared Kafka volumes without team coordination. The script's observed result is still pending execution against the actual broker and dataset. Capture the actual sample week, model run ID, counts and logs after verification; never report fixture or expected results as real replay evidence.

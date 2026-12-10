# Bounded historical replay — Pradyumna

The local demonstration replays historical sales. Select a store-week in the final 12 observed calendar weeks. The script verifies the selected store-week has batch rows. Use a frozen scored week when Sai has supplied one.

## Kafka setup
Naitik's existing compose.yaml remains unchanged. Use the optional streaming overlay from the repository root:

    docker compose -f compose.yaml -f streaming/compose.kafka.yaml up -d --wait kafka
    docker compose -f compose.yaml -f streaming/compose.kafka.yaml exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:9092 --create --if-not-exists --topic sales.daily --partitions 1 --replication-factor 1

If the shared team Compose later defines its own Kafka broker, coordinate which service/listener to use; don't run conflicting brokers. No Kafka Python dependency is needed: the producer uses the Spark connector's Java Kafka client. Spark 3.5.3 needs the matching Scala 2.12 connector; the initial Maven package download needs network access.

On Docker Desktop, KRaft initialization failed with `AccessDeniedException` when the volume used `/tmp/kraft-combined-logs`. The overlay now mounts the same named volume at the Kafka image's app-owned `/var/lib/kafka/data` path. The broker then started healthy and created `sales.daily` with one partition.

## Run
The verification case used Walmart store `CA_1` and Monday `2016-05-16`, the last audited week and part of Sai's provisional held-out interval starting `2016-02-29`. Forecast-run linkage is pending because the checkout had no scored artifact.

    docker compose -f compose.yaml -f streaming/compose.kafka.yaml run --rm --no-deps prepare --driver-memory 2g --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.3 --conf spark.jars.ivy=/tmp/retail-ivy streaming/run_replay.py walmart CA_1 2016-05-16

The verification resolved packages from `https://repo.maven.apache.org/maven2/` using a local Ivy settings file. If the default resolver is unreachable, configure that Maven Central URL as an Ivy `ibiblio` resolver with `m2compatible="true"` and pass the mounted file with `--conf spark.jars.ivySettings=/project/data/ivysettings.xml`.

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
- results/replay_check.csv contains published and unique event counts, matched key totals, signed sales totals, the exact difference, and pass status for each attempt.

| Attempt | Published events | Unique persisted events | Item keys | Batch units | Stream units | Difference | Mismatches | Passed |
|---|---:|---:|---:|---:|---:|---:|---:|---|
| 1 | 21,343 | 21,343 | 3,049 | 33,134.000000 | 33,134.000000 | 0.000000 | 0 | Yes |
| 2 | 21,343 | 21,343 | 3,049 | 33,134.000000 | 33,134.000000 | 0.000000 | 0 | Yes |

The broker's partition end offset moved from 0 to 42,686. The second consumer run reused the checkpoint and added zero unique events. Both attempts reconciled every item, including explicit zeros. [Replay results](../results/replay_check.csv)

Missing keys count as mismatches even when the counterpart is zero. Preserve the same checkpoint and events paths through both attempts. For a new demo, archive the old scope directory first and coordinate any shared Kafka volume changes with the team.

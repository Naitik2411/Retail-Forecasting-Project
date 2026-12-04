# Owner: Pradyumna
# Status: starter file; implementation pending.
# Aggregate replayed events with Spark Structured Streaming.
# Input: Kafka sales.daily events and a persistent checkpoint.
# Output: data/replay/ and results/replay_check.csv.
# TODO: Validate events, deduplicate by event ID and compare closed-week totals with batch output. Prove that replaying the same sample twice leaves totals unchanged.

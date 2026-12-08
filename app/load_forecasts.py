# Owner: Naitik
# Status: starter file; implementation pending.
# Publish scored forecasts to PostgreSQL.
# Input: Sai’s prediction output or tests/fixtures/forecasts.csv.
# Output: Forecast and run records defined by db/schema.sql.
# TODO: Validate required fields and upsert within one transaction. Load the same run twice and verify counts stay constant.

from __future__ import annotations
import csv
from pathlib import Path
from typing import Iterable, Mapping, TYPE_CHECKING
from datetime import date
from decimal import Decimal, InvalidOperation

if TYPE_CHECKING:
    from psycopg import Connection


def read_forecasts(source: Path) -> Iterable[Mapping[str, object]]:
    """Read the fixture CSV or scored Parquet into named forecast records while preserving
    text IDs."""
    with source.open(mode="r", encoding="utf-8", newline="") as file:
        for row in csv.DictReader(file):
            yield row


def validate_forecast(record: Mapping[str, object]) -> dict[str, object]:
    """Normalize dates and quantities; reject missing identifiers, invalid cutoffs,
    non-Mondays and nonfinite units."""
    cleaned : dict[str, object] = {}
    for field in ("retailer", "store_id", "item_id", "method", "run_id"):
        value = record.get(field)
        if not isinstance(value, str) or not value.strip():
            raise ValueError(f"Missing or invalid {field}")
        cleaned[field] = value.strip()

    target_week = date.fromisoformat(str(record.get("target_week")))
    forecast_origin = date.fromisoformat(str(record.get("forecast_origin")))
    if target_week.weekday() != 0:  # Monday is 0
        raise ValueError("target_week must be a Monday")
    if forecast_origin >= target_week:
        raise ValueError("forecast_origin must be before target_week")
    try:
        units = Decimal(str(record.get("predicted_units")))
    except InvalidOperation as exc:
        raise ValueError("predicted_units must be a number") from exc

    if not units.is_finite():
        raise ValueError("predicted_units must be finite")

    cleaned["target_week"] = target_week
    cleaned["forecast_origin"] = forecast_origin
    cleaned["predicted_units"] = units
    return cleaned

def upsert_forecasts(connection: Connection, records: Iterable[Mapping[str, object]]) -> int:
    """Validate and load a batch in one transaction using the contract key for retries.
    Return the accepted record count."""
    query = """
        INSERT into forecasts (
            retailer, store_id, item_id, target_week, forecast_origin, method, run_id, predicted_units
        ) VALUES (
            %(retailer)s, %(store_id)s, %(item_id)s, %(target_week)s,
            %(forecast_origin)s, %(method)s, %(run_id)s, %(predicted_units)s
        ) ON CONFLICT (
            retailer, store_id, item_id, target_week, method, run_id
        ) DO UPDATE SET
            forecast_origin = EXCLUDED.forecast_origin,
            predicted_units = EXCLUDED.predicted_units
    """
    processed = 0
    with connection.transaction():
        with connection.cursor() as cursor:
            for record in records:
                cursor.execute(query, validate_forecast(record))
                processed += 1

    return processed


def main() -> None:
    """Load forecasts from a supplied path into the configured database and report the
    committed batch outcome."""
    import argparse
    import os

    parser = argparse.ArgumentParser(description="Load a forecast CSV into PostgreSQL")
    parser.add_argument("source", type=Path, help="Path to the forecast CSV")
    args = parser.parse_args()

    import psycopg

    with psycopg.connect(
        host=os.getenv("PGHOST", "db"),
        dbname=os.getenv("POSTGRES_DB", "retail_forecasting"),
        user=os.getenv("POSTGRES_USER", "retail"),
        password=os.environ["POSTGRES_PASSWORD"],
    ) as connection:
        processed = upsert_forecasts(connection, read_forecasts(args.source))

    print(f"Processed {processed} forecast row(s).")


if __name__ == "__main__":
    main()

# Owner: Pradyumna. Maintain the synthetic end-to-end Spark checks for both retailers.
"""Exercise both CSV readers and verify their persisted weekly totals."""
import csv
from datetime import date, timedelta
from decimal import Decimal
from pathlib import Path
from tempfile import TemporaryDirectory
from typing import Iterable

from pyspark.sql import SparkSession
from prepare import favorita_daily, walmart_daily, weekly_sales


def write(path: Path, rows: Iterable[Iterable[object]]) -> None:
    """Write fixture rows, including their header, to the temporary CSV path."""
    with path.open("w", newline="") as stream:
        csv.writer(stream).writerows(rows)


def main() -> None:
    """Run both synthetic CSV-to-Parquet checks in a temporary directory."""
    spark = SparkSession.builder.appName("weekly-sales-check").getOrCreate()
    spark.sparkContext.setLogLevel("ERROR")
    try:
        with TemporaryDirectory() as temp:
            folder = Path(temp)
            # Sunday through the following Monday contains one complete Mon-Sun week.
            dates = [date(2020, 1, 5) + timedelta(days=i) for i in range(9)]
            days = [f"d_{i}" for i in range(1, 10)]
            write(folder / "calendar.csv", [["d", "date"], *zip(days, dates)])
            write(folder / "sales_train_evaluation.csv", [
                ["store_id", "item_id", *days], ["CA_1", "A", *range(1, 10)],
                ["CA_2", "A", *([0] * 9)]
            ])
            write(folder / "train.csv", [
                ["store_nbr", "item_nbr", "date", "unit_sales"],
                ["1", "A", dates[0], 100], ["1", "A", dates[1], 5.5],
                ["1", "A", dates[2], -1], ["1", "A", dates[-1], 100]
            ])
            for retailer, read, expected in [
                ("walmart", walmart_daily, {"CA_1": Decimal(35), "CA_2": Decimal(0)}),
                ("favorita", favorita_daily, {"1": Decimal("4.5")})
            ]:
                dest = str(folder / retailer)
                weekly_sales(read(spark, folder), retailer).write.parquet(dest)
                rows = spark.read.parquet(dest).collect()
                assert len(rows) == len(expected)
                assert all(r.week_start == dates[1] and r.retailer == retailer and r.item_id == "A" for r in rows)
                assert {r.store_id: r.weekly_units for r in rows} == expected
                print(f"PASS {retailer}: {expected}", flush=True)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()

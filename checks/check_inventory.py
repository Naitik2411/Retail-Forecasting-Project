"""Exercise both Spark policies on labeled fixtures and optionally save the comparison."""
import argparse
import csv
from datetime import date, timedelta
import json
from pathlib import Path
import sys

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
from app.replenishment import simulate_inventory, compare_policies


def main():
    from pyspark.sql import SparkSession
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output", type=Path)
    args = parser.parse_args()
    spark = SparkSession.builder.appName("planner-fixture").getOrCreate()
    try:
        config = json.loads((ROOT / "config/inventory.json").read_text())
        actuals, baseline, selected = [], [], []
        for retailer in ("walmart", "favorita"):
            for i, units in enumerate((28, 14)):
                week = date(2020, 1, 6) + timedelta(weeks=i)
                key = (retailer, "DEMO_STORE", "DEMO_ITEM", week)
                actuals.append((*key, float(units)))
                for forecasts, method, estimate in [(baseline, "fixture_baseline", 7), (selected, "fixture_candidate", 21)]:
                    forecasts.append((*key, week-timedelta(days=1), method, "fixture-only", float(estimate)))
        ids = "retailer string, store_id string, item_id string, "
        hist = spark.createDataFrame(actuals, ids+"week_start date, weekly_units double")
        schema = ids+"target_week date, forecast_origin date, method string, run_id string, predicted_units double"
        a, b = [simulate_inventory(hist, spark.createDataFrame(r, schema), config).cache()
                for r in (baseline, selected)]
        comparison = compare_policies(a, b).orderBy("retailer", "initial_stock", "policy").collect()
        assert len(comparison) == 8 and all(r.product_weeks == 2 for r in comparison)
        first = next(r for r in comparison if r.initial_stock == 12 and r.policy == "baseline")
        assert first.simulated_unmet_units == 25
        try:
            compare_policies(a, b.filter("initial_stock = 24"))
        except ValueError:
            pass
        else:
            raise AssertionError("Unmatched scenarios must fail")
        if args.output:
            records = [dict(data_scope="synthetic fixture only", **row.asDict()) for row in comparison]
            with args.output.open("w", newline="") as out:
                writer = csv.DictWriter(out, records[0].keys())
                writer.writeheader()
                writer.writerows(records)
        print("PASS matched inventory comparison, hand-checked unmet units and unequal-scope rejection")
    finally:
        spark.stop()


if __name__ == "__main__":
    main()

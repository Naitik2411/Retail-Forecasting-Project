"""Run the bundled forecast evidence demonstration with Python's standard library."""
import csv
import math
from collections import defaultdict
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]

def main():
    """Recompute sample errors and validate the recorded planner handoff."""
    groups = defaultdict(list)
    with (ROOT / "sample_data/heldout_examples.csv").open(newline="") as stream:
        for row in csv.DictReader(stream):
            groups[(row["retailer"], row["method"])].append(
                float(row["predicted_units"]) - float(row["actual_units"]))
    print("SMALL TWO-ITEM SAMPLE; full-population metrics are in results/metrics.csv")
    for (retailer, method), errors in sorted(groups.items()):
        mae = sum(abs(x) for x in errors) / len(errors)
        rmse = math.sqrt(sum(x*x for x in errors) / len(errors))
        print(f"{retailer:10} {method:18} rows={len(errors):2} MAE={mae:.4f} RMSE={rmse:.4f}")
    with (ROOT / "results/planner_verification.csv").open(newline="") as stream:
        rows = list(csv.DictReader(stream))
    assert {row["retailer"] for row in rows} == {"walmart", "favorita"}
    for row in rows:
        assert math.isclose(float(row["experiment_prediction"]),
                            float(row["planner_prediction"]), abs_tol=1e-8)
        assert int(row["prior_weeks_shown"]) > 0
    print("PASS: both recorded planner values match experiment outputs.")
    print("This check reads saved evidence. Live PostgreSQL verification uses Docker.")

if __name__ == "__main__":
    main()

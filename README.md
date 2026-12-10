# Retail Forecasting Project

## Start here — TA submission

For the actual dashboard with both trained models and all saved test forecasts, follow [Run the saved dashboard](docs/run_saved_dashboard.md). No training or competition download is required for this route. For a Python-only demonstration, run python scripts/codebench_demo.py.

The completed [report PDF](report/final_report.pdf), [editable report](report/final_report.docx), [video script](docs/video_script.docx) and [Codebench instructions](docs/codebench.md) are included. The models and curated dashboard Parquet files are tracked in this repository. Download ZIP from GitHub or clone the repository to obtain them.


Start the local dashboard, import forecasts, and run the inventory comparison using the [deployment guide](docs/deployment.md). The [planner walkthrough](docs/planner_guide.md) uses the bundled fixture. See the [team responsibilities](FILE_OWNERS.md) and [acceptance criteria](docs/group_requirements.md) for handoffs.

The first project stage converts both retailers' daily data into weekly sales by store and item. Run the following commands from this directory with Docker Desktop running.

## Check the pipeline

```sh
docker compose run --rm prepare check_weekly.py
```

The check creates tiny input files, runs Spark, reads the saved Parquet data, and verifies the totals for both retailers. The sample numbers are for checking arithmetic.

Run this from the repository root with the Docker engine running and Compose available. The first run downloads the pinned Spark image. The check needs neither competition ZIP nor a local Python installation. A successful run prints `PASS walmart` and `PASS favorita`.

## Prepare real data

Extract the official [Walmart M5 files](https://www.kaggle.com/competitions/m5-forecasting-accuracy/data) into `data/raw/walmart/` and the [Favorita competition files](https://www.kaggle.com/competitions/favorita-grocery-sales-forecasting/data) into `data/raw/favorita/`. If a CSV is packaged inside a second archive, extract it as well.

```sh
docker compose run --rm prepare prepare.py walmart data/raw/walmart data/weekly/walmart
docker compose run --rm prepare prepare.py favorita data/raw/favorita data/weekly/favorita
```

Walmart needs `sales_train_evaluation.csv` and `calendar.csv`. Favorita needs the item-level `train.csv` with `item_nbr` and `unit_sales`. Use a new output directory for a second run.

Each output row contains retailer, store ID, item ID, Monday week start, and weekly units. Partial calendar weeks at either end are excluded. Walmart uses the dates mapped to its day columns. Favorita preserves fractional sales and negative returns. A store-item week with no Favorita records is absent from this first table. Before calculating lagged sales, align each series to a calendar and decide how to handle inactive items, store closures and zero sales. A previous observed row can be several weeks old.

Git omits empty data directories. Create the raw folders when extracting; Spark creates the weekly destinations on first write. Each teammate obtains the competition files separately. Only reviewed summary tables and plots listed in `.gitignore` are intended for sharing from `results/`.

## Completed full-data run — December 10

Both retailers completed run family full-local-dec10. Final metrics, matched ablation, eligibility, full held-out inventory outcomes and real planner checks are in results/. The selected model was Ridge with Lag1, Lag2 and Mean4 for both retailers. See report/final_report.pdf.

For submission, follow docs/codebench.md. Run python scripts/codebench_demo.py for the bundled small-data evaluation. The video speaking script and demonstration steps are in docs/video_script.docx.

## Saved models and actual dashboard data

The complete submission ZIP includes both trained Ridge releases and data/dashboard_release/ with all selected-model test forecasts and recorded history. Follow docs/run_saved_dashboard.md to load them and open the actual dashboard without training.

# Retail Forecasting Project

## Run the dashboard

**Start with [Run the saved dashboard](docs/run_saved_dashboard.md).**

The guide provides Docker setup, database import commands, the dashboard URL and two verified example lookups. This repository includes both trained models, actual test forecasts and sales history for Walmart and Favorita.

1. Download this repository using **Code → Download ZIP** and extract it, or clone it.
2. Start Docker Desktop or Docker Engine with Compose.
3. Follow [Run the saved dashboard](docs/run_saved_dashboard.md) from the project folder.
4. Open **http://localhost:8501** to view forecasts, inspect history and save an ordering decision.

The included forecasts load directly. Retraining and downloading the full competition datasets are optional.

## Included results and data

- `data/dashboard_release/` contains 365,880 Walmart forecasts, 1,798,778 Favorita forecasts and recorded sales history.
- `models/` contains both frozen Ridge model releases.
- `results/` contains evaluation metrics, feature comparisons, data-quality checks, inventory outcomes and planner verification.
- `report/final_report.pdf` contains the project report.

Both retailers selected Ridge with Lag1, Lag2 and Mean4 in run family `full-local-dec10`.

## Python-only verification

With Python 3.10 or newer, run from the project root:

```sh
python scripts/codebench_demo.py
```

This uses the bundled two-item sample to calculate errors and check saved planner verification values. Full-population results are in `results/metrics.csv`.

## Full experiment and dependencies

[Codebench and reproduction instructions](docs/codebench.md) describe the environment, dependencies, dataset locations and commands for rerunning the experiment. `Dockerfile`, `compose.yaml` and `requirements.txt` define the application environment.

The full training datasets are available from the official competition pages:

- [Walmart M5 Forecasting – Accuracy](https://www.kaggle.com/competitions/m5-forecasting-accuracy/data)
- [Corporación Favorita Grocery Sales Forecasting](https://www.kaggle.com/competitions/favorita-grocery-sales-forecasting/data)

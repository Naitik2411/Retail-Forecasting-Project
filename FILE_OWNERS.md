# File ownership and first tasks

Owner: Naitik maintains this index with Pradyumna and Sai. Paths are relative to this folder. Preparation, modeling, dashboard loading and the local planner are implemented for the full-local-dec10 release.

## Pradyumna

| File | Responsibility |
|---|---|
| [prepare.py](prepare.py) | Working Spark readers and weekly aggregation. Maintain the two retailer schemas and output rules. |
| [check_weekly.py](check_weekly.py) | Working synthetic check for both readers. Extend when preparation behavior changes. |
| [scripts/extract_data.py](scripts/extract_data.py) | Extract only the competition inputs the team uses. |
| [checks/check_real_data.py](checks/check_real_data.py) | Reconcile the Parquet output with the input CSVs. |
| [scripts/store_coverage.py](scripts/store_coverage.py) | Determine which store dates have observable sales coverage. |
| [streaming/replay_sales.py](streaming/replay_sales.py) | Replay one held-out store-week in chronological order for the demo. |
| [streaming/aggregate_sales.py](streaming/aggregate_sales.py) | Aggregate replayed events with Spark Structured Streaming. |
| [docs/data_notes.md](docs/data_notes.md) | Document input versions, real-data counts, return handling, missing-week rules, weekly reconciliation and data handoff to Sai. |
| [streaming/README.md](streaming/README.md) | Replay command, event schema, sample week, checkpoint location and verified batch totals. |
| [data/README.md](data/README.md) | Use raw/ for extracted inputs, weekly/ for Spark output, store_days/ for coverage, features/ for Sai’s inputs, predictions/ for scores and replay/ for isolated Kafka output. Create retailer-specific Parquet destinations on first write. |

## Sai

| File | Responsibility |
|---|---|
| [config/experiment.json](config/experiment.json) | Frozen calendar splits, seed, model settings and feature comparisons. |
| [modeling/features.py](modeling/features.py) | Create one feature row per eligible store-item forecast week. |
| [modeling/baselines.py](modeling/baselines.py) | Produce last-week and four-week-average forecasts. |
| [modeling/train.py](modeling/train.py) | Fit and select forecasting methods separately for both retailers. |
| [modeling/evaluate.py](modeling/evaluate.py) | Measure one-week-ahead errors and explain large misses. |
| [modeling/score_week.py](modeling/score_week.py) | Produce next-week forecasts for a specified cutoff. |
| [checks/test_features.py](checks/test_features.py) | Regression tests for forecast timing and lag eligibility. |
| [models/README.md](models/README.md) | Save each retailer’s versioned winning artifact under <retailer>/<run_id>/ with model_manifest.json listing features, cutoff and method. |
| [results/README.md](results/README.md) | Collect data_quality.csv and replay_check.csv from Pradyumna, metrics.csv and figures from Sai, and inventory_comparison.csv from Naitik. Record run ID and scope for each release. |

## Naitik

| File | Responsibility |
|---|---|
| [compose.yaml](compose.yaml) | PostgreSQL, dashboard, loader, prepare and optional scheduler/Kafka services. |
| [config/inventory.json](config/inventory.json) | Simulation assumptions, starting stocks and order rounding. |
| [tests/fixtures/forecasts.csv](tests/fixtures/forecasts.csv) | Synthetic forecast row for the loader and UI. Coordinate schema changes with Sai. |
| [.dockerignore](.dockerignore) | Build exclusions. Review as runtime files are added. |
| [.gitignore](.gitignore) | Repository exclusions. Keep generated data, models and secrets local. |
| [README.md](README.md) | Keep run commands current for the submission and local demo routes. |
| [FILE_OWNERS.md](FILE_OWNERS.md) | Keep this file map current through team handoffs. |
| [app/load_forecasts.py](app/load_forecasts.py) | Publish scored forecasts to PostgreSQL. |
| [app/dashboard.py](app/dashboard.py) | Planner interface. |
| [app/replenishment.py](app/replenishment.py) | Turn forecasts into suggested orders under the agreed inventory assumptions. |
| [checks/test_dashboard_flow.py](checks/test_dashboard_flow.py) | Database and dashboard integration checks. |
| [db/schema.sql](db/schema.sql) | Define forecasts, run metadata and planner order records. |
| [Dockerfile](Dockerfile) | Package the dashboard and weekly scoring commands in one application image. |
| [requirements.txt](requirements.txt) | Application runtime dependencies. |
| [.env.example](.env.example) | Environment settings for local Compose and hosted runs. |
| [docs/deployment.md](docs/deployment.md) | Build, environment, volume mounts, database initialization, scheduler, smoke test and recovery steps. |
| [report/README.md](report/README.md) | Final report assembly. Pradyumna writes data and preparation, Sai writes models and results, and Naitik writes deployment and inventory. |

## Shared contract and generated files

Naitik coordinates updates to the teammates and the [Word work plan](docs/Retail%20Forecasting%20Team%20Work%20Plan.docx). Each lead verifies their own assignments when milestones change.

| Evidence and documentation | Owner |
|---|---|
| [Group requirements and acceptance checks](docs/group_requirements.md) | All three; Naitik coordinates final evidence review. |
| [System architecture](docs/architecture.md) | All three verify their interfaces. |
| [Planner guide](docs/planner_guide.md) | Naitik writes it; another teammate tests it. |
| [Meeting and handoff log](team/meetings.md) | Rotating note-taker; receiving teammate records verification. |
| [Pradyumna’s contribution log](team/pradyumna.md) | Pradyumna |
| [Sai’s contribution log](team/sai.md) | Sai |
| [Naitik’s contribution log](team/naitik.md) | Naitik |

Sai also owns the generated `results/ablation.csv`. The experiment design and scoring rules are in the group requirements.

[docs/contracts.md](docs/contracts.md) defines the handoffs. Each of the three owners maintains their section. Valid CSV fixtures carry ownership here so header parsing works. The raw archives stay in Downloads until extraction. Spark creates each retailer’s Parquet destination when the job runs.

| Owner | Output produced by implementation |
|---|---|
| Pradyumna | `data/source_manifest.json`, `data/raw/{walmart,favorita}/`, `data/weekly/{walmart,favorita}/`, `data/store_days/`, `data/replay/`, `results/data_quality.csv`, `results/replay_check.csv` |
| Sai | `data/features/<retailer>/`, `data/predictions/<run_id>/`, `models/<retailer>/<run_id>/model_manifest.json`, `results/metrics.csv`, `results/figures/model_comparison.png`, `results/figures/forecast_examples.png` |
| Naitik | `results/inventory_comparison.csv`, published PostgreSQL records and the deployed dashboard |
| All three | `report/final_report.docx`, coordinated by Naitik |

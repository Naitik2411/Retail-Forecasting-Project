# Retail Forecasting Project

Owner: Naitik maintains setup instructions with Pradyumna (data) and Sai (models).

**Team handoff:** Read the [work plan](docs/Retail%20Forecasting%20Team%20Work%20Plan.docx) for the daily milestones. Teammates and their coding assistants can start with [AGENTS.md](AGENTS.md) for each person's first task and how to check it.

Use the [group project acceptance criteria](docs/group_requirements.md) for evidence, reviews and individual contribution records. Check the [architecture diagram](docs/architecture.md) for the planned integration.

Start with [File ownership and first tasks](FILE_OWNERS.md). Python starter functions have typed signatures and docstrings describing their intended behavior. Implement their bodies where they raise `NotImplementedError`. The planned test functions are marked as skipped until their owners add assertions. The weekly preparation pipeline and its smoke test are runnable now.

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

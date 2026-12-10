# Local Docker deployment

Run commands from the repository root. Copy `.env.example` to `.env` on a fresh checkout and set a local database password. An existing database volume uses its existing password. Compose waits for PostgreSQL and applies the additive schema to existing and new volumes.

```sh
docker compose up -d --build dashboard
docker compose run --rm --build loader
docker compose run --rm loader
```

Open [the local planner](http://127.0.0.1:8501). The loader's default input is the Walmart demo. PostgreSQL stores the forecasts and planner decisions in the named volume. To rehearse a restart, save an override, run `docker compose restart db dashboard`, then look up the same run again. For a normal shutdown use `docker compose stop`.

## Load the team's outputs

The loader accepts a CSV file or a Spark Parquet directory. The following examples assume the named input directories exist. For a small demo, export just the store-items you intend to show from the weekly tables. Import observed history separately. Only completed weeks through the selected forecast's cutoff appear on the screen.

```sh
docker compose run --rm loader python -m app.load_forecasts --history data/weekly/walmart
docker compose run --rm loader python -m app.load_forecasts --history data/weekly/favorita
docker compose run --rm loader python -m app.load_forecasts data/predictions/RUN_ID
```

## Weekly scoring and loading

The optional scheduler uses the project's Spark image and Sai's `score_week` Python function. Set `WALMART_RELEASE` and `FAVORITA_RELEASE` in `.env` to the respective frozen model directory names. Mounts expect `models/<retailer>/<release>` and `data/features/<retailer>`. Provide target-week predictor rows built from data available by Sunday, with Monday `week_start` and Sunday's `forecast_origin`. A future target does not yet have observed sales. The adapter removes actuals and evaluation flags. Sai's scorer must support these inference rows and return the contracted eight fields.

```sh
docker compose --profile schedule build scheduler
docker compose run --rm scheduler --once --week 2016-05-16
docker compose --profile schedule up -d scheduler
docker compose logs scheduler
```

The one-off command attempts both retailers for the specified Monday. Choose a target available for both releases. The recurring job attempts the current UTC week's Monday every hour. It retries failures independently by retailer; an immutable release and target week identify one publication. Forecasts and the success record commit together under a database lock. To recover an older missed week, use the one-off command for that Monday. Stop scheduling with `docker compose stop scheduler`. The production scoring run requires Sai's completed scorer and releases.

## Compare inventory policies

Prepare one held-out prediction dataset per policy with identical scored weeks and one run per retailer. Use weekly observed sales or eligible actuals and provide the same stock settings to both policies. For both retailers in one report, the input datasets must include both. This example writes the final report once real scores are available.

```sh
docker compose run --rm prepare app/replenishment.py data/evaluation/actuals data/evaluation/baseline data/evaluation/selected results/inventory_comparison.csv --scope "held-out weeks, both retailers"
```

To reproduce the synthetic comparison independently, run `docker compose run --rm prepare checks/check_inventory.py --output results/fixture_inventory.csv`. It uses two fabricated weeks for each retailer and two starting stocks. An output labeled “synthetic fixture only” is demonstration evidence.

The simulation spreads signed weekly sales evenly over seven days. Negative net sales return stock. External receipts are available at the start of a week; the suggested replenishment arrives after the configured lead time. Unfilled simulated sales are lost. The summary reports total unmet units and mean end-of-day inventory per product-week. A gap starts a new segment at the scenario's starting stock. Default assumptions are initial stocks of 12 and 24, no external receipts, a two-day lead, and whole-unit orders. Set `item_increments` in `config/inventory.json` by `retailer:item_id` for a known fractional ordering unit. Recorded sales can understate demand during a stockout.

## Verification on December 9

The rebuilt local dashboard retrieved Walmart fixture-001 from PostgreSQL, exposed the target-week selector, and displayed a 24-unit suggestion. Its empty-history message appeared for this fixture. Nine automated checks passed against the planner, inventory arithmetic and publication boundary, including a duplicate-publication rollback using a stand-in scorer. A separate PostgreSQL 16 restart preserved the original 24-unit suggestion and the 19-unit approval. The Spark comparison fixture passed for both retailer labels and rejected mismatched policy populations.

The December 10 verification below supersedes the earlier fixture-only status. A teammate still needs to record the independent walkthrough.

## Verification on December 10

Both full-data model releases were published through the real weekly publication function. Repeating publication inserted no additional forecasts. The planner returned Walmart CA_1 / FOODS_1_001 / 2016-05-16 at 7.7479069183760805 and Favorita 1 / 1000866 / 2017-08-07 at 4.27447396592979, exactly matching scored outputs; each view included eight prior weeks. Evidence is results/planner_verification.csv.

results/inventory_comparison.csv now contains full eligible held-out populations for both retailers and both starting stocks. It supersedes the earlier fixture-only comparison. The independent human walkthrough still requires its operator's record.

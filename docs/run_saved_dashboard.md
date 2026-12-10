# Run the dashboard with the completed experiment

This submission includes both frozen Ridge models under models/ and all selected-model forecasts for the 12 test weeks under data/dashboard_release/. The release includes 365,880 Walmart forecasts and 1,798,778 Favorita forecasts, plus recorded weekly history beginning eight weeks before each test period. manifest.json records the counts and run IDs. Models are provided for inspection or reuse with Spark 3.5.3; loading saved forecasts requires no training.

1. Extract the complete submission ZIP and open a terminal in Retail Forecasting Project.
2. Install/start Docker Desktop (or Docker Engine with Compose).
3. Copy .env.example to .env and set POSTGRES_PASSWORD to a local password. On PowerShell use Copy-Item .env.example .env. On Linux/macOS use cp .env.example .env.
4. Run the following commands sequentially.

    docker compose up -d --build dashboard
    docker compose run --rm --build loader python -m app.load_forecasts data/dashboard_release/walmart_forecasts.parquet
    docker compose run --rm loader python -m app.load_forecasts data/dashboard_release/favorita_forecasts.parquet
    docker compose run --rm loader python -m app.load_forecasts --history data/dashboard_release/walmart_history.parquet
    docker compose run --rm loader python -m app.load_forecasts --history data/dashboard_release/favorita_history.parquet

Loading several million records can take a few minutes. The first build downloads dependencies. Repeating a load updates the same keyed records. PostgreSQL retains the data in its Docker volume.

5. Open http://localhost:8501.
6. Enter walmart, CA_1, FOODS_1_001. Choose 2016-05-16 and full-local-dec10-walmart. The forecast is 7.7479069183760805.
7. Enter favorita, 1, 1000866. Choose 2017-08-07 and full-local-dec10-favorita. The forecast is 4.27447396592979.
8. Inspect history, enter stock and incoming receipts, and save a demonstration approval. Reopen the same forecast to check it.
9. Stop with docker compose stop. Resume with docker compose up -d dashboard.

These are real historical held-out forecasts. No new current-date forecast is implied. The dashboard restricts displayed history to the forecast origin. Earlier unobserved Favorita weeks remain absent in this recorded-history export.

The package uses experiment run IDs; the separately verified scheduled-publication IDs include additional retailer/date text. Both routes preserve the same prediction values.

For Python-only Codebench use, run python scripts/codebench_demo.py. For retraining or new scoring inputs, follow docs/codebench.md. Docker support inside Codebench has not been verified; this full dashboard route can run on a local machine with Docker.

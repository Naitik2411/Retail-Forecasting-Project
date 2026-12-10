# Data preparation and handoff (Pradyumna)

Run from the repository root. Python 3.10+ is required for extraction. Install the optional nested archive dependency with:
    python -m pip install "py7zr>=1,<2"

Download both official competition archives separately under their access rules. Allow enough disk space for the extracted CSVs, temporary copies and Spark output; Favorita is very large.

    python -m scripts.extract_data --walmart "<path to m5 ZIP>" --favorita "<path to favorita ZIP>"

Expected raw files:
- raw/walmart/sales_train_evaluation.csv and calendar.csv
- raw/favorita/train.csv and optionally transactions.csv
- source_manifest.json

Alternatively manually extract exactly these files and use the script for manifest tracking when archives are available. Never commit raw files or extracted archives.

## Spark and coverage
With Docker Desktop running:
    docker compose run --rm prepare check_weekly.py
    docker compose run --rm prepare checks/check_pradyumna.py
    docker compose run --rm prepare prepare.py walmart data/raw/walmart data/weekly/walmart
    docker compose run --rm prepare prepare.py favorita data/raw/favorita data/weekly/favorita
    docker compose run --rm prepare scripts/store_coverage.py walmart data/raw/walmart
    docker compose run --rm prepare scripts/store_coverage.py favorita data/raw/favorita
    docker compose run --rm prepare checks/check_real_data.py

The full Windows verification run used `--no-deps` on `docker compose run`. Each Spark job ran separately with `--master local[4] --driver-memory 4g --conf spark.sql.shuffle.partitions=128` before the Python script. The existing Compose configuration is sufficient for the small fixture checks.

Run the standard-library extraction checks on the host (nested 7z checked when py7zr is installed):
    python checks/check_pradyumna.py --extract-only

Outputs (each Parquet directory is retailer-specific):
| Path | Unique key | Values |
|---|---|---|
| weekly/<retailer>/ | retailer, store_id, item_id, week_start | weekly_units |
| store_days/<retailer>/ | retailer, store_id, date | covered |
| store_weeks/<retailer>/ | retailer, store_id, week_start | covered_days |
| item_activity/<retailer>/ | retailer, store_id, item_id, week_start | item_active |

IDs are strings; week_start and date are Spark date types. Missing item_activity rows are false. See docs/data_notes.md for caveats. The audit writes results/data_quality.csv and prints verified first and last Monday for each retailer. Archive existing output directories before rerunning; jobs intentionally refuse to overwrite them. If only one retailer is ready, use --retailer walmart or --retailer favorita and --output with a distinct report filename.

Do not share raw or processed competition data outside permitted access; teammates can reproduce locally. Send Sai actual min/max week_start, coverage caveats, paths and audit counts. Keep features/ and predictions/ for Sai, replay/ for isolated streaming evidence, and results/ for reviewed summaries. If scale requires a reduced scope, agree and preselect stores/dates before modeling, record exact scope, and use matching raw inputs throughout.

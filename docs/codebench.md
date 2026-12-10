# Codebench submission and running guide

Upload the project source folder, including all Python modules, checks, configuration, requirements.txt, sample_data, results, docs and report. Submit report/final_report.pdf as the report. Submit the recorded video separately using the instructor's MP4 or video-link option. The video script is docs/video_script.docx.

## Quick run inside Codebench

Open a terminal at the project root. Use Python 3.10 or newer.

    python scripts/codebench_demo.py

This standard-library-only demonstration needs no installation, Docker, network, database or competition download. It recomputes MAE and RMSE from the bundled real two-item held-out sample and checks the saved planner verification values. Expect six sample metric lines and a PASS message. Sample scores differ from the full experiment. The full scores are in results/metrics.csv, with eligibility, ablation, data quality, replay and inventory results alongside them.

sample_data/heldout_examples.csv contains the 12 held-out weeks for Walmart CA_1 / FOODS_1_001 and Favorita 1 / 1000866, with three methods per week. These rows came from the completed full-local-dec10 experiment. They demonstrate evaluation and preserve actual and forecast quantities. They cannot reproduce full model training.

## Large data access

Download the official competition files from these links. Kaggle may require sign-in and acceptance of competition terms.

- Walmart https://www.kaggle.com/competitions/m5-forecasting-accuracy/data
- Favorita https://www.kaggle.com/competitions/favorita-grocery-sales-forecasting/data
- Project source https://github.com/Naitik2411/Retail-Forecasting-Project

Extract sales_train_evaluation.csv and calendar.csv to data/raw/walmart/. Extract Favorita train.csv to data/raw/favorita/, including the nested 7z archive. Favorita must contain item_nbr and unit_sales. Keep raw competition data, training feature tables and passwords out of the Codebench upload. The curated dashboard release and the two small trained models are included in the submission ZIP. Official links provide access to the same inputs. The curated dashboard release and frozen models are tracked in this repository and included when cloning or downloading its ZIP.

## Full experiment where Docker is available

Run from the project root. Full training needs substantial RAM, disk space and time. The completed local run used a 4 GiB Spark driver and three worker threads. Codebench's Docker availability and resource limits have not been verified. The quick run above remains usable in a Python-only environment.

Copy .env.example to .env and set a local database password before Compose commands.

    docker compose build scheduler
    docker compose run --rm prepare prepare.py walmart data/raw/walmart data/weekly/walmart
    docker compose run --rm prepare prepare.py favorita data/raw/favorita data/weekly/favorita
    docker compose run --rm prepare scripts/store_coverage.py walmart data/raw/walmart
    docker compose run --rm prepare scripts/store_coverage.py favorita data/raw/favorita

Run each command below sequentially. Use a fresh run ID for a new experiment. The helper retains evaluated predictions so inventory and database checks use the same model release.

    docker compose run --rm -v "./:/project" --entrypoint /opt/spark/bin/spark-submit scheduler --master local[3] --driver-memory 4g --conf spark.sql.shuffle.partitions=192 --conf spark.sql.adaptive.coalescePartitions.enabled=false --conf spark.sql.autoBroadcastJoinThreshold=-1 app/run_planner_handoff.py walmart reproduction
    docker compose run --rm -v "./:/project" --entrypoint /opt/spark/bin/spark-submit scheduler --master local[3] --driver-memory 4g --conf spark.sql.shuffle.partitions=192 --conf spark.sql.adaptive.coalescePartitions.enabled=false --conf spark.sql.autoBroadcastJoinThreshold=-1 app/run_planner_handoff.py favorita reproduction
    docker compose run --rm -v "./:/project" --entrypoint /opt/spark/bin/spark-submit scheduler --master local[3] --driver-memory 4g app/run_planner_handoff.py finish reproduction
    docker compose up -d --build dashboard
    docker compose run --rm -v "./:/project" --entrypoint /opt/spark/bin/spark-submit scheduler --master local[3] --driver-memory 4g app/run_planner_handoff.py verify reproduction

Open http://127.0.0.1:8501. Look up Walmart CA_1 / FOODS_1_001 for 2016-05-16 and Favorita 1 / 1000866 for 2017-08-07. The verification command publishes twice and checks the displayed database values and available history. See docs/planner_guide.md for saving a decision. Existing output directories must be preserved or a fresh data directory used for preprocessing reruns.

## Dependencies and evidence

Dockerfile and compose.yaml define Python, Spark, PostgreSQL and the application dependencies. requirements.txt covers the Python application libraries; Spark is supplied by the image. config/experiment.json fixes splits, seed, model parameters and feature comparisons. config/inventory.json fixes the inventory scenarios.

The bundled CSVs report the completed full-data run. They support inspecting the findings without rerunning hours of processing. A full reproduction will overwrite summary CSVs, so keep an archival copy if comparing runs.

Before submission, each student reviews their contribution statement, the team records the video, and Naitik uploads the source and report. A completed independent user walkthrough should be recorded by the person who performs it.


## Open the actual dashboard without training

The submission ZIP now includes both trained Ridge models and the full selected-model test forecasts, with sales history. Follow [the saved-dashboard guide](run_saved_dashboard.md). It gives the four import commands and two verified example lookups. The packaged release is about 29 MB before ZIP compression.


# Reproduction run final1

This folder is an independent rerun of the forecasting experiment. It was made on Sai's machine on 2026-12-10 from the processed data Pradyumna shared. The submitted results in `results/` and `models/` come from Naitik's run `full-local-dec10`; this folder does not replace them.

## How it was run

Environment: pyspark 3.5.3, Python 3.10, numpy 2.2.6, Java 21, macOS on 8 GB RAM. Code: main at 4350e25, unchanged.

    PYSPARK_SUBMIT_ARGS="--master local[3] --driver-memory 4g --conf spark.sql.shuffle.partitions=192 --conf spark.sql.adaptive.coalescePartitions.enabled=false --conf spark.sql.autoBroadcastJoinThreshold=-1 pyspark-shell" python -m modeling.run_experiment --run-id final1
    python -m modeling.score_week --retailer walmart --target-week 2016-05-16 --release final1-walmart
    python -m modeling.score_week --retailer favorita --target-week 2017-08-07 --release final1-favorita

`run_experiment.py` sets `local[*]` in code, so the `--master` flag probably had no effect. An earlier attempt with only `--driver-memory 8g` ran out of Java heap on Favorita. Spark had tried to broadcast a table of about 5 GiB. Disabling auto-broadcast joins fixed this.

## Comparison with full-local-dec10

| | Walmart | Favorita |
|---|---|---|
| Winner | ridge_lags_and_mean | ridge_lags_and_mean |
| Validation MAE | 3.4787 | 12.9505 |
| Test MAE | 3.5025 | 12.5660 |
| Test improvement vs four-week average | -0.10% | +1.69% |
| Predictions for the scored week | 30,490 | 139,326 |

- **Identical:** the winner, every baseline row and every Ridge row in `metrics.csv` and `ablation.csv`. The largest Ridge difference is below 3e-14. `eligibility.csv` is byte-identical, so it is not copied here.
- **Run-guide examples:** the forecasts match `docs/run_saved_dashboard.md`. Walmart CA_1 / FOODS_1_001 for 2016-05-16 is 7.7479069. Favorita 1 / 1000866 for 2017-08-07 is 4.2744740.
- **Random forest:** the validation scores differ by about 1-3%. Walmart lags_and_mean is 4.157 against 4.113, and Favorita is 15.036 against 15.165. Random-forest fits depend on how Spark partitions the data, which differed between the two runs. Random forest loses to Ridge in both runs and is never refit or scored on test.

## Files

- `metrics.csv` and `ablation.csv`: the run's output, with run IDs `final1-*`.
- `figures/`: plots regenerated from this run.
- `manifests/`: the frozen winners' `model_manifest.json`. Cutoffs are 2016-02-28 for Walmart and 2017-05-21 for Favorita. The model weights themselves are not committed.

# Data preparation and coverage — Pradyumna

## Sources and outputs
- Walmart M5: https://www.kaggle.com/competitions/m5-forecasting-accuracy/data — sales_train_evaluation.csv and calendar.csv.
- Corporación Favorita item-level competition: https://www.kaggle.com/competitions/favorita-grocery-sales-forecasting/data — train.csv and transactions.csv (optional additional coverage evidence).
- Each teammate downloads inputs under Kaggle competition rules. Keep raw archives, extracted records and generated Parquet local; no competition data redistribution is assumed.
- The extraction tool records filenames, sizes, UTC modification and extraction times, and SHA-256 of extracted files. Identical retries are accepted; different existing inputs fail instead of being overwritten.

## Weekly preparation
The existing Spark readers map M5 day codes to their calendar dates and read Favorita's item-level signed quantities. A Monday–Sunday week must be entirely within the raw input date bounds. Sales are cast to decimal(24,6) before summing, preserving fractional sales and negative returns within that precision. Zero M5 cells are valid observations. No customer/promotion fields are required by the weekly readers. Invalid required values are errors, not silently dropped.

Expected (not observed from generated Parquet) week_start bounds based on the published raw date spans:
| Retailer | Expected first Monday | Expected last Monday |
|---|---|---|
| Walmart | 2011-01-31 | 2016-05-16 |
| Favorita | 2013-01-07 | 2017-08-07 |

Use the real audit's min_week_start/max_week_start, not these placeholders, to finalize Sai's 12 validation and 12 test calendar weeks. Audit records the actual row counts, stores, items, distinct weeks, zero/negative/fractional weekly rows, boundary violations and selected raw-to-Parquet checks.

## Coverage and activity policy
- store_days: one row per retailer/store/calendar date in the observed sales horizon. covered=true means observable reporting, not guaranteed store operation. M5 explicit daily rows (including zero) count as evidence; Favorita recorded item rows or positive store transaction counts count as evidence. Otherwise covered=false represents unknown coverage, not confirmed closure.
- store_weeks: complete Monday–Sunday calendar weeks only, count distinct covered dates (0–7).
- item_activity: weekly introduction proxy. A store-item is considered active if it has a positive Walmart sale or any Favorita source row strictly before the week starts. The first observed week is false if introduced during that week; missing flags are false. For M5, explicit zeros count as observed reporting. Do not use a future sale or future last-seen date to infer historical activity. This proxy does not prove continuing availability or detect discontinuation.
- An absent store-item week can be imputed to zero **recorded sales** only with covered_days=7 and item_active=true. If fewer days are covered, missing observations are unknown; an observed partial-coverage sum may also be incomplete. Sai should exclude unknown/incomplete target or lag weeks from eligible evaluation rows, and record the exclusion counts. Keep negative observed sales distinct from missing values.
- Negative net units are legitimate recorded sales after returns; they are not necessarily negative demand. Any nonnegative planner order rule is a separate decision.

The coverage/activity outputs extend the Pradyumna-to-Sai contract agreed in discussion. The exact active-item proxy is an implementation choice for review with Sai.

## Verification and handoff
The original repository describes successful synthetic preparation checks. This branch adds regression tests for extraction, coverage, item timing, batch totals, stable replay IDs and checkpointed deduplication. Five standard-library extraction checks passed locally against the exact committed extract_data.py blob 2ca701876d208fca80ef549edf8d6f64b36ec6f5: required CSV selection for both plain ZIPs, identical retry, manifest hashes, refusal to overwrite differing inputs, and rejection of the wrong Favorita schema. Nested 7z remains untested (py7zr unavailable). The current authoring environment has neither PySpark nor Docker nor the Kaggle archives; Spark regression checks, real-data counts, actual post-aggregation dates and live replay results must be generated using the commands in data/README.md and streaming/README.md. No data_quality.csv or replay_check.csv is supplied with invented values.

After successful runs, send Sai the actual per-retailer dates and Parquet paths, and record an independently reviewed sample store-item-week. Record actual commands, results, commit/PR and reviewer in team/pradyumna.md and team/meetings.md.

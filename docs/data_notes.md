# Data preparation and coverage — Pradyumna

## Sources and outputs
- Walmart M5: https://www.kaggle.com/competitions/m5-forecasting-accuracy/data — sales_train_evaluation.csv and calendar.csv.
- Corporación Favorita item-level competition: https://www.kaggle.com/competitions/favorita-grocery-sales-forecasting/data — train.csv and transactions.csv (optional additional coverage evidence).
- Each teammate downloads inputs under Kaggle competition rules. Keep raw archives, extracted records and generated Parquet local; no competition data redistribution is assumed.
- The full run used `m5-forecasting-accuracy.zip` (48,009,163 bytes) and `favorita-grocery-sales-forecasting.zip` (480,014,675 bytes) downloaded from those official competition pages. The Favorita archive supplied nested `train.csv.7z` and `transactions.csv.7z`. The local `data/source_manifest.json` records filenames, sizes, UTC timestamps, and SHA-256 checksums of the four validated CSVs. Identical retries are accepted. Different existing inputs fail instead of being overwritten.

## Weekly preparation
The existing Spark readers map M5 day codes to their calendar dates and read Favorita's item-level signed quantities. A Monday–Sunday week must be entirely within the raw input date bounds. Sales are cast to decimal(24,6) before summing, preserving fractional sales and negative returns within that precision. Zero M5 cells are valid observations. No customer/promotion fields are required by the weekly readers. Invalid required values are errors, not silently dropped.

The full-data audit measured the following values from the raw inputs and generated Parquet. Both runs used all stores, items and source dates without sampling.

| Retailer | First Monday | Last Monday | Stores | Items | Weeks | Weekly rows | Raw daily observations |
|---|---|---|---:|---:|---:|---:|---:|
| Walmart | 2011-01-31 | 2016-05-16 | 10 | 3,049 | 277 | 8,445,730 | 59,181,090 |
| Favorita | 2013-01-07 | 2017-08-07 | 54 | 4,035 | 240 | 23,411,750 | 125,497,040 |

Walmart daily observations are store-item-day cells from the wide sales file. Favorita daily observations are item-level source rows. Both outputs had zero duplicate, missing or unexpected weekly keys, null required values, invalid week starts, and retained partial boundary weeks. Walmart had 3,358,464 zero weekly observations, zero negative weekly observations and zero fractional weekly observations. Favorita had 358 zero, 672 negative and 1,374,701 fractional weekly observations. The raw Favorita inputs contained 7,795 negative and 8,191,095 fractional rows.

All six raw-to-weekly examples in [data_quality.csv](../results/data_quality.csv) matched exactly. Examples for the handoff follow.

| Retailer | Store | Item | Monday | Raw daily rows | Raw units | Parquet units | Difference |
|---|---|---|---|---:|---:|---:|---:|
| Walmart | CA_1 | FOODS_1_001 | 2016-05-16 | 7 | 1.000000 | 1.000000 | 0.000000 |
| Favorita | 7 | 452022 | 2013-01-07 | 1 | -1.000000 | -1.000000 | 0.000000 |

The audited endpoints support Sai's provisional 12-week validation and 12-week test calendar windows. Sai owns freezing the scored runs.

## Coverage and activity policy
- store_days: one row per retailer/store/calendar date in the observed sales horizon. covered=true means observable reporting, not guaranteed store operation. M5 explicit daily rows (including zero) count as evidence; Favorita recorded item rows or positive store transaction counts count as evidence. Otherwise covered=false represents unknown coverage, not confirmed closure.
- store_weeks: complete Monday–Sunday calendar weeks only, count distinct covered dates (0–7).
- item_activity: weekly introduction proxy. A store-item is considered active if it has a positive Walmart sale or any Favorita source row strictly before the week starts. The first observed week is false if introduced during that week; missing flags are false. For M5, explicit zeros count as observed reporting. Do not use a future sale or future last-seen date to infer historical activity. This proxy does not prove continuing availability or detect discontinuation.
- An absent store-item week can be imputed to zero **recorded sales** only with covered_days=7 and item_active=true. If fewer days are covered, missing observations are unknown; an observed partial-coverage sum may also be incomplete. Sai should exclude unknown/incomplete target or lag weeks from eligible evaluation rows, and record the exclusion counts. Keep negative observed sales distinct from missing values.
- Negative net units are legitimate recorded sales after returns; they are not necessarily negative demand. Any nonnegative planner order rule is a separate decision.

The coverage/activity outputs extend the Pradyumna-to-Sai contract agreed in discussion. The exact active-item proxy is an implementation choice for review with Sai.

| Retailer | Store-day rows | Unknown store-days | Store-week rows | Incomplete store-weeks | Item-activity rows |
|---|---:|---:|---:|---:|---:|
| Walmart | 19,410 | 0 | 2,770 | 0 | 6,692,239 |
| Favorita | 91,152 | 7,546 | 12,960 | 1,414 | 27,851,514 |

The Parquet readback verified all eight table schemas. Both retailers had zero covered-day counts outside 0–7 and zero null coverage or activity flags.

## Verification and handoff
On 2026-12-09, Codex ran the following checks on the Windows laptop against main commit `7ba762e`:

- `python checks/check_pradyumna.py --extract-only` passed with py7zr 1.1.4, including nested 7z, identical retry, manifest hashes, overwrite protection and rejection of the wrong Favorita schema.
- `docker compose run --rm --no-deps prepare check_weekly.py` passed for both retailer fixtures under Spark 3.5.3.
- `docker compose run --rm --no-deps prepare checks/check_pradyumna.py` passed the fixture checks for coverage, causal activity, batch reconciliation, stable event IDs, invalid event rejection, and file-source checkpoint restart and deduplication. The rerun passed a regression check that detects a 0.000001-unit mismatch. The container skipped the nested 7z fixture, which passed on the host.

The initial unauthenticated Kaggle API requests returned HTTP 401. Pradyumna downloaded both competition archives, and Codex validated the CSVs and completed the full-data run. Spark used one job at a time with four local worker threads, a 4 GiB driver heap and 128 initial shuffle partitions. Coverage reuses the distinct store-day evidence, and the audit reuses raw source rows across its checks through Spark's cache. Sample reconciliation compares exact six-decimal totals. The audit counts distinct partial boundary weeks directly.

The data handoff uses `data/weekly/<retailer>/`, `data/store_days/<retailer>/`, `data/store_weeks/<retailer>/` and `data/item_activity/<retailer>/` for `walmart` and `favorita`. Teammate review is pending.

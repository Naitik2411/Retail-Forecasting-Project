# Owner: Sai
# Status: starter file; implementation pending.
# Measure one-week-ahead errors and explain large misses.
# Input: Actual weekly units and predictions with method, split and run ID.
# Output: results/metrics.csv and results/figures/{model_comparison,forecast_examples}.png.
# TODO: Verify a one-to-one key match. Report row count, MAE, RMSE and improvement over the four-week average per retailer. Score the frozen winner on the held-out test weeks.
# Group evaluation task (Sai): implement the matched validation ablation specified
# in docs/group_requirements.md. Report pooled and per-week paired MAE differences
# and coverage in results/ablation.csv. Freeze selection before final test scoring.

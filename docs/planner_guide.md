# Planner walkthrough

1. Open [the local planner](http://127.0.0.1:8501) after following [docs/run_saved_dashboard.md](run_saved_dashboard.md). Start with 12 simulated units and zero incoming receipts.
2. Enter `walmart`, `CA_1`, and `FOODS_1_001`. Click **Show forecasts**. Choose target week `2016-05-16` and run `full-local-dec10-walmart`. The forecast is 7.7479069183760805. Historical sales appear for prior completed weeks through the forecast origin.
3. Enter an approved order and click **Save decision**. Reopen the same forecast; the suggestion stays the same and the saved approval remains. Another run for the same product has its own decision.
4. Look up an unknown item and verify the empty result. Then enter `favorita`, `1`, and `1000866`, choose `2017-08-07` and `full-local-dec10-favorita`, and confirm the forecast 4.27447396592979.
5. Record the tester, run ID, forecast key, expected and observed quantities, and restart result in the meeting log when a teammate operates the planner.

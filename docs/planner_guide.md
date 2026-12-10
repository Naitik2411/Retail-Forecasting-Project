# Planner walkthrough

1. Open [the local planner](http://127.0.0.1:8501). For the fixture, enter `walmart`, `CA_1`, and `DEMO_ITEM`. Start with 12 simulated units and zero incoming receipts.
2. Click **Show forecasts**. Choose a target week, method and run. Check the forecast, origin and run ID against the scored file. With the fixture, the January 13 forecast is 35.5 units and the suggestion is 24. Historical sales appear when a history file has been loaded.
3. Enter 19 units and click **Save decision**. Reopen the same forecast. The suggestion should remain 24 and the saved approval should be 19. Another run for the same product has its own decision.
4. Look up an unknown item and verify the empty result. Then repeat the lookup with one real forecast from Sai and compare the displayed value with his file.
5. For the independent walkthrough, record the tester, run ID, forecast key, expected and observed quantities, restart result, and any confusing step in the meeting log. Only the teammate who operates the planner can supply this evidence.

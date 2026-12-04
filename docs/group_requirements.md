# Group project acceptance criteria

Owners: Pradyumna, Sai and Naitik. Use this page at each handoff. Link a dated result and its reviewer before marking an item complete. The existing Spark preparation check has passed on synthetic examples. All real-data and user-facing checks below are pending.

| Requirement | Deliverable and acceptance check | Lead and reviewer |
|---|---|---|
| Breadth across cases | Run Walmart M5 and item-level Favorita independently. Record actual store, item, date and scored-row coverage for each. Compare improvement over each retailer’s own four-week baseline. | Pradyumna prepares both cases. Sai reconciles the evaluated populations. |
| Multiple functional components | Track one forecast from raw daily rows to weekly Parquet, features, frozen model, PostgreSQL and planner screen. Close its week through Kafka replay and reconcile the observed total. Save the run ID and key at every handoff. | Pradyumna → Sai → Naitik; all three sign off on the same trace. |
| Cross-disciplinary analysis | Pair technical error metrics with simulated unmet demand and inventory carried. Have a teammate operate the planner, explain the recommendation, override it and recover the saved decision. Record confusion or misleading labels and the change made. | Naitik runs the simulation and walkthrough. Pradyumna reviews data caveats. |
| Methods and depth | Compare last-week sales, four-week mean, Ridge and random forest. Run the controlled ablation below. Record dates, settings, eligible rows, metric values and limitations separately for each retailer. | Sai runs the experiments. Pradyumna reviews calendar alignment. |
| Prototype quality | A second team member follows the setup instructions, runs the fixture, replays events twice, reloads predictions twice, and checks that the saved override survives restart. Check the hosted dashboard and scheduled job. Capture actual failures and fixes. | Naitik leads. Sai checks the displayed prediction against his scored file. |
| Critical discussion and synthesis | Explain one case where the forecast changes a reorder decision, whether that decision helps under the simulation, and how missing coverage, returns, stockouts or bulk sales limit the claim. Explain discrepancies between retailers, even if a benchmark wins both. | Each owner supplies evidence for the same case. All review the interpretation. |
| Collaboration and accountability | File ownership, real commit or PR references, meeting decisions, cross-reviews and three individual contribution statements. Each member completes the instructor’s peer assessment when issued. | Each person updates their own log. Naitik coordinates the submission. |

The instructor’s 30–40% scope increase per additional member is a planning heuristic. The additional retailer and cross-retailer experiment extend the single-retailer forecasting study. Replay, simulated replenishment and the deployed planner extend it into an operational prototype. The 70% shared / 30% individual split was supplied as an example; confirm the actual weighting against the course grading instructions.

## Controlled ablation

Sai runs each trained method twice per retailer. Run A uses Lag1 and Lag2. Run B adds the trailing four-week mean. Hold the split, training and scoring rows, model settings and seed fixed within each pair. Construct the eligible rows using the full feature set first. On the 12 validation weeks report MAE, RMSE, counts and paired MAE change (B minus A) overall and by week. Show whether a gain is widespread or driven by one unusually large week. Record in `results/ablation.csv`; include retailer, model, run IDs, feature set, period, row count and errors. Use validation to choose the configuration, freeze it, then evaluate the winner and reference baseline on the final 12 weeks.

## Submission review

- **December 5:** record the real-data handoff for each retailer and a database load of the fixture.
- **December 7:** collect frozen run IDs, exact evaluation dates, the ablation table and the integrated replay comparison.
- **December 8:** rehearse the planner walkthrough and collect actual setup, retry and deployment results. Record issues in the meeting log.
- **December 9:** reconcile report claims against saved runs, finalize each member’s contribution statement and verify submission. Record partial coverage or missing evidence explicitly.

[Architecture](architecture.md) · [Planner guide](planner_guide.md) · [Meeting and review log](../team/meetings.md) · [Report checklist](../report/README.md)

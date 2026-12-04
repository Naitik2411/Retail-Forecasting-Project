# Planner guide and usability check

Owner: Naitik. Draft walkthrough for the planned interface. Update labels, URL and screenshots after deployment and have a teammate follow the guide unassisted.

1. Open the deployed dashboard using the URL in the deployment notes. Select retailer, store, item and target week.
2. Read the predicted units, forecast cutoff and model version. Check how the previous weeks compare. Recorded sales may understate demand when inventory was unavailable.
3. Review projected stock and the suggested order. Starting stock, receipts and lead time are simulation assumptions. Confirm the ordering unit, particularly for Favorita items sold in fractional quantities.
4. Approve or adjust the quantity and save. Refresh and verify that the original suggestion and the approved value are both visible.
5. Once the historical replay week closes, compare the forecast against observed sales. For an empty selection or a stale forecast, check the latest successful run before approving an order.

## Record the real walkthrough

Tester, date, run ID, selected item/week, intended task, outcome, confusing step, fix and retest outcome. Include an empty-data case and a saved override after restart. Add screenshots only from the working application.

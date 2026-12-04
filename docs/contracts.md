# Project handoffs

Owners: Pradyumna (weekly data), Sai (predictions), Naitik (storage and planner).

## Pradyumna to Sai

One row per retailer, store_id, item_id and week_start. Identifiers are strings, week_start is a Monday date and weekly_units is decimal. Confirm calendar coverage before filling absent observations.

## Sai to Naitik

Each row has retailer, store_id, item_id, target_week, forecast_origin, method, run_id and predicted_units. target_week is a Monday. forecast_origin is the information cutoff. The unique key is retailer, store_id, item_id, target_week, method and run_id. See tests/fixtures/forecasts.csv for a synthetic example. That file is Naitik’s loader fixture; Sai owns its column definitions. Record observed sales separately after the week closes.

## Pradyumna to Naitik

A sales.daily event identifies its retailer, store, item, business date, signed units and stable event ID. Replay totals must match the corresponding batch week.

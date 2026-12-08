-- Owner: Naitik
-- Status: starter file; implementation pending.
-- Define forecasts, run metadata and planner order records.
-- Input: Prediction fields in docs/contracts.md and replenishment decisions.
-- Output: PostgreSQL tables, primary keys, foreign keys and lookup indexes.
-- TODO: Define a unique forecast key, numeric types for fractional units and a link from each planner order to its original forecast.
CREATE TABLE IF NOT EXISTS forecasts ( 
    retailer        TEXT    NOT NULL,
    store_id        TEXT    NOT NULL,
    item_id         TEXT    NOT NULL,
    target_week     DATE    NOT NULL,
    forecast_origin DATE    NOT NULL,
    method          TEXT    NOT NULL,
    run_id          TEXT    NOT NULL,
    predicted_units NUMERIC NOT NULL,
    PRIMARY KEY (retailer, store_id, item_id, target_week, method, run_id)
);

CREATE TABLE IF NOT EXISTS planner_orders (
    retailer        TEXT    NOT NULL,
    store_id        TEXT    NOT NULL,
    item_id         TEXT    NOT NULL,
    target_week     DATE    NOT NULL,
    method          TEXT    NOT NULL,
    run_id          TEXT    NOT NULL,
    suggested_units NUMERIC NOT NULL CHECK (suggested_units >= 0),
    approved_units  NUMERIC NOT NULL CHECK (approved_units >= 0),

    PRIMARY KEY (retailer, store_id, item_id, target_week, method, run_id),

    FOREIGN KEY (retailer, store_id, item_id, target_week, method, run_id)
        REFERENCES forecasts (retailer, store_id, item_id, target_week, method, run_id)
);
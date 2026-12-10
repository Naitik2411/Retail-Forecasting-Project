-- Planner schema. Safe to reapply to an existing project volume.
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
);CREATE TABLE IF NOT EXISTS weekly_actuals (
    retailer TEXT NOT NULL,
    store_id TEXT NOT NULL,
    item_id TEXT NOT NULL,
    week_start DATE NOT NULL CHECK (EXTRACT(ISODOW FROM week_start) = 1),
    weekly_units NUMERIC NOT NULL,
    PRIMARY KEY (retailer, store_id, item_id, week_start)
);
CREATE TABLE IF NOT EXISTS weekly_publications (
    run_id TEXT PRIMARY KEY,
    forecast_count BIGINT NOT NULL CHECK (forecast_count > 0),
    published_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP
);

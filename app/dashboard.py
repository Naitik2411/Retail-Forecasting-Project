from __future__ import annotations

from decimal import Decimal
from typing import Mapping, Sequence, TYPE_CHECKING
from pathlib import Path
import json

if __package__:
    from .replenishment import order_increment, suggest_order
else:
    from replenishment import order_increment, suggest_order

if TYPE_CHECKING:
    from psycopg import Connection


def list_forecasts(
    connection: Connection,
    *,
    retailer: str,
    store_id: str,
    item_id: str,
) -> Sequence[Mapping[str, object]]:
    """List published forecasts for the selected series, including target week, method and
    run ID."""
    from psycopg.rows import dict_row

    query = """
        SELECT f.target_week, f.forecast_origin, f.method, f.run_id, f.predicted_units,
               o.suggested_units, o.approved_units
        FROM forecasts AS f
        LEFT JOIN planner_orders AS o USING (retailer, store_id, item_id, target_week, method, run_id)
        WHERE f.retailer = %s AND f.store_id = %s AND f.item_id = %s
        ORDER BY target_week DESC, forecast_origin DESC, method, run_id
    """

    with connection.cursor(row_factory=dict_row) as cursor:
        cursor.execute(query, (retailer, store_id, item_id))
        return cursor.fetchall()


def load_planner_view(
    connection: Connection,
    forecast_key: Mapping[str, object],
) -> Mapping[str, object]:
    """Load the selected run, saved quantities and up to eight completed history weeks."""
    from psycopg.rows import dict_row
    with connection.cursor(row_factory=dict_row) as cursor:
        cursor.execute("""
            SELECT f.*, o.suggested_units, o.approved_units
              FROM forecasts f LEFT JOIN planner_orders o
              USING (retailer,store_id,item_id,target_week,method,run_id)
             WHERE (f.retailer,f.store_id,f.item_id,f.target_week,f.method,f.run_id)
                 = (%(retailer)s,%(store_id)s,%(item_id)s,%(target_week)s,%(method)s,%(run_id)s)
        """, forecast_key)
        forecast = cursor.fetchone()
        if forecast is None:
            raise LookupError("The selected forecast is no longer available.")
        cursor.execute("""
            SELECT week_start,weekly_units FROM weekly_actuals
             WHERE (retailer,store_id,item_id) = (%(retailer)s,%(store_id)s,%(item_id)s)
               AND week_start + 6 <= %(forecast_origin)s
             ORDER BY week_start DESC LIMIT 8
        """, forecast)
        return {"forecast": forecast, "history": list(reversed(cursor.fetchall()))}


def save_planner_decision(
    connection: Connection,
    forecast_key: Mapping[str, object],
    *,
    suggested_units: Decimal,
    approved_units: Decimal,
) -> None:
    """Persist an approved quantity against the selected forecast while retaining the
    original suggestion."""
    for units in (suggested_units, approved_units):
        if not units.is_finite() or units < 0:
            raise ValueError("Order quantities must be finite and nonnegative.")

    query = """
        INSERT INTO planner_orders (
            retailer, store_id, item_id, target_week, method, run_id,
            suggested_units, approved_units
        )
        VALUES (
            %(retailer)s, %(store_id)s, %(item_id)s, %(target_week)s,
            %(method)s, %(run_id)s, %(suggested_units)s, %(approved_units)s
        )
        ON CONFLICT (retailer, store_id, item_id, target_week, method, run_id)
        DO UPDATE SET approved_units = EXCLUDED.approved_units
    """

    params = {
        **forecast_key,
        "suggested_units": suggested_units,
        "approved_units": approved_units,
    }

    with connection.transaction():
        with connection.cursor() as cursor:
            cursor.execute(query, params)

def main() -> None:
    """Render the planner workflow, including empty selections, simulated-stock labels and
    confirmation of saved edits."""
    import os

    import psycopg
    import streamlit as st

    st.title("Retail sales forecasts")

    with st.form("forecast_lookup"):
        retailer = st.text_input("Retailer", value="walmart")
        store_id = st.text_input("Store", value="CA_1")
        item_id = st.text_input("Item", value="DEMO_ITEM")
        on_hand = st.number_input("Simulated units in stock", min_value=0, value=12)
        incoming = st.number_input("Units arriving by delivery", min_value=0, value=0)
        submitted = st.form_submit_button("Show forecasts")

    db_settings = {
        "host": os.environ["PGHOST"],
        "dbname": os.environ["POSTGRES_DB"],
        "user": os.environ["POSTGRES_USER"],
        "password": os.environ["POSTGRES_PASSWORD"],
    }
    if submitted:
        series = {
            "retailer": retailer.strip(),
            "store_id": store_id.strip(),
            "item_id": item_id.strip(),
        }
        with psycopg.connect(**db_settings) as connection:
            rows = list_forecasts(connection, **series)
        if not rows:
            st.session_state.pop("selection", None)
            st.info("No forecasts found for this retailer, store, and item.")
            return

        st.session_state["selection"] = (series, rows, on_hand, incoming)
        st.session_state.pop("forecast_choice", None)

    if "selection" not in st.session_state:
        return
    series, rows, on_hand, incoming = st.session_state["selection"]
    index = st.selectbox("Target week, method and run", range(len(rows)),
                         format_func=lambda i: f"{rows[i]['target_week']} | {rows[i]['method']} | {rows[i]['run_id']}",
                         key="forecast_choice")
    key = {**series, **{field: rows[index][field] for field in ("target_week", "method", "run_id")}}
    with psycopg.connect(**db_settings) as connection:
        view = load_planner_view(connection, key)
    forecast = view["forecast"]
    config = json.loads((Path(__file__).resolve().parents[1] / "config/inventory.json").read_text())
    increment = order_increment(config, series["retailer"], series["item_id"])
    order = forecast["suggested_units"]
    if order is None:
        order = suggest_order(Decimal(str(forecast["predicted_units"])), Decimal(str(on_hand)),
                              Decimal(str(incoming)), lead_time_days=config["lead_time_days"],
                              review_period_days=config["review_period_days"], order_increment=increment)
    state_key = (tuple(key.values()), on_hand, incoming)
    if st.session_state.get("approval_for") != state_key or submitted:
        saved = forecast["approved_units"]
        st.session_state["approval_input"] = float(order if saved is None else saved)
        st.session_state["approval_for"] = state_key
    st.dataframe([forecast], hide_index=True)
    st.metric("Suggested order", f"{order} units")
    st.caption(f"Order increment {increment}. Simulated lead time {config['lead_time_days']} days.")
    if view["history"]:
        st.dataframe(view["history"], hide_index=True)
    else:
        st.info("No completed sales history has been loaded for this forecast cutoff.")
    with st.form("planner_approval"):
        approved = st.number_input(
            "Units to approve", min_value=0.0, step=float(increment), key="approval_input"
        )
        save_clicked = st.form_submit_button("Save decision")

    if save_clicked:
        if Decimal(str(approved)) % increment:
            st.error(f"Enter a multiple of {increment} units.")
            return
        with psycopg.connect(**db_settings) as connection:
            save_planner_decision(
                connection, key, suggested_units=order, approved_units=Decimal(str(approved))
            )
        st.success(f"Saved the decision: {approved} units approved.")


if __name__ == "__main__":
    main()

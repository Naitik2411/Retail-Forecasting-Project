# Owner: Naitik
# Status: starter file; implementation pending.
# Build the planner interface.
# Input: Published PostgreSQL forecasts, history, simulated inventory and saved planner orders.
# Output: A deployed view allowing selection by retailer, store, item and target week.
# TODO: Show forecast, model version, original suggestion and approved quantity. Preserve the planner’s edit on refresh. Handle empty data and visibly label simulated inventory.

from __future__ import annotations

from decimal import Decimal
from typing import Mapping, Sequence, TYPE_CHECKING
from replenishment import suggest_order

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
    """Fetch the exact forecast, history, simulated inventory, suggested order and saved
    edit using the six-field forecast key."""
    raise NotImplementedError("load_planner_view is a project starter.")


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

        latest = rows[0]
        order = suggest_order(
            predicted_units=Decimal(str(latest["predicted_units"])),
            on_hand=Decimal(on_hand),
            incoming_receipts=Decimal(incoming),
            lead_time_days=2,
            review_period_days=7,
            order_increment=Decimal("1"),
        )
        st.session_state["selection"] = {
            "rows": rows,
            "order": latest["suggested_units"] if latest["suggested_units"] is not None else order,
            "key": {
                **series,
                "target_week": latest["target_week"],
                "method": latest["method"],
                "run_id": latest["run_id"],
            },
        }
        st.session_state["approval_input"] = int(latest["approved_units"] if latest["approved_units"] is not None else order)

    selection = st.session_state.get("selection")
    if selection is None:
        return

    key = selection["key"]
    st.dataframe(selection["rows"], hide_index=True)
    st.metric("Suggested order", f"{selection['order']} units")
    st.caption(
        f"Approving {key['item_id']} at {key['store_id']} for {key['target_week']} "
        f"(run {key['run_id']}). This demo assumes a two-day delivery time and whole-unit orders."
    )

    with st.form("planner_approval"):
        approved = st.number_input(
            "Units to approve", min_value=0, step=1, key="approval_input"
        )
        save_clicked = st.form_submit_button("Save decision")

    if save_clicked:
        with psycopg.connect(**db_settings) as connection:
            save_planner_decision(
                connection, key, suggested_units=selection["order"], approved_units=Decimal(approved)
            )
        st.success(f"Saved the decision: {approved} units approved.")


if __name__ == "__main__":
    main()

# Owner: Naitik
# Status: starter file; implementation pending.
# Build the planner interface.
# Input: Published PostgreSQL forecasts, history, simulated inventory and saved planner orders.
# Output: A deployed view allowing selection by retailer, store, item and target week.
# TODO: Show forecast, model version, original suggestion and approved quantity. Preserve the planner’s edit on refresh. Handle empty data and visibly label simulated inventory.

from __future__ import annotations

from decimal import Decimal
from typing import Mapping, Sequence, TYPE_CHECKING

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
        SELECT target_week, forecast_origin, method, run_id, predicted_units
        FROM forecasts
        WHERE retailer = %s AND store_id = %s AND item_id = %s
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
    approved_units: Decimal,
) -> None:
    """Persist an approved quantity against the selected forecast while retaining the
    original suggestion."""
    raise NotImplementedError("save_planner_decision is a project starter.")


def main() -> None:
    """Render the planner workflow, including empty selections, simulated-stock labels and
    confirmation of saved edits."""
    raise NotImplementedError("main is a project starter.")


if __name__ == "__main__":
    main()

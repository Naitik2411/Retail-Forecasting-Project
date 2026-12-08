# Owner: Naitik
# Status: starter file; implementation pending.
# Turn forecasts into suggested orders under the agreed inventory assumptions.
# Input: Nonnegative planning demand, stock, receipts, lead time and config/inventory.json.
# Output: Order suggestions plus results/inventory_comparison.csv for baseline and selected method.
# TODO: Keep original forecasts for model scoring. Simulate the same starting stocks and receipts under both policies. Compare unmet units and average inventory; check rounding for fractional goods.

from __future__ import annotations

from decimal import Decimal, ROUND_CEILING
from typing import Mapping, TYPE_CHECKING

if TYPE_CHECKING:
    from pyspark.sql import DataFrame


def suggest_order(
    predicted_units: Decimal,
    on_hand: Decimal,
    incoming_receipts: Decimal,
    *,
    lead_time_days: int,
    review_period_days: int,
    order_increment: Decimal,
) -> Decimal:
    """Project stock at delivery and round the nonnegative order to the item increment;
    preserve raw forecasts for scoring."""
    if not 0 <= lead_time_days <= review_period_days:
        raise ValueError("Lead time must be within the planning period.")
    if order_increment <= 0:
        raise ValueError("Order increment must be positive.")
    if on_hand < 0 or incoming_receipts < 0:
        raise ValueError("Stock and incoming receipts must be nonnegative.")

    zero = Decimal("0")
    daily_demand = max(predicted_units, zero) / 7

    demand_before_delivery = daily_demand * lead_time_days
    stock_at_delivery = max(zero, on_hand + incoming_receipts - demand_before_delivery)

    remaining_days = review_period_days - lead_time_days
    units_needed = max(zero, daily_demand * remaining_days - stock_at_delivery)

    increments = (units_needed / order_increment).to_integral_value(
        rounding=ROUND_CEILING
    )
    return increments * order_increment


def simulate_inventory(
    history: DataFrame,
    predictions: DataFrame,
    config: Mapping[str, object],
) -> DataFrame:
    """Simulate receipts, demand, returns and stock chronologically, emitting unmet units
    and on-hand inventory."""
    raise NotImplementedError("simulate_inventory is a project starter.")


def compare_policies(baseline: DataFrame, winner: DataFrame) -> DataFrame:
    """Summarize the two simulations over identical products, dates and initial-stock
    scenarios for inventory_comparison.csv."""
    raise NotImplementedError("compare_policies is a project starter.")

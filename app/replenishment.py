# Owner: Naitik
# Status: starter file; implementation pending.
# Turn forecasts into suggested orders under the agreed inventory assumptions.
# Input: Nonnegative planning demand, stock, receipts, lead time and config/inventory.json.
# Output: Order suggestions plus results/inventory_comparison.csv for baseline and selected method.
# TODO: Keep original forecasts for model scoring. Simulate the same starting stocks and receipts under both policies. Compare unmet units and average inventory; check rounding for fractional goods.

from __future__ import annotations

from decimal import Decimal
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
    raise NotImplementedError("suggest_order is a project starter.")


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

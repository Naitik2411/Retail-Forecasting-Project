# Owner: Sai
# Status: starter file; implementation pending.
# Implement regression tests for forecast timing.
# Input: Tiny hand-calculated store-item histories.
# Output: Tests for modeling/features.py and baselines.py.
# TODO: Cover two stores with the same item, an unobserved week and a target-week sales change. Verify the latter cannot change its own forecast.

from __future__ import annotations

from unittest import skip


@skip("Pending test implementation; remove this marker when the assertions are ready.")
def test_lags_are_store_specific() -> None:
    """Check that two stores selling the same item retain independent sales histories."""
    raise NotImplementedError("test_lags_are_store_specific is a project starter.")


@skip("Pending test implementation; remove this marker when the assertions are ready.")
def test_missing_week_preserves_calendar_lag() -> None:
    """Check a hand-calculated series with a missing week and its first eligible four-week
    forecast."""
    raise NotImplementedError("test_missing_week_preserves_calendar_lag is a project starter.")


@skip("Pending test implementation; remove this marker when the assertions are ready.")
def test_target_sales_do_not_change_predictors() -> None:
    """Change the target-week sales and verify that its predictors and baseline forecasts
    stay identical."""
    raise NotImplementedError("test_target_sales_do_not_change_predictors is a project starter.")

"""Hand-calculated planner checks using two consecutive synthetic weeks."""
from datetime import date, timedelta
from decimal import Decimal
from types import SimpleNamespace

import pytest
from app.replenishment import simulate_series


def test_delivery_returns_and_gap_reset():
    weeks = [date(2020, 1, 6) + timedelta(weeks=i) for i in (0, 1, 3)]
    rows = [SimpleNamespace(target_week=w, weekly_units=a, predicted_units=p)
            for w, a, p in zip(weeks, [14, -7, 14], [14, 0, 14])]
    config = dict(lead_time_days=2, incoming_receipts=0, initial_stocks=[0, 14],
                  default_increment=1, item_increments={})
    out = list(simulate_series((("walmart","CA_1","demo","baseline","fixture"), rows), config))
    assert [r[8] for r in out] == [10,0,10,0,0,0]
    assert [r[9] for r in out] == [4,0,4,0,0,0]
    assert [r[11] for r in out] == [True,False,True,True,False,True]
    assert out[0][10] == pytest.approx(20/7)
    assert out[1][10] == 4


def test_fractional_order_increment():
    from app.replenishment import suggest_order
    assert suggest_order(Decimal("7.1"), Decimal(0), Decimal(0), lead_time_days=0,
                         review_period_days=7, order_increment=Decimal(".25")) == Decimal("7.25")


def test_exact_whole_pack_with_two_day_lead():
    from app.replenishment import suggest_order
    assert suggest_order(Decimal(101), Decimal(100), Decimal(0), lead_time_days=2,
                         review_period_days=7, order_increment=Decimal(1)) == Decimal(1)

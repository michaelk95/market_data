"""Tests for market_data.market_clock."""

from datetime import date, datetime
from zoneinfo import ZoneInfo

import pytest

from market_data.market_clock import last_completed_session

_NY = ZoneInfo("America/New_York")


@pytest.mark.parametrize(("now", "expected"), [
    (datetime(2026, 9, 2, 4, 0, tzinfo=_NY), date(2026, 9, 1)),    # the nightly run
    (datetime(2026, 9, 2, 12, 0, tzinfo=_NY), date(2026, 9, 1)),   # today is still trading
    (datetime(2026, 9, 2, 18, 0, tzinfo=_NY), date(2026, 9, 2)),
    (datetime(2026, 9, 6, 12, 0, tzinfo=_NY), date(2026, 9, 4)),   # a Sunday
    (datetime(2026, 9, 7, 4, 0, tzinfo=_NY), date(2026, 9, 4)),    # Monday morning
    (datetime(2026, 9, 2, 23, 0, tzinfo=ZoneInfo("UTC")), date(2026, 9, 2)),
])
def test_last_completed_session(now, expected):
    assert last_completed_session(now) == expected

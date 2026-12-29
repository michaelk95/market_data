"""Which US trading sessions are over.

A bar downloaded while its session is still open is a snapshot, not a daily
bar. Every price download is cut at ``last_completed_session``.
"""

from __future__ import annotations

from datetime import date, datetime, time, timedelta

import pandas as pd

# 16:00 close plus time for closing prints, and the 17:00 futures settlement.
SESSION_OVER = time(17, 0)
SESSION_OPEN = time(9, 30)


def now_new_york() -> datetime:
    """Return the current time in New York."""
    return pd.Timestamp.now(tz="America/New_York").to_pydatetime()


def last_completed_session(now: datetime | None = None) -> date:
    """Return the newest weekday whose session is over.

    Exchange holidays are not known here. On one, callers ask the provider
    for a bar that does not exist, which costs a request and nothing else.
    """
    now = now or now_new_york()
    day = now.date()
    if now.time() < SESSION_OVER:
        day -= timedelta(days=1)
    while day.weekday() >= 5:
        day -= timedelta(days=1)
    return day


def report_time_marker(now: datetime | None = None) -> str:
    """Return the ``report_time_marker`` of a snapshot taken at *now*."""
    clock = (now or now_new_york()).time()
    if clock < SESSION_OPEN:
        return "pre-market"
    return "during-hours" if clock < time(16, 0) else "post-market"

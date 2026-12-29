"""Yahoo's per-ticker ``.info`` snapshot, asked for once a day per ticker.

Fundamentals and analyst estimates are two halves of the same response, so
whichever step runs second reuses what the first one fetched.
"""

from __future__ import annotations

from datetime import date

import yfinance as yf

from market_data.resilience import yf_retry

_fetched: dict[tuple[str, date], dict] = {}


def is_cached(symbol: str) -> bool:
    """Say whether ``get_info`` would answer without a request."""
    return (symbol, date.today()) in _fetched


@yf_retry
def get_info(symbol: str) -> dict:
    """Return Yahoo's info dict for *symbol*. Raises on network failure."""
    key = (symbol, date.today())
    if key not in _fetched:
        _fetched[key] = yf.Ticker(symbol).info or {}
    return _fetched[key]

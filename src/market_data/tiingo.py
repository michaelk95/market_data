"""Daily prices from Tiingo, for delisted companies that Yahoo has dropped.

Used by the backfill only, and only if ``TIINGO_API_KEY`` is set (environment
or ``.env``; free at https://www.tiingo.com). The free plan covers 500 symbols
a month and 50 requests an hour. Prices are adjusted for splits and dividends,
like Yahoo's.
"""

from __future__ import annotations

import os
from datetime import date

import pandas as pd
import requests

from market_data.flat_tables import OHLCV_FLAT_COLS
from market_data.resilience import requests_retry

_URL = "https://api.tiingo.com/tiingo/daily/{symbol}/prices"


def api_key() -> str | None:
    """Return the key, or None if there isn't one."""
    from dotenv import load_dotenv

    load_dotenv()
    return os.environ.get("TIINGO_API_KEY", "").strip() or None


@requests_retry
def fetch_date_range(symbol: str, start: date, end: date, key: str) -> pd.DataFrame:
    """Return adjusted daily bars in the flat OHLCV layout; empty if Tiingo has none."""
    response = requests.get(
        _URL.format(symbol=symbol),
        params={"startDate": str(start), "endDate": str(end)},
        headers={"Authorization": f"Token {key}"},
        timeout=60,
    )
    if response.status_code == 404:  # not a Tiingo ticker
        return pd.DataFrame(columns=OHLCV_FLAT_COLS)
    response.raise_for_status()
    bars = pd.DataFrame(response.json())
    if bars.empty:
        return pd.DataFrame(columns=OHLCV_FLAT_COLS)
    prices = ["open", "high", "low", "close", "volume"]
    flat = bars[[f"adj{name.capitalize()}" for name in prices]].set_axis(prices, axis=1)
    flat.insert(0, "symbol", symbol)
    flat.insert(0, "date", pd.to_datetime(bars["date"]).dt.date)
    return flat.dropna(subset=["close"]).reset_index(drop=True)

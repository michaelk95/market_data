"""Which stocks were in the S&P 500 on a given date, and where their prices are.

``data/constituent_history.parquet`` is written by ``fetch_constituent_history``.
This module only reads it, so consumers need no network code.
"""

from __future__ import annotations

from pathlib import Path

import pandas as pd

FILE_NAME = "constituent_history.parquet"


def load_constituents(data_dir: Path) -> pd.DataFrame:
    """Return S&P 500 membership spells since 1996, one row per spell.

    Columns:
        ticker: The ticker the company traded under at the time.
        symbol: The symbol its prices are stored under in the ``ohlcv`` table,
            that is its latest ticker (FB's spell has META). Missing if another
            company has taken the ticker over since: those prices aren't its.
        company, index: Company name; always ``SP500``.
        date_added: First day in the index.
        date_removed: First day no longer in it. NaT for a current member.
        exit_reason: Why the spell ended (``acquired``, ``market cap``,
            ``rename``, ...). Missing for a current member.

    Raises:
        FileNotFoundError: if the file is missing or predates these columns.
    """
    path = Path(data_dir) / FILE_NAME
    if path.exists():
        rows = pd.read_parquet(path)
        if "exit_reason" in rows.columns:
            return rows
    raise FileNotFoundError(
        f"no current {FILE_NAME} in {data_dir}: run market-data-fetch-constituent-history"
    )

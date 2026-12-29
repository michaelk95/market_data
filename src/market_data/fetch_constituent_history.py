"""
fetch_constituent_history.py
----------------------------
Download S&P 500 membership since 1996 and work out where each member's prices are.

Source: https://github.com/fja05680/sp500 (MIT licence). Two of its files:

  S&P 500 Ticker Intervals.csv   one row per membership spell, under the ticker
                                 the company used at the time
  inputs/sp500_changes.csv       every addition and removal with its reason,
                                 renames included

Yahoo files a company's whole price history under its latest ticker, so a spell
under an old ticker is linked to the current one by following the renames.

Output: ``data/constituent_history.parquet``; see ``constituents.load_constituents``
for the columns. There is no free source like this for the Russell 2000.

CLI:  market-data-fetch-constituent-history
"""

from __future__ import annotations

import argparse
import io
import logging
import re
import sys
from pathlib import Path

import pandas as pd
import requests

from market_data.config import cfg
from market_data.constituents import FILE_NAME
from market_data.resilience import requests_retry

logger = logging.getLogger(__name__)

_REPO_URL = "https://raw.githubusercontent.com/fja05680/sp500/master/"
INTERVALS_URL = _REPO_URL + "S%26P%20500%20Ticker%20Intervals.csv"
CHANGES_URL = _REPO_URL + "inputs/sp500_changes.csv"

# Tickers whose spells have different names but belong to one company (PG&E).
_SAME_COMPANY = {"PCG"}

_COLUMNS = [
    "ticker", "symbol", "company", "index", "date_added", "date_removed", "exit_reason",
]


@requests_retry
def _fetch_raw(url: str) -> str:
    """Download one CSV file and return its text."""
    resp = requests.get(url, timeout=30)
    resp.raise_for_status()
    return resp.text


def _read(raw: str, required: set[str]) -> pd.DataFrame:
    # keep_default_na: a company once traded under the ticker "NA".
    df = pd.read_csv(io.StringIO(raw), dtype=str, keep_default_na=False)
    df.columns = [c.strip() for c in df.columns]
    if missing := required - set(df.columns):
        raise ValueError(f"missing columns {sorted(missing)}; got {df.columns.tolist()}")
    return df.apply(lambda column: column.str.strip())


def parse_history(intervals_csv: str, changes_csv: str) -> pd.DataFrame:
    """Turn the two source files into the constituent history table."""
    spells = _read(intervals_csv, {"ticker", "company", "start_date", "end_date"})
    changes = _read(changes_csv, {"date", "action", "ticker", "reason", "related"})
    spells = spells[spells["ticker"] != ""].copy()
    spells["date_added"] = pd.to_datetime(spells["start_date"])
    spells["date_removed"] = pd.to_datetime(spells["end_date"].replace("", None))

    removals = changes[changes["action"] == "remove"]
    reason = {(r.ticker, r.date): r.reason for r in removals.itertuples()}
    renamed = {
        (r.ticker, r.date): r.related for r in removals.itertuples() if r.reason == "rename"
    }
    spells["exit_reason"] = [
        reason.get((s.ticker, s.end_date), "unknown") if s.end_date else None
        for s in spells.itertuples()
    ]

    by_ticker: dict[str, list] = {}
    for spell in spells.itertuples():
        by_ticker.setdefault(spell.ticker, []).append(spell)

    def same_company(spell, later) -> bool:
        if spell.company == later.company or spell.ticker in _SAME_COMPANY:
            return True
        # "Jabil Circuit" and "Jabil" are one company. A buyout ends that: Dell
        # Computer and today's Dell Technologies are different securities.
        first_words = {re.split(r"\W+", s.company.lower())[0] for s in (spell, later)}
        return spell.exit_reason != "acquired" and len(first_words) == 1

    def next_spell(spell):
        """The company's next spell: after a rename, or back in the index later."""
        new_ticker = renamed.get((spell.ticker, spell.end_date))
        for later in by_ticker.get(new_ticker or spell.ticker, []):
            if new_ticker:
                if later.start_date <= spell.end_date and (
                    not later.end_date or later.end_date > spell.end_date
                ):
                    return later
            elif later.start_date > spell.start_date and same_company(spell, later):
                return later
        return None

    def price_symbol(spell) -> str | None:
        while spell.end_date and (following := next_spell(spell)):
            spell = following
        if any(s.start_date > spell.start_date for s in by_ticker[spell.ticker]):
            return None  # the ticker belongs to another company now
        return spell.ticker.replace(".", "-")  # BRK.B is BRK-B on Yahoo

    spells["symbol"] = pd.Series(
        [price_symbol(s) for s in spells.itertuples()], index=spells.index, dtype=object
    )
    spells["index"] = "SP500"
    return spells[_COLUMNS].sort_values(["ticker", "date_added"], ignore_index=True)


def run(out_path: Path) -> pd.DataFrame:
    """Fetch the S&P 500 membership history and write it to *out_path*."""
    logger.info("Fetching S&P 500 constituent history from fja05680/sp500...")
    df = parse_history(_fetch_raw(INTERVALS_URL), _fetch_raw(CHANGES_URL))
    current = int(df["date_removed"].isna().sum())
    if not 480 <= current <= 520:
        raise ValueError(f"{current} current members; expected about 503")

    out_path.parent.mkdir(parents=True, exist_ok=True)
    tmp = out_path.with_name(out_path.stem + ".tmp.parquet")
    df.to_parquet(tmp, index=False)
    tmp.replace(out_path)
    logger.info(
        "Saved %d membership spells of %d tickers (%d current members) to %s",
        len(df), df["ticker"].nunique(), current, out_path,
    )
    return df


def main() -> None:
    from market_data.logging_config import setup_logging
    setup_logging()

    parser = argparse.ArgumentParser(
        description="Fetch historical S&P 500 membership from github.com/fja05680/sp500."
    )
    parser.add_argument(
        "--out", default=None, help=f"Output parquet path (default: data/{FILE_NAME})"
    )
    args = parser.parse_args()
    out_path = (
        Path(args.out) if args.out else cfg.resolve_path("paths.data_dir", "data") / FILE_NAME
    )
    try:
        run(out_path)
    except Exception:
        logger.exception("Failed to fetch constituent history")
        sys.exit(1)


if __name__ == "__main__":
    main()

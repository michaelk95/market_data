"""
repair.py
---------
Bring a store collected by market_data before 0.15 up to date, once.

  1. copy macro, state.json and tickers.csv to data/backup_<date>
  2. download the S&P 500 membership history
  3. download every ticker's full price history again (refresh_history, which
     copies the ohlcv table first)
  4. fetch prices of former S&P 500 members (fetch_backfill)
  5. update macro, dropping repeated vintages

Takes a few hours. If it stops, run it again: it continues where it was. Don't
let it overlap with the nightly run, which writes the same files.

CLI: market-data-repair
"""

from __future__ import annotations

import logging
import shutil
import sys
from datetime import date
from pathlib import Path

from market_data import (
    fetch_backfill,
    fetch_constituent_history,
    fetch_macro,
    refresh_history,
)
from market_data.config import cfg as _cfg
from market_data.constituents import FILE_NAME

logger = logging.getLogger(__name__)

STATE_FILE = _cfg.resolve_path("paths.state_file", "state.json")
TICKERS_FILE = _cfg.resolve_path("paths.tickers_file", "tickers.csv")
DATA_DIR = _cfg.resolve_path("paths.data_dir", "data")


def _back_up(data_dir: Path) -> None:
    target = data_dir / f"backup_{date.today():%Y%m%d}"
    if target.exists():
        return
    target.mkdir(parents=True)
    for file in (STATE_FILE, TICKERS_FILE, data_dir / "macro" / "data.parquet"):
        if file.exists():
            shutil.copy2(file, target / file.name)
    logger.info("Copied macro, state.json and tickers.csv to %s", target)


def run(data_dir: Path = DATA_DIR) -> list[str]:
    """Run every repair step; return the names of those that failed."""
    _back_up(data_dir)
    failed = []
    for name, work in (
        ("constituents", lambda: fetch_constituent_history.run(data_dir / FILE_NAME)),
        ("refresh", lambda: refresh_history.run(data_dir)),
        ("backfill", lambda: fetch_backfill.run(data_dir, batch_size=0)),
        ("macro", lambda: fetch_macro.run(data_dir=data_dir)),
    ):
        logger.info("======== %s ========", name)
        try:
            work()
        except Exception:
            logger.exception("%s failed", name)
            failed.append(name)
    logger.info("Repair finished.  Failed steps: %s", ", ".join(failed) or "none")
    return failed


def main() -> None:
    from market_data.logging_config import setup_logging
    setup_logging()
    if run():
        logger.error("Run market-data-repair again to continue")
        sys.exit(1)


if __name__ == "__main__":
    main()

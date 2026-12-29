"""
refresh_history.py
------------------
Download the full price history of every stored ticker again and replace it.

For repairing the store: histories that were put together from downloads made
at different times (before ADR 0003) have a fake return wherever a split or a
dividend fell between two of them. It also extends each history as far back as
Yahoo goes. Takes a few hours for a few thousand tickers.

The ohlcv table is copied to ``data/ohlcv_backup_<date>`` first. A ticker whose
download does not match what is stored keeps its rows. Progress is kept in
state.json, so an interrupted run continues where it stopped.

CLI: market-data-refresh-history
"""

from __future__ import annotations

import argparse
import json
import logging
import shutil
import sys
import time
from datetime import date
from pathlib import Path

from market_data import basis
from market_data.config import cfg as _cfg
from market_data.fetch import fetch_max_history
from market_data.storage import read_table

logger = logging.getLogger(__name__)

STATE_FILE = _cfg.resolve_path("paths.state_file", "state.json")
DATA_DIR = _cfg.resolve_path("paths.data_dir", "data")
SLEEP_BETWEEN_CALLS: float = _cfg.get("sources.sleep_between_calls.ohlcv", 2)

_BATCH = 200
# Give up after this many download errors in a row.
_OUTAGE_STREAK = 25
_KEY = "history_refresh_done"  # in state.json while a refresh is under way


def run(data_dir: Path = DATA_DIR, symbols: list[str] | None = None) -> dict[str, list[str]]:
    """Refresh *symbols* (default: every ticker stored from Yahoo).

    Returns:
        ``replaced`` and ``kept`` tickers of this run.

    Raises:
        RuntimeError: if the source seems to be down.
    """
    def save(done: list[str] | None) -> None:
        # Read again every time: this runs for hours, and only owns one key.
        state = json.loads(STATE_FILE.read_text()) if STATE_FILE.exists() else {}
        state.pop(_KEY, None)
        if done is not None:
            state[_KEY] = done
        tmp = STATE_FILE.with_name(STATE_FILE.name + ".tmp")
        tmp.write_text(json.dumps(state, indent=2, default=str))
        tmp.replace(STATE_FILE)

    state = json.loads(STATE_FILE.read_text()) if STATE_FILE.exists() else {}
    done: list[str] | None = None if symbols else state.get(_KEY)
    if symbols is None:
        table = read_table("ohlcv", data_dir, columns=["symbol", "source"]).drop_duplicates()
        symbols = sorted(table.loc[table["source"] == "yfinance", "symbol"].unique())
        resumable = True
    else:
        resumable = False
    if done is None:
        backup = data_dir / f"ohlcv_backup_{date.today():%Y%m%d}"
        if not backup.exists() and (data_dir / "ohlcv").exists():
            logger.info("Copying the ohlcv table to %s", backup)
            shutil.copytree(data_dir / "ohlcv", backup)
        done = []
    pending = [s for s in symbols if s not in set(done)]
    logger.info("REFRESH  %d tickers, %d done before", len(pending), len(done))

    result: dict[str, list[str]] = {"replaced": [], "kept": []}
    streak = 0
    for first in range(0, len(pending), _BATCH):
        batch = pending[first : first + _BATCH]
        stored = basis.load_stored(batch, data_dir)
        frames = {}
        for i, symbol in enumerate(batch, first + 1):
            try:
                fresh = fetch_max_history(symbol)
                streak = 0
                basis.check_refetch(stored[symbol], fresh)
                frames[symbol] = fresh
                logger.info("[%d/%d] %-8s %d rows", i, len(pending), symbol, len(fresh))
            except basis.RefetchRejected as exc:
                logger.warning("[%d/%d] %-8s kept: %s", i, len(pending), symbol, exc)
                result["kept"].append(symbol)
            except Exception as exc:
                logger.warning("[%d/%d] %-8s kept: %s", i, len(pending), symbol, exc)
                result["kept"].append(symbol)
                streak += 1
                if streak >= _OUTAGE_STREAK:
                    raise RuntimeError(f"{streak} downloads failed in a row") from exc
            time.sleep(SLEEP_BETWEEN_CALLS)
        basis.replace_history(frames, data_dir)
        result["replaced"] += list(frames)
        done += batch
        if resumable:
            save(done)
    if resumable:
        save(None)
    logger.info(
        "REFRESH  replaced %d, kept %d as they were: %s",
        len(result["replaced"]), len(result["kept"]), " ".join(result["kept"]),
    )
    return result


def main() -> None:
    from market_data.logging_config import setup_logging
    setup_logging()

    parser = argparse.ArgumentParser(
        description="Download the full history of every stored ticker again and replace it."
    )
    parser.add_argument("--symbols", nargs="+", help="Only these tickers.")
    args = parser.parse_args()
    try:
        run(symbols=args.symbols)
    except Exception:
        logger.exception("Refresh failed; run it again to continue")
        sys.exit(1)


if __name__ == "__main__":
    main()

"""
fetch_backfill.py
-----------------
Fetch prices of former S&P 500 members, against survivorship bias.

``tickers.csv`` lists today's index members, so companies that were dropped,
bought or went bankrupt are missing from the store. This reads who they are
from ``data/constituent_history.parquet`` and downloads their prices, from a
year before they joined the index until they stopped trading or today.

Yahoo is asked first. It keeps companies that still trade and few of the
others; with ``TIINGO_API_KEY`` set, Tiingo is asked for the rest.

Progress is kept in state.json after every write, so runs can be interrupted:

  backfill_completed  list of symbols with prices
  backfill_no_data    {symbol: {"reason", "tiingo"}}; symbols that no source has.
                      Asked again once a Tiingo key is set.

CLI: market-data-backfill-constituents
"""

from __future__ import annotations

import argparse
import json
import logging
import sys
import time
from datetime import date, timedelta
from pathlib import Path

import pandas as pd

from market_data import metrics, tiingo
from market_data.config import cfg as _cfg
from market_data.constituents import load_constituents
from market_data.fetch import BatchWriteError, TickerBatchWriter, fetch_date_range
from market_data.schema import DataSource
from market_data.storage import read_table

logger = logging.getLogger(__name__)

STATE_FILE = _cfg.resolve_path("paths.state_file", "state.json")
DATA_DIR = _cfg.resolve_path("paths.data_dir", "data")

DEFAULT_BATCH_SIZE: int = _cfg.get("collection.backfill_batch_size", 50)
SLEEP_BETWEEN_CALLS: float = _cfg.get("sources.sleep_between_calls.ohlcv", 2)
TIINGO_SLEEP: float = _cfg.get("sources.sleep_between_calls.tiingo", 75)

# Prices before a company joined the index, for features that look back a year.
_LOOKBACK_DAYS = 420
# A company that was bought stops trading. Prices long after are someone else's.
_AFTER_EXIT_DAYS = 45
# Give up after this many download errors in a row.
_OUTAGE_STREAK = 10


def pending_jobs(constituents: pd.DataFrame, stored: set[str], skip: set[str]) -> list[dict]:
    """Return one job per former member whose prices are missing.

    Companies still in the index are left to the nightly update.

    Args:
        constituents: From ``constituents.load_constituents``.
        stored: Symbols that have rows in the ohlcv table.
        skip: Symbols not to ask for again.

    Returns:
        Dicts with ``symbol``, ``added``, ``removed`` and ``gone`` (whether the
        company ceased to exist), latest exits first.
    """
    jobs = []
    for symbol, spells in constituents.dropna(subset=["symbol"]).groupby("symbol"):
        if spells["date_removed"].isna().any() or symbol in stored or symbol in skip:
            continue
        last = spells.loc[spells["date_removed"].idxmax()]
        jobs.append({
            "symbol": str(symbol),
            "added": spells["date_added"].min().date(),
            "removed": last["date_removed"].date(),
            "gone": last["exit_reason"] == "acquired",
        })
    return sorted(jobs, key=lambda job: job["removed"], reverse=True)


def check_prices(bars: pd.DataFrame, job: dict) -> str | None:
    """Say why *bars* can't be the prices of this former member; None if they can."""
    if bars.empty:
        return "no data"
    first, last = bars["date"].min(), bars["date"].max()
    if first > job["removed"] - timedelta(days=30):
        return f"prices start {first}, after it left the index: another company"
    if job["gone"] and last > job["removed"] + timedelta(days=_AFTER_EXIT_DAYS):
        return f"prices run to {last}, after it was bought: another company"
    if last < job["added"]:
        return f"prices end {last}, before it joined the index"
    return None


def run(
    data_dir: Path = DATA_DIR,
    batch_size: int = DEFAULT_BATCH_SIZE,
    dry_run: bool = False,
) -> dict:
    """Fetch prices for the next *batch_size* former members (0 = all).

    Returns:
        ``fetched``, ``failed`` and ``remaining`` counts.

    Raises:
        FileNotFoundError: if the constituent history is missing.
        RuntimeError: if the source seems to be down.
    """
    key = tiingo.api_key()
    state = json.loads(STATE_FILE.read_text()) if STATE_FILE.exists() else {}
    completed: list[str] = state.setdefault("backfill_completed", [])
    no_data: dict[str, dict] = state.setdefault("backfill_no_data", {})
    stored = set(read_table("ohlcv", data_dir, columns=["symbol"])["symbol"])
    skip = {s for s, entry in no_data.items() if entry["tiingo"] or not key}
    jobs = pending_jobs(load_constituents(data_dir), stored, skip)
    batch = jobs[:batch_size] if batch_size else jobs
    result = {"fetched": 0, "failed": 0, "remaining": len(jobs) - len(batch)}
    logger.info(
        "BACKFILL %d former S&P 500 members without prices, %d this run (Tiingo: %s)%s",
        len(jobs), len(batch), "on" if key else "no key", "  [dry run]" if dry_run else "",
    )
    if dry_run:
        for job in batch:
            logger.info("  %(symbol)-8s in the index %(added)s to %(removed)s", job)
        return result
    if not batch:
        return result

    def save() -> None:
        tmp = STATE_FILE.with_name(STATE_FILE.name + ".tmp")
        tmp.write_text(json.dumps(state, indent=2, default=str))
        tmp.replace(STATE_FILE)

    def flush() -> None:
        try:
            counts = writer.flush()
        except BatchWriteError as exc:  # not marked done, so the next run asks again
            logger.exception("BACKFILL write failed for %d symbol(s)", len(exc.symbols))
            result["failed"] += len(exc.symbols)
            return
        for symbol, rows in counts.items():
            completed.append(symbol)
            no_data.pop(symbol, None)
            metrics.record_symbol_result(symbol, success=True, rows_written=rows)
        result["fetched"] += len(counts)
        save()

    writer = TickerBatchWriter(data_dir)
    streak = 0
    metrics.start_run("backfill")
    try:
        for i, job in enumerate(batch, 1):
            symbol = job["symbol"]
            start = job["added"] - timedelta(days=_LOOKBACK_DAYS)
            source = None
            try:
                if symbol in no_data:  # Yahoo has been asked before
                    bars, problem = pd.DataFrame(), no_data[symbol]["reason"]
                else:
                    bars = fetch_date_range(symbol, start)
                    problem = check_prices(bars, job)
                    time.sleep(SLEEP_BETWEEN_CALLS)
                if problem and key:
                    end = job["removed"] + timedelta(days=_AFTER_EXIT_DAYS)
                    end = min(end, date.today()) if job["gone"] else date.today()
                    bars = tiingo.fetch_date_range(symbol, start, end, key)
                    problem = check_prices(bars, job)
                    source = DataSource.TIINGO.value
                    time.sleep(TIINGO_SLEEP)
                if not problem:
                    writer.add(symbol, bars, source=source)
                streak = 0
            except Exception as exc:
                logger.warning("  %d/%d  %-8s %s", i, len(batch), symbol, exc)
                result["failed"] += 1
                metrics.record_symbol_result(symbol, success=False, reason=str(exc))
                streak += 1
                if streak >= _OUTAGE_STREAK:
                    raise RuntimeError(f"{streak} downloads failed in a row") from exc
                continue
            logger.info(
                "  %d/%d  %-8s %s", i, len(batch), symbol, problem or f"{len(bars)} rows"
            )
            if problem:
                no_data[symbol] = {"reason": problem, "tiingo": bool(key)}
                result["failed"] += 1
                metrics.record_symbol_result(symbol, success=False, reason=problem)
            if writer.full:
                flush()
    finally:
        flush()
        save()
        metrics.finish_run()
    logger.info(
        "BACKFILL %(fetched)d fetched, %(failed)d without prices, %(remaining)d left", result
    )
    return result


def main() -> None:
    from market_data.logging_config import setup_logging
    setup_logging()

    parser = argparse.ArgumentParser(
        description="Fetch prices of former S&P 500 members into the ohlcv table."
    )
    parser.add_argument(
        "--batch-size", type=int, default=DEFAULT_BATCH_SIZE,
        help=f"Companies per run (default: {DEFAULT_BATCH_SIZE}; 0 = all)",
    )
    parser.add_argument("--dry-run", action="store_true", help="List them, download nothing.")
    args = parser.parse_args()
    try:
        run(batch_size=args.batch_size, dry_run=args.dry_run)
    except Exception:
        logger.exception("Backfill failed")
        sys.exit(1)


if __name__ == "__main__":
    main()

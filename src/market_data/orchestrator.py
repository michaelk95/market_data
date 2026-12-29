"""
orchestrator.py
---------------
Daily runner for the market_data pipeline.

Each run executes in order:

  0. TICKERS       — weekly: refresh tickers.csv and the S&P 500 membership history.
  1. ONBOARD       — pull the history of the next `--batch-size` tickers from
                     tickers.csv that are not in the store yet.
  2. UPDATE        — bring every onboarded ticker up to the last finished session,
                     starting from its own last stored day. A ticker whose history
                     Yahoo has restated (split, dividend) is downloaded again in full.
  3. ANALYST-ESTIMATES (optional, daily) and FUNDAMENTALS (optional, weekly).
  4. OPTIONS       — (optional) option chains of the next batch in a rolling cycle.
  5. INDICES       — (optional) VIX, Treasury yields, Fed Funds futures, S&P 500.
  6. MACRO         — (optional) FRED series.
  7. BACKFILL      — (optional) prices of former S&P 500 members, a batch a run.
  8. MERGE         — (optional) rebuild data/merged.parquet from the ohlcv table.

A step that fails is logged and does not stop the others; the exit code is then 1.
state.json is saved after every step, so an interrupted run picks up where it was.

Usage
-----
    market-data-run                                          # OHLCV only
    market-data-run --batch-size 25                         # onboard fewer per day
    market-data-run --batch-size 0                          # updates only, no new tickers
    market-data-run --no-update                             # onboard only, skip updates
    market-data-run --indices --macro --fundamentals --analyst-estimates --options --merge # full daily run (recommended)
"""

from __future__ import annotations

import argparse
import copy
import json
import logging
import sys
import time
from collections.abc import Callable
from datetime import date, timedelta
from pathlib import Path

import pandas as pd

from market_data import basis, metrics, resilience
from market_data.config import cfg as _cfg
from market_data.fetch import (
    DEFAULT_HISTORY_YEARS,
    BatchWriteError,
    TickerBatchWriter,
    fetch_date_range,
    fetch_history,
    fetch_incremental_with_splits,
)
from market_data.market_clock import last_completed_session
from market_data.storage import read_table

logger = logging.getLogger(__name__)

# ---------------------------------------------------------------------------
# Paths & defaults
# ---------------------------------------------------------------------------

STATE_FILE = _cfg.resolve_path("paths.state_file", "state.json")
TICKERS_FILE = _cfg.resolve_path("paths.tickers_file", "tickers.csv")
# Data root: the ohlcv/, options/ ... tables live under it.
DATA_DIR = _cfg.resolve_path("paths.data_dir", "data")

DEFAULT_BATCH_SIZE: int = _cfg.get("collection.batch_size", 50)
SLEEP_BETWEEN_CALLS: int = _cfg.get("sources.sleep_between_calls.ohlcv", 5)
TICKER_REFRESH_DAYS: int = _cfg.get("collection.ticker_refresh_days", 90)
FUNDAMENTALS_REFRESH_DAYS: int = _cfg.get("collection.fundamentals_refresh_days", 30)
DEFAULT_OPTIONS_BATCH_SIZE: int = _cfg.get("collection.options_batch_size", 50)
DEFAULT_MAX_EXPIRIES: int = _cfg.get("collection.options_max_expiries", 4)
# Stored days downloaded again with every update, to notice restated prices.
OVERLAP_DAYS: int = _cfg.get("basis.overlap_days", 10)
# After this many days, stop waiting for Yahoo to adjust its history for a split.
_MAX_WAIT_DAYS = 10
# Give up on the update after this many failures in a row: the source is down.
_OUTAGE_STREAK = 25
# Restated histories held in memory between writes.
_REFETCH_BATCH = 100


# ---------------------------------------------------------------------------
# State helpers
# ---------------------------------------------------------------------------

_STATE_DEFAULTS = {
    "onboarded": [],
    "last_run": None,
    "last_ticker_refresh": None,
    "last_fundamentals_run": None,
    "options_cycle": [],
    "fetch_failures": {},
}


def load_state() -> dict:
    """Read state.json. Keys that other commands keep there are passed through."""
    stored = json.loads(STATE_FILE.read_text()) if STATE_FILE.exists() else {}
    return {**copy.deepcopy(_STATE_DEFAULTS), **stored}


def save_state(state: dict) -> None:
    """Write state.json in one step, so a crash can't leave half a file."""
    tmp = STATE_FILE.with_name(STATE_FILE.name + ".tmp")
    tmp.write_text(json.dumps(state, indent=2, default=str))
    tmp.replace(STATE_FILE)


# ---------------------------------------------------------------------------
# Ticker list refresh
# ---------------------------------------------------------------------------

def maybe_refresh_tickers(
    state: dict,
    tickers_path: Path,
    today: date,
) -> bool:
    """
    Refresh tickers.csv if last_ticker_refresh is absent or too old.
    Returns True if a refresh was performed.

    Failures are non-fatal: if the iShares site is down, the pipeline continues
    with the existing tickers.csv and logs a warning.
    """
    last_raw = state.get("last_ticker_refresh")
    if last_raw:
        days_since = (today - date.fromisoformat(last_raw)).days
        if days_since < TICKER_REFRESH_DAYS:
            logger.info(
                "Ticker list is fresh (%dd old, threshold %dd)",
                days_since,
                TICKER_REFRESH_DAYS,
            )
            return False

    logger.info("Refreshing ticker list (last refresh: %s)...", last_raw or "never")
    try:
        from market_data import fetch_tickers
        fetch_tickers.run(tickers_path, today=today.isoformat())
        logger.info("Ticker list refreshed successfully.")
        return True
    except Exception as exc:
        logger.warning(
            "Ticker refresh failed: %s. Continuing with existing list.", exc, exc_info=True
        )
        return False


# ---------------------------------------------------------------------------
# Fundamentals refresh
# ---------------------------------------------------------------------------

def maybe_run_fundamentals(
    state: dict,
    onboarded: set[str],
    today: date,
) -> bool:
    """
    Run a fundamentals snapshot if last_fundamentals_run is absent or too old.
    Returns True if fundamentals were fetched this run.
    """
    last_raw = state.get("last_fundamentals_run")
    if last_raw:
        days_since = (today - date.fromisoformat(last_raw)).days
        if days_since < FUNDAMENTALS_REFRESH_DAYS:
            logger.info(
                "Fundamentals are fresh (%dd old, threshold %dd)",
                days_since,
                FUNDAMENTALS_REFRESH_DAYS,
            )
            return False

    # ETFs are fund wrappers — their yfinance .info fields don't map to the
    # equity fundamentals schema (no P/E, margins, analyst targets, etc.).
    from market_data.etf_config import ALL_ETFS
    symbols = sorted(s for s in onboarded if s not in ALL_ETFS)
    logger.info(
        "Fetching fundamentals for %d tickers (last run: %s)...",
        len(symbols),
        last_raw or "never",
    )
    from market_data import fetch_fundamentals

    metrics.start_run("fundamentals")
    try:
        return fetch_fundamentals.run(symbols=symbols, data_dir=DATA_DIR) > 0
    finally:
        metrics.finish_run()


# ---------------------------------------------------------------------------
# Analyst estimates step (daily, no throttle)
# ---------------------------------------------------------------------------

def step_analyst_estimates(onboarded: set[str]) -> None:
    """
    Fetch a daily analyst estimates snapshot for all onboarded equity tickers.

    ETFs are excluded (no meaningful analyst price targets for fund wrappers).
    """
    from market_data import fetch_analyst_estimates
    from market_data.etf_config import ALL_ETFS

    symbols = sorted(s for s in onboarded if s not in ALL_ETFS)
    logger.info("ANALYST-ESTIMATES  %d tickers", len(symbols))
    metrics.start_run("analyst_estimates")
    try:
        fetch_analyst_estimates.run(symbols=symbols, data_dir=DATA_DIR)
    finally:
        metrics.finish_run()


# ---------------------------------------------------------------------------
# Options batch step
# ---------------------------------------------------------------------------

def step_options(
    state: dict,
    onboarded: set[str],
    batch_size: int,
    max_expiries: int,
) -> set[str]:
    """
    Process the next `batch_size` SP500 + ETF tickers in the options cycle.

    Returns the updated set of tickers covered in the current cycle so the
    caller can persist it to state.json.
    """
    from market_data import fetch_options

    sp500 = fetch_options.get_sp500_symbols(onboarded)
    etfs = fetch_options.get_etf_symbols(onboarded)
    # ETFs first so they're always covered at the start of each cycle, then
    # SP500 constituents (preserving largest-cap-first ordering from tickers.csv).
    etf_set = set(etfs)
    all_symbols = etfs + [s for s in sp500 if s not in etf_set]

    if not all_symbols:
        logger.info("OPTIONS  no eligible tickers in onboarded set — skipping.")
        return set(state.get("options_cycle", []))

    cycle_done: set[str] = set(state.get("options_cycle", []))
    pending = [s for s in all_symbols if s not in cycle_done]

    if not pending:
        logger.info(
            "OPTIONS  cycle complete (%d tickers). Resetting cycle.", len(all_symbols)
        )
        cycle_done = set()
        pending = list(all_symbols)

    batch = pending[:batch_size]
    remaining_after = len(pending) - len(batch)

    logger.info(
        "OPTIONS  %d tickers  (cycle: %d/%d done, %d remaining after this batch)",
        len(batch),
        len(cycle_done),
        len(all_symbols),
        remaining_after,
    )

    metrics.start_run("options")
    try:
        rows_fetched = fetch_options.run(
            symbols=batch, data_dir=DATA_DIR, max_expiries=max_expiries
        )
    except Exception:
        metrics.finish_run()
        raise

    # Silent failure detection: warn if all symbols produced no options data
    if batch:
        for s in batch:
            ok = rows_fetched.get(s, 0) > 0
            metrics.record_symbol_result(
                s, success=ok, rows_written=rows_fetched.get(s, 0),
                reason=None if ok else "no options data",
            )
        if not any(rows_fetched.get(s, 0) > 0 for s in batch):
            logger.warning(
                "OPTIONS silent failure: processed %d symbol(s) but none returned options data",
                len(batch),
            )

    metrics.finish_run()

    if not any(rows_fetched.values()):
        return cycle_done  # probably an outage: try the same tickers next run

    updated_cycle = cycle_done | set(batch)
    if remaining_after == 0:
        logger.info(
            "Options cycle complete — all %d tickers covered.", len(all_symbols)
        )
        return set()  # reset for next cycle
    return updated_cycle


# ---------------------------------------------------------------------------
# Ticker list
# ---------------------------------------------------------------------------

def load_ordered_tickers() -> list[str]:
    """
    Load tickers.csv (produced by fetch_tickers.py) and return symbols in
    market-cap order (largest first).
    """
    if not TICKERS_FILE.exists():
        raise FileNotFoundError(
            f"{TICKERS_FILE} not found. Run fetch_tickers.py first."
        )
    df = pd.read_csv(TICKERS_FILE)
    if "symbol" not in df.columns:
        raise ValueError("tickers.csv must have a 'symbol' column.")
    return df["symbol"].dropna().astype(str).tolist()


# ---------------------------------------------------------------------------
# Core steps
# ---------------------------------------------------------------------------

def step_onboard(
    pending: list[str],
    batch_size: int,
    onboarded: set[str],
    state: dict,
) -> tuple[set[str], set[str]]:
    """
    Fetch full history for the next `batch_size` pending tickers.

    Returns
    -------
    newly_onboarded : set[str]   tickers successfully added this run
    failed          : set[str]   tickers that errored (not added to state)
    """
    to_onboard = pending[:batch_size]
    newly_onboarded: set[str] = set()
    failed: set[str] = set()

    if not to_onboard:
        return newly_onboarded, failed

    logger.info(
        "ONBOARD  %d new tickers  (%d still pending after this run)",
        len(to_onboard),
        len(pending) - len(to_onboard),
    )

    def flush() -> None:
        # Symbols count as onboarded only once the write holding them succeeds.
        try:
            counts = writer.flush()
        except BatchWriteError as exc:
            logger.exception("ONBOARD  write failed for %d symbol(s)", len(exc.symbols))
            for symbol in exc.symbols:
                failed.add(symbol)
                resilience.record_failure(state, symbol, str(exc))
                metrics.record_symbol_result(symbol, success=False, reason=str(exc))
            return
        for symbol, added in counts.items():
            newly_onboarded.add(symbol)
            resilience.clear_failure(state, symbol)
            logger.info("%-8s  %d rows saved", symbol, added)
            metrics.record_symbol_result(symbol, success=True, rows_written=added)

    metrics.start_run("onboard")
    writer = TickerBatchWriter(DATA_DIR)
    for i, symbol in enumerate(to_onboard, 1):
        prefix = f"[{i:>3}/{len(to_onboard)}] {symbol:<8}"
        try:
            df = fetch_history(symbol, years=DEFAULT_HISTORY_YEARS)
            if df.empty:
                logger.info("%s  no data (skipping)", prefix)
                metrics.record_symbol_result(symbol, success=False, reason="no data")
                resilience.record_failure(state, symbol, "no data")
            else:
                writer.add(symbol, df)
                logger.info("%s  %d rows fetched", prefix, len(df))
        except Exception as exc:
            logger.exception("%s  ERROR", prefix)
            failed.add(symbol)
            resilience.record_failure(state, symbol, str(exc))
            metrics.record_symbol_result(symbol, success=False, reason=str(exc))

        if writer.full:
            flush()
        time.sleep(SLEEP_BETWEEN_CALLS)

    flush()
    metrics.finish_run()

    # Silent failure detection
    if to_onboard and not newly_onboarded:
        logger.warning(
            "ONBOARD silent failure: attempted %d symbol(s) but none succeeded",
            len(to_onboard),
        )

    return newly_onboarded, failed


def _recent_bars(symbols: list[str], since: date) -> dict[str, pd.DataFrame]:
    """Each symbol's stored date, close and volume from *since* on."""
    rows = read_table(
        "ohlcv", DATA_DIR, start_date=since, symbols=symbols,
        columns=["symbol", "period_start_date", "close", "volume"],
    ).rename(columns={"period_start_date": "date"})
    return {str(symbol): bars.sort_values("date") for symbol, bars in rows.groupby("symbol")}


def step_update(to_update: list[str], state: dict) -> dict[str, int]:
    """
    Bring every ticker up to the last finished session.

    Each ticker starts ``OVERLAP_DAYS`` before its own last stored day, so a
    night that failed for some tickers is made up for the next night, and
    restated prices are noticed (see ``basis``). Tickers that are up to date
    cost no request.

    Returns a dict of {symbol: rows written}.
    """
    results: dict[str, int] = {}
    session = last_completed_session()
    stored = _recent_bars(to_update, session - timedelta(days=400))
    last_day = {symbol: bars["date"].max() for symbol, bars in stored.items()}
    pending = [s for s in to_update if s in last_day and last_day[s] < session]
    logger.info(
        "UPDATE   %d tickers behind %s  (%d up to date, %d without a bar for 400 days)",
        len(pending), session, len(last_day) - len(pending), len(to_update) - len(last_day),
    )
    if not pending:
        return results

    newest = max(last_day.values())
    failures: dict[str, str] = {}
    restated: list[str] = []
    streak = attempted = 0

    def flush() -> None:
        try:
            counts = writer.flush()
        except BatchWriteError as exc:
            logger.exception("UPDATE   write failed for %d symbol(s)", len(exc.symbols))
            failures.update(dict.fromkeys(exc.symbols, str(exc)))
            return
        for symbol, added in counts.items():
            results[symbol] = added
            if last_day[symbol] < newest - timedelta(days=14) and not added:
                # Probably delisted. Quarantine ends the nightly requests.
                failures[symbol] = f"no new bars since {last_day[symbol]}"
                continue
            resilience.clear_failure(state, symbol)
            metrics.record_symbol_result(symbol, success=True, rows_written=added)

    metrics.start_run("update")
    writer = TickerBatchWriter(DATA_DIR, replace=True)
    for i, symbol in enumerate(pending, 1):
        prefix = f"[{i:>4}/{len(pending)}] {symbol:<8}"
        attempted += 1
        try:
            fresh, found_splits = fetch_incremental_with_splits(
                symbol, since=last_day[symbol] - timedelta(days=OVERLAP_DAYS)
            )
            if fresh.empty:
                raise LookupError("no data")
            streak = 0
            if (session - last_day[symbol]).days > _MAX_WAIT_DAYS:
                found_splits = []
            verdict, rows = basis.compare(stored[symbol], fresh, found_splits)
            if verdict == "append":
                writer.add(symbol, rows)
                logger.info("%s  %d rows", prefix, len(rows))
            elif verdict == "restated":
                logger.info("%s  prices restated, downloading the history again", prefix)
                restated.append(symbol)
            elif verdict == "wait":
                logger.warning("%s  split not yet in Yahoo's history, retrying next run", prefix)
            else:
                raise LookupError("download has none of the stored days: another security?")
        except Exception as exc:
            logger.warning("%s  %s", prefix, exc, exc_info=not isinstance(exc, LookupError))
            failures[symbol] = str(exc) or type(exc).__name__
            streak += 1
        if streak >= _OUTAGE_STREAK:
            logger.error("UPDATE   %d failures in a row, giving up for this run", streak)
            break
        if writer.full:
            flush()
        time.sleep(SLEEP_BETWEEN_CALLS)
    flush()

    done, refused = _replace_restated(restated)
    results.update(done)
    failures.update(refused)
    for symbol, rows in done.items():
        resilience.clear_failure(state, symbol)
        metrics.record_symbol_result(symbol, success=True, rows_written=rows)

    outage = streak >= _OUTAGE_STREAK or len(failures) > max(20, attempted // 2)
    for symbol, reason in failures.items():
        results[symbol] = 0
        metrics.record_symbol_result(symbol, success=False, reason=reason)
        if not outage:  # an outage says nothing about the tickers
            resilience.record_failure(state, symbol, reason)
    metrics.finish_run()
    if outage:
        raise RuntimeError(f"price source failed for {len(failures)} of {attempted} tickers")
    return results


def _replace_restated(symbols: list[str]) -> tuple[dict[str, int], dict[str, str]]:
    """Download these symbols' histories again and replace them.

    Returns ({symbol: rows written}, {symbol: why it was left alone}).
    """
    done: dict[str, int] = {}
    refused: dict[str, str] = {}
    for first in range(0, len(symbols), _REFETCH_BATCH):
        batch = symbols[first : first + _REFETCH_BATCH]
        stored = basis.load_stored(batch, DATA_DIR)
        frames: dict[str, pd.DataFrame] = {}
        for symbol in batch:
            try:
                fresh = fetch_date_range(symbol, stored[symbol]["date"].min())
                basis.check_refetch(stored[symbol], fresh)
                frames[symbol] = fresh
            except Exception as exc:
                logger.warning(
                    "%-8s  history left as it was: %s", symbol, exc,
                    exc_info=not isinstance(exc, basis.RefetchRejected),
                )
                refused[symbol] = str(exc) or type(exc).__name__
            time.sleep(SLEEP_BETWEEN_CALLS)
        try:
            basis.replace_history(frames, DATA_DIR)
        except Exception as exc:
            logger.exception("UPDATE   write failed for %d restated symbol(s)", len(frames))
            refused.update(dict.fromkeys(frames, str(exc)))
        else:
            done.update({symbol: len(rows) for symbol, rows in frames.items()})
    if symbols:
        logger.info("UPDATE   replaced the history of %d of %d symbols", len(done), len(symbols))
    return done, refused


# ---------------------------------------------------------------------------
# Main
# ---------------------------------------------------------------------------

def run(
    batch_size: int,
    skip_update: bool,
    run_merge: bool,
    run_indices: bool = False,
    run_macro: bool = False,
    run_fundamentals: bool = False,
    run_analyst_estimates: bool = False,
    run_options: bool = False,
    options_batch_size: int = 50,
    run_backfill: bool = False,
) -> list[str]:
    """Run the pipeline. Returns the names of the steps that failed."""
    from market_data.etf_config import ALL_ETFS

    today = date.today()
    state = load_state()
    failed: list[str] = []

    def step(name: str, work: Callable[[], object]) -> None:
        """Run one step; keep going and save what was done whatever happens."""
        try:
            work()
        except Exception:
            logger.exception("%s failed", name)
            failed.append(name)
        save_state(state)

    if maybe_refresh_tickers(state, TICKERS_FILE, today):
        state["last_ticker_refresh"] = str(today)
        step("constituents", _refresh_constituents)

    all_tickers = load_ordered_tickers()
    listed = set(all_tickers)
    onboarded: set[str] = set(state["onboarded"])
    quarantined = resilience.quarantined_symbols(state)
    if quarantined:
        logger.warning(
            "Quarantined tickers (%d), retried monthly: %s",
            len(quarantined),
            ", ".join(quarantined[:20]) + (" …" if len(quarantined) > 20 else ""),
        )
    skip = set(quarantined)
    pending = [t for t in all_tickers if t not in onboarded and t not in skip]
    logger.info(
        "market_data orchestrator  —  %s  |  tickers=%d  onboarded=%d  pending=%d  last_run=%s",
        today, len(all_tickers), len(onboarded), len(pending), state["last_run"] or "never",
    )

    # Tickers onboarded below get their history now and need no update. Former
    # index members from the backfill may still trade, so they are kept current.
    extra = [t for t in state.get("backfill_completed", []) if t not in listed]
    to_update = [t for t in [*all_tickers, *extra] if t in onboarded | set(extra) and t not in skip]

    def onboard(names: list[str], limit: int) -> None:
        added, _ = step_onboard(names, limit, onboarded, state=state)
        onboarded.update(added)
        state["onboarded"] = sorted(onboarded)

    # ETFs sit at the bottom of tickers.csv, so they go first, outside the limit.
    etfs = [t for t in ALL_ETFS if t in set(pending)]
    if etfs:
        step("onboard ETFs", lambda: onboard(etfs, len(etfs)))
    step("onboard", lambda: onboard([t for t in pending if t not in set(ALL_ETFS)], batch_size))

    if not skip_update:
        step("update", lambda: step_update(to_update, state))

    if run_indices:
        step("indices", _run_indices)
    if run_macro:
        step("macro", _run_macro)
    if run_analyst_estimates:
        step("analyst_estimates", lambda: step_analyst_estimates(onboarded))
    if run_fundamentals:

        def fundamentals() -> None:
            if maybe_run_fundamentals(state, onboarded, today):
                state["last_fundamentals_run"] = str(today)

        step("fundamentals", fundamentals)
    if run_options:

        def options() -> None:
            covered = step_options(
                state, onboarded, batch_size=options_batch_size, max_expiries=DEFAULT_MAX_EXPIRIES
            )
            state["options_cycle"] = sorted(covered)

        step("options", options)

    state["last_run"] = str(today)
    save_state(state)

    if run_backfill:
        from market_data import fetch_backfill

        # Reads and writes state.json itself.
        try:
            fetch_backfill.run(data_dir=DATA_DIR)
        except Exception:
            logger.exception("backfill failed")
            failed.append("backfill")
    if run_merge:
        from market_data import merge

        try:
            merge.run(DATA_DIR)
        except Exception:
            logger.exception("merge failed")
            failed.append("merge")

    logger.info(
        "Done.  Onboarded: %d/%d  |  Quarantined: %d  |  Failed steps: %s",
        len(onboarded & listed), len(all_tickers),
        len(resilience.quarantined_symbols(state)), ", ".join(failed) or "none",
    )
    return failed


def _refresh_constituents() -> None:
    from market_data import fetch_constituent_history

    fetch_constituent_history.run(DATA_DIR / "constituent_history.parquet")


def _run_indices() -> None:
    from market_data import fetch_indices

    metrics.start_run("indices")
    try:
        fetch_indices.run()
    finally:
        metrics.finish_run()


def _run_macro() -> None:
    from market_data import fetch_macro

    metrics.start_run("macro")
    try:
        fetch_macro.run(data_dir=DATA_DIR)
    finally:
        metrics.finish_run()


def main() -> None:
    from market_data.logging_config import setup_logging
    setup_logging()

    parser = argparse.ArgumentParser(
        description="Daily OHLCV data pipeline for the paper_trading engine."
    )
    parser.add_argument(
        "--batch-size",
        type=int,
        default=DEFAULT_BATCH_SIZE,
        help=f"New tickers to onboard per run (default: {DEFAULT_BATCH_SIZE}). "
             "Set to 0 to skip onboarding and only run updates.",
    )
    parser.add_argument(
        "--no-update",
        action="store_true",
        help="Skip incremental updates; only onboard new tickers.",
    )
    parser.add_argument(
        "--merge",
        action="store_true",
        help="Run merge.py after the pipeline completes.",
    )
    parser.add_argument(
        "--indices",
        action="store_true",
        help="Also update index/rate symbols (VIX, Treasury yields, Fed Funds futures).",
    )
    parser.add_argument(
        "--macro",
        action="store_true",
        help="Also update FRED macro series (CPI, GDP, Fed Funds rate, etc.).",
    )
    parser.add_argument(
        "--fundamentals",
        action="store_true",
        help=(
            "Also snapshot per-ticker fundamentals (market cap, valuation ratios, etc.). "
            f"Auto-skipped if last run was <{FUNDAMENTALS_REFRESH_DAYS} days ago."
        ),
    )
    parser.add_argument(
        "--analyst-estimates",
        action="store_true",
        help=(
            "Also fetch daily analyst estimate snapshots (price targets, recommendation score) "
            "for all onboarded equities. Runs unconditionally every time this flag is passed."
        ),
    )
    parser.add_argument(
        "--options",
        action="store_true",
        help=(
            "Also run the options chain batch (IV, bid/ask, OI) for SP500 + ETF tickers. "
            f"Processes the next --options-batch-size tickers in the cycle (default: {DEFAULT_OPTIONS_BATCH_SIZE})."
        ),
    )
    parser.add_argument(
        "--options-batch-size",
        type=int,
        default=DEFAULT_OPTIONS_BATCH_SIZE,
        metavar="N",
        help=f"Tickers to process per options run (default: {DEFAULT_OPTIONS_BATCH_SIZE}).",
    )
    parser.add_argument(
        "--backfill",
        action="store_true",
        help="Also fetch prices for the next batch of former S&P 500 members.",
    )
    args = parser.parse_args()

    failed = run(
        batch_size=args.batch_size,
        skip_update=args.no_update,
        run_merge=args.merge,
        run_indices=args.indices,
        run_macro=args.macro,
        run_fundamentals=args.fundamentals,
        run_analyst_estimates=args.analyst_estimates,
        run_options=args.options,
        options_batch_size=args.options_batch_size,
        run_backfill=args.backfill,
    )
    if failed:
        sys.exit(1)


if __name__ == "__main__":
    main()

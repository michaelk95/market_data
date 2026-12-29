"""
fetch_options.py
----------------
Collect daily option chain snapshots for S&P 500 tickers and sector/broad-market
ETFs via yfinance.

For each ticker the nearest `max_expiries` expiration dates are fetched and
all strikes (calls + puts) are stored as a single row-per-contract snapshot.

Data source note
----------------
yfinance option chains are an unofficial Yahoo Finance scraper.  They are
suitable for research and macro forecasting but should not be used for
production order routing.  Greek values (delta, gamma, theta, vega) are NOT
provided by yfinance; implied volatility is available but carries the same
reliability caveat.

Fields per contract
-------------------
  snapshot_date   date the snapshot was taken
  symbol          underlying ticker
  expiry          option expiration date
  strike          strike price
  option_type     "call" or "put"
  last_price      last traded price
  bid             bid price
  ask             ask price
  volume          contracts traded today
  open_interest   total open contracts
  implied_vol     implied volatility (annualised, as a decimal)
  in_the_money    True if the contract is currently ITM

Batching
--------
ETFs (19) are always processed first in each cycle; the remaining ~500 SP500
tickers follow in market-cap order.  Each run processes the next `batch_size`
tickers not yet covered in the current cycle.  When all tickers have been
covered the cycle resets automatically.

Cycle state is tracked in state.json under the key "options_cycle".

Storage
-------
Snapshots are written to the bitemporal ``options`` table
(data/options/year=YYYY/data.parquet); ``snapshot_date`` becomes
``period_start_date`` and report_time_marker says when in the day it was taken.  Each run
buffers every symbol's chain and writes once, so the year partition is
rewritten once per run rather than once per symbol.

Usage
-----
    market-data-fetch-options                          # next batch (default 50)
    market-data-fetch-options --batch-size 25          # smaller batch
    market-data-fetch-options --symbols AAPL MSFT      # specific symbols (no state)
    market-data-fetch-options --max-expiries 2         # fewer expiry dates
"""

from __future__ import annotations

import argparse
import json
import logging
import time
from datetime import date
from pathlib import Path

import pandas as pd
import yfinance as yf

from market_data.config import cfg as _cfg
from market_data.flat_tables import OPTIONS_FLAT_COLS, from_flat
from market_data.market_clock import report_time_marker
from market_data.resilience import yf_retry
from market_data.storage import write_table

logger = logging.getLogger(__name__)

# ---------------------------------------------------------------------------
# Configuration
# ---------------------------------------------------------------------------

DATA_DIR = _cfg.resolve_path("paths.data_dir", "data")
STATE_FILE = _cfg.resolve_path("paths.state_file", "state.json")
TICKERS_FILE = _cfg.resolve_path("paths.tickers_file", "tickers.csv")

DEFAULT_BATCH_SIZE: int = _cfg.get("collection.options_batch_size", 50)
DEFAULT_MAX_EXPIRIES: int = _cfg.get("collection.options_max_expiries", 4)
SLEEP_BETWEEN_CALLS: int = _cfg.get("sources.sleep_between_calls.options", 5)

OPTIONS_COLS = OPTIONS_FLAT_COLS


# ---------------------------------------------------------------------------
# Ticker helpers
# ---------------------------------------------------------------------------

def get_sp500_symbols(onboarded: set[str]) -> list[str]:
    """
    Return SP500 symbols from tickers.csv that are also in the onboarded set,
    sorted by market value descending (largest cap first).

    Falls back to all onboarded tickers if tickers.csv is missing or has no
    index column.
    """
    if not TICKERS_FILE.exists():
        return sorted(onboarded)

    df = pd.read_csv(TICKERS_FILE)

    if "index" in df.columns:
        sp500 = df[df["index"].str.contains("SP500", na=False)]
    else:
        sp500 = df  # fallback: treat everything as eligible

    symbols = sp500["symbol"].dropna().astype(str).tolist()
    # Restrict to onboarded (we need OHLCV data before options is useful)
    return [s for s in symbols if s in onboarded]


def get_etf_symbols(onboarded: set[str]) -> list[str]:
    """
    Return sector and broad-market ETF symbols that are in the onboarded set,
    in the order defined in etf_config (sector ETFs first, then broad ETFs).
    """
    from market_data.etf_config import ALL_ETFS
    return [s for s in ALL_ETFS if s in onboarded]


# ---------------------------------------------------------------------------
# Fetch
# ---------------------------------------------------------------------------

@yf_retry
def _get_expiry_dates(ticker: yf.Ticker) -> tuple:
    """Return available option expiry dates for *ticker*. Raises on network failure."""
    return ticker.options


@yf_retry
def _get_option_chain(ticker: yf.Ticker, expiry_str: str):
    """Fetch one option chain for *ticker* / *expiry_str*. Raises on network failure."""
    return ticker.option_chain(expiry_str)


def fetch_option_chain(symbol: str, max_expiries: int) -> pd.DataFrame:
    """
    Fetch the nearest `max_expiries` option chains for `symbol`.

    Returns a DataFrame with OPTIONS_COLS schema, or an empty DataFrame if
    no data is available.

    Raises on transient network errors after retries are exhausted so the
    caller can distinguish an outage from a ticker with no listed options.
    """
    ticker = yf.Ticker(symbol)

    expiry_dates = _get_expiry_dates(ticker)  # raises on network failure

    if not expiry_dates:
        return pd.DataFrame(columns=OPTIONS_COLS)

    today = date.today()
    selected = expiry_dates[:max_expiries]
    frames: list[pd.DataFrame] = []

    for expiry_str in selected:
        try:
            chain = _get_option_chain(ticker, expiry_str)
        except Exception as exc:  # noqa: BLE001
            # yfinance raises arbitrary types. One expiry failing does not
            # block the rest — skip and continue
            logger.warning("%s  could not fetch expiry %s — skipping: %s", symbol, expiry_str, exc)
            continue

        for side, df_raw in (("call", chain.calls), ("put", chain.puts)):
            if df_raw.empty:
                continue

            df = pd.DataFrame({
                "snapshot_date": today,
                "symbol": symbol,
                "expiry": pd.to_datetime(expiry_str).date(),
                "strike": pd.to_numeric(df_raw.get("strike"), errors="coerce"),
                "option_type": side,
                "last_price": pd.to_numeric(df_raw.get("lastPrice"), errors="coerce"),
                "bid": pd.to_numeric(df_raw.get("bid"), errors="coerce"),
                "ask": pd.to_numeric(df_raw.get("ask"), errors="coerce"),
                "volume": pd.to_numeric(df_raw.get("volume"), errors="coerce"),
                "open_interest": pd.to_numeric(df_raw.get("openInterest"), errors="coerce"),
                "implied_vol": pd.to_numeric(df_raw.get("impliedVolatility"), errors="coerce"),
                # Unknown when Yahoo omits it; indexed like df_raw so it can't add rows.
                "in_the_money": df_raw.get(
                    "inTheMoney", pd.Series(pd.NA, index=df_raw.index, dtype="boolean")
                ),
            })

            frames.append(df[OPTIONS_COLS])

    if not frames:
        return pd.DataFrame(columns=OPTIONS_COLS)

    return pd.concat(frames, ignore_index=True)


# ---------------------------------------------------------------------------
# Storage
# ---------------------------------------------------------------------------

def save_options_snapshot(new_df: pd.DataFrame, data_dir: Path = DATA_DIR) -> int:
    """
    Merge flat option-chain rows (``OPTIONS_COLS``) into the ``options`` table.

    *data_dir* is the data root (containing ``options/``).  ``write_table``
    deduplicates on (symbol, period_start_date, expiry, strike, option_type)
    keeping the stored row, so re-running on the same day is safe.  Writes
    each partition atomically.

    Returns the number of net-new rows added.
    """
    data_dir = Path(data_dir)
    if data_dir.name == "options":
        raise ValueError(
            f"data_dir must be the data root (containing 'options/'), got {data_dir}"
        )
    if new_df.empty:
        return 0
    collected_at = pd.Timestamp.now(tz="UTC").floor("us")
    rows = from_flat(new_df, "options", collected_at).assign(report_time_marker=report_time_marker())
    return write_table(rows, "options", data_dir)


# ---------------------------------------------------------------------------
# Core run logic
# ---------------------------------------------------------------------------

def run(
    symbols: list[str],
    data_dir: Path = DATA_DIR,
    max_expiries: int = DEFAULT_MAX_EXPIRIES,
) -> dict[str, int]:
    """
    Fetch option chain snapshots for each symbol in `symbols` and store them.

    All chains are buffered and written with a single ``save_options_snapshot``
    call at the end of the run.

    Returns
    -------
    dict[str, int]
        Contract rows fetched per symbol (0 for no data or an error).
    """
    today = date.today()
    total = len(symbols)

    logger.info("market_data options  —  %s", today)
    logger.info("Tickers: %d  max_expiries: %d", total, max_expiries)

    fetched: dict[str, int] = {}
    frames: list[pd.DataFrame] = []
    skipped = 0
    failed = 0

    for i, symbol in enumerate(symbols, 1):
        prefix = f"[{i:>3}/{total}] {symbol:<8}"
        fetched[symbol] = 0
        try:
            df = fetch_option_chain(symbol, max_expiries=max_expiries)
            if df.empty:
                logger.info("%s  no data", prefix)
                skipped += 1
            else:
                frames.append(df)
                fetched[symbol] = len(df)
                logger.info(
                    "%s  %d rows  (%d expiries)", prefix, len(df), df["expiry"].nunique()
                )
        except Exception:
            logger.exception("%s  ERROR", prefix)
            failed += 1

        if i < total:
            time.sleep(SLEEP_BETWEEN_CALLS)

    saved_rows = 0
    if frames:
        saved_rows = save_options_snapshot(pd.concat(frames, ignore_index=True), data_dir)

    logger.info(
        "options done: rows_saved=%d  skipped=%d  failed=%d", saved_rows, skipped, failed
    )
    return fetched


# ---------------------------------------------------------------------------
# CLI
# ---------------------------------------------------------------------------

def main() -> None:
    from market_data.logging_config import setup_logging
    setup_logging()

    parser = argparse.ArgumentParser(
        description=(
            "Fetch daily option chain snapshots (IV, bid/ask, OI) for SP500 tickers "
            "via yfinance.  Processes tickers in batches across days; cycle state is "
            "tracked in state.json."
        )
    )
    parser.add_argument(
        "--batch-size",
        type=int,
        default=DEFAULT_BATCH_SIZE,
        metavar="N",
        help=f"Tickers to process per run (default: {DEFAULT_BATCH_SIZE}).",
    )
    parser.add_argument(
        "--max-expiries",
        type=int,
        default=DEFAULT_MAX_EXPIRIES,
        metavar="N",
        help=f"Expiration dates to fetch per ticker (default: {DEFAULT_MAX_EXPIRIES}).",
    )
    parser.add_argument(
        "--symbols",
        nargs="+",
        metavar="SYMBOL",
        help="Override batch logic and fetch specific symbols only.",
    )
    args = parser.parse_args()

    if args.symbols:
        # Direct symbol override — bypass state/batching entirely
        run(symbols=args.symbols, max_expiries=args.max_expiries)
        return

    # --- Load state ---
    if not STATE_FILE.exists():
        logger.warning("No state.json found. Run market-data-run first to onboard tickers.")
        return

    state = json.loads(STATE_FILE.read_text())
    onboarded: set[str] = set(state.get("onboarded", []))

    if not onboarded:
        logger.warning("No onboarded tickers in state.json. Run market-data-run first.")
        return

    sp500 = get_sp500_symbols(onboarded)
    etfs = get_etf_symbols(onboarded)
    # ETFs first so they're always covered at the start of each cycle.
    etf_set = set(etfs)
    all_symbols = etfs + [s for s in sp500 if s not in etf_set]

    if not all_symbols:
        logger.warning("No eligible tickers found in onboarded set.")
        return

    # --- Determine batch from cycle state ---
    cycle_done: list[str] = state.get("options_cycle", [])
    cycle_done_set = set(cycle_done)

    pending = [s for s in all_symbols if s not in cycle_done_set]

    if not pending:
        # Full cycle complete — reset and start over
        logger.info(
            "Options cycle complete (%d tickers covered). Resetting cycle.", len(all_symbols)
        )
        cycle_done = []
        cycle_done_set = set()
        pending = list(all_symbols)

    batch = pending[:args.batch_size]
    remaining_after = len(pending) - len(batch)

    logger.info(
        "Options cycle progress: %d/%d done  |  %d pending  |  processing %d this run",
        len(cycle_done_set),
        len(all_symbols),
        len(pending),
        len(batch),
    )

    run(symbols=batch, max_expiries=args.max_expiries)

    # --- Persist updated cycle state ---
    state["options_cycle"] = sorted(cycle_done_set | set(batch))
    STATE_FILE.write_text(json.dumps(state, indent=2, default=str))

    if remaining_after == 0:
        logger.info(
            "Options cycle complete — all %d tickers covered.", len(all_symbols)
        )
    else:
        days_remaining = (remaining_after + args.batch_size - 1) // args.batch_size
        logger.info("~%d more run(s) to complete this cycle.", days_remaining)


if __name__ == "__main__":
    main()

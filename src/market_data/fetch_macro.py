"""
fetch_macro.py
--------------
Collect macroeconomic time series from the FRED API (Federal Reserve Bank
of St. Louis) with full vintage (realtime) history.

Each row carries the vintage date (``report_date = FRED realtime_start``) and
the supersession date (``valid_to_date = FRED realtime_end``; ``9999-12-31``
for the currently-active value), enabling point-in-time queries that are free
of look-ahead bias from data revisions (e.g., GDP advance vs. final estimates).

``revision_rank`` is 1 for the advance estimate, 2 for the second, and so on.
A vintage is stored only if it changed the value (``clean_vintages``).

Series collected by default
----------------------------
Daily
  DFF       Effective Federal Funds Rate
  T10Y2Y    10-year minus 2-year Treasury spread

Monthly
  CPIAUCSL  CPI — All Urban Consumers (headline)
  CPILFESL  Core CPI (ex food & energy)
  PCEPI     PCE Price Index
  PCEPILFE  Core PCE
  UNRATE    Unemployment Rate
  PAYEMS    Nonfarm Payrolls (thousands of jobs)

Quarterly
  GDPC1     Real GDP (chained 2017 dollars)
  GDP       Nominal GDP

Data is stored under data/macro/data.parquet (single unpartitioned file).

Requires
--------
  FRED_API_KEY environment variable (or .env file at project root).

Usage
-----
    market-data-fetch-macro                        # update all default series
    market-data-fetch-macro --series DFF T10Y2Y    # update specific series
    market-data-fetch-macro --start 1990-01-01     # custom bootstrap start
    market-data-fetch-macro --data-dir /path/to/data  # custom data directory
"""

from __future__ import annotations

import argparse
import logging
import os
from datetime import date, datetime, timedelta, timezone
from pathlib import Path

import pandas as pd

from market_data import metrics
from market_data.config import cfg as _cfg
from market_data.resilience import fred_retry
from market_data.schema import DEDUP_KEYS, SORT_KEYS, DataSource, ReportTimeMarker
from market_data.storage import read_table, write_table

logger = logging.getLogger(__name__)

# ---------------------------------------------------------------------------
# Configuration
# ---------------------------------------------------------------------------

DATA_DIR = _cfg.resolve_path("paths.data_dir", "data")

# Default bootstrap start date — FRED has data going back decades for most series
DEFAULT_START: str = _cfg.get("collection.macro_start", "1990-01-01")

# Series to collect by default — keys of the macro.series mapping in config.yaml
DEFAULT_SERIES: list[str] = list(
    _cfg.get(
        "macro.series",
        {
            # Daily
            "DFF":      "Effective Federal Funds Rate",
            "T10Y2Y":   "10yr minus 2yr Treasury yield spread",
            # Monthly
            "CPIAUCSL": "CPI All Urban Consumers (headline)",
            "CPILFESL": "Core CPI (ex food & energy)",
            "PCEPI":    "PCE Price Index",
            "PCEPILFE": "Core PCE",
            "UNRATE":   "Unemployment Rate",
            "PAYEMS":   "Nonfarm Payrolls",
            # Quarterly
            "GDPC1":    "Real GDP (chained 2017 dollars)",
            "GDP":      "Nominal GDP",
        },
    ).keys()
)

# Incremental lookback window per series.  Some FRED series are subject to
# periodic revisions that can silently rewrite observations from years prior:
#   - GDP / GDPC1: annual revisions every July
#   - PAYEMS / UNRATE: annual BLS benchmark revisions every February
#   - CPIAUCSL / CPILFESL: periodic BLS methodological revisions
#   - PCEPI / PCEPILFE: annual BEA comprehensive revisions every July
# A 400-day window covers one full annual revision cycle for each.  Series
# not listed here use the 7-day default.
SERIES_LOOKBACK_DAYS: dict[str, int] = {
    "GDPC1":    400,  # annual GDP revisions each July
    "GDP":      400,  # annual GDP revisions each July
    "PAYEMS":   400,  # annual BLS benchmark revisions each February
    "UNRATE":   400,  # annual BLS benchmark revisions each February
    "CPIAUCSL": 400,  # periodic BLS methodological revisions
    "CPILFESL": 400,  # periodic BLS methodological revisions
    "PCEPI":    400,  # annual BEA comprehensive revisions each July
    "PCEPILFE": 400,  # annual BEA comprehensive revisions each July
}
_DEFAULT_LOOKBACK_DAYS = 7
# FRED limits get_series_all_releases to 2000 vintage dates per request. Daily series like DFF
# accumulate ~140 vintage dates/year, so a full bootstrap from 1990 hits ~5000. Chunk requests
# into 4-year windows to stay safely under the limit for all series frequencies.
_VINTAGE_CHUNK_YEARS = 4

# Static FRED release names for default series (best-effort; None for unknowns)
_SERIES_RELEASE_NAMES: dict[str, str] = {
    "GDPC1":    "Gross Domestic Product",
    "GDP":      "Gross Domestic Product",
    "CPIAUCSL": "Consumer Price Index for All Urban Consumers",
    "CPILFESL": "Consumer Price Index for All Urban Consumers: All Items Less Food and Energy",
    "PCEPI":    "Personal Income and Outlays",
    "PCEPILFE": "Personal Income and Outlays",
    "UNRATE":   "Employment Situation",
    "PAYEMS":   "Employment Situation",
    "DFF":      "H.15 Selected Interest Rates",
    "T10Y2Y":   "H.15 Selected Interest Rates",
}

_EMPTY_COLS: list[str] = [
    "series_id", "value", "valid_to_date",
    "revision_rank", "release_name",
    "period_start_date", "period_end_date",
    "report_date", "report_time_marker", "source", "collected_at",
]

_FAR_FUTURE = date(9999, 12, 31)

# Daily market rates: never revised, published on the next business day. FRED
# keeps no vintages of them, so the download date would stand in for the
# release date and hide the whole history from a backtest.
_NEVER_REVISED = frozenset({"T10Y2Y"})


# ---------------------------------------------------------------------------
# API key loading
# ---------------------------------------------------------------------------

def _load_api_key() -> str:
    """
    Load the FRED API key from the environment (or .env file).

    Raises RuntimeError with a clear message if the key is missing so the
    user knows exactly what to fix.
    """
    try:
        from dotenv import load_dotenv  # type: ignore[import]
        load_dotenv()
    except ImportError:
        pass  # python-dotenv not installed; rely on the real environment

    key = os.environ.get("FRED_API_KEY", "").strip()
    if not key:
        raise RuntimeError(
            "FRED_API_KEY is not set. Add it to your .env file:\n"
            "  FRED_API_KEY=your_key_here\n"
            "Get a free key at https://fred.stlouisfed.org/"
        )
    return key


# ---------------------------------------------------------------------------
# Fetch helpers
# ---------------------------------------------------------------------------

def _derive_realtime_end(df: pd.DataFrame) -> pd.Series:
    """
    Reconstruct realtime_end for each vintage row.

    fredapi's get_series_all_releases does not return realtime_end, so we derive
    it: for each observation date, the realtime_end of vintage N is one day before
    the realtime_start of vintage N+1. The last vintage for each date gets 9999-12-31.
    """
    rs = pd.to_datetime(df["realtime_start"]).dt.date
    ob = pd.to_datetime(df["date"]).dt.date
    tmp = pd.DataFrame({"ob": ob, "rs": rs}, index=df.index).sort_values(["ob", "rs"])
    tmp["next_rs"] = tmp.groupby("ob")["rs"].shift(-1)
    return (
        tmp["next_rs"]
        .apply(lambda d: (d - timedelta(days=1)) if pd.notna(d) else _FAR_FUTURE)
        .reindex(df.index)
    )


_ALFRED_NOT_FOUND = "does not exist in ALFRED"


def _fetch_all_releases_chunked(
    fred: object,
    series_id: str,
    realtime_start: str,
    realtime_end: str,
) -> pd.DataFrame:
    """
    Call get_series_all_releases in 4-year windows to stay under FRED's 2000
    vintage-date-per-request limit. Results are concatenated and deduplicated.

    Some series exist in FRED but not in ALFRED (the vintage archive) — either
    because they are never revised (e.g. daily market rates) or because their
    ALFRED history starts later than our chunk window. Chunks that return an
    "does not exist in ALFRED" error are skipped silently; if every chunk fails
    this way the function falls back to a plain fred.get_series() call, which
    returns current-only data with a synthetic report_date of today.
    """
    start = date.fromisoformat(realtime_start)
    end = date.fromisoformat(realtime_end)

    frames: list[pd.DataFrame] = []
    total_chunks = 0
    alfred_skipped = 0
    chunk_start = start
    while chunk_start <= end:
        try:
            chunk_end = (
                date(chunk_start.year + _VINTAGE_CHUNK_YEARS, chunk_start.month, chunk_start.day)
                - timedelta(days=1)
            )
        except ValueError:
            # chunk_start is Feb 29 in a leap year; next same date may not exist
            chunk_end = date(chunk_start.year + _VINTAGE_CHUNK_YEARS, 2, 28)
        chunk_end = min(chunk_end, end)

        total_chunks += 1
        try:
            raw = fred.get_series_all_releases(  # type: ignore[union-attr]
                series_id,
                realtime_start=str(chunk_start),
                realtime_end=str(chunk_end),
            )
            if raw is not None and not (hasattr(raw, "empty") and raw.empty):
                frames.append(raw)
        except ValueError as exc:
            if _ALFRED_NOT_FOUND in str(exc):
                alfred_skipped += 1
            else:
                raise
        chunk_start = chunk_end + timedelta(days=1)

    if frames:
        return (
            pd.concat(frames, ignore_index=True)
            .drop_duplicates(subset=["realtime_start", "date"])
            .reset_index(drop=True)
        )

    if alfred_skipped == total_chunks:
        # Series not in ALFRED — fall back to current-only FRED fetch (no revision history)
        logger.warning(
            "%s  not in ALFRED; fetching current values only (no vintage/revision history)",
            series_id,
        )
        raw = fred.get_series(series_id, observation_start=realtime_start)  # type: ignore[union-attr]
        if raw is None or (hasattr(raw, "empty") and raw.empty):
            return pd.DataFrame()
        today = date.today()
        return pd.DataFrame({
            "realtime_start": today,
            "date": raw.index,
            "value": raw.values,
        })

    return pd.DataFrame()


# ---------------------------------------------------------------------------
# Fetch
# ---------------------------------------------------------------------------

@fred_retry
def fetch_series_vintages(
    series_id: str,
    realtime_start: str,
    api_key: str,
) -> pd.DataFrame:
    """
    Pull all vintages of a FRED series from *realtime_start* to today.

    Uses ``get_series_all_releases`` (chunked into 4-year windows to stay under
    FRED's 2000-vintage-date limit) so each row carries the vintage date
    (``report_date``) and derived supersession date (``valid_to_date``), enabling
    point-in-time queries that are free of look-ahead bias from revisions.

    Also populates:
    - ``revision_rank``: ordinal position within the revision chain for each
      observation period (1 = advance estimate, 2 = second, …).  The rank is
      computed across the returned slice only; ``run`` recomputes it over the
      whole table.
    - ``release_name``: human-readable FRED release name (static mapping for
      default series; ``None`` for others).

    Returns a DataFrame ready for ``storage.write_table("macro", ...)``.
    Returns an empty DataFrame (with correct columns) if no data is available.
    """
    try:
        import fredapi  # type: ignore[import]
    except ImportError as exc:
        raise ImportError(
            "fredapi is not installed. Run: pip install fredapi"
        ) from exc

    fred = fredapi.Fred(api_key=api_key)
    df = _fetch_all_releases_chunked(fred, series_id, realtime_start, str(date.today()))

    if df.empty:
        return pd.DataFrame(columns=_EMPTY_COLS)

    df = df.dropna(subset=["value"])
    if df.empty:
        return pd.DataFrame(columns=_EMPTY_COLS)

    df["period_start_date"] = pd.to_datetime(df["date"]).dt.date
    df["period_end_date"] = df["period_start_date"]
    df["report_date"] = pd.to_datetime(df["realtime_start"]).dt.date
    df["valid_to_date"] = _derive_realtime_end(df)
    df["series_id"] = series_id
    df["report_time_marker"] = ReportTimeMarker.POST_MARKET
    df["source"] = DataSource.FRED
    df["collected_at"] = datetime.now(timezone.utc)
    df["value"] = df["value"].astype(float)

    # revision_rank: ordinal within each (series, period) group ordered by report_date.
    # Computed over this fetch slice; run() recomputes it over the whole table.
    df["revision_rank"] = (
        df.sort_values("report_date")
          .groupby("period_start_date", sort=False)
          .cumcount()
        + 1
    )

    df["release_name"] = _SERIES_RELEASE_NAMES.get(series_id)

    return df[_EMPTY_COLS].reset_index(drop=True)


# ---------------------------------------------------------------------------
# Vintage maintenance
# ---------------------------------------------------------------------------

def clean_vintages(rows: pd.DataFrame) -> pd.DataFrame:
    """Keep one row per real revision and recompute what depends on the others.

    FRED clips ``realtime_start`` to the start of the requested window, so every
    incremental download returns each old observation once more, dated on the
    first day of that window. Such a row repeats the value before it, and so
    does any vintage that changed nothing: both are dropped. ``valid_to_date``
    and ``revision_rank`` are then recomputed, because a stored row can't know
    of the revision that came after it.

    Args:
        rows: Rows of any number of series.

    Returns:
        The rows to keep, sorted by series, observation and report date.
    """
    period = ["series_id", "period_start_date"]
    rows = rows.copy()
    market = rows["series_id"].isin(_NEVER_REVISED)
    if market.any():
        observed = pd.to_datetime(rows.loc[market, "period_start_date"])
        rows.loc[market, "report_date"] = (observed + pd.offsets.BDay(1)).dt.date
    rows = rows.sort_values([*period, "report_date"], ignore_index=True)
    repeats = rows["value"] == rows.groupby(period)["value"].shift()
    rows = rows[~repeats].reset_index(drop=True)
    grouped = rows.groupby(period)
    following = grouped["report_date"].shift(-1)
    rows["valid_to_date"] = [
        day - timedelta(days=1) if pd.notna(day) else _FAR_FUTURE for day in following
    ]
    rows["revision_rank"] = (grouped.cumcount() + 1).astype("int32")
    return rows


def _clean_table(data_dir: Path) -> int:
    """Run ``clean_vintages`` on the stored table; return the number of rows dropped."""
    path = data_dir / "macro" / "data.parquet"
    if not path.exists():
        return 0
    stored = pd.read_parquet(path)
    cleaned = clean_vintages(stored)
    cleaned = cleaned.sort_values(SORT_KEYS["macro"], ignore_index=True)
    checked = ["series_id", "period_start_date", "report_date", "valid_to_date"]
    if cleaned[checked].equals(stored[checked]):
        return 0
    tmp = path.with_name("data.tmp.parquet")
    cleaned.to_parquet(tmp, index=False)
    tmp.replace(path)
    return len(stored) - len(cleaned)


# ---------------------------------------------------------------------------
# Core run logic
# ---------------------------------------------------------------------------

def update_series(series_id: str, api_key: str, start: str, data_dir: Path) -> int:
    """
    Bootstrap or incrementally update a single FRED series with vintage data.

    On first run: pulls all vintages from *start* to today.
    On subsequent runs: pulls from (max report_date − lookback) to today.
    The lookback window is series-specific (see ``SERIES_LOOKBACK_DAYS``);
    quarterly GDP uses 400 days to catch annual benchmark revisions.

    Returns the number of new rows added.
    """
    existing = read_table("macro", data_dir, series_ids=[series_id])

    if existing.empty:
        realtime_start = start
        action = f"bootstrap from {start}"
    else:
        latest_report = pd.to_datetime(existing["report_date"]).dt.date.max()
        lookback_days = SERIES_LOOKBACK_DAYS.get(series_id, _DEFAULT_LOOKBACK_DAYS)
        lookback = latest_report - timedelta(days=lookback_days)
        realtime_start = str(lookback)
        action = f"incremental since {lookback} ({lookback_days}d window)"

    df = fetch_series_vintages(series_id, realtime_start=realtime_start, api_key=api_key)

    if df.empty:
        logger.info("%s  no data  (%s)", series_id, action)
        return 0

    # Only what the stored rows don't say already (see clean_vintages).
    both = pd.concat([existing, df]) if not existing.empty else df
    kept = clean_vintages(both.drop_duplicates(DEDUP_KEYS["macro"]))
    known = set(zip(existing["period_start_date"], existing["report_date"]))
    new = kept[[key not in known for key in zip(kept["period_start_date"], kept["report_date"])]]
    added = write_table(new, "macro", data_dir)

    logger.info("%s  +%d rows  (%s)", series_id, added, action)
    return added


def run(
    series_ids: list[str] | None = None,
    start: str = DEFAULT_START,
    data_dir: Path = DATA_DIR,
) -> None:
    """
    Update all macro series (or a custom subset) with full vintage history.
    """
    targets = series_ids or DEFAULT_SERIES
    today = date.today()

    api_key = _load_api_key()

    logger.info("market_data macro  —  %s", today)
    logger.info("Series: %s", ", ".join(targets))

    total_added = failed = 0
    for series_id in targets:
        try:
            added = update_series(series_id, api_key=api_key, start=start, data_dir=data_dir)
            total_added += added
            metrics.record_symbol_result(series_id, success=True, rows_written=added)
        except Exception as exc:
            failed += 1
            logger.exception("%s  ERROR", series_id)
            metrics.record_symbol_result(series_id, success=False, reason=str(exc))

    if dropped := _clean_table(data_dir):
        logger.info("macro: dropped %d rows that repeated the value before them", dropped)

    if failed == len(targets):
        raise RuntimeError("every FRED series failed")
    logger.info("macro done: %d new rows across %d series", total_added, len(targets))


# ---------------------------------------------------------------------------
# CLI
# ---------------------------------------------------------------------------

def main() -> None:
    from market_data.logging_config import setup_logging
    setup_logging()

    parser = argparse.ArgumentParser(
        description="Fetch/update macroeconomic series from FRED with full vintage history."
    )
    parser.add_argument(
        "--series",
        nargs="+",
        metavar="SERIES_ID",
        help="Override the default series list (e.g. --series DFF CPIAUCSL).",
    )
    parser.add_argument(
        "--start",
        default=DEFAULT_START,
        metavar="YYYY-MM-DD",
        help=f"Bootstrap start date (default: {DEFAULT_START}).",
    )
    parser.add_argument(
        "--data-dir",
        default=str(DATA_DIR),
        metavar="DIR",
        help="Root data directory (default: data/).",
    )
    args = parser.parse_args()

    run(series_ids=args.series, start=args.start, data_dir=Path(args.data_dir))


if __name__ == "__main__":
    main()

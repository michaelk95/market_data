"""Keep each symbol's stored prices on one adjustment basis.

Yahoo restates a symbol's whole history after every split and dividend, while
the store only appends. Appending restated bars to old ones leaves a fake
return at the seam: a crash after a split, a small loss after every dividend.

So the nightly update downloads a few days it already has and compares them
(``compare``). If they agree, new bars are appended. If Yahoo has restated
them, the whole history is downloaded again and replaced (``check_refetch``,
``replace_history``). Nothing is queued: a symbol whose download fails gets no
new bars, so the next run finds the same difference. See ADR 0003.
"""

from __future__ import annotations

import logging
from datetime import date, timedelta
from pathlib import Path
from typing import Literal

import numpy as np
import pandas as pd

from market_data.config import cfg as _cfg
from market_data.flat_tables import from_flat, to_flat
from market_data.storage import read_table, replace_rows

logger = logging.getLogger(__name__)

# Relative close difference that counts as a restatement. Yahoo's rounding is
# around 1e-7; a one-cent dividend on a 100-dollar stock is 1e-4.
TOLERANCE: float = _cfg.get("basis.tolerance", 5e-5)
# Share of the stored dates a re-download must cover.
MIN_COVERAGE: float = _cfg.get("basis.min_coverage", 0.98)
# More breaks than this means the ticker now points at a different security.
MAX_BREAKS: int = _cfg.get("basis.max_breaks", 3)
# |day-over-day change| in log(stored close / fresh close) that counts as a break.
BREAK_THRESHOLD: float = _cfg.get("basis.break_threshold", 0.15)
# Relative tolerance when matching a price jump to a split ratio.
_RATIO_TOLERANCE = 0.05
# Days either side of Yahoo's split date to look for the price jump.
_JUMP_WINDOW_DAYS = 5
# A volume that moved by more than this was corrected by Yahoo.
_VOLUME_TOLERANCE = 0.01

Verdict = Literal["append", "restated", "wait", "mismatch"]


class RefetchRejected(Exception):
    """A re-download does not match the stored history well enough to replace it."""


def _common_closes(stored: pd.DataFrame, fresh: pd.DataFrame) -> pd.DataFrame:
    merged = stored[["date", "close"]].merge(
        fresh[["date", "close"]], on="date", suffixes=("_stored", "_fresh")
    )
    merged = merged[(merged["close_stored"] > 0) & (merged["close_fresh"] > 0)]
    return merged.sort_values("date")


def compare(
    stored: pd.DataFrame, fresh: pd.DataFrame, splits: list[tuple[date, float]]
) -> tuple[Verdict, pd.DataFrame]:
    """Decide what to do with *fresh*, a download that overlaps the stored bars.

    Args:
        stored: The symbol's stored ``date``, ``close`` and ``volume``.
        fresh: Downloaded bars in the flat OHLCV layout.
        splits: (date, ratio) of the splits Yahoo lists in the window.

    Returns:
        A verdict and the rows to write (empty unless it is ``append``):

        - ``append``: new bars, plus stored ones Yahoo has corrected.
        - ``restated``: the history is on an old basis; download it again.
        - ``wait``: Yahoo lists a split but has not restated its history yet.
        - ``mismatch``: no stored day in *fresh*, so it may be another security.
    """
    nothing = fresh.iloc[:0]
    both = stored.merge(fresh, on="date", suffixes=("_stored", ""))
    both = both[(both["close_stored"] > 0) & (both["close"] > 0)]
    if both.empty:
        return "mismatch", nothing
    if any(shows_unadjusted_split(fresh, day, ratio) for day, ratio in splits):
        return "wait", nothing
    moved = (both["close"] / both["close_stored"] - 1).abs() > TOLERANCE
    # One different day out of several is a corrected bar, not a restatement.
    if moved.sum() >= 2 or moved.all():
        return "restated", nothing
    volume_moved = (both["volume"] - both["volume_stored"]).abs() > (
        _VOLUME_TOLERANCE * both["volume_stored"].abs()
    )
    corrected = set(both.loc[moved | volume_moved, "date"])
    write = fresh["date"].isin(corrected) | (fresh["date"] > stored["date"].max())
    return "append", fresh[write]


def count_breaks(stored: pd.DataFrame, fresh: pd.DataFrame) -> int:
    """Count the jumps in log(stored close / fresh close) on their common dates.

    One unadjusted split in the stored rows is one break; a constant dividend
    drift is none.
    """
    common = _common_closes(stored, fresh)
    log_ratio = np.log(common["close_stored"] / common["close_fresh"])
    return int((log_ratio.diff().abs() > BREAK_THRESHOLD).sum())


def check_refetch(stored: pd.DataFrame, fresh: pd.DataFrame) -> int:
    """Return the break count, or raise ``RefetchRejected`` if *fresh* fails the gate."""
    if fresh.empty:
        raise RefetchRejected("empty download")
    coverage = stored["date"].isin(set(fresh["date"])).mean()
    if coverage < MIN_COVERAGE:
        raise RefetchRejected(
            f"coverage {coverage:.1%} of {len(stored)} stored dates, below {MIN_COVERAGE:.0%}"
        )
    breaks = count_breaks(stored, fresh)
    if breaks > MAX_BREAKS:
        raise RefetchRejected(f"{breaks} breaks against the stored closes, above {MAX_BREAKS}")
    # Restating prices leaves almost every daily return as it was.
    common = _common_closes(stored, fresh)
    ratio = np.log(common["close_stored"] / common["close_fresh"])
    if ratio.diff().abs().median() > 1e-3:
        raise RefetchRejected("daily returns differ from the stored ones: another security?")
    return breaks


def load_stored(symbols: list[str], data_dir: Path) -> dict[str, pd.DataFrame]:
    """Return each symbol's stored bars (flat OHLCV layout, by date)."""
    rows = read_table("ohlcv", data_dir, symbols=symbols)
    return {
        str(symbol): to_flat(group.sort_values("period_start_date"), "ohlcv")
        for symbol, group in rows.groupby("symbol")
    }


def replace_history(frames: dict[str, pd.DataFrame], data_dir: Path) -> int:
    """Replace the stored rows of every re-downloaded symbol in one write.

    A day keeps its ``collected_at`` if only the basis changed, that is if its
    close moved by the same factor as the symbol's typical day: returns are
    then what they were, and readers that key on ``collected_at`` (smelt's
    experiment cache) need not start over. Stored days that the re-download
    lacks stay as they are. Returns the number of rows written.
    """
    if not frames:
        return 0
    fresh = from_flat(
        pd.concat(frames.values(), ignore_index=True),
        "ohlcv",
        pd.Timestamp.now(tz="UTC").floor("us"),
    )
    keys = ["symbol", "period_start_date"]
    stored = read_table(
        "ohlcv", data_dir, symbols=list(frames), columns=[*keys, "close", "collected_at"]
    )
    old = fresh[keys].merge(stored, on=keys, how="left")
    factor = fresh["close"].to_numpy() / old["close"].astype(float)
    typical = factor.groupby(old["symbol"]).transform("median")
    rebased = ((factor / typical - 1).abs() < 1e-3).to_numpy()
    fresh["collected_at"] = fresh["collected_at"].mask(rebased, old["collected_at"])
    return replace_rows(fresh, "ohlcv", data_dir)


def shows_unadjusted_split(fresh: pd.DataFrame, split_date: date, ratio: float) -> bool:
    """Whether *fresh* still drops by *ratio* near *split_date*.

    True means Yahoo has not adjusted the history for the split yet.
    """
    if abs(ratio - 1) < _RATIO_TOLERANCE:
        return False
    bars = fresh[fresh["close"] > 0].sort_values("date")
    jump = bars["close"] / bars["close"].shift() * ratio
    window = timedelta(days=_JUMP_WINDOW_DAYS)
    near = (bars["date"] >= split_date - window) & (bars["date"] <= split_date + window)
    return bool((((jump - 1).abs() < _RATIO_TOLERANCE) & near).any())

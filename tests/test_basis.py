"""Tests for market_data.basis: noticing and repairing restated prices."""

from __future__ import annotations

from datetime import date
from unittest.mock import MagicMock, patch

import numpy as np
import pandas as pd
import pytest

from market_data import basis, fetch
from market_data.fetch import load_ticker_data, save_ticker_data
from market_data.storage import read_table


def _bars(symbol: str, closes: list[float], start: str = "2026-01-05") -> pd.DataFrame:
    days = pd.date_range(start, periods=len(closes), freq="B").date
    return pd.DataFrame({
        "date": days, "symbol": symbol, "open": closes, "high": closes,
        "low": closes, "close": closes, "volume": 100.0,
    })


# A 2:1 split on the 4th bar: stored bars before it are on the old basis,
# a fresh download has them halved.
STORED = [100.0, 102.0, 104.0, 52.0, 53.0]
FRESH = [50.0, 51.0, 52.0, 52.0, 53.0]


class TestCountBreaks:
    def test_one_split_is_one_break(self):
        assert basis.count_breaks(_bars("A", STORED), _bars("A", FRESH)) == 1

    def test_consistent_series_has_no_breaks(self):
        assert basis.count_breaks(_bars("A", FRESH), _bars("A", FRESH)) == 0

    def test_dividend_drift_is_not_a_break(self):
        drift = [c * 0.99 for c in FRESH]
        assert basis.count_breaks(_bars("A", FRESH), _bars("A", drift)) == 0

    def test_ignores_non_positive_closes(self):
        stored = _bars("A", [100.0, 0.0, 104.0, 52.0, 53.0])
        assert basis.count_breaks(stored, _bars("A", FRESH)) == 1


class TestCheckRefetch:
    def test_returns_break_count(self):
        assert basis.check_refetch(_bars("A", STORED), _bars("A", FRESH)) == 1

    def test_rejects_low_coverage(self):
        with pytest.raises(basis.RefetchRejected, match="coverage"):
            basis.check_refetch(_bars("A", STORED), _bars("A", FRESH[:3]))

    def test_rejects_empty_download(self):
        with pytest.raises(basis.RefetchRejected):
            basis.check_refetch(_bars("A", STORED), _bars("A", []))

    def test_rejects_different_security(self, monkeypatch):
        monkeypatch.setattr(basis, "MAX_BREAKS", 1)
        other = [50.0, 100.0, 50.0, 100.0, 50.0]
        with pytest.raises(basis.RefetchRejected, match="breaks"):
            basis.check_refetch(_bars("A", STORED), _bars("A", other))


    def test_rejects_unrelated_prices(self):
        """Two quiet stocks: no jump gives it away, but their returns differ."""
        rng = np.random.default_rng(0)
        one, other = np.exp(rng.normal(0, 0.01, (2, 200)).cumsum(axis=1))
        with pytest.raises(basis.RefetchRejected, match="another security"):
            basis.check_refetch(_bars("A", list(one)), _bars("A", list(other)))


class TestCompare:
    STORED = (100.0, 101.0, 102.0, 103.0)

    def _compare(self, fresh, splits=()):
        return basis.compare(_bars("A", list(self.STORED)), _bars("A", fresh), list(splits))

    def test_new_bar_is_appended(self):
        verdict, rows = self._compare([*self.STORED, 104.0])
        assert verdict == "append"
        assert rows["close"].tolist() == [104.0]

    def test_dividend_is_a_restatement(self):
        verdict, rows = self._compare([c * 0.995 for c in self.STORED] + [104.0])
        assert verdict == "restated"
        assert rows.empty

    def test_corrected_bar_is_written_with_the_new_one(self):
        verdict, rows = self._compare([100.0, 101.0, 102.0, 103.4, 104.0])
        assert verdict == "append"
        assert rows["close"].tolist() == [103.4, 104.0]

    def test_split_missing_from_the_history_waits(self):
        fresh = _bars("A", [*self.STORED, 52.0])
        split = (fresh["date"].iloc[-1], 2.0)
        assert self._compare([*self.STORED, 52.0], [split])[0] == "wait"
        assert self._compare([c / 2 for c in self.STORED] + [52.0], [split])[0] == "restated"

    def test_no_common_day_is_a_mismatch(self):
        later = _bars("A", [5.0, 5.1], start="2026-03-02")
        assert basis.compare(_bars("A", list(self.STORED)), later, [])[0] == "mismatch"


class TestReplaceHistory:
    def test_replaces_only_the_symbols_rows(self, tmp_path):
        save_ticker_data("AAA", _bars("AAA", STORED), tmp_path)
        save_ticker_data("BBB", _bars("BBB", STORED), tmp_path)
        assert basis.replace_history({"AAA": _bars("AAA", FRESH)}, tmp_path) == 5
        assert load_ticker_data("AAA", tmp_path)["close"].tolist() == FRESH
        assert load_ticker_data("BBB", tmp_path)["close"].tolist() == STORED

    def test_keeps_stored_dates_the_download_lacks(self, tmp_path):
        save_ticker_data("AAA", _bars("AAA", STORED + [54.0] * 5), tmp_path)
        basis.replace_history({"AAA": _bars("AAA", FRESH + [54.0] * 5).drop(index=7)}, tmp_path)
        assert len(load_ticker_data("AAA", tmp_path)) == 10

    def test_collected_at_changes_only_where_returns_do(self, tmp_path):
        """A dividend scales every day alike: consumers' caches should stay valid."""
        save_ticker_data("AAA", _bars("AAA", FRESH), tmp_path)
        before = read_table("ohlcv", tmp_path).set_index("period_start_date")["collected_at"]
        fresh = _bars("AAA", [c * 0.99 for c in FRESH] + [54.0])
        fresh.loc[1, "close"] = 60.0
        basis.replace_history({"AAA": fresh}, tmp_path)
        after = read_table("ohlcv", tmp_path).set_index("period_start_date")["collected_at"]
        changed = [d for d in after.index if d not in before or after[d] != before[d]]
        assert changed == [fresh["date"].iloc[1], fresh["date"].iloc[5]]


class TestUnadjustedSplit:
    def test_detects_jump_matching_the_split(self):
        assert basis.shows_unadjusted_split(_bars("A", STORED), date(2026, 1, 8), 2.0)

    def test_adjusted_history_has_no_jump(self):
        assert not basis.shows_unadjusted_split(_bars("A", FRESH), date(2026, 1, 8), 2.0)

    def test_reverse_split(self):
        closes = [1.0, 1.0, 30.0, 30.0]
        assert basis.shows_unadjusted_split(_bars("A", closes), date(2026, 1, 7), 1 / 30)


class TestFetchIncrementalWithSplits:
    def test_returns_bars_and_splits(self):
        idx = pd.DatetimeIndex(["2026-09-01", "2026-09-02"], tz="America/New_York")
        raw = pd.DataFrame({
            "Open": [1.0, 2.0], "High": [1.0, 2.0], "Low": [1.0, 2.0],
            "Close": [1.0, 2.0], "Volume": [10, 20],
            "Dividends": [0.0, 0.0], "Stock Splits": [0.0, 2.0],
        }, index=idx)
        ticker = MagicMock()
        ticker.history.return_value = raw
        with patch.object(fetch.yf, "Ticker", return_value=ticker):
            df, found = fetch.fetch_incremental_with_splits("APH", since=date(2026, 9, 1))

        assert ticker.history.call_args.kwargs["actions"] is True
        assert ticker.history.call_args.kwargs["auto_adjust"] is True
        assert list(df.columns) == fetch.OHLCV_COLS
        assert len(df) == 2
        assert found == [(date(2026, 9, 2), 2.0)]

    def test_no_actions_columns(self):
        ticker = MagicMock()
        ticker.history.return_value = pd.DataFrame()
        with patch.object(fetch.yf, "Ticker", return_value=ticker):
            df, found = fetch.fetch_incremental_with_splits("X", since=date(2026, 9, 1))
        assert df.empty and found == []

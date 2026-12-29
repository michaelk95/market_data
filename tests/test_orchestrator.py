"""
Tests for orchestrator.py: load_state(), save_state(), load_ordered_tickers().

All tests use monkeypatching and tmp_path to avoid touching real files.
No network calls or pipeline steps are exercised here.
"""

import json
from datetime import date

import numpy as np
import pandas as pd
import pytest

from market_data import orchestrator
from market_data.fetch import save_ticker_data
from market_data.storage import read_table

# ---------------------------------------------------------------------------
# load_state() / save_state()
# ---------------------------------------------------------------------------


class TestLoadState:
    def test_returns_defaults_when_no_file(self, tmp_path, monkeypatch):
        monkeypatch.setattr(orchestrator, "STATE_FILE", tmp_path / "state.json")
        state = orchestrator.load_state()

        assert state["onboarded"] == []
        assert state["last_run"] is None
        assert state["last_ticker_refresh"] is None
        assert state["last_fundamentals_run"] is None
        assert state["options_cycle"] == []
        assert state["fetch_failures"] == {}

    def test_reads_onboarded_list(self, tmp_path, monkeypatch):
        state_file = tmp_path / "state.json"
        monkeypatch.setattr(orchestrator, "STATE_FILE", state_file)
        state_file.write_text(json.dumps({"onboarded": ["AAPL", "MSFT"]}))

        state = orchestrator.load_state()
        assert state["onboarded"] == ["AAPL", "MSFT"]

    def test_handles_partial_state_file(self, tmp_path, monkeypatch):
        """Missing keys in state.json get sensible defaults."""
        state_file = tmp_path / "state.json"
        monkeypatch.setattr(orchestrator, "STATE_FILE", state_file)
        state_file.write_text(json.dumps({"onboarded": ["AAPL"], "last_run": "2024-01-10"}))

        state = orchestrator.load_state()
        assert state["onboarded"] == ["AAPL"]
        assert state["last_run"] == "2024-01-10"
        assert state["last_ticker_refresh"] is None
        assert state["options_cycle"] == []

    def test_handles_empty_json_object(self, tmp_path, monkeypatch):
        state_file = tmp_path / "state.json"
        monkeypatch.setattr(orchestrator, "STATE_FILE", state_file)
        state_file.write_text(json.dumps({}))

        state = orchestrator.load_state()
        assert state["onboarded"] == []
        assert state["last_run"] is None


class TestSaveState:
    def test_creates_file(self, tmp_path, monkeypatch):
        state_file = tmp_path / "state.json"
        monkeypatch.setattr(orchestrator, "STATE_FILE", state_file)

        orchestrator.save_state({"onboarded": ["AAPL"], "last_run": "2024-01-01"})
        assert state_file.exists()

    def test_written_as_valid_json(self, tmp_path, monkeypatch):
        state_file = tmp_path / "state.json"
        monkeypatch.setattr(orchestrator, "STATE_FILE", state_file)

        orchestrator.save_state({"onboarded": ["AAPL"], "last_run": "2024-01-01"})
        raw = json.loads(state_file.read_text())
        assert raw["onboarded"] == ["AAPL"]
        assert raw["last_run"] == "2024-01-01"

    def test_round_trip_full_state(self, tmp_path, monkeypatch):
        state_file = tmp_path / "state.json"
        monkeypatch.setattr(orchestrator, "STATE_FILE", state_file)

        original = {
            "onboarded": ["AAPL", "MSFT", "GOOGL"],
            "last_run": "2024-03-15",
            "last_ticker_refresh": "2024-02-10",
            "last_fundamentals_run": "2024-02-15",
            "options_cycle": ["AAPL", "MSFT"],
        }
        orchestrator.save_state(original)
        loaded = orchestrator.load_state()

        assert loaded["onboarded"] == original["onboarded"]
        assert loaded["last_run"] == original["last_run"]
        assert loaded["last_ticker_refresh"] == original["last_ticker_refresh"]
        assert loaded["last_fundamentals_run"] == original["last_fundamentals_run"]
        assert loaded["options_cycle"] == original["options_cycle"]

    def test_overwrites_previous_state(self, tmp_path, monkeypatch):
        state_file = tmp_path / "state.json"
        monkeypatch.setattr(orchestrator, "STATE_FILE", state_file)

        orchestrator.save_state({"onboarded": ["AAPL"], "last_run": "2024-01-01"})
        orchestrator.save_state({"onboarded": ["AAPL", "MSFT"], "last_run": "2024-01-02"})

        loaded = orchestrator.load_state()
        assert loaded["onboarded"] == ["AAPL", "MSFT"]
        assert loaded["last_run"] == "2024-01-02"

    def test_date_objects_serialised_as_strings(self, tmp_path, monkeypatch):
        """save_state uses default=str so date objects don't raise TypeError."""
        state_file = tmp_path / "state.json"
        monkeypatch.setattr(orchestrator, "STATE_FILE", state_file)

        # Should not raise even with a date value
        orchestrator.save_state({"last_run": date(2024, 1, 15), "onboarded": []})
        raw = json.loads(state_file.read_text())
        assert raw["last_run"] == "2024-01-15"


# ---------------------------------------------------------------------------
# load_ordered_tickers()
# ---------------------------------------------------------------------------


class TestLoadOrderedTickers:
    def test_raises_when_file_missing(self, tmp_path, monkeypatch):
        monkeypatch.setattr(orchestrator, "TICKERS_FILE", tmp_path / "nonexistent.csv")
        with pytest.raises(FileNotFoundError):
            orchestrator.load_ordered_tickers()

    def test_raises_when_symbol_column_absent(self, tmp_path, monkeypatch):
        tickers_file = tmp_path / "tickers.csv"
        monkeypatch.setattr(orchestrator, "TICKERS_FILE", tickers_file)
        pd.DataFrame({"ticker": ["AAPL"]}).to_csv(tickers_file, index=False)

        with pytest.raises(ValueError, match="symbol"):
            orchestrator.load_ordered_tickers()

    def test_returns_list_of_strings(self, tmp_path, monkeypatch):
        tickers_file = tmp_path / "tickers.csv"
        monkeypatch.setattr(orchestrator, "TICKERS_FILE", tickers_file)
        pd.DataFrame(
            {
                "symbol": ["AAPL", "MSFT"],
                "market_value": [3e12, 2.8e12],
                "index": ["SP500", "SP500"],
            }
        ).to_csv(tickers_file, index=False)

        result = orchestrator.load_ordered_tickers()
        assert isinstance(result, list)
        assert all(isinstance(s, str) for s in result)

    def test_preserves_csv_row_order(self, tmp_path, monkeypatch):
        """load_ordered_tickers returns symbols in the order they appear in the CSV."""
        tickers_file = tmp_path / "tickers.csv"
        monkeypatch.setattr(orchestrator, "TICKERS_FILE", tickers_file)

        symbols = ["BIG", "MEDIUM", "SMALL"]
        pd.DataFrame(
            {
                "symbol": symbols,
                "market_value": [1_000_000.0, 500_000.0, 100_000.0],
                "index": ["SP500"] * 3,
                "date_added": ["2024-01-01"] * 3,
            }
        ).to_csv(tickers_file, index=False)

        result = orchestrator.load_ordered_tickers()
        assert result == symbols

    def test_drops_nan_symbols(self, tmp_path, monkeypatch):
        tickers_file = tmp_path / "tickers.csv"
        monkeypatch.setattr(orchestrator, "TICKERS_FILE", tickers_file)

        # Write a CSV where one symbol cell is blank
        tickers_file.write_text("symbol,market_value\nAAPL,1000\n,500\nMSFT,900\n")
        result = orchestrator.load_ordered_tickers()
        assert "" not in result
        assert "AAPL" in result
        assert "MSFT" in result

    def test_all_symbols_present(self, tmp_path, monkeypatch):
        tickers_file = tmp_path / "tickers.csv"
        monkeypatch.setattr(orchestrator, "TICKERS_FILE", tickers_file)

        expected = ["AAPL", "MSFT", "GOOGL", "AMZN", "META"]
        pd.DataFrame({"symbol": expected, "market_value": range(len(expected))}).to_csv(
            tickers_file, index=False
        )

        result = orchestrator.load_ordered_tickers()
        assert set(result) == set(expected)
        assert len(result) == len(expected)


# ---------------------------------------------------------------------------
# step_options()
# ---------------------------------------------------------------------------


class TestStepOptions:
    @pytest.fixture()
    def options_calls(self, tmp_path, monkeypatch):
        from market_data import fetch_options

        calls: dict = {"results": [], "run": {}}
        monkeypatch.setattr(orchestrator, "DATA_DIR", tmp_path)
        monkeypatch.setattr(fetch_options, "get_sp500_symbols", lambda onboarded: ["AAA", "BBB"])
        monkeypatch.setattr(fetch_options, "get_etf_symbols", lambda onboarded: [])
        monkeypatch.setattr(orchestrator.metrics, "start_run", lambda name: None)
        monkeypatch.setattr(orchestrator.metrics, "finish_run", lambda: None)
        monkeypatch.setattr(
            orchestrator.metrics,
            "record_symbol_result",
            lambda s, success, **kw: calls["results"].append((s, success)),
        )

        def fake_run(symbols, data_dir, max_expiries):
            calls["run"] = {"symbols": symbols, "data_dir": data_dir}
            return calls["rows"]

        monkeypatch.setattr(fetch_options, "run", fake_run)
        return calls

    def test_success_comes_from_rows_fetched(self, options_calls, tmp_path):
        options_calls["rows"] = {"AAA": 12, "BBB": 0}
        orchestrator.step_options({}, {"AAA", "BBB"}, batch_size=10, max_expiries=2)

        assert options_calls["run"]["data_dir"] == tmp_path
        assert options_calls["results"] == [("AAA", True), ("BBB", False)]

    def test_all_empty_logs_silent_failure(self, options_calls, caplog):
        options_calls["rows"] = {"AAA": 0, "BBB": 0}
        orchestrator.step_options({}, {"AAA", "BBB"}, batch_size=10, max_expiries=2)

        assert "OPTIONS silent failure" in caplog.text

    def test_stale_flat_file_does_not_count_as_success(self, options_calls, tmp_path):
        (tmp_path / "options").mkdir()
        (tmp_path / "options" / "AAA.parquet").touch()
        options_calls["rows"] = {"AAA": 0, "BBB": 0}
        orchestrator.step_options({}, {"AAA", "BBB"}, batch_size=10, max_expiries=2)

        assert ("AAA", False) in options_calls["results"]


# ---------------------------------------------------------------------------
# step_onboard() / step_update()  — batched ohlcv writes
# ---------------------------------------------------------------------------


def _bars(symbol: str, start: str, n: int = 3) -> pd.DataFrame:
    days = pd.date_range(start, periods=n, freq="B").date
    return pd.DataFrame({
        "date": days, "symbol": symbol, "open": 1.0, "high": 2.0,
        "low": 0.5, "close": 1.5, "volume": 100.0,
    })


@pytest.fixture()
def ohlcv_env(tmp_path, monkeypatch):
    """Point the orchestrator at tmp_path and record metrics and storage writes."""
    from market_data import fetch

    env: dict = {"results": [], "writes": [], "frames": {}}
    monkeypatch.setattr(orchestrator, "DATA_DIR", tmp_path)
    monkeypatch.setattr(orchestrator, "SLEEP_BETWEEN_CALLS", 0)
    monkeypatch.setattr(fetch, "DEFAULT_WRITE_BATCH_SYMBOLS", 2)
    monkeypatch.setattr(orchestrator.metrics, "start_run", lambda name: None)
    monkeypatch.setattr(orchestrator.metrics, "finish_run", lambda: None)
    monkeypatch.setattr(
        orchestrator.metrics,
        "record_symbol_result",
        lambda s, success, rows_written=0, reason=None: env["results"].append(
            (s, success, rows_written)
        ),
    )
    real_write = fetch.write_table_counts

    def spy(df, table, data_dir, **kwargs):
        env["writes"].append(sorted(df["symbol"].unique()))
        if env.get("fail_write"):
            raise OSError("disk full")
        return real_write(df, table, data_dir, **kwargs)

    monkeypatch.setattr(fetch, "write_table_counts", spy)

    def fake_fetch(symbol, **kwargs):
        frame = env["frames"][symbol]
        if isinstance(frame, Exception):
            raise frame
        return frame

    def fake_fetch_with_splits(symbol, **kwargs):
        return fake_fetch(symbol, **kwargs), env.get("splits", {}).get(symbol, [])

    monkeypatch.setattr(orchestrator, "fetch_history", fake_fetch)
    monkeypatch.setattr(orchestrator, "fetch_incremental_with_splits", fake_fetch_with_splits)
    return env


class TestStepOnboard:
    def test_writes_once_per_batch_of_symbols(self, ohlcv_env, tmp_path):
        ohlcv_env["frames"] = {s: _bars(s, "2023-12-28") for s in ("AAA", "BBB", "CCC")}
        state: dict = {}

        onboarded, failed = orchestrator.step_onboard(["AAA", "BBB", "CCC"], 10, set(), state)

        assert ohlcv_env["writes"] == [["AAA", "BBB"], ["CCC"]]
        assert onboarded == {"AAA", "BBB", "CCC"}
        assert failed == set()
        assert ohlcv_env["results"] == [("AAA", True, 3), ("BBB", True, 3), ("CCC", True, 3)]
        assert len(read_table("ohlcv", tmp_path)) == 9

    def test_fetch_error_and_empty_frame_do_not_block_batch(self, ohlcv_env):
        ohlcv_env["frames"] = {
            "AAA": _bars("AAA", "2024-01-02"),
            "ERR": RuntimeError("boom"),
            "NONE": _bars("NONE", "2024-01-02", n=0),
            "BBB": _bars("BBB", "2024-01-02"),
        }
        state: dict = {}

        onboarded, failed = orchestrator.step_onboard(["AAA", "ERR", "NONE", "BBB"], 10, set(), state)

        assert onboarded == {"AAA", "BBB"}
        assert failed == {"ERR"}
        assert ohlcv_env["writes"] == [["AAA", "BBB"]]
        assert "ERR" in state["fetch_failures"] and "NONE" in state["fetch_failures"]

    def test_failed_write_marks_whole_batch_failed(self, ohlcv_env):
        ohlcv_env["frames"] = {s: _bars(s, "2024-01-02") for s in ("AAA", "BBB")}
        ohlcv_env["fail_write"] = True
        state: dict = {}

        onboarded, failed = orchestrator.step_onboard(["AAA", "BBB"], 10, set(), state)

        assert onboarded == set()
        assert failed == {"AAA", "BBB"}
        assert set(state["fetch_failures"]) == {"AAA", "BBB"}
        assert [r[:2] for r in ohlcv_env["results"]] == [("AAA", False), ("BBB", False)]


class TestStepUpdate:
    @pytest.fixture(autouse=True)
    def _clock(self, monkeypatch):
        monkeypatch.setattr(orchestrator, "last_completed_session", lambda: date(2024, 1, 5))

    def test_only_new_rows_with_one_write_per_batch(self, ohlcv_env, tmp_path):
        for symbol in ("AAA", "BBB"):
            save_ticker_data(symbol, _bars(symbol, "2024-01-02", n=2), tmp_path)
        ohlcv_env["writes"].clear()
        ohlcv_env["frames"] = {s: _bars(s, "2024-01-02", n=4) for s in ("AAA", "BBB")}

        assert orchestrator.step_update(["AAA", "BBB"], {}) == {"AAA": 2, "BBB": 2}
        assert ohlcv_env["writes"] == [["AAA", "BBB"]]
        assert ohlcv_env["results"] == [("AAA", True, 2), ("BBB", True, 2)]

    def test_ticker_that_is_up_to_date_costs_no_request(self, ohlcv_env, tmp_path):
        save_ticker_data("AAA", _bars("AAA", "2024-01-02", n=4), tmp_path)
        ohlcv_env["frames"] = {"AAA": AssertionError("asked")}
        assert orchestrator.step_update(["AAA"], {}) == {}

    def test_failed_write_records_failures(self, ohlcv_env, tmp_path):
        save_ticker_data("AAA", _bars("AAA", "2024-01-02", n=2), tmp_path)
        ohlcv_env["frames"] = {"AAA": _bars("AAA", "2024-01-02", n=4)}
        ohlcv_env["fail_write"] = True
        state: dict = {}
        assert orchestrator.step_update(["AAA"], state) == {"AAA": 0}
        assert "AAA" in state["fetch_failures"]
        assert ohlcv_env["results"] == [("AAA", False, 0)]

    def test_outage_stops_early_and_blames_no_ticker(self, ohlcv_env, tmp_path):
        names = [f"S{i:02}" for i in range(40)]
        for symbol in names:
            save_ticker_data(symbol, _bars(symbol, "2024-01-02", n=2), tmp_path)
        ohlcv_env["frames"] = {s: ConnectionError("down") for s in names}
        state: dict = {}
        with pytest.raises(RuntimeError, match="25 of 25"):
            orchestrator.step_update(names, state)
        assert state.get("fetch_failures", {}) == {}


# ---------------------------------------------------------------------------
# run()
# ---------------------------------------------------------------------------


@pytest.fixture()
def pipeline(tmp_path, monkeypatch):
    """The whole pipeline on a temp directory, with one ticker and no network."""
    monkeypatch.setattr(orchestrator, "DATA_DIR", tmp_path / "data")
    monkeypatch.setattr(orchestrator, "STATE_FILE", tmp_path / "state.json")
    monkeypatch.setattr(orchestrator, "TICKERS_FILE", tmp_path / "tickers.csv")
    monkeypatch.setattr(orchestrator, "SLEEP_BETWEEN_CALLS", 0)
    monkeypatch.setattr(orchestrator.metrics, "METRICS_FILE", tmp_path / "metrics.json")
    monkeypatch.setattr(orchestrator, "maybe_refresh_tickers", lambda *a: False)
    (tmp_path / "tickers.csv").write_text("symbol\nAAA\n")
    return tmp_path


def _saved(root) -> dict:
    return json.loads((root / "state.json").read_text())


def test_a_failing_step_does_not_lose_the_others(pipeline, monkeypatch):
    """A missing FRED key used to end the run before state.json was written."""
    monkeypatch.setattr(orchestrator, "fetch_history", lambda s, years: _bars(s, "2024-01-02"))
    ran = []
    monkeypatch.setattr(
        orchestrator, "_run_macro", lambda: (_ for _ in ()).throw(RuntimeError("no key"))
    )
    monkeypatch.setattr(orchestrator, "step_analyst_estimates", lambda names: ran.append(names))
    failed = orchestrator.run(
        10, skip_update=False, run_merge=True, run_macro=True, run_analyst_estimates=True
    )
    assert failed == ["macro"]
    assert ran == [{"AAA"}]
    assert _saved(pipeline)["onboarded"] == ["AAA"]
    assert (pipeline / "data" / "merged.parquet").exists()


def test_keys_of_other_commands_survive_a_run(pipeline):
    """The nightly run used to wipe the backfill's progress."""
    (pipeline / "state.json").write_text(json.dumps({"backfill_completed": ["OLD"], "x": 1}))
    orchestrator.run(0, skip_update=True, run_merge=False)
    assert _saved(pipeline)["backfill_completed"] == ["OLD"]
    assert _saved(pipeline)["x"] == 1


# ---------------------------------------------------------------------------
# Months of nights against a made-up Yahoo
# ---------------------------------------------------------------------------


class FakeYahoo:
    """Serves adjusted bars the way Yahoo does: all history restated after each event."""

    def __init__(self) -> None:
        self.days = pd.bdate_range("2023-01-02", "2024-06-28").date
        rng = np.random.default_rng(1)
        n = len(self.days)
        self.returns = {s: rng.normal(0, 0.02, n) for s in ("PAYER", "SPLIT", "PLAIN")}
        self.events = {  # symbol: {day index: price factor on older bars}
            "PAYER": {i: 0.99 for i in range(20, n, 60)},
            "SPLIT": {300: 0.1},
            "PLAIN": {},
        }
        self.today = 0
        self.down: set[str] = set()
        self.requests = 0

    def bars(self, symbol: str) -> pd.DataFrame:
        last = self.today + 1
        # Total return: what a holder earned, whatever the events.
        close = 100 * np.exp(self.returns[symbol][: len(self.days)].cumsum())
        later = [f for i, f in self.events[symbol].items() if i <= self.today]
        close = close * np.prod(later) if later else close
        # The newest bar is always the traded price, so scale to it.
        frame = pd.DataFrame({
            "date": self.days, "symbol": symbol, "open": close, "high": close, "low": close,
            "close": close, "volume": 1e6,
        })
        return frame.iloc[:last]

    def incremental(self, symbol, since):
        self.requests += 1
        if symbol in self.down:
            raise ConnectionError("timeout")
        bars = self.bars(symbol)
        splits = [
            (self.days[i], 1 / f) for i, f in self.events[symbol].items()
            if f < 0.5 and i <= self.today
        ]
        return bars[bars["date"] >= since], [s for s in splits if s[0] >= since]

    def date_range(self, symbol, start, end=None):
        return self.incremental(symbol, start)[0]


def test_stored_returns_equal_true_returns_after_months_of_nights(pipeline, monkeypatch):
    yahoo = FakeYahoo()
    names = list(yahoo.returns)
    (pipeline / "tickers.csv").write_text("symbol\n" + "\n".join(names) + "\n")
    monkeypatch.setattr(orchestrator, "last_completed_session", lambda: yahoo.days[yahoo.today])
    monkeypatch.setattr(orchestrator, "fetch_history", lambda s, years: yahoo.bars(s))
    monkeypatch.setattr(orchestrator, "fetch_incremental_with_splits", yahoo.incremental)
    monkeypatch.setattr(orchestrator, "fetch_date_range", yahoo.date_range)

    rng = np.random.default_rng(2)
    for today in range(250, len(yahoo.days)):
        yahoo.today = today
        if today > 250 and rng.random() < 0.4:
            continue  # the PC was off
        yahoo.down = {s for s in names if rng.random() < 0.2} if today > 250 else set()
        orchestrator.run(10, skip_update=False, run_merge=False)
    yahoo.down = set()
    orchestrator.run(10, skip_update=False, run_merge=False)

    for symbol in names:
        stored = read_table("ohlcv", pipeline / "data", symbols=[symbol])
        stored = stored.sort_values("period_start_date")
        assert stored["period_start_date"].tolist() == list(yahoo.days), "no gap, no extra day"
        got = np.log(stored["close"].to_numpy())
        np.testing.assert_allclose(np.diff(got), yahoo.returns[symbol][1:], atol=1e-9)

    asked = yahoo.requests
    orchestrator.run(10, skip_update=False, run_merge=False)
    assert yahoo.requests == asked, "a second run the same night asks for nothing"

"""Tests for the backfill of former index members and the full history refresh."""

from __future__ import annotations

import json

import pandas as pd
import pytest

from market_data import fetch_backfill, refresh_history
from market_data.fetch import load_ticker_data, save_ticker_data
from market_data.storage import read_table


def _bars(symbol: str, start: str, end: str, scale: float = 1.0) -> pd.DataFrame:
    days = pd.bdate_range(start, end).date
    close = [scale * (100 + i % 7) for i in range(len(days))]
    return pd.DataFrame({
        "date": days, "symbol": symbol, "open": close, "high": close, "low": close,
        "close": close, "volume": 1.0,
    })


@pytest.fixture()
def env(tmp_path, monkeypatch):
    """Four former members and one current one, a fake Yahoo and no Tiingo key."""
    rows = [
        ("NOW", "2015-01-02", None, None),
        ("LIVES", "2015-01-02", "2020-01-02", "market cap"),
        ("BOUGHT", "2015-01-02", "2019-01-02", "acquired"),
        ("REUSED", "2015-01-02", "2018-01-02", "acquired"),
        ("NODATA", "2015-01-02", "2017-01-03", "acquired"),
    ]
    pd.DataFrame({
        "ticker": [r[0] for r in rows], "symbol": [r[0] for r in rows], "company": "x",
        "index": "SP500", "date_added": pd.to_datetime([r[1] for r in rows]),
        "date_removed": pd.to_datetime([r[2] for r in rows]),
        "exit_reason": [r[3] for r in rows],
    }).to_parquet(tmp_path / "constituent_history.parquet", index=False)
    frames = {
        "LIVES": _bars("LIVES", "2014-01-02", "2024-01-02"),
        "BOUGHT": _bars("BOUGHT", "2014-01-02", "2018-12-31"),
        "REUSED": _bars("REUSED", "2014-01-02", "2024-01-02"),
    }
    asked: list[str] = []

    def fetch(symbol, start, end=None):
        asked.append(symbol)
        return frames.get(symbol, pd.DataFrame())

    for module in (fetch_backfill, refresh_history):
        monkeypatch.setattr(module, "STATE_FILE", tmp_path / "state.json")
        monkeypatch.setattr(module, "SLEEP_BETWEEN_CALLS", 0)
    monkeypatch.setattr(fetch_backfill, "TIINGO_SLEEP", 0)
    monkeypatch.setattr(fetch_backfill, "fetch_date_range", fetch)
    monkeypatch.setattr(fetch_backfill.metrics, "METRICS_FILE", tmp_path / "metrics.json")
    monkeypatch.setattr(fetch_backfill.tiingo, "api_key", lambda: None)
    return tmp_path, frames, asked


def _state(root) -> dict:
    return json.loads((root / "state.json").read_text())


def test_backfill_stores_only_prices_of_the_right_company(env):
    root, _, asked = env
    result = fetch_backfill.run(data_dir=root)
    assert result == {"fetched": 2, "failed": 2, "remaining": 0}
    assert asked == ["LIVES", "BOUGHT", "REUSED", "NODATA"]
    assert set(read_table("ohlcv", root)["symbol"]) == {"LIVES", "BOUGHT"}
    assert "another company" in _state(root)["backfill_no_data"]["REUSED"]["reason"]


def test_backfill_asks_once_and_resumes(env):
    root, _, asked = env
    assert fetch_backfill.run(data_dir=root, batch_size=1)["remaining"] == 3
    fetch_backfill.run(data_dir=root)
    fetch_backfill.run(data_dir=root)
    assert sorted(asked) == ["BOUGHT", "LIVES", "NODATA", "REUSED"]
    assert _state(root)["backfill_completed"] == ["LIVES", "BOUGHT"]


def test_a_tiingo_key_retries_what_yahoo_lacks(env, monkeypatch):
    root, _, asked = env
    fetch_backfill.run(data_dir=root)
    asked.clear()
    monkeypatch.setattr(fetch_backfill.tiingo, "api_key", lambda: "key")
    monkeypatch.setattr(
        fetch_backfill.tiingo, "fetch_date_range",
        lambda symbol, start, end, key: _bars(symbol, str(start), "2016-12-30"),
    )
    assert fetch_backfill.run(data_dir=root)["fetched"] == 2
    assert asked == [], "Yahoo is not asked again"
    stored = read_table("ohlcv", root, symbols=["NODATA"])
    assert set(stored["source"]) == {"tiingo"}
    assert _state(root)["backfill_no_data"] == {}


def test_backfill_outage_marks_nothing(env, monkeypatch):
    root, _, _ = env
    monkeypatch.setattr(fetch_backfill, "_OUTAGE_STREAK", 3)

    def down(*args, **kwargs):
        raise ConnectionError("down")

    monkeypatch.setattr(fetch_backfill, "fetch_date_range", down)
    with pytest.raises(RuntimeError, match="in a row"):
        fetch_backfill.run(data_dir=root)
    assert _state(root)["backfill_no_data"] == {}


def test_refresh_repairs_extends_and_backs_up(env, monkeypatch):
    root, _, _ = env
    good = _bars("LIVES", "2010-01-04", "2024-01-02")
    mixed = good[good["date"] >= pd.Timestamp("2014-01-02").date()].copy()
    mixed.loc[mixed.index[:1000], "close"] *= 2  # stored before a split
    save_ticker_data("LIVES", mixed, root)
    save_ticker_data("WRONG", _bars("WRONG", "2014-01-02", "2024-01-02"), root)
    noise = _bars("WRONG", "2014-01-02", "2024-01-02")
    noise["close"] = noise["close"].sample(frac=1, random_state=0).to_numpy()
    monkeypatch.setattr(
        refresh_history, "fetch_max_history", lambda s: {"LIVES": good, "WRONG": noise}[s]
    )

    result = refresh_history.run(root)

    assert result == {"replaced": ["LIVES"], "kept": ["WRONG"]}
    stored = load_ticker_data("LIVES", root)
    assert stored["close"].tolist() == good["close"].tolist()
    assert "history_refresh_done" not in _state(root)
    assert list(root.glob("ohlcv_backup_*/year=2014"))


def test_refresh_continues_after_an_outage(env, monkeypatch):
    root, _, _ = env
    for symbol in ("AAA", "BBB"):
        save_ticker_data(symbol, _bars(symbol, "2014-01-02", "2014-06-02"), root)
    monkeypatch.setattr(refresh_history, "_BATCH", 1)
    monkeypatch.setattr(refresh_history, "_OUTAGE_STREAK", 1)
    asked = []

    def fetch(symbol):
        asked.append(symbol)
        if asked == ["AAA", "BBB"]:
            raise ConnectionError("down")
        return _bars(symbol, "2014-01-02", "2014-06-02", scale=0.5)

    monkeypatch.setattr(refresh_history, "fetch_max_history", fetch)
    with pytest.raises(RuntimeError, match="in a row"):
        refresh_history.run(root)
    assert refresh_history.run(root)["replaced"] == ["BBB"]
    assert asked == ["AAA", "BBB", "BBB"]


def test_repair_runs_every_step_and_reports_the_failed_one(env, monkeypatch):
    from market_data import repair

    root, _, _ = env
    save_ticker_data("NOW", _bars("NOW", "2015-01-02", "2015-06-02"), root)
    monkeypatch.setattr(repair, "STATE_FILE", root / "state.json")
    monkeypatch.setattr(repair, "TICKERS_FILE", root / "tickers.csv")
    monkeypatch.setattr(repair.fetch_constituent_history, "run", lambda out: None)
    monkeypatch.setattr(
        refresh_history, "fetch_max_history", lambda s: _bars(s, "2015-01-02", "2015-06-02", 0.5)
    )

    def no_key(**kwargs):
        raise RuntimeError("no FRED key")

    monkeypatch.setattr(repair.fetch_macro, "run", no_key)
    assert repair.run(root) == ["macro"]
    assert load_ticker_data("NOW", root)["close"].iloc[0] == 50.0
    assert set(read_table("ohlcv", root)["symbol"]) == {"NOW", "LIVES", "BOUGHT"}

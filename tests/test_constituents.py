"""Tests for the S&P 500 membership history: which stock, when, and where its prices are."""

from __future__ import annotations

import pandas as pd
import pytest

from market_data import fetch_constituent_history as fch
from market_data.constituents import load_constituents

INTERVALS = """\
ticker,company,start_date,end_date
AAPL,Apple,1996-01-02,
BRK.B,Berkshire,2010-02-16,
FB,Facebook,2013-12-23,2022-06-09
META,Meta,2022-06-09,
ACE,ACE Limited,2010-07-15,2016-01-15
CB,Chubb Limited,1996-01-02,
Q,Qwest,2000-07-06,2011-04-01
Q,Qnity,2025-11-03,
DELL,Dell Computer,1996-09-06,2013-10-29
DELL,Dell Technologies,2024-09-23,
JBL,Jabil Circuit,2001-01-30,2014-11-05
JBL,Jabil,2023-12-18,
OLD,Old Name,2005-01-03,2007-01-03
MID,Mid Name,2007-01-03,2009-01-05
GONE,Final Name,2009-01-05,2012-01-04
NA,Nabisco,1996-01-02,1999-01-04
"""
CHANGES = """\
date,action,ticker,company,reason,related,note,source
2022-06-09,remove,FB,,rename,META,,
2016-01-15,remove,ACE,,rename,CB,,
2011-04-01,remove,Q,,acquired,CTL,,
2013-10-29,remove,DELL,,acquired,,,
2014-11-05,remove,JBL,,market cap,,,
2007-01-03,remove,OLD,,rename,MID,,
2009-01-05,remove,MID,,rename,GONE,,
2012-01-04,remove,GONE,,acquired,,,
"""


@pytest.fixture()
def history() -> pd.DataFrame:
    return fch.parse_history(INTERVALS, CHANGES)


@pytest.mark.parametrize(("ticker", "symbol"), [
    ("AAPL", "AAPL"),
    ("BRK.B", "BRK-B"),        # Yahoo writes classes with a dash
    ("FB", "META"),            # renamed
    ("ACE", "CB"),             # took over a ticker that was a member already
    ("OLD", "GONE"),           # renamed twice
    ("JBL", "JBL"),            # left and came back
    ("NA", "NA"),              # not a missing value
])
def test_prices_are_found_under_the_latest_ticker(history, ticker, symbol):
    assert set(history.loc[history["ticker"] == ticker, "symbol"]) == {symbol}


@pytest.mark.parametrize("ticker", ["Q", "DELL"])
def test_reused_ticker_belongs_to_the_new_company_only(history, ticker):
    spells = history[history["ticker"] == ticker]
    assert spells["symbol"].tolist() == [None, ticker]


def test_dates_and_reasons(history):
    fb = history[history["ticker"] == "FB"].iloc[0]
    assert fb["date_removed"] == pd.Timestamp("2022-06-09")
    assert fb["exit_reason"] == "rename"
    assert pd.isna(history[history["ticker"] == "META"].iloc[0]["date_removed"])


def test_run_refuses_a_cut_off_file(tmp_path, monkeypatch):
    monkeypatch.setattr(fch, "_fetch_raw", lambda u: CHANGES if "changes" in u else INTERVALS)
    out = tmp_path / "constituent_history.parquet"
    with pytest.raises(ValueError, match="current members"):
        fch.run(out)
    assert not out.exists()


def test_load_round_trip_and_missing_file(tmp_path, history):
    with pytest.raises(FileNotFoundError, match="market-data-fetch-constituent-history"):
        load_constituents(tmp_path)
    history.to_parquet(tmp_path / "constituent_history.parquet", index=False)
    loaded = load_constituents(tmp_path)
    assert loaded["symbol"].isna().sum() == 2
    assert loaded["date_removed"].tolist() == history["date_removed"].tolist()


def test_file_of_an_older_version_is_refused(tmp_path):
    pd.DataFrame({"symbol": ["A"], "date_added": ["2020-01-01"]}).to_parquet(
        tmp_path / "constituent_history.parquet"
    )
    with pytest.raises(FileNotFoundError):
        load_constituents(tmp_path)

# market_data

Collects daily market data into parquet files. It feeds
[smelt](https://github.com/michaelk95/smelt), which trains and backtests models
on it, and the `paper_trading` backtest engine.

**Upgrading from a version before 0.15?** Run `market-data-repair` once, see
[Repairing an older store](#repairing-an-older-store).

It collects:

| Category | Source | Cadence | Storage |
|----------|--------|---------|---------|
| Equity OHLCV (SP500 + Russell 2000) | yfinance | Daily | `data/ohlcv/year=YYYY/data.parquet` |
| Market indices & rates (VIX, Treasury yields, Fed Funds futures) | yfinance | Daily | `data/indices/data.parquet` |
| Macro series (CPI, GDP, unemployment, etc.) | FRED API | Daily/Monthly/Quarterly | `data/macro/data.parquet` |
| Per-ticker fundamentals (market cap, P/E, EPS, etc.) | yfinance | Weekly | `data/fundamentals/year=YYYY/data.parquet` |
| Analyst estimates (price targets, recommendation) | yfinance | Daily | `data/analyst_estimates/year=YYYY/data.parquet` |
| S&P 500 membership by date | [fja05680/sp500](https://github.com/fja05680/sp500) | Weekly | `data/constituent_history.parquet` |
| Options chains / IV (SP500 + sector/broad ETFs) | yfinance | Daily (batched ~10-day cycle) | `data/options/year=YYYY/data.parquet` |

Every table is written by `storage.write_table` in the bitemporal layout from
`schema.py`: large tables are split into `year=YYYY/data.parquet` partitions,
and small ones go in a single `data.parquet`. Read them with
`storage.read_table`. Older flat `data/<table>/<SYMBOL>.parquet` files from
before 0.11.0 are no longer read; `scripts/migrate_flat_tables.py` copies them
into the tables.

Column-by-column schemas, dedup keys and how each table fills the bitemporal
fields: [`docs/data-schemas.md`](docs/data-schemas.md).

---

## CLI commands

After `pip install -e .`, the following commands are available anywhere in your
virtual environment:

| Command | Description |
|---------|-------------|
| `market-data-fetch-tickers` | Download the current Russell 2000 + SP500 constituent list and save to `tickers.csv` |
| `market-data-run` | Run the daily pipeline — onboard new tickers, update existing ones, and optionally run all data types |
| `market-data-merge` | Build `data/merged.parquet` (flat OHLCV for the backtest engine) from the `ohlcv` table |
| `market-data-fetch-indices` | Update market index and rate symbols (VIX, Treasury yields, Fed Funds futures) |
| `market-data-fetch-macro` | Update FRED macro series (CPI, GDP, Fed Funds rate, Treasury spread, etc.) |
| `market-data-fetch-fundamentals` | Snapshot per-ticker fundamentals for all onboarded tickers (market cap, P/E, EPS, etc.) |
| `market-data-fetch-analyst-estimates` | Snapshot analyst price targets and recommendation for all onboarded equities |
| `market-data-fetch-options` | Run the next batch of option chain snapshots (IV, bid/ask, open interest) |
| `market-data-fetch-constituent-history` | Download S&P 500 membership since 1996 |
| `market-data-backfill-constituents` | Fetch prices of former S&P 500 members, against survivorship bias |
| `market-data-refresh-history` | Download every stored ticker's full history again and replace it |
| `market-data-repair` | One-off repair of a store collected before 0.15 |
| `market-data-health` | Check how recently each data directory was updated |
| `market-data-agent` | Read logs, check data freshness and file GitHub issues for confirmed problems (needs `pip install -e ".[agent]"`) |

Each command accepts `--help` for full usage details.

---

## Onboarding

### 1. Install dependencies

Install as an editable package (recommended — registers the CLI commands):

```bash
pip install -e .
```

### 2. Set up API keys

Create a `.env` file at the project root with your FRED API key
(free at https://fred.stlouisfed.org/):

```
FRED_API_KEY=your_key_here
```

The `.env` file is gitignored. yfinance requires no API key.

### 3. Generate the ticker list

Fetches the current Russell 2000 and S&P 500 constituents from iShares ETF
holdings (no API key required) and saves them to `tickers.csv`, sorted by
market value largest-first.

```bash
market-data-fetch-tickers
```

The orchestrator repeats this every week, so index changes are picked up.

### 4. Run the orchestrator

The orchestrator handles both historical backfill and daily incremental updates
in a single run. On each execution it:

1. **Onboards** the next N tickers (by market cap) that haven't been fetched yet,
   pulling 10 years of history each.
2. **Updates** the others up to the last finished trading session, each from its
   own last stored day, so a missed night leaves no gap. If a split or dividend
   has made Yahoo restate a ticker's history, all of it is downloaded again
   ([ADR 0003](docs/decisions/0003-keep-ohlcv-on-one-adjustment-basis.md)).

A step that fails is logged and the others still run; the exit code is then 1.
Progress is saved to `state.json` so runs are safe to interrupt and resume.

```bash
market-data-run                                          # onboard + update OHLCV only
market-data-run --indices                                # also update indices & rates
market-data-run --macro                                  # also update FRED macro series
market-data-run --fundamentals                           # also snapshot fundamentals (weekly)
market-data-run --analyst-estimates                      # also snapshot analyst estimates
market-data-run --indices --macro --fundamentals --analyst-estimates --options --backfill --merge  # everything
market-data-run --batch-size 25                          # onboard fewer new tickers per day
market-data-run --batch-size 0                           # skip onboarding; updates only
market-data-run --no-update                              # skip updates; onboard only
```

At 50 tickers/day the full SP500 + Russell 2000 list takes ~60 days to onboard.

### 5. Bootstrap supplemental data

On first setup, run each supplemental command once to pull full history:

```bash
market-data-fetch-indices               # 10 years of VIX, Treasury yields, etc.
market-data-fetch-macro                 # FRED series back to 1990-01-01
market-data-fetch-fundamentals          # current snapshot for all onboarded tickers
```

### 6. Former index members

`tickers.csv` holds today's S&P 500 and Russell 2000 members. A backtest on
those alone is survivorship-biased: every company that failed, shrank or was
bought is missing. For the S&P 500 that is fixed by two files:

- `constituent_history.parquet` says who was a member when, and under which
  symbol the prices are stored (`constituents.load_constituents`). The
  orchestrator refreshes it weekly.
- The backfill fetches the prices of former members. `--backfill` does 50 a
  night; to do all of them now:

```bash
market-data-fetch-constituent-history
market-data-backfill-constituents --dry-run        # list them
market-data-backfill-constituents --batch-size 0   # fetch all
```

**Yahoo drops most companies once they stop trading**, so those that were bought
or went bankrupt stay missing unless you add a free [Tiingo](https://www.tiingo.com)
key to `.env` as `TIINGO_API_KEY`. Tiingo is then asked for whatever Yahoo lacks,
slowly: the free plan allows 50 requests an hour and 500 symbols a month. What
could not be found is listed in `state.json` under `backfill_no_data`.

There is no free source of Russell 2000 membership history, so that part of the
store stays biased.

### 7. Merge into a single file

Build a single flat Parquet for the backtest engine from the `ohlcv` table:

```bash
market-data-merge
```

This writes `data/merged.parquet`. Pass `--merge` to the orchestrator to do
this automatically at the end of each run.

### 8. Schedule daily runs

`run_and_sleep.bat` runs the full pipeline, logs to `logs/runner.log` and
hibernates the PC (unless it is after 6 in the morning, when a missed night is
being made up for). Schedule it once, in PowerShell:

```powershell
powershell -ExecutionPolicy Bypass -File scripts\install_task.ps1 -At 04:00
```

This wakes the PC every night at 04:00. If you scheduled the batch file by hand
before, delete that task in Task Scheduler, or it runs twice. The time should be
after 17:00 New York time, when the day's bars are final; earlier, the run
collects the day before.

---

## Repairing an older store

Before 0.15, histories were pieced together from downloads made at different
times. Yahoo restates old prices after every split and dividend, so there is a
fake return at each seam. Some days are missing or hold a price from the middle
of the session, and the macro table repeats most of its rows. One command fixes
all of it:

```bash
market-data-repair
```

It backs up what it changes (`data/ohlcv_backup_<date>`, `data/backup_<date>`),
downloads every ticker's full history again, fetches former S&P 500 members and
cleans up the macro table. Allow a few hours for 2,500 tickers, and don't let the
nightly run start meanwhile. If it stops, run it again and it continues. Delete the
backups once you are happy with the result.

---

## Data formats

### Equity OHLCV — `data/ohlcv/year=YYYY/data.parquet`

| Column | Type | Notes |
|--------|------|-------|
| `symbol` | str | Ticker symbol |
| `open` | float | |
| `high` | float | |
| `low` | float | |
| `close` | float | All prices are adjusted for splits and dividends |
| `volume` | float | |
| *bitemporal columns* | | `period_start_date` is the trading day; `report_time_marker` is `post-market` |

`data/merged.parquet` flattens the table to `date, symbol, open, high, low,
close, volume` (`date` is `period_start_date`), used as the input to the
`paper_trading` backtest engine:

```python
from paper_trading import MarketData, BacktestEngine

md = MarketData.from_parquet("../market_data/data/merged.parquet")
engine = BacktestEngine(market_data=md, initial_cash=100_000)
```

### Indices & rates — `data/indices/data.parquet`

Same schema as equity OHLCV, in one unpartitioned file. Symbols collected:

| Symbol | Description |
|--------|-------------|
| `^VIX` | CBOE Volatility Index |
| `^TNX` | 10-year Treasury yield |
| `^TYX` | 30-year Treasury yield |
| `^FVX` | 5-year Treasury yield |
| `^IRX` | 13-week T-bill yield |
| `ZQ=F` | 30-day Fed Funds Futures (front month) |
| `^GSPC` | S&P 500 index level |

### Bitemporal columns

Every table written by `storage.write_table` has these columns in addition to
its data columns:

| Column | Description |
|--------|-------------|
| `period_start_date` | Start of the period the row describes |
| `period_end_date` | End of that period |
| `report_date` | Date the value became publicly available |
| `report_time_marker` | `pre-market`, `during-hours` or `post-market` |
| `source` | Data provider (`yfinance`, `fred`, ...) |
| `collected_at` | UTC timestamp when the pipeline collected the row |

Filter on `report_date <= as_of` for point-in-time (look-ahead-free) queries.

### Macro series — `data/macro/data.parquet`

One file for all series. Every revision is kept, so they can be
replayed point-in-time (`storage.read_macro_as_of`,
`storage.read_macro_revisions`).

| Column | Description |
|--------|-------------|
| `series_id` | FRED series ID |
| `value` | Observed value in this vintage |
| `valid_to_date` | Last day this vintage was current (`9999-12-31` = still current) |
| `revision_rank` | 1 = first estimate, 2 = second, ... within a period |
| `release_name` | FRED release name (nullable) |
| *bitemporal columns* | `period_start_date` is the observation date |

Series collected by default:

| Series ID | Description | Frequency |
|-----------|-------------|-----------|
| `DFF` | Effective Federal Funds Rate | Daily |
| `T10Y2Y` | 10yr minus 2yr Treasury spread | Daily |
| `CPIAUCSL` | CPI — All Urban (headline) | Monthly |
| `CPILFESL` | Core CPI (ex food & energy) | Monthly |
| `PCEPI` | PCE Price Index | Monthly |
| `PCEPILFE` | Core PCE | Monthly |
| `UNRATE` | Unemployment Rate | Monthly |
| `PAYEMS` | Nonfarm Payrolls | Monthly |
| `GDPC1` | Real GDP (chained 2017 dollars) | Quarterly |
| `GDP` | Nominal GDP | Quarterly |

### Options chains — `data/options/year=YYYY/data.parquet`

Daily snapshots for SP500 tickers and ETFs. Each row is one option contract observed on the snapshot date.

| Column | Description |
|--------|-------------|
| `symbol` | Underlying ticker |
| `expiry` | Option expiration date |
| `strike` | Strike price |
| `option_type` | `"call"` or `"put"` |
| `last_price` | Last traded price |
| `bid` | Bid price |
| `ask` | Ask price |
| `volume` | Contracts traded on snapshot date |
| `open_interest` | Total open contracts |
| `implied_vol` | Implied volatility (annualised decimal, e.g. 0.25 = 25%) |
| `in_the_money` | `True` if the contract is currently ITM |
| *bitemporal columns* | `period_start_date` is the snapshot date; `report_time_marker` says when in the day it was taken |

Covers the nearest 4 expiration dates per ticker. Data source is yfinance
(unofficial scraper) — suitable for research and forecasting, not production trading.
Greek values (delta, gamma, etc.) are not available from this source.

### Fundamentals — `data/fundamentals/year=YYYY/data.parquet`

One row per ticker per weekly snapshot, partitioned by the year of the
snapshot date.

| Column | Description |
|--------|-------------|
| `symbol` | Ticker symbol |
| `market_cap` | Market capitalisation |
| `enterprise_value` | Enterprise value |
| `trailing_pe` | Trailing P/E ratio |
| `forward_pe` | Forward P/E ratio |
| `price_to_book` | Price-to-book ratio |
| `trailing_eps` | EPS (trailing 12 months) |
| `forward_eps` | EPS (forward estimate) |
| `total_revenue` | Revenue (trailing 12 months) |
| `profit_margin` | Net profit margin |
| `report_date_known` | `True` if `report_date` comes from a known filing date |
| `last_filing_date` | Latest 10-K/10-Q filing on or before the snapshot (informational) |
| *bitemporal columns* | `period_start_date` is the snapshot date |

### Analyst estimates — `data/analyst_estimates/year=YYYY/data.parquet`

One row per ticker per daily snapshot, partitioned by year.

| Column | Description |
|--------|-------------|
| `symbol` | Ticker symbol |
| `analyst_target_mean` | Analyst mean price target |
| `analyst_target_low` | Analyst low price target |
| `analyst_target_high` | Analyst high price target |
| `analyst_recommendation` | Mean recommendation as a string, e.g. `"1.8"` (1=Strong Buy … 5=Strong Sell) |
| `analyst_count` | Number of analyst opinions |
| `report_date_known` | Always `False` (the consensus has no filing date) |
| *bitemporal columns* | `period_start_date` and `report_date` are the collection date |

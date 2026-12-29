# 0003 — Keep each ticker's prices on one adjustment basis

Status: accepted (2026-12-29). Supersedes [0002](0002-refetch-ohlcv-after-splits.md).

## Context

Yahoo's prices are adjusted for every split and dividend up to the moment of the
download. The nightly run appended new bars to old ones, so each dividend left a
small fake return and each split a large one. ADR 0002 handled the splits that
Yahoo reported inside the update window. It left dividends alone (about 0.5% a
quarter on a typical payer, always in the same direction, which a model can
learn), and splits after a missed night.

The update window was also shared by all tickers. One that failed one night was
never asked for that day again.

## Options

1. **Store raw prices and corporate actions, adjust on read.** The cleanest
   model, but Yahoo's "raw" close is already split-adjusted, late corrections
   to its action list would go unnoticed, and every reader would have to adjust.
2. **Download every full history every night.** Always right; about 2,500 long
   downloads a night where 2,500 short ones do.
3. **Compare an overlap, and download the history again only if it moved.**

## Decision

Option 3. Each update starts `basis.overlap_days` before the ticker's own last
stored day. `basis.compare` looks at the days both have:

- closes agree: append the new bars. A single differing day is a corrected bar
  and is replaced.
- they differ by a common factor: the history was restated. Download it again
  in full and replace it.
- a split is reported but the older bars don't show it yet: Yahoo is late, wait
  for the next run.

`basis.check_refetch` guards every replacement, as in ADR 0002: enough of the
stored days covered, few breaks, and matching daily returns. Otherwise the
ticker now means a different security and its rows are left alone.

`market-data-refresh-history` does the same for the whole store at once.

`collected_at` is kept on days whose return did not change. smelt uses it to
tell whether the data behind an old experiment has changed, and a dividend is
no such change.

## Consequences

- Stored daily returns equal Yahoo's current ones. `tests/test_orchestrator.py`
  checks this over 18 simulated months with failures, dividends and a split.
- About 10 to 40 tickers a night go ex-dividend and cost one more request each.
- Price levels before the last download are not what was quoted at the time.
  Only use returns and ratios across days.
- A ticker is asked for once per finished session, not once per run.

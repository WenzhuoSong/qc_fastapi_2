# Tool notes (temporary workarounds — remove each once the development session fixes it)

- `analyst.py tool …` writes `journal/data/tool_<date>.json`, so each call overwrites the last: copy the file
  before the next call. (Fix requested: name the file after the tool.)
- `get_watchlist` intraday alerts show empty content (Scout bug); `get_prediction_markets` has the odds behind
  `pm_move` alerts.
- Not used: intraday internals (TICK, TRIN, NYSE advance / decline): Scout has no such data and has not tested them.
- IBKR conids (resolve with `search_contracts` when missing): SPY 756733, QQQ 320227571, IWM 9579970,
  RSP 319359375, TLT 15547841, SHY 15547851, VIX 13455763@CBOE, VIX3M 47511905@CBOE.

## Outside-data rule check (stocks not in Scout's universe)

```bash
railway run -s Postgres .venv/bin/python -m scout.jobs.prod_read journal/tools/rule_check.py SWBI S VSXY
```

Loads Scout's universe bars (read-only), adds each ticker's Yahoo daily bars, rebuilds Scout's feature panel and
runs every detector in `scout/detectors/rules.py`. Writes `journal/data/rule_check_<date>.json`: per ticker the
liquidity filter (Scout's min price and dollar volume), each rule's conditions on the last session (passed /
failed with values), hits in the last 10 sessions with the rule's levels, the 20 % stop from the last close, the
63-day daily sigma. Tickers already in Scout's universe are skipped (use the signal board). It is a
recomputation on Yahoo data: label it so, and never call a hit a Scout signal. Takes about a minute.

## Implied expectations and earnings quality (USD US-GAAP filers)

```bash
.venv/bin/python -m scout.jobs.implied_expectations ULTA 673          # price = the live price you quote
.venv/bin/python -m scout.jobs.implied_expectations DE 648 --no-fcf   # finance arm: equity model only
```

SEC Company Facts supplies financials through the latest usable 10-K or 10-Q. Verify the cover-page share count
against the quoted price's split basis and share classes, or pass `--market-cap` with verified equity market value
in USD at the quoted price. Use `--cik` if ticker resolution needs an override. The default equity discount rates
are 8 / 9 / 10% (`--r` to change). The cash-flow proxy assumes zero net borrowing and compares discounted cash
flow to market cap. Use `--mature-roe 0.15` (an example, not a default) to add a linear ROE fade over ten years
to a justified lower terminal ROE. Missing or misaligned SBC data is called out explicitly. For growth, `n/a`
means unsuitable inputs or no unique solution found in the search range.

`scout/jobs/implied_screen.py [r]` uses filings dated before the price session. Market value: a Yahoo
ownership snapshot up to five calendar days old that agrees with Yahoo's market value, else the filed diluted
share count (median of three periods, moved onto today's split basis with Yahoo's split history) × the
split-only close, kept only when it agrees with the latest quarter's net income ÷ diluted EPS. Each row records
its `market_cap_basis` (and the check ratio); the output counts rows per basis and the first exclusion reason
per ticker.
Rank separately by 44 consecutive quarters (10-year CAGR) or 24 (5-year CAGR fallback), using the minimum
gap across earnings and rate scenarios. Require positive latest TTM OCF, a median OCF/net income of at least 1
across at least three of the last five aligned annual observations, positive prior TTM profit, profit growth
below 50% YoY (a spike flag, not proof of a one-off), and revenue CAGR of at least 3% over the matching horizon.
Report coverage by horizon and independently verify top rows, including split and share-class basis.

`scout/jobs/analyst_check.py <A–H> <note> [--section HH:MM]` checks a note against the format's required steps
(labels in order, the E table columns, 市场 / 新闻 / 产业 / 判断 per candidate, §3a on 深评 rows, the valuation path,
the 先查 line, today's shadow rows; G's nine check lines and verdict-consistent marks; C's numbered falsifier row;
for every format but B the 「记忆：」 line citing a recall pack of the note's date that covers its stock(s) or
`market`, with every open id of the pack mentioned). Exit 1 when anything is missing. Structural only; it never
judges the analysis. No database or network.

`scout/jobs/analyst_recall.py <KEY ...> [--alias KEY=Name]` (keys: tickers, `theme-<name>`, `market`) writes
`journal/data/recall_<date>_<keys>.md` from `journal/` alone: watch file (现状, 长期摘要, hypotheses `H-<KEY>-n`
open / closed, last timeline lines), falsifiers naming the key (`F###`, open and closed), every shadow row, and
every line of every note mentioning the ticker or its company name (from the watch file title or `--alias`), oldest
first; `market` lists all open falsifiers, the last close note's 明天验证什么, the last weekly's 下周 part and the
watch index. One-letter tickers match only as a word of their own (not S&P). First lines `keys:` / `open_ids:`
are what analyst_check reads.

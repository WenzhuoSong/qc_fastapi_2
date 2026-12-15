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

`scout/jobs/analyst_check.py <A–H> <note> [--section HH:MM]` checks the note's last `## HH:MM（纽约）…` section (or the
one named) against the format's required steps: labels in order; E table columns, row keys (ticker or `theme-…`),
市场 / 新闻 / 产业 / 判断 per candidate, §3a on 深评 rows, the valuation path, the 先查 lines, today's shadow rows;
F's dated horizon; G's nine lines (one per line, each marked), verdict-consistent marks and sizing; C's numbered
falsifier written today and cited; B's no-change line only after an earlier full section. For every format but B:
the 「记忆：」 line citing a recall pack of the note's date with `keys` / `open_ids`, covering the note's stock(s) or
`market`; a 「记忆复核」 table with a legal state, new evidence and an effect for every open id; for E / F / G a
watch-file timeline line dated today, and a watch file for each 值得深评 / 支持 lead. Exit 1 when anything is
missing. `--hook` is the Stop hook (reads `last_assistant_message`; every `skill 核对` line must match the real
N/N; failures excused only by name in 「未做（<step>：reason）」, never data time, sources or the recall pack; after
three blocks the answer goes out with a `systemMessage` warning). Structural only. No database or network.

`scout/jobs/analyst_recall.py <KEY ...> [--alias KEY=Name] [--cutoff YYYY-MM-DD]` (keys: tickers, `theme-<name>`,
`market`) writes a new snapshot `journal/data/recall_<date>_<HHMMSS>_<keys>.md` (never overwritten; header
`keys`, `open_ids`, `generated_at`, `cutoff`, `sha256`) from `journal/` alone, in three layers: 1 必读 (现状, open
hypotheses incl. the themes the stock belongs to, open falsifiers naming it, last verdicts and timeline lines),
2 相关 (长期摘要, closed hypotheses and falsifiers, every shadow verdict; a theme adds its members' verdicts and
open hypotheses), 3 追溯 (an index of every earlier note line mentioning the ticker or company name, the newest
quoted). `market`: every open falsifier, the last close note's 明天验证什么 and the last weekly's 下周日历 (by
heading; a missing heading is a ⚠️ warning), the watch index. `--cutoff` drops notes, timeline lines, shadow rows
and falsifiers after the date (the watch file's 现状 stays today's, marked). One-letter tickers match only as a
word of their own (not S&P).

`scout/jobs/analyst_record.py` is the only writer of ids: `falsifier add --written MM-DD --kind 事实|解释|预期
--claim --condition --due` (预期 needs a threshold or date), `falsifier update F### --state --result` (states by kind;
an explanation is never 成立), `hypothesis add KEY --type 经营|定价|价格 --text --weakens [--window --benchmark
--evidence]` (价格 needs window and benchmark), `hypothesis close H-KEY-n --outcome 成立|削弱|被证伪|过期 --note`,
`timeline KEY --text [--date]` (duplicates ignored), `watch new KEY --title --kind 个股|主题 --direction --status
--source --plan --next [--window --members]` (adds the INDEX row). One file lock, atomic replace.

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

`scout/jobs/analyst_check.py <A–H|W> <note> [--section HH:MM]` checks the note's last `## HH:MM（纽约）…` section (or
the one named) against the format's required steps: labels in order; E table columns, row keys (ticker or
`theme-…`), a formal research label per row (negations such as 不支持 are not labels), 市场 / 新闻 / 产业 / 判断 per
candidate, §3a on 深评 rows, the valuation path, the 先查 lines, this run's shadow rows (a theme by `theme_key`);
F's dated horizon; G's nine lines (one per line, each marked), verdict-consistent marks, for 符合计划 no pending
plan parameter (broker cash / holdings may be pending), shares and a stop price; C: this run's new falsifiers, all
cited in 明天验证什么; B's no-change line only after a full B section. For every format but B, the run binding:
「记忆：」 with a recall pack and its `run_id`; the pack unaltered (body sha256, and every header field — keys,
open_ids, open_ids_by_key, mode, cutoff — equal to the logged recall) and live, not a replay;
covering the note's objects; cited by no other section (F / G batch packs: one note file per stock); a 「记忆复核」
table for this note's open ids with a state legal for the id's kind, new evidence and an effect; for E / F / G a
timeline line written by this run on each object's watch file, and a watch file for each 值得深评 / 支持 lead. W
(`journal/watch/INDEX.md`, `--date` = the Singapore review date): the run is the latest open one that froze a
list for that date (exactly once); its recall pack exists unaltered and covers the list; every listed file got a
timeline line from that run dated the frozen session and present in the file; the plan came before any INDEX edit
(by log order); only lines inside 「事件时间线」 count, and lines of the session's earlier runs count. Pass `--run <id>`
(and write it in the gate line: `skill 核对：W journal/watch/INDEX.md --run <id> N/N 通过`); the hook checks and
closes that run only and wants its completion stamp. A W gate line without `--run` is refused and nothing is
checked or closed for it (a run id elsewhere in the answer is never a binding). A session is stamped once: a second run of the same session, a run whose list lacks files
a later run of the session froze, and a run of an older session after a newer one was stamped are all refused (the
same run again only repairs the INDEX line from the log, always to the log's latest session, so an older run's
retry never moves the stamp back; `index state --session <NY>`, no run, prints run / repaired / skip and does that
repair; the hook refuses a W answer while the INDEX lacks the log's latest stamp). Once a session is stamped, its runs write nothing more
(stamped or superseded). The stamp and timeline lines are logged before the file is written, so a failed log changes
nothing and the log stays the record. Every gated answer adds a line to `journal/hook_stats.jsonl` (outcome pass /
reject / warn / error, written after the run is closed, so a failed close counts as error; attempt, gate lines,
problems) for the observation period. The latest closed session honours 13:00 half days. Memory, run and data-time items are marked not excusable. Exit 1 when
anything is missing. `--hook` is the Stop hook (reads `last_assistant_message`; each `skill 核对` line alone on its
line and matching the real N/N; the answer needs its data-time line; one run per answer, not already closed;
every stock of a cited recall run needs its own line (F / G); on release (or the warning after three blocks) the
run is closed; failures excused only by name with a reason in 「未做（<step>：reason）」, never data time, sources
or 记忆; after three blocks the answer goes out with a `systemMessage` warning). Structural only.

`scout/jobs/analyst_recall.py <KEY ...> [--alias KEY=Name] [--cutoff YYYY-MM-DD]` (keys: tickers, `theme-<name>`,
`market`) starts a run: prints `run_id` and writes a new snapshot `journal/data/recall_<date>_<HHMMSS>-<id>_<keys>.md`
(created exclusively; header `run_id`, `mode`, `keys`, `open_ids`, `open_ids_by_key`, `generated_at`, `cutoff`,
`sha256` of the body) and a `recall` event in `journal/record_log.jsonl`. Three layers: 1 必读 (现状, open
hypotheses incl. the themes the stock belongs to, open falsifiers naming it, last verdicts and timeline lines),
2 相关 (长期摘要, closed hypotheses and falsifiers, every shadow verdict; a theme adds each member's verdicts, open
hypotheses and open falsifiers), 3 追溯 (an index of every earlier note line mentioning the ticker or company name,
the newest quoted). `market`: every open falsifier, the last close note's 明天验证什么 and the last weekly's 下周日历
(by heading; a missing heading is a ⚠️ warning), the watch index. **Replay** (`--cutoff` before today): only what
was known on that date — notes and dated lines up to it, hypotheses frozen by then (closed later = open),
falsifiers written by then with their state from the event log (older rows: the dated fragments of the result);
现状, 长期摘要 and the index are left out. It cannot see a note edited after its date. One-letter tickers match
only as a word of their own (not S&P).

`scout/jobs/analyst_record.py --run <run_id> …` is the only writer; it refuses an empty, unregistered, replay or
closed run before touching any file: `falsifier add --written MM-DD --kind
事实|解释|预期 --claim` with `--condition --due` (事实 / 解释) or `--direction --threshold --benchmark --deadline
YYYY-MM-DD` (预期; threshold with a number, deadline after today, a backdated line marked 补录), `falsifier update F### --state --result` (states by kind; an
explanation is never 成立), `hypothesis add KEY --type 经营|定价|价格 --text --weakens [--window --benchmark
--evidence]` (价格 needs window and benchmark), `hypothesis close H-KEY-n --outcome 成立|削弱|被证伪|过期 --note`,
`timeline KEY --text [--date]` (duplicates ignored), `watch new KEY --title --kind 个股|主题 --direction --status
--source --plan --next [--window --members]` (file and INDEX row prepared together), `index KEY [--status
--direction --plan --next]`, `index plan --session <NY day> --review <SG day>` (freezes the watch update's list for that session;
the session must be the latest closed one and the review today in Singapore; a retry inherits every file an earlier
unfinished run of the session owed; refused once the session is stamped, or if the run's recall missed a file), `index stamp` (the tool writes the stamp: Singapore time, the frozen session, the run id; refused unless the run's W check passes, checked inside the lock; `--text` may only repeat the frozen session), read-only `due --review <SG day>`, `shadow add --ticker T [--theme theme-x] --depth --verdict
[--origin --main-reason --scout-signal --catalyst --trap --window --benchmark --note --field col=val]` (date,
judged_at and run_id are written by the tool in New York time; overriding them is refused). One file
lock, atomic replace, every write logged with its run.

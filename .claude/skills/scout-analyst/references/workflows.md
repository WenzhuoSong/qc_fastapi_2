# What to gather (the formats in SKILL.md decide what to show)

## Layers of a market analysis

0. **The user's state**: holdings, open orders, due sells, rule lines (filter bar, stops, buy zones), earnings of
   holdings / watchlist within 7 days.
1. **Scout**: `daily` pack; pre-open `tool get_briefs '{"kind": "premarket"}'`; intraday `tool get_watchlist`.
   Default to Scout daily sigma as a rough intraday screen and label it `按日σ粗筛`. State the actual return
   interval. If intraday significance could change the verdict, use IBKR historical minute bars to compare
   the same session and clock window across comparable dates, subject to access and coverage. If minute bars
   are unavailable, retain the rough screen and leave same-window historical significance unresolved. For
   yields compare basis-point changes with basis-point history.
2. **Live prices**: IBKR snapshot (check `top_status`) for indices, sector ETFs, holdings, watchlist, VIX;
   yfinance as cross-check. Compare the same instrument, timestamp, session, adjustment and quote type before
   flagging a difference. State delayed or stale quotes and the close used for percentage moves.
3. **Outside sources**: the specific catalyst (data release, company, commodity); open the page when a
   conclusion rests on it. Each fact with outlet, time, opened or not.
4. **Integration**: every cause needs its market footprint; cross-asset consistency (stocks / bonds / credit /
   VIX / dollar, name contradictions); flow calendar before stories (month / quarter end, expiry, index changes);
   memory cards and open falsifiers; the plan.

A / B / C / E 先列执行，再查 `get_entry_watch`。入区、今天到期、报价不可用优先，最多在短版列两条。
事件标记和同一信号是否已在 Scout 用过都要核。未入区写剩余时间，不得当作买入指令。
盘中 Telegram 常规推送默认仅持仓，月末有单独预警。没有推送不能据此写「没有机会」。
盘前、盘后不把收盘价当现价。单独列规则候选与打法票选，暂停新买时仅观察。
完成率脚本已按实际日程统计（`analyst_tasks.PAUSED`：B 自 2026-12-21 停用；`WEEKLY`：E 改为每周；`READY`：各任务按新加坡时间应交的钟点）。日程再变时改这几处，不在笔记里解释。
现价用 `.venv/bin/python -m scout.jobs.analyst_quotes <代码…>` 取，它存成可引用的文件；缺涨跌（如股指期货换月窗口）就写缺，不自己补算。标「过时」的报价不是当前价（盘前常见昨晚的盘后价），写「无当前报价」。
候选入区只在运行时核对一次：B 停用期间，盘中短暂进入又离开买入区的情况可能错过，不得写成已持续监控。

Before research, reconcile due actions against broker information available read-only. In C/H separate
pre-open note timeliness (NY heading before 09:30), delivery receipt, missing execution and actual fills.
H: after a fresh `analyst_due`, `.venv/bin/python -m scout.jobs.analyst_risk [--b0 <file the user supplied>]` gives exposure (「持仓状态：待核」 = an old snapshot, for looking back only: no satellite room from it) with
SPY looked through (State Street holdings file), stress cases labelled 只含 Scout / Scout + B0; no B0 file or one valued at another New York session → say so, no combined case (`asof` = that session's date; a file with a time of day also needs `session`, the New York session whose closes it uses: ask the user, never infer it). B0's net value
is unknown, so the combined loss is in dollars only; ETFs other than S&P 500 funds are not looked through.
The weekend audit checks each satellite in Saturday's weekly snapshot. Include the Scout stress test
(core −10%, satellites −20% together), missing prices, same-bet concentration and B0 overlap. State the
coverage and account denominator. No order release or stop fill is assumed. Separate research invalidation
from exit triggers. Show the remaining risk after an adverse gap when volatility or earnings make it material.

Minimum layers by format: A 盘前 = 0 + 1 + 2; B 盘中 = 2 + 3 plus 0 for rule and order status;
C 盘后 = 0–4; D 市场分析 = 3 + 4; H 周复盘 = 1 + 4. Add layers when the question calls for them.
Keep these checks when a source fails and state the gap. A checks official sources for material scheduled events. D sets its
observation horizon and benchmark before interpreting trends. In C name the weight/contribution basis for a
cap-weighted index and the universe for breadth. A sector or market residual is unexplained by that benchmark;
use independent evidence before attributing it to a company event. Label a simple return comparison as relative
performance. For a formal event-adjusted return, estimate the baseline from a pre-event window and report the
event window and benchmark.

## C 盘后 — full note `journal/YYYY-MM-DD.md`

First `.venv/bin/python -m scout.jobs.analyst_tasks --days 5`: any missed scheduled output is the first line of
下个交易日待办 (`⚠️ 定时任务漏跑：12-17 A 盘前（电脑休眠）`), so a missed run is seen the next morning.

Sections: 下个交易日待办、今天市场怎么走、板块、最可能的解释、各方怎么看（named, each checked against the data）、和之前的联系
（memory cards, open falsifiers）、对持仓的影响、本周重要事件（Scout's calendar, Singapore time）、明天验证什么. The chat
answer is format C only.

## A 盘前 — full note `journal/YYYY-MM-DD-preopen.md`

Format A's sections plus 板块 and 本周重要事件 at pre-market prices.

## Event day — `journal/YYYY-MM-DD-<event>.md`

Before: verify the release clock with the issuing body. Record the dated comparison and surprise threshold,
and quote the exact contract or option horizon where used. For FOMC distinguish the current decision from the
future path; for CPI distinguish headline/core and MoM/YoY. After: use the last reliable pre-release quote and
same-window changes for the relevant rates, dollar and stocks. Separate initial reaction, subsequent commentary
(e.g. the FOMC press conference), and the close if available. Describe contradictions, concurrent releases and
reversals. Use 与此解释一致 / 解释力有限 / 无法区分. Cross-asset agreement supports the explanation and attribution
strength depends on timing, competing news and the size of the observed surprise.

Method references for deeper attribution: [MacKinlay on event windows and abnormal returns](https://www.bu.edu/econ/files/2011/01/MacKinlay-1996-Event-Studies-in-Economics-and-Finance.pdf)
and [Gürkaynak, Sack and Swanson on policy decisions and paths](https://www.frbsf.org/wp-content/uploads/er2006.pdf#page=66).

## H 周复盘 — `journal/YYYY-MM-DD-weekly.md`

Sections, in order: **执行**（signals executed on time / late / outstanding, rule breaks, judged by adherence not
P&L; and the analyst's own: `analyst_tasks --days 5` completion n / N, first-pass rate and rejection reasons from
the hook stats）→ **本周市场**（the story from the daily notes, data vs forecasts）→ **板块** → **证伪记录**（预期 lines: hit
rate with n, counting only lines typed 预期 with a threshold and deadline written in advance; 解释 lines listed by
outcome, never counted as hits; untyped lines before 2026-12-16 listed, not counted）→ **影子记录**（matched comparisons below, with coverage）→ **研究名单**（at most 5 stocks from the week's 值得深评 / 支持 rows still open: valuation verdict and its deciding angle, `入场条件` and whether met at Friday's close with the price that meets it, the next dated test, plan status; a holding the research weakened is listed with `不加仓` — research never triggers a sell）→ **配置**（drift
from 75 / 25, distance to the filter bar, volatility regime）→ **下周日历**.

For rule signals, use the same eligible cohort, including no-fills, identified by ticker, original rule and
signal date. Use the first timestamped completed judgment for each signal. Compare:

1. **A 原规则** — simulate the original rule at its normal execution time.
2. **B 等待后执行** — on judged signals, start looking for executable entries only after that judgment.
   Unjudged signals run under the original rule in all groups.
3. **C 等待且筛选** — same as B, skipping only judgments of 证据不足 or 不成立 under the predeclared filter.

Use the same original window, entry zone, cash/position rules, fill model, costs and exit logic for all groups.
An expired or bypassed zone is no fill, and retains its cash. If prices, execution rules or timestamps are
insufficient for matched replay, give coverage and mark the comparison unavailable. Report B−A (effect of
waiting), C−B (effect of filtering), and C−A when evaluable. Include missed fills, costs, and gains missed versus
losses avoided. Keep actual broker adherence separate from the shadow simulations.
This comparison diagnoses the recorded workflow. Before treating it as a prospective policy, predeclare which
signals get reviewed, the maximum wait, and the fallback when a review never arrives.

For external discoveries report the predeclared business test, same-window total return versus the frozen
benchmark from the first executable observation, and later Scout signal status. Group linked names by original
catalyst and show both theme and ticker counts. Report pending, unscorable and closed counts separately. Below
20 closed observations per group show distributions and examples. Any apparent edge remains exploratory until
checked prospectively with enough independent events, regardless of the number of tickers.

**Memory upkeep (H owns it; the 07:40 watch update — format W — only appends timeline lines, INDEX fields and
new watch files, all through `analyst_record --run`).** Close hypotheses past their
window with `analyst_record hypothesis close` (outcome per type: 经营 / 定价 / 价格 judged separately), score the
shadow rows that matured, and on the first Saturday of a month (or when a timeline reaches back more than ~60
sessions) condense the older timeline into each watch file's 长期摘要 — what was believed, what happened, which
ids closed and how, dated; the timeline lines stay.

## New strategy idea

A pre-registered spec in the style of `scout/knowledge/external_specs/*.yaml`: mechanism first, fixed rules,
controls, pass bar, the family's trial count, one run. Show the user before registering or running. Never
re-tune a rejected idea.

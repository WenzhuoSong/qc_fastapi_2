# What to gather (the formats in SKILL.md decide what to show)

## Layers of a market analysis

0. **The user's state**: holdings, open orders, due sells, rule lines (filter bar, stops, buy zones), earnings of
   holdings / watchlist within 7 days.
1. **Scout**: `daily` pack; pre-open `tool get_briefs '{"kind": "premarket"}'`; intraday `tool get_watchlist`.
   Judge "unusual" by Scout's own daily sigmas and norms.
2. **Live prices**: IBKR snapshot (check `top_status`) for indices, sector ETFs, holdings, watchlist, VIX;
   yfinance as cross-check (flag differences > 0.2 %).
3. **Outside sources**: the specific catalyst (data release, company, commodity); open the page when a
   conclusion rests on it. Each fact with outlet, time, opened or not.
4. **Integration**: every cause needs its market footprint; cross-asset consistency (stocks / bonds / credit /
   VIX / dollar, name contradictions); flow calendar before stories (month / quarter end, expiry, index changes);
   memory cards and open falsifiers; the plan.

Weight: A = 0 + 1 + 2; B = 2 + 3 (0 for rule lines); C = all; D = 3 + 4; H = 1 + 4.

## C 盘后 — full note `journal/YYYY-MM-DD.md`

Sections: 下个交易日待办、今天市场怎么走、板块、最可能的解释、各方怎么看（named, each checked against the data）、和之前的联系
（memory cards, open falsifiers）、对持仓的影响、本周重要事件（Scout's calendar, Singapore time）、明天验证什么. The chat
answer is format C only.

## A 盘前 — full note `journal/YYYY-MM-DD-preopen.md`

Format A's sections plus 板块 and 本周重要事件 at pre-market prices.

## Event day — `journal/YYYY-MM-DD-<event>.md`

Before: consensus, surprise threshold, prediction-market odds, options-implied move, past reactions, effect on
holdings and open orders. After: actual vs consensus, reaction vs implied move (rates, dollar, stocks over the
first 15–30 minutes; all three agreeing = accepted).

## H 周复盘 — `journal/YYYY-MM-DD-weekly.md`

Sections, in order: **执行**（signals executed on time / late / outstanding, rule breaks, judged by adherence not
P&L）→ **本周市场**（the story from the daily notes, data vs forecasts）→ **板块** → **证伪记录**（预期 lines: hit
rate with n; 解释 lines listed by outcome）→ **影子记录**（closed rows by verdict group vs SPY, n）→ **配置**（drift
from 75 / 25, distance to the filter bar, volatility regime）→ **下周日历**.

## New strategy idea

A pre-registered spec in the style of `scout/knowledge/external_specs/*.yaml`: mechanism first, fixed rules,
controls, pass bar, the family's trial count, one run. Show the user before registering or running. Never
re-tune a rejected idea.

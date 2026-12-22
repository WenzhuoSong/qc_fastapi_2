# Stock lifecycle (user's plan 2026-12-21, corrected 2026-12-22)

SPY is outside this file: it moves only by the market filter. Correction after the 2026-12-21 error (DE, bought at
662, was told "超过止盈 → 卖出" at 622.73 by a backfilled card carrying the analyst's own mid-cycle values):
reviews `journal/skill-draft/review_agent_2026-12-21b.md` and `-21c.md`.

## Rules in force

- **The only exit that sells: the 20 % trailing stop** (close below 80 % of the highest close since the buy → sell all
  at the next open; tested, `exit_vs_hold`).
- **The user's own written price lines are not used** (user, 2026-12-22): not an exit, not a reminder, not a review.
- **No analyst assumption becomes a rule.** Every number in a card or a verdict comes from a tool output (valuation
  pack defaults, SEC filings, Scout data) or a cited outside source with its date. A scenario input changed by the
  analyst is shown beside the default, and a conclusion that holds only under the changed input is written as
  "需复核", never as an action. Unsure about a fact → search the primary source first (EDGAR, IR, CME, USDA …);
  still unknown → 待确认.

## Buy: what a buy note must show (no invented thresholds)

The three angles, each with its numbers and sources: 基本面 (revenue and margin trend from filings, cash conversion,
estimate revisions), 估值 (valuation pack: history range, peers, scenarios; captive finance valued by segment or
无法判断), 技术面 (trend vs the 200-day / 50-day averages, Scout rule signals). Then the plan check
(`trade-check.md`). Sizing: the user's settings (risk per trade, single-stock cap, volatility cap) and the satellite
cap; the sum of satellite positions never exceeds the cap.

## Thesis card (optional, written at the buy, only with the user's yes)

`.venv/bin/python -m scout.jobs.theses add '{"ticker", "thesis", "pack": "journal/data/valuation_<T>_<stamp>.json",
"kpis", "deadline"}'` — bear / base / bull are read from the pack (r 9 %) and the pack's hash is stored; the command
refuses a pack without the captive-finance check or flagged for it. The thesis sentence is the user's buy reason in
their words. A card written after the buy is `backfilled` and never fires.

## Card exits (shown, not enabled)

`scout/theses.py`, `ENFORCE = False`: a level fires only when the price comes up through it after the card took
effect; a card whose first close is already above a level is reported as 论点卡不一致; every line shows cost and P&L;
"止盈" only above cost; the action is "复核", never "卖出". Enabling them needs the user's decision and, before that, a
pre-registered test (they are untested; 20 decisions are a process audit, not a test).

## In the formats

- **F on a holding**: `出口状态：` the trailing stop (level, distance), the card's state if a card exists (a level
  crossed → 复核), cost and P&L. No card → say so; propose one only from the pack's defaults and only to the user.
- **G sell**: the stop decides; anything else is 提前离场 (the user's call) with the `behavior` record.

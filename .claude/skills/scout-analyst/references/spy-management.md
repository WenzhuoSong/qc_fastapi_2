# SPY and due actions — the tools, the order type, the quantity (plan_claude_analyst_v1, P0)

Rules are in `trade-check.md` (执行核对) and do not change here. These tools check them outside Scout. None sends an order.

## 1. Due actions, first in every A / C and before any research

```bash
railway run -s Postgres .venv/bin/python -m scout.jobs.prod_read scout/jobs/analyst_due.py
.venv/bin/python -m scout.jobs.analyst_due last        # Scout unreachable: last known items, 执行状态未知
```

- `last` (or a read that failed) freezes every share count, in the reminder and both calculators, new sessions included, until `analyst_due` has
  read Scout again; fresh prices or a broker note do not lift it. The due items still come first, conditional, with the last read time. The
  same holds for a read that started and never finished, and once the last read is over 60 minutes old: rerun `analyst_due` before giving a count. `last --view` only looks at the local record.

- Items stay open across days until Scout's record shows no shares left or the rule changed. A push, a report, an old
  "done" click or a theoretical open price is not a fill.
- Broker access is **not** connected for positions and orders. The evidence is what the user says the broker shows:
  `analyst_due note --key <key> --filled <cumulative shares> --working <shares in orders now> --observed <time the broker's page was seen, with zone> --evidence "用户 22:10：…"`.
  `--observed` decides how long the note counts, not when it is typed: `2026-12-22T22:10+08:00`; `now` only when the user has just looked. Time not
  known → ask. An old look or a screenshot written down again stays as old as it was.
  A cancel is `--working 0`. A count entered wrong: the right one with `--correct` and the reason. Partial fills: only the uncovered rest is still due; working shares are never ordered twice.
  Always the **cumulative** fills since the trigger, whether or not Scout already has them.
- One judgement (`analyst_due.decide`) stands behind the reminder and both calculators. 「待核，暂不给新增数量」 names the cause; say it
  as printed and never add a share count or a sell / buy instruction from another place, Scout's push included.
- `analyst_spy check`, `restore` and `sell` write their outcome to the ledger, and the latest one counts: a lost source or a conflict takes
  the share count back, an agreement gives it again. An agreement holds for its New York day only. When these commands print
  「待办（按这次复算更新，以这里为准）」, those lines replace the ones `analyst_due` printed before. 「Scout 记录余仓 N 股，不是下单数量」 is what it says.
- A restore stays open until target, broker and Scout agree (the whole-share limit under the target that
  `analyst_spy restore` fixed from the broker's net value: 81.8 is 81, first order and last; broker fills = Scout's record), or the user explains the difference:
  `analyst_due note … --working 0 --settled`. Shares over the limit are a question for the user, never a reverse trade.
- Broker fills above Scout's core: no new shares until the user confirms they are only not recorded in Scout yet (`note …
  --scout-behind`, then the broker's count is used). That covers this one difference while Scout catches up; made up, wider or reversed → ask again. Scout above the broker is never explained by that. Scout's account setting never closes it.
- 「核对核心仓，不是新的买回信号」: the core is empty but the latest month-end decision was not a recovery, or this recovery was
  already handled. It is a question about the record; no share count, not even Scout's estimate. Only when the user says the
  buy-back was never finished: `analyst_due confirm-restore --key <key> --evidence "用户 …"`.
- 「信号已结束」: the filter turned again or the shares are gone, but an order or a fill on record is unaccounted for. No new
  order for it; ask what the broker shows, note it, and it closes once broker and Scout agree **and** the broker was looked at that day (an order may have been placed after the last
  note). Never drop it as outdated.
- 「同一持仓还有…事项没核清」: a working order or an unrecorded fill of the other side, or of an earlier signal on the same shares.
  Settle that one first; no new shares before. 「现有挂单全部成交后，核心仓为 N 股」 is where the orders on record lead: too many
  → the surplus order is dealt with at the broker first.
- 「计算时给的挂单数…还没核清」: `--working` differed from the ledger. Neither number counts, in any later command, until the broker is looked at
  again and noted; never rerun with the old number to get a count. The other positions are not affected.
- 「余仓待核」: Scout's holding and its sells did not agree while being read → rerun `analyst_due`; no share count until then.
- 「订单状态待重新确认」: the note is from another day or from before the open, "nothing working" included → ask what the broker shows now. An order
  line marked 历史记录 is what was true then.
- A fill the user reported but Scout has not recorded shows 请补录 (Telegram: tell Scout about the sale).

## 2. Independent recomputation

`.venv/bin/python -m scout.jobs.analyst_spy check` after a fresh due snapshot: filter and 20 % stops from Yahoo's unadjusted
closes plus distributions, and State Street's own SPY NAV file as the second source; compared with Scout.
一致 → usable. 不一致 / 待核 → both numbers go into the answer, no averaging, and the action stays
`⚠️ 待执行（有条件）` until the cause is found. Mid-month it only shows the distance to the line; the decision is the
close of the month's last session. The NAV is not the market close: it only flags errors, and both series share
Yahoo's distributions, so a wrong distribution moves both. Within 0.05 % of the line: read the exchange's official close
and State Street's distribution notice before acting. A missing December (or quarter-end) distribution gives 待核, never a decision.

Checked 2026-12-22: 290 month ends 2002–2026, same state as `scout.market_filter` every time; 267 month ends on the NAV
series, no disagreement.

## 3. Quantity

- **First record what the broker shows** (`analyst_due note`, same day, even when both are 0). Both quantity commands start
  from that ledger; no note, a note from before the open once it has opened, or a Scout record that does not fit it →
  no number. Never add up shares by hand beside the tool.
- Sell: `analyst_spy sell <T>` → shares held at the trigger − cumulative fills − working orders, after the trigger is recomputed:
  SPY needs a known filter, 一致 and the switch itself on that month end (前月正常 → 当月避险, on both series), a stock its own stop with the same first trigger day (SPY's data never holds it up).
  Otherwise no new quantity: the ⚠️ line stays first, `Scout 记录持有` is what is recorded, not what to order.
- Restore after risk off: `analyst_spy restore --net-value <USD> --cash <USD available> --working <SPY shares in buy
  orders>` with the broker's numbers from the user (`--cash-net-of-orders yes|no` when orders are working). Any unknown
  input, no open restore item, or a recomputation that is not 一致 → no number, 股数待核. Scout's own reminder shows an estimate from the account setting, marked 估算.
- The first valid restore calculation fixes the target in shares; once shares are bought or working it stays. A net value that
  differs by a share or more gives no number: find out which is right, then `--retarget`.
- A restore needs a recovery that happened: 前月避险 → 当月正常 on the item's own month end, on both series. Normal in both months, or an
  unknown one, a missing distribution, a NAV gap or a close within 0.05 % of the line in either month, gives no number even when Scout lists a restore. The outcome is kept, so the reminder says the same.
- Net value 0 is a figure not read, never a target; cash 0 is possible.
- Drift from 75 / 25 alone never triggers a purchase.

## 4. Order type for "next open"

A market-on-open order (IBKR: MOO, time in force OPG) fills in the opening auction, the price the rule was tested
with. **Place it by 09:25 New York** — our own margin before the limits below, which differ by exchange and broker. Sources, opened 2026-12-22: NYSE (nyse.com/trade/auctions,
nyse.com/markets/nyse-arca/trading-info) rejects MOO cancels from 09:29:00 and new ones from 09:29:55; IBKR
(interactivebrokers.com/en/trading/orders/moo.php) Nasdaq generally before 09:28, no change after 09:25.
Missed the auction → a normal order in regular hours, and the note records 晚执行 with the time. Whether the broker accepts
a MOO entered on a weekend or holiday is not verified: check that it shows as working on the order page. MOO has no price
limit: say so when the stock gaps. Clocks: Scout prints New York and Singapore time; around DST read them, never add hours.

## 5. Month end

From 10 sessions before: C and A carry the distance to the line. On the last session (watch early closes; the close is
13:00 then): C runs `analyst_due` and `analyst_spy check` after the final close and gives both outcomes for the next open.
State Street's NAV file runs a session late, so on the decision evening the tool reads that day's close itself from
stockanalysis.com (ticker, date and price on the page) as the second source and names it. If it could not, the result is 待核:
open another page outside Yahoo and rerun `analyst_spy check --close <price> --source <url> --quote "<its own words with the
date and the price>"` (also on `restore` and `sell`); the page is opened. Only three forms count: SPY's quote
header, the day's row of a SPY history table (its Close column), or a plain "SPY closed at <price> on <day>". Expected, adjusted, denied,
high, after-hours or another ticker's prices are refused, and so is a table whose title or edge does not show it is SPY's, or a page that gives two closes for the day. A verified price that
differs from Yahoo's takes the count back until the two agree. Prefer a history table; refused → look for another page, never reword the quote. Rerun without it once the file has the day.
Previously on, close strictly below the line → core to cash at the next open. Previously off, close at or above → restore check.
Equal is on. No decision from an intraday or after-hours price.

## 6. What this does not do

Individual stocks have one selling rule, the 20 % trailing stop. Valuation, thesis cards and research never produce a sell
action. There is no tested take-profit rule.

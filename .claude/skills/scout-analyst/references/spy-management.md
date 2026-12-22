# SPY and due actions — the tools, the order type, the quantity (plan_claude_analyst_v1, P0)

Rules are in `trade-check.md` (执行核对) and do not change here. These tools check them outside Scout. None sends an order.

## 1. Due actions, first in every A / C and before any research

```bash
railway run -s Postgres .venv/bin/python -m scout.jobs.prod_read scout/jobs/analyst_due.py
.venv/bin/python -m scout.jobs.analyst_due last        # Scout unreachable: last known items, 执行状态未知
```

- Items stay open across days until Scout's record shows no shares left or the rule changed. A push, a report, an old
  "done" click or a theoretical open price is not a fill.
- Broker access is **not** connected for positions and orders. The evidence is what the user says the broker shows:
  `analyst_due note --key <key> --filled <cumulative shares> --working <shares in orders now> --evidence "用户 22:10：…"`.
  A cancel is `--working 0`. Partial fills: only the uncovered rest is still due; working shares are never ordered twice.
  Always the **cumulative** fills since the trigger, whether or not Scout already has them.
- A restore stays open until the core is within one share of the target that `analyst_spy restore` fixed from the broker's net
  value, or the user says it is finished: `analyst_due note … --working 0 --settled`. Scout's account setting never closes it.
- 「核对核心仓，不是新的买回信号」: the core is empty but the latest month-end decision was not a recovery, or this recovery was
  already handled. It is a question about the record; no share count, not even Scout's estimate. Only when the user says the
  buy-back was never finished: `analyst_due confirm-restore --key <key> --evidence "用户 …"`.
- 「订单状态待重新确认」: the note is from another day or from before the open → ask what the broker shows now.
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
  from that ledger; no note, a note from before the open with orders working, or a Scout record that does not fit it →
  no number. Never add up shares by hand beside the tool.
- Sell: `analyst_spy sell <T>` → shares held at the trigger − cumulative fills − working orders.
- Restore after risk off: `analyst_spy restore --net-value <USD> --cash <USD available> --working <SPY shares in buy
  orders>` with the broker's numbers from the user (`--cash-net-of-orders yes|no` when orders are working). Any unknown
  input, no open restore item, or a recomputation that is not 一致 → no number, 股数待核. Scout's own reminder shows an estimate from the account setting, marked 估算.
- The first valid restore calculation fixes the target in shares; once shares are bought or working it stays. A net value that
  differs by a share or more gives no number: find out which is right, then `--retarget`.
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
State Street's NAV file runs a session late, so the decision evening first gives 待核「发行方净值还没更新」: find that day's
SPY close on a page outside Yahoo, open it, and rerun `analyst_spy check --close <price> --source <url>` (also on `restore`).
It is refused when it differs from Yahoo's or more than one day is missing. Rerun without it once the file has the day.
Previously on, close strictly below the line → core to cash at the next open. Previously off, close at or above → restore check.
Equal is on. No decision from an intraday or after-hours price.

## 6. What this does not do

Individual stocks have one selling rule, the 20 % trailing stop. Valuation, thesis cards and research never produce a sell
action. There is no tested take-profit rule.

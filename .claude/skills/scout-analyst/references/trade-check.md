# G 计划核对 — the checks

Data: `tool check_trade_idea '{"ticker": "X", "side": "buy"}'`, the `ticker X` pack, live price (IBKR), the
signal board / card when a rule produced it, `get_holdings`, B0 rank. Each check line carries its value and data
time; a missing input is ❔待确认, never assumed.

## Buy a stock
- Signal source and its tier (no source = the user's own idea, say so).
- Market filter.
- Entry vs the rule's zone; sessions left in its window.
- Stop: the rule's level and the 20 % trailing stop once held.
- Size = min(risk per trade ÷ stop distance, single-stock cap, volatility cap, satellite room), in shares.
- USD cash available after all open orders.
- Earnings within the likely holding period; past earnings moves vs the stop distance (a gap passes a
  close-based stop).
- Overlap with holdings, B0's names and the same-bet group.
- The stock's normal range (`norms`).
- The rule's evidence (replay / gate / forward record, net of cost, vs same-day stocks and vs holding SPY) —
  a description of past signals, not of this one.
- Entry timing, in the first plan, never only when the user asks (user's correction 2026-12-07, after ULTA was
  bought at the top half of a breakout zone after a +6 % two-day move and the calmer option came only on the
  second question): state where the live price sits in the zone, the move of the last 2–3 sessions in daily
  sigmas, the distance to the 13-week / 52-week high and today's range; then give the options side by side —
  enter now, wait for the close to hold the zone (a breakout zone's lower edge), wait for the pullback zone —
  each with its trade-off, including a worse price, missed fill, or expired window. Show execution choices only
  when the corresponding rule permits them. Among those choices, name the one that best fits the user's
  preference for smaller drawdowns and explain its cost. Never write "在区间里就买" as the whole timing rule.
  Waiting creates a fresh checklist at the actual execution time.
  Show the bid–ask spread and order size relative to normal dollar volume if available. Compare adverse earnings
  gaps with the planned stop distance, and report the combined exposure across related positions when it matters.

## Buy an ETF
- Core or satellite: broad-market ETFs (`levels.CORE_TICKERS`) are core — no trailing stop, sold to cash at the
  next open when the filter turns off, checked against 75 / 25. QQQ, sector and theme ETFs are satellite.
- Overlap with holdings (top constituents), liquidity and spread, expense ratio; sector trend state as background.

## Sell
1. The plan calls for it (trailing stop, filter off for core): due, how long it has waited, next open — first.
2. The user wants to sell early: the `behavior` record of earlier sells without a signal; the plan does not call
   for it.
3. The user's own invalidation price (`plan.thesis`) hit: a reminder, not a rule signal — ask whether the reason
   still holds. No partial sells in the plan.

## 下单前清单 (only when the user goes ahead)
- Limit vs current price and the day's range.
- No margin financing on the order page.
- USD cash covers all open orders together (cancel old ones first).
- Size within the plan.
- Earnings within 3 days.
- Overnight / extended session: limits only.
- After the fill: record it on Telegram so Scout tracks the stop.

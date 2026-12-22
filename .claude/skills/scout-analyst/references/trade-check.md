# G 计划核对 — the checks

Data: `tool check_trade_idea '{"ticker": "X", "side": "buy"}'`, the `ticker X` pack, live price (IBKR), the
signal board / card when a rule produced it, `get_holdings`, B0 rank. Each check line carries its value and data
time; a missing input is ❔待确认, never assumed.

## 执行核对（G 核心买入、核心卖出、卫星卖出）

保留 G 四段、数据时间、来源、回忆和检查钩子。判定段单独一行写 `交易类型：核心买入`、
`交易类型：核心卖出` 或 `交易类型：卫星卖出`。以下检查替代个股买入九行、估值包和专业复核。
检查表每项一行，写 ✅ / ❌ / ⚠️ / ❔、数值或状态、时间。计划条件未知时不能写符合计划。
- 核心依次写「大盘过滤」「月末收盘」「核心目标」。卫星卖出改写「退出规则」「收盘触发」。
- 接着各写「执行时点」「券商持仓」「未成交订单」「成交状态」，买入另写「美元可用现金」。
- 仓位与止损中，核心写「不设回落止损」。符合计划的买入写「计划仓位上限：N 股」及实际可下单股数；
  符合计划的卖出写「剩余股数：N 股」并注明记录来源。其余判定不给新增仓位。
- 机会本身写「规则依据」、重单及跳空风险。若另问公司投资价值，另做 F，不能延误已触发的提示。

SPY 只认纽约最后交易日正式收盘。口径：分红复权收盘（总回报，Faber 原文与 Scout 检验同口径；核实同一交易日、复权基准与除息更新后才能比较券商价格，历史月末使用同一复权序列）。月末前 10 个交易日、离线 2 个剩余期波动以内时，先列硬性待执行，再列「月末过滤临近」。A / C 同时核对原状态和两种收盘结果。原为避险时，收回线上或相等才提示买回核对。按未四舍五入的值判定。九个完整月末均值是当月临界价，收盘后十个月末均值才是判定基准。
严格低于则关闭，等于或高于为正常。核对复权、除息、完整性和时区，未核实不新买。盘中穿越只预警。
关闭时核心下一常规开盘转现金，卫星按原规则。恢复时核对是否需要按计划买回，仓位漂移本身不触发追买。
写触发日及下一开盘美东和新加坡时间。开盘已过查是否漏执行，禁止把理论开盘当成交价。
信号、提醒送达、用户知悉、挂单、部分成交、全部成交、撤单分开。未核券商时只报 Scout 记录。
多笔同代码按批次核对。卖出挂单不提前释放额度。部分买回核实实际余单后再核差额。

下一开盘的单子用开盘市价单（MOO），美东 09:25 前挂好；股数、复算、部分成交见 `spy-management.md`。

## Buy a stock

An add to an existing holding: 机会本身 states the latest research verdict from its watch file; `削弱` or valuation `偏高` is written as `研究不支持加仓` (information, not a plan check; the plan decides).
- Signal source and its tier (no source = the user's own idea, say so).
- Market filter.
- Entry vs the rule's zone; sessions left in its window.
- Stop: the rule's level and the 20 % trailing stop once held.
- Size = min(risk per trade ÷ stop distance, single-stock cap, volatility cap, satellite room), in shares.
- Deduct remaining same-name holdings from the single-name and volatility limits. For execution, reserve live
  buy orders once across ticker, satellite, portfolio and cash. Confirm whether broker cash already deducts them.
  Missing broker orders or cash → actual size pending. Compare B0 and ETF look-through overlap separately.
- USD cash available after all open orders.
- Earnings within the likely holding period; past earnings moves vs the stop distance (a gap passes a
  close-based stop).
- Overlap with holdings, B0's names and the same-bet group.
- The stock's normal range (`norms`).
- The rule's evidence (replay / gate / forward record, net of cost, vs same-day stocks and vs holding SPY) —
  a description of past signals, not of this one.
- Timing evidence first (valuation.md §4): the valuation pack's 时点 part — the move in the stock's own
  sigmas, its own history after similar moves, and Scout's test of the matching rule (buying a gap: 放量跳空
  rejected; chasing a breakout: trend_breakout rejected; the retest: breakout_retest backtested) — stated
  plainly before any entry option.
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
3. The user's own written price lines (`plan.thesis` invalidation prices) are **not used** — not an exit, not a
   reminder, not a review trigger (user, 2026-12-22: 我写的可以不参考). No partial sells in the plan.
4. Every sell line states the cost basis and P&L; "止盈" only when the close is above cost.

## 下单前清单 (only when the user goes ahead)
- Limit vs current price and the day's range.
- No margin financing on the order page.
- USD cash covers all open orders together (cancel old ones first).
- Size within the plan.
- Earnings within 3 days.
- Overnight / extended session: limits only.
- After the fill: record it on Telegram so Scout tracks the stop.

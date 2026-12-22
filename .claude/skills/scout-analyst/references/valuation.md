# Valuation, horizon, timing, review — the professional floor (user's decision 2026-12-18)

Why: on 2026-12-17 a JBL verdict of 值得深评 rested on one event, one forward multiple from the company's own
adjusted guidance (13.8× core EPS, while GAAP P/E was 30), no own-history range, no peers, no scenarios, and a
+29 % two-day move met with "时点不理想" instead of Scout's own test of buying gaps (rejected). Every stock verdict
now stands on the floor below. Numbers come from tools; judgement stays the analyst's and is written as such.

## 1. The valuation pack (F, G's 机会本身, E's 先查 lead)

```bash
.venv/bin/python -m scout.jobs.valuation TICKER --peers A,B,C[,D] --run <run_id> [--scenario '{json}']
```

It writes `journal/data/valuation_<T>_<date>_<time>.md` (logged for the run; analyst_check requires it, cited by
path, unaltered). Parts: 历史区间, 同行, 市场预期, 一致预期交叉核对, 情景, 时点, 长期. Read all of them before judging.

- **Peers**: 3–5 companies that earn money the same way (same segment and customers, similar scale), not
  the same sector code. Write one line why (`同行：CLS、FLEX、SANM、PLXS——电子代工，客户重叠`). Scout's
  `get_company_profile` competitors first, else the 10-K's competition section.
- **Scenarios**: the defaults come from the company's own recent record. Override them (`--scenario`) when the
  record and the present disagree — guidance far from the 5-year CAGR, a margin regime change, a cycle peak or
  trough — and state each input's source (guidance, consensus, mid-cycle average). Never tune inputs until the
  value lands near the price. The output is a range, not a target.
  Values include the cash returned over the five years (net income × the company's own 3-year payout of
  buybacks + dividends, override per scenario with `payout`) plus the discounted exit value; leaving the
  interim cash out understated DE by about a fifth (2026-12-18).
- **Input audit**: read the audit line. The tool withholds current per-share scenarios if SEC share counts
  conflict or are over 135 days old, Yahoo cap/price or share checks fail (10% tolerance), or TTM profit and
  revenue dates differ or exceed 150 days. Verify share classes, splits and quote currency manually as well.
  These are data screens. A failed check means 无法判断 for that calculation. Missing growth is not zero.
- **GAAP vs adjusted**: reconcile forecast period, stock compensation, restructuring and amortisation.
  Never multiply adjusted forward EPS by a historical GAAP multiple. Require at least two usable comparables
  per metric and explain fiscal year differences. The tool's median alone does not establish comparability.
- Compare the zero-payout case at 9% with the gross payout case. Check dilution, cash conversion, reinvestment
  required to sustain growth, financing and net debt. Do not add buyback EPS accretion on top of gross returns.
  Show when a scenario needs external financing. Discount rates are sensitivities, not a measured cost of equity.
- **Captive finance** (pack part 0; DE, CAT, PCAR, F, GM …, or financing receivables ≥ 25 % of assets): the
  consolidated P/E, EV/EBITDA, cash-flow proxy and peer multiples mix a manufacturer with a lender whose debt is
  its raw material. Value the parts from the 10-K segment tables (equipment operations on operating profit / EV
  without the finance arm's debt; the finance arm on P/B against its ROE), eliminate intersegment items, then
  add. `.venv/bin/python -m scout.jobs.analyst_parts <input.json> --price <P>` does the split backwards: what the market
  pays for the equipment business at a finance-arm P/B of 0.8–1.5, on the latest and the average reported profit; every
  figure is a quote it finds on the filing itself (example `journal/data/parts_DE_input.json`). It gives no fair value.
  If you cannot, mark those multiples ⚠️ 无法判断 under 口径一致 instead of reading them (Damodaran: value a
  financial subsidiary on equity, not inside the parent's firm value).
- **Cyclicals**: value on mid-cycle margins, not peak or trough (normalised earnings). Say where in the cycle the
  company is and what evidence shows it.
- A pack that cannot be built (ETF, bank, no XBRL): name it `未做（估值：原因）` and use the sector's own measures
  (banks: P/B vs ROE; REITs: P/FFO), never skip silently.

## 2. Valuation triangle — what the note must say

In F's 估值与市场预期 (and in one line each under G `估值：` / E `估值：`):

1. **历史区间** — today's multiple and its percentile in the company's own history, with the basis (GAAP, year
   ends, n points), and why today's should differ from the past if you argue it does.
2. **同行** — the stock against the peer median on 2–3 multiples, and the reason for any gap (growth, margin,
   returns, risk). A discount without a reason is not cheapness.
3. **情景** — bear / base / bull value range with inputs, and where the price sits; what the price requires
   (the reverse view from `implied_expectations`) against what the company has done.

Verdict words on valuation: 偏低 / 合理 / 偏高 / 无法判断, with the angle that decides. Three angles disagreeing is
a valid result: say which you weight and why.

## 3. Horizon type

Every F verdict declares `期限类型：长期（1–3 年）` or `期限类型：事件（≤ 60 个交易日）` in 判断与观察期限.

- **长期**: business, competitive position, through-cycle margins and returns, valuation triangle. Event news
  is context.
- **事件**: what this disclosure changes against what was priced (discovery.md §3), the reaction, the window.
  An event verdict never says the company is a good long-term holding.

Do not carry evidence across: one quarter does not settle a long-term thesis; a cheap multiple does not make an
event trade. A move of ≥ 30 % in a year (or ≥ 30 % below the 52-week high) is explained before any verdict: what
drove it, from dated sources.

## 4. Timing evidence (a buy, or a lead after a sharp move)

From the pack's 时点 part: the move in the stock's own sigmas, distance to its averages and 52-week range, the
stock's own history after similar moves (small n, descriptive), and Scout's tests of the matching rule (buying
gaps, chasing breakouts, earnings drift: `tool get_knowledge` for the live status). State plainly what they say:
e.g. "放量跳空后买入：Scout 1287 笔回放相对同日随机股票 t 1.35，已否定". Then the entry options (trade-check.md).
"时点不理想" without the evidence is not acceptable.

**A long-term value thesis vs the satellite exit** (user's review 2026-12-21). Satellite holdings leave on the 20 %
trailing stop. Stops add value when returns trend and cost return when they mean-revert (Kaminski and Lo 2014);
a cheap stock still falling (below its 200-day average, lower highs) is exactly the case where the thesis needs
time and the stop is most likely to fire first. Trend filters on value portfolios improved risk-adjusted results
in the studies that tried them (e.g. value with a moving-average filter), and value and momentum combine better
than either alone (Asness, Moskowitz and Pedersen 2013). So for every 值得深评 / 支持 value lead write one line
`入场条件：…` — the trend confirmation the idea would need before a buy is consistent with the satellite exit
(close above the 200-day average and the 50-day rising, or a Scout breakout-retest signal on the stock), whether
it is met today, and the price that meets it. This is research, not a rule: the plan status stays 计划未覆盖 until
a tested rule covers such buys, and the shadow row records the condition in `variant` so both "now" and "after
confirmation" are scored.

## 5. Comparing holdings with a new idea ("继续持有还是换")

One table, same horizon type for every row:

| 标的 | 期限类型 | 估值位置（历史分位 / 同行 / 情景区间） | 增长证据 | 最大风险 | 下个检验节点 | 计划状态 |

Then: the plan says nothing about switching; satellite room may allow both; selling a holding without a signal
is an early exit (`behavior`). The verdict compares evidence, not the move since purchase (sunk cost). Each
stock in the table needs its own valuation pack from this run.

## 6. 专业复核 — before the check, every F / G / E note

A block `**专业复核**` with five lines, each ✅ or ⚠️ plus a reason (analyst_check requires all five marked):

- **估值三角** — history, peers and scenarios all used; any angle missing is ⚠️ with why.
- **期限一致** — the evidence matches the declared horizon type.
- **时点证据** — the timing claim cites the pack and the matching Scout test, or there is no timing claim.
- **最强反方** — the strongest opposing case is stated in its best form and answered, or left open.
- **口径一致** — GAAP vs adjusted, fiscal periods, share counts and currencies line up in every comparison.

A ⚠️ goes into the reply's short version when it could change the verdict. This is a self-review against a fixed
list; it does not replace the user's judgement.

Background for these rules: Damodaran, *Investment Valuation* (multiples, normalised earnings); Koller, Goedhart
and Wessels, *Valuation* (ROIC, growth, comparables); Mauboussin and Rappaport, *Expectations Investing* (reverse
valuation).

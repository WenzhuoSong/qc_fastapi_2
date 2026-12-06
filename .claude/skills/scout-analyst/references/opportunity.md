# Independent analysis of an opportunity

The plan check says whether a trade is allowed, never whether the opportunity is any good. Every rule signal,
candidate or card presented as something to act on gets this analysis (in G as 机会本身, in E for the highlighted
item, in F when the stock has a signal). Apply SKILL.md Step 3 throughout. The question: **is there verifiable
information beyond the rule that changes this case, what does it mean against current expectations, and what
result would weaken it?** For a systematic rule, "nothing beyond the rule" is a normal answer.

## Two paths

- **With a Scout signal**: steps 0–7 below.
- **Without an applicable signal** (an outside discovery): step 0, then answer five questions instead of steps 1,
  4 and 7's rule wording (no rule tier, replay edge, rule target or stop):
  1. `机会假设：…` — what may be mispriced.
  2. `公告前市场预期：…` — consensus / guidance / implied move before the news (gap written if not available).
  3. `已核实证据指向：…` — primary-source facts and Scout numbers, and which way they point vs that expectation.
  4. `观察期限：…` — the window, fixed now, and the benchmark (sector ETF, else SPY).
  5. `什么结果会削弱假设：…` — written now; with direction, threshold and deadline it is also a 预期 falsifier.
  Verdict: 支持 (verified evidence points away from the prior expectation, with a weakening result named) / 保留
  (`保留：假设可能成立，已核实证据还不足以区分`) / 证据不足 (name the missing input) / 不成立. Always followed by the plan
  status (`references/discovery.md` step 4), e.g. `证据支持该假设，计划未覆盖`.

## 0. Events: invalidating vs needing explanation

Check at the primary source (EDGAR, index provider, exchange notice). The breakout-retest spec
(`scout/knowledge/specs/breakout_retest_selection.yaml`) does not exclude these events; how many of each are in its
actual sample has not been checked. Only a fact that makes this entry impossible or removes the breakout's premise
ends the analysis.

| Event | Record | Ends the analysis (不成立) only when |
|---|---|---|
| Acquisition / delisting | target or acquirer; cash or stock; pending or completed; deal price; filing (8-K 1.01 / 2.01 / 3.01, DEFM14A, SC TO-T, SC 14D9, 25-NSE) | the stock is delisted, or it is a cash-deal target whose price is verified pinned to the consideration (example: TECH, Merck KGaA $73.00 cash, delisted 2026-12-02) |
| Index add / delete | announcement date, effective date, signal date | never on its own — mark possible passive flows (the index effect varies a lot by period, S&P DJI) |
| Peer / sector event on the signal day | event time; the stock vs its sector ETF and 2–3 named peers that day | never on its own — mark a common driver (example: BAH and SAIC both +11–13 % on 2026-12-03) |
| Earnings inside the window | date, consensus, past earnings gaps vs the stop distance | never on its own — mark the gap risk (a gap passes a close-based stop) |

Marked events go in the E table's 主要风险 and the shadow row's `trap` column.

## 1. What the rule sees, and its evidence

The rule, its tier (研究 → 我的规则), its replay / forward edge vs same-day stocks and vs holding SPY, net of cost,
with n. This describes the rule's past batch, not this signal.

## 2. What happened, and how much it explains

The fact at its primary source with event and source dates; then its explanatory power: timing vs the move, move vs
sector and market, peers the same day, other events that day. Outcome: 与此解释一致 / 解释力有限 / 无法区分.

## 3. What the market already believes — horizon-matched

Use the evidence closest to the trade's horizon (the rule's window, e.g. 10–20 sessions) first: options-implied
move to the window's end or the next event, the stock's own 1-week / 1-month normal range (`norms`), recent
revisions and their direction, positioning (short interest). Long-horizon items (12-month mean target, valuation
percentile) are context only: "price is near the mean target" says where the price sits against that group of
analysts, not how far it can move in ten sessions — never the main reason for a short-window verdict. One line:
`市场看法：…`. Scout's readings (attribution split, valuation, revisions) are tested here: 同意 / 不同意 / 无法区分.

## 4. Additional evidence beyond the rule

Three lines, always:

- `额外依据：…` — a verifiable fact that the rule does not see and that bears on this case. **If checked and
  nothing found, write `无`.** A public positive everyone already knows (a strong reported quarter, a good company)
  is not additional evidence.
- `相对预期的含义：…` — what it implies against step 3's expectations.
- `什么结果会削弱它：…` — a result or price written now; with a direction, threshold and deadline it also goes into
  `journal/falsifiers.md` as a 预期 line.

## 5. Dated events in the window

`窗口内事件：MM-DD …` (earnings, guidance, ruling, index change, contract), or `无`. A date alone is when new
information may arrive; it is not evidence for either side and never raises the verdict by itself.

## 6. Asymmetry in the stock's own sigmas

Stop distance and distance to the rule's target, each in % and in daily sigmas (63-day vol); vs the 1-week and
1-month normal range; overbought / extended state (RSI, distance from the 50-day). State it; do not turn it into a
probability.

## 7. Verdict

| 机会判断 | When |
|---|---|
| **支持** | step 4 has verifiable additional evidence, says what it means against current expectations, and names the result that would weaken it |
| **保留** | the rule still applies and the analysis added nothing decisive — write `保留：本次没有发现个股层面的额外依据，沿用该规则原有的实验等级`. A date alone, or a public positive alone, lands here |
| **证据不足** | a missing input could change the verdict — name it. Checked and found nothing is `无` under 保留, not this |
| **不成立** | a verified fact removes this entry's premise (step 0: delisted, cash-pinned target) |

Entry and size stay with the plan (G); this verdict never changes them. Add the row to `journal/shadow.csv`
(SKILL.md Step 4). Once analysed, a signal that only sits outside its zone gets one line when its state changes.

## Short form (G 机会本身, E table cell)

`判断 — 主要理由；额外依据：有/无；窗口内事件：MM-DD / 无`. The full steps go in the journal note.

# E — finding opportunities

When the user asks "有哪些机会", actively find candidates with Scout **and** the outside tools available now.
A candidate may come from any source. A day with no new Scout signal still gets an outside search. Only when the
user asks for Scout's signals alone ("Scout 有没有信号") is the search narrowed to Scout.

## 1. Entry points (every general query: Scout + at least one outside path)

**Scout** (always): the signal board (tested tiers), Scout's abnormal moves (`get_screens`, `events`), the
propagation hints (`get_propagation`), the day's market read (unusual sectors / movers).

**Outside paths** — choose by the day's market, say which and why in 范围:

| Path | Where to look | What makes a lead |
|---|---|---|
| Company disclosures | EDGAR latest 8-Ks (2.02 results, 7.01 / 8.01 guidance, 1.01 agreements), IR press releases | guidance raised / cut, a large contract, buyback, a deal |
| Peers' reports | a peer's results or guidance this session (Scout calendar, earnings insight) | related companies that have not moved with it yet |
| Supply chain | Scout `get_company_profile` / `neighbours()`, 10-K customers and suppliers | a customer's or supplier's news reaching this company |
| Index and structure | index provider / exchange notices | adds / deletes, spin-offs, tender offers (record as events; forced flows) |
| Insider buying | Scout insider data (Form 4, open-market, officers / directors) | clusters |
| Data and policy | the day's macro release or ruling vs a sector's sensitivity (Scout `get_industry_kpis`) | a sector most exposed to a surprise |
| Valuation (every general query) | `scout/jobs/implied_screen.py` latest output (`journal/data/implied_screen_<date>.json`): rows with an event this week (earnings, guidance, investor day) first | the price implies growth far below the company's record; then test whether the current margin can hold (opportunity §3a) |

Hot news, top-gainer lists and stale targets alone are leads, not candidates.

**Disclosure paths screen on content first, price second.** Read what each filing in the window says (guidance
raised / cut / withdrawn, a margin or mix change, a large contract, capital return, a deal) before looking at the
stock, then look for two kinds of lead:
- **a large move**: the price reacted beyond its own daily sigmas;
- **a mismatch**: a material change with a small, or opposite, price reaction (under 2σ is not a reason to skip).
Never add a price threshold of your own to skip filings. If only the movers were read this time, say so in 范围
(`外部：EDGAR 8-K 2.02 ｜ 12-03 至 12-05 ｜ 只看了异动股，未读其余 N 份`). Zero leads of either kind is a valid result.

**A path counts as done only if it could surface names outside Scout's list** (a scan of this session's new
results and guidance, a peer's report traced to the companies it affects). Opening BAH's filing to explain a move
Scout already found is verification, not discovery. 范围 records each path in one line:
`外部：<来源> ｜ <覆盖时段> ｜ 新线索 N 条` — zero is a valid result.

## 2. Cross-check with the other side

- Found outside → back to Scout: the stock's own sigmas and normal range (`norms`), sector-relative move, events
  in the window, whether any Scout rule has a live signal, past earnings reactions.
- Found in Scout → outside: the primary disclosure, the expectations before the news, peers' reaction.
- Record the **first** source (`origin`); a stock hit by two sources is listed once, both sources noted.

## 3. A specific hypothesis per candidate

A stock enters the table only with three answers:

- **机会假设** — where the mispricing might be (one sentence).
- **依据** — what is already verified (primary source, Scout numbers, dated).
- **下一步核查** — the one check that would change the verdict, and how (e.g. "公告前一致预期：若已在预期内则降为线索").

A key input that the tools cannot get is written as the gap (`一致预期未取得`), never estimated.

**Three comparisons:** the company's own earlier guidance (previous release), analysts' consensus before the
announcement (dated, with metric/period and GAAP or adjusted basis), and the observed price reaction after it
(aligned window and benchmark). Show which comparison supports each claim. If decomposing full-year guidance
requires allocating it to a quarter the company did not guide, label the allocation as a scenario and check if
reasonable alternatives change the verdict. Avoid mechanically adding or subtracting per-share figures when
weighted share counts differ materially; reconcile dollars or state the approximation.

**One theme per event and hypothesis.** Stocks moved by the same event and tested by the same hypothesis (a peer's
guidance lifting a group; a sector ETF and its sub-industry ETF) are one research theme, not several candidates:
one table row for the theme, its stocks listed inside with each one's role, its own signal and its own dates
(e.g. `theme-govit（政府 IT 服务：SAIC 经营证据 ｜ BAH 规则信号与入场窗口 ｜ CACI 公告前一天先动，检验时间线 ｜ LDOS 同业对照）`).
The row's cell starts with the theme key, and the theme has a watch file listing its members (`- 成员：…`), so
recall brings the members' open hypotheses and a member's own recall brings the theme's.
Split a stock out only when it has evidence of its own. Every stock named in a theme gets the step-0 event check
of `references/opportunity.md` (a quick EDGAR look for 425 / DEFM14A / SC TO / 8-K 1.01 in the last 90 days): a
pending deal target trades on its deal terms, not on the theme (2026-12-07: ZS, a CrowdStrike stock-deal target
since 11-23, was first listed as an independent post-quantum name). Reviews count themes and stocks separately, so one
industry story is never counted as several independent finds.

## 4. Research verdict and plan status, separately

**研究判断 is an analysis, not a label.** Every row in the table gets, below the table, a block with three angles
(short, each one or two sentences, with dated sources):

- `市场：` the price reaction in the stock's own daily sigmas, vs its sector ETF and 2–3 named peers the same day;
  what was priced before (pre-announcement consensus, options-implied move, short interest, valuation vs its own
  history and peers); whether the reaction is larger or smaller than the change in fundamentals would justify.
- `新闻：` the event at its primary source (what changed, by how much, vs the company's earlier guidance); what
  management said about the drivers; named outside views (sell-side changes, reports), each marked 已核实 / 未核实.
- `产业：` the industry's own state — demand drivers (budgets, orders, prices, volumes), peers' recent reports and
  guidance, policy or supply-chain news, the sector's trend in Scout — and whether this company's news fits the
  industry or is company-specific.
- `判断：` which way the evidence leans and why (偏正面 / 偏负面 / 分歧), the main counter-argument, then the
  label: `值得深评` / `线索` / after a full analysis (`references/opportunity.md`) `支持 / 保留 / 证据不足 / 不成立`.
  `证据不足` always says what the available evidence leans to and which missing input would decide it.

The table's 研究判断 cell holds the one-line 判断 (`偏正面：…｜值得深评`); the label never stands alone. Rows of the
same theme share one block, with a line per stock where they differ. Industry facts come from outside sources
(trade data, peers' filings, policy) as much as from Scout; a gap is searched before it is written as a gap.

**计划状态 from data, inside or outside Scout.** Check every row against the user's rules whatever the source:

| Situation | 计划状态 |
|---|---|
| Scout signal (in Scout's universe) | the rule, its zone and window; fills and the user's actions as state |
| Found outside, in Scout's universe | Scout's signal board: the applicable signal with zone and window, else `计划未覆盖（已查信号看板，无适用信号）` |
| Found outside, **not** in Scout's universe | recompute with outside bars: `journal/tools/rule_check.py` (see `references/tools.md`) runs Scout's own rules on Yahoo bars ranked against Scout's universe. Report the tested rules' result (`突破回踩：未触发，12-04 跳空 6% 不满足"非跳空"`), Scout's liquidity filter, and that it is a recomputation (`外部数据复算`), never a Scout signal |
| Signal board or recomputation failed | `待确认（信号看板未读取）` / `待确认（复算失败：原因）`; the shadow row's `scout_signal_at_discovery` stays empty, never `无` |

Then, in the same cell or the block below, the plan facts that apply to any buy: the market filter, the 20 %
trailing stop level from the current price, satellite room, earnings within the likely holding window (date from
the company or Yahoo), and the stock's daily sigma. A recomputed hit of a tested rule is reported with its levels
and goes through G before any action; candidate or rejected rules that hit are not plan status (one note at most:
`另：已否定的 z 分数超跌规则 12-04 命中，不用`). `计划未覆盖` means no tested rule applies — it is a result of the
check, never a reason to skip it.

A name that later triggers an existing rule goes through G at that time like any other signal; no new rule is
needed because it was first found outside.

## 5. Order and priority

**Volume** (user's review 2026-12-21: about 30 minutes a day). A daily E shows at most 6 table rows and one 深评
(the 先查 lead); everything else read goes into 范围 as counts and tickers. Themes count as one row. The weekly H
turns the week into a **研究名单** (workflows.md), so a lead is seen again once with its entry condition instead of
every day.

No score. Order by how well the hypothesis is evidenced, freshness (this session first), then the value of the
next check (could it change the verdict soon, before a dated event). Trapped signals (`references/opportunity.md`
step 0) stay listed with the event in 机会假设与依据.

**Evidence by proposition, not one ranking of sources.** Each claim has its own right source:

| Claim | Source that settles it |
|---|---|
| what changed (guidance, margin, contract) and by how much | the company's filings, this one and the previous one |
| what analysts expected before the news | a dated, comparable pre-announcement consensus |
| how large a move options priced | pre-event option quotes with a named expiry and estimation method |
| how much the stock moved vs peers and its sector | Scout bars, daily sigmas, norms |
| why it moved | the event's timing vs the move, peers the same day; a report is a lead until its footprint is checked |

An opened 8-K verifies what the company disclosed. An expectations gap requires a credible expectation
comparison and price context. When consensus is missing or the benchmark is weak, keep the claim as a lead
unless another verified comparison supports it. An implied move is a magnitude comparison.

**Finish the deciding check on the first candidate before answering.** For the candidate ranked first, do the one
check most likely to change its verdict that can be done now with the tools at hand (e.g. from two releases: how
much of a full-year guidance raise is the quarter's beat vs the company's own prior guidance, and what that implies
for the rest of the year). Put its result in 机会假设与依据 and the `先查` line; leave in 下一步核查 only what could
not be settled now. Under the table one line: `先查 X：…`.

## 6. Record

Every table row goes into `journal/shadow.csv` through `analyst_record --run <run_id> shadow add` (SKILL.md Step 4)
with `origin` and `scout_signal_at_discovery`; a theme gets one row per member stock, all with `--theme
theme-<name>` (and the same `catalyst` `主题:<名称>`), never an extra row for the theme, so scoring counts it once.
An outside discovery also needs, frozen at `judged_at`: the hypothesis, the observation window, the benchmark
chosen in advance (sector ETF, else SPY) and the verification condition (`note`). Identify separately which
condition tests the business and which tests price behaviour or whether an order could fill (opportunity §4).

## 5. The 先查 lead is valued before it is ranked first (user's decision 2026-12-18)

The first-ranked stock gets a valuation pack in this run (`scout.jobs.valuation`, valuation.md) and two lines in
最值得先查的一项: `估值：` (history percentile, peers, scenario range, GAAP vs adjusted) and `时点：` (its move in
sigmas and Scout's test of the matching rule). An event lead is an 事件 verdict: it never says the company is a
good long-term holding. 值得深评 means "worth a full F", not "worth buying".

## 6. Not only events: the valuation and industry angles every time (user's request 2026-12-17)

The user's criticism: "你这些还是事件推动的结果". Event paths find what moved; they miss companies that are
mispriced without news. Every general E therefore also runs, as discovery paths of their own:

- **Valuation, top-down**: read the latest `implied_screen` from the top (inspect both 10y and 5y groups, unflagged first then robust gap within each group), at least
  the first 30 rows; for each, the stock's own-history percentile (a `scout.jobs.valuation` pack for anything
  kept) and why it is cheap. Drop rows whose gap comes from a growth base effect (P/E far above the market) or
  a one-off profit, and say so. Recorded as `外部：估值筛选（implied_screen）前 30 名 ｜ <date> ｜ 新线索 N 条`
  (analyst_check requires a valuation or industry line with 前 N).
- **Industry**: Scout's sector board (lagging / de-rated groups, `get_sectors`) and clusters in the screen (several
  companies of one industry cheap at once = an industry question, e.g. 2026-12-17: application software and
  IT services de-rated on AI fears). A cluster becomes one theme row; the industry judgment (is the
  de-rating permanent?) is the hypothesis, not any one company's event.
- **Strategy view** (`get_strategy_view`) only with each screen's test status; rejected or untested screens are
  named and not used.

A stock that fell or rose ≥ 30 % in a year is explained from a primary source before any verdict
(valuation.md §3). Cheapness is never a finding by itself: Scout's tests reject value + quality, large-cap factor
rankings and sector rotation as trading rules, so these angles choose what to research, and the shadow record
scores whether the research adds anything. The event and non-event leads compete for 先查 on evidence.

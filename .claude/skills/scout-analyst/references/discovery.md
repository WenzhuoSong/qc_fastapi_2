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

Hot news, top-gainer lists and stale targets alone are leads, not candidates.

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

## 4. Research verdict and plan status, separately

- **研究判断** (how much research time it deserves): `值得深评` / `线索` / after a full analysis
  (`references/opportunity.md`) `支持 / 保留 / 证据不足 / 不成立`. An outside discovery may rank first.
- **计划状态** depends on the signal state at the time of the query, not on where the name was found:

| Situation | 计划状态 |
|---|---|
| Found outside; Scout has an applicable signal | the rule, its zone and window (origin stays the outside source) |
| Found outside; checked, no applicable entry rule | `计划未覆盖` — no rule size |
| Found outside; signal board failed to load | `待确认（信号看板未读取）`; the shadow row's `scout_signal_at_discovery` is left empty, never `无` |
| Scout signal | the rule, its zone and window; fills and the user's actions as state |

A name that later triggers an existing rule goes through G at that time like any other signal; no new rule is
needed because it was first found outside.

## 5. Order and priority

No score. Order by evidence quality (primary source > Scout number > report), freshness (this session first), then
the value of the next check (could it change the verdict soon, before a dated event). Under the table one line:
`先查 X：…`. Trapped signals (`references/opportunity.md` step 0) stay listed with the event in 机会假设与依据.

## 6. Record

Every table row goes into `journal/shadow.csv` (SKILL.md Step 4) with `origin` and `scout_signal_at_discovery`.
An outside discovery also needs, frozen at `judged_at`: the hypothesis, the observation window, the benchmark
chosen in advance (sector ETF, else SPY) and the verification condition (`note`).

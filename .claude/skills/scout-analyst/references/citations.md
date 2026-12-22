# Citations and verification (user's decision 2026-12-22: 不要假设，不确定就去搜索核实)

Enforced by `analyst_check` (`scout/jobs/analyst_cite.py`, `analyst_verify.py`). Decision sections — A 开盘待办 /
要盯的价位, B 规则与订单状态, C 下个交易日待办 / 对持仓的影响, D 判断 / 对持仓 / 计划的影响, E 最值得先查的一项, F 判断与观察期限
/ 估值与市场预期, G 判定 / 检查表 / 仓位与止损 / 机会本身, H 执行 — block the answer when a number lacks a valid tag;
other sections get the same check as a warning.

## Four tags (one clause = up to the next 。；; or line end)

| Tag | Use | Checked |
|---|---|---|
| `[数据:<file>]` | a number from a JSON, CSV or Markdown data file under `journal/data/` (Scout packs, valuation pack, tool output) | the file exists and contains the number (rounding to the shown decimals; % may be a fraction in the file) |
| `[来源:S<n>]` | an outside fact registered with `analyst_source` | status verified and the quote contains the number |
| `[推算:<how> ← 数据:<file>, 来源:S<n>]` | a number you computed | use numeric + − × ÷ and parentheses, e.g. 622.73/662-1. Inputs must exist in the cited data except 0, 1 and 100. The displayed result is checked. Use tool output for complex calculations |
| `[假设:<value>，默认:<value>]` | an input you changed | its clause may carry no action (买入 / 卖出 / 触发 / 止盈 / 按方案 / 待执行) unless it says 需复核 |

A valuation pack made with `--scenario` (source 自定义) backs none of its scenario numbers: they are your inputs, so
they need `[假设:…，默认:…]`. Material numbers: decimals, %, $, or ≥ 3 digits. Dates, times, ids (F012, H-ULTA-1,
S3, Q3, FY27), form types (8-K 2.02) and the user's rule constants in a rule clause (20 % 回落止损) need no tag.

## Unsure → search, then register

Before writing anything you are not sure of (a report date, guidance, an index change, a macro number, a peer's
figure), search the primary source first (EDGAR, the company's IR page, CME, USDA, BLS, the Fed …), then:

```bash
.venv/bin/python -m scout.jobs.analyst_source add --run <run_id> --url "<page>" --quote "<a full sentence copied from the page>" --outlet "<name>" --published YYYY-MM-DD
```

The tool opens the page itself (EDGAR with its user agent). `verified` → cite `[来源:S<n>]`. `unreachable`
(paywall, block, PDF) → only 有报道称 outside decision sections, never behind a decision number: find a page that
opens (press release on IR, EDGAR exhibit 99.1). `mismatch` → copy the sentence exactly. Not found anywhere →
`待确认（已查 <where>，未找到）` — a 待确认 in a decision section must say what was searched.

## Independent verification (F and G, every time)

独立启动复核者是流程要求。工具只验证逐条记录、复核文件与笔记的一致性，无法认证操作者身份。
每条都须提供布尔值 ok 和非空 why，写清核对的文件字段或原文、单位及日期。不可自行签署独立复核。
没有独立复核者时标明未完成，已到期的执行提醒仍须先提示。

After the note passes everything else:
1. `.venv/bin/python -m scout.jobs.analyst_verify claims <F|G> <note> [--section HH:MM]` → numbered claims and the hash.
2. Start a fresh verifier with the Agent tool (`subagent_type: general-purpose`; no fork, it must not have your
   context), prompt:

   > You verify an analyst note, read-only. Note: `<path>` (section `<HH:MM>`). Claims: `<the numbered list>`.
   > For each claim open every cited file (`[数据:…]`) and source (`journal/sources.jsonl` → URL) yourself and check:
   > the number is there with the same meaning, unit, date and period; a 推算 is arithmetically right from its
   > inputs; an action does not rest on a 假设; a statement without a number is supported by what it cites. Do not
   > trust the analyst's wording. Write `journal/verify/<run_id>_results.json` as `[{"n": 1, "ok": true|false,
   > "why": "what you checked / what is wrong"}]`, one entry per claim, then run
   > `.venv/bin/python -m scout.jobs.analyst_verify record --run <run_id> <F|G> <note> --section <HH:MM> --results journal/verify/<run_id>_results.json --agent <your agent description>`
   > and report its output. Never edit the note.
3. Any ❌ → fix the note, then repeat 1–2 (an edit after verification voids it: the hash changes).
`record` re-fetches every cited source page itself; the checker accepts only a record of exactly this section.

Long SEC filings (10-K up to 30 MB) are read whole. A quote that is not word for word counts only when all its numbers and
90 % of its words stand in one stretch of the page.

## What this does not catch

A correct citation read the wrong way, and claims without numbers, are left to the verifier. A page that cannot be
fetched cannot support a decision, even when it is right.

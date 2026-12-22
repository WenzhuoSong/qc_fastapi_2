"""Check an analyst note against the scout-analyst skill before the answer goes to the user (analyst tool).

    .venv/bin/python -m scout.jobs.analyst_check E journal/2026-12-09-intraday.md
    .venv/bin/python -m scout.jobs.analyst_check F journal/2026-12-09-CHWY.md
    .venv/bin/python -m scout.jobs.analyst_check C journal/2026-12-09.md

    .venv/bin/python -m scout.jobs.analyst_check W journal/watch/INDEX.md      # the 07:40 watch update

Formats A-H as in `.claude/skills/scout-analyst/SKILL.md`, plus W (the watch update). One answer = one run = one
`## HH:MM（纽约）…` section; the last section is checked unless `--section` names another. Prints one line per
required step (✅ / ❌ with what is missing) and exits 1 when any step fails. Structural only: it checks that each
step is present and bound to this run, never whether the analysis is right.

A run starts with `analyst_recall`, which prints a run id and writes a pack; every write of the run goes through
`analyst_record --run <id>`, logged in `journal/record_log.jsonl`. Every format but B must cite the pack and its
run id; the pack must be unaltered (its hash and open ids equal the logged ones), cover the note's objects, and not
be cited by another run section; the 记忆复核 table reviews the open ids of this note's objects with a state legal
for the id's kind; the watch timelines, shadow rows (E, themes by `theme_key`) and falsifiers (C) must have been
written by this run. No database, no network; writes nothing.

`--hook` is the Claude Code Stop hook (`.claude/settings.json`): it reads the hook input on stdin, and when the
answer has a data-time line it requires `skill 核对：<格式> <笔记> … N/N 通过` lines and passing checks (exit 2
blocks the answer).
"""
from __future__ import annotations

import argparse
import hashlib
import csv
import json
import re
import sys
import tempfile
from dataclasses import dataclass
from pathlib import Path

from scout.jobs import analyst_record as rec

JOURNAL = Path("journal")

SECTIONS = {
    "A": ["开盘待办", "隔夜变化", "今日事件", "要盯的价位", "板块", "本周重要事件"],
    "B": ["自上次以来的变化", "规则与订单状态", "下一个关注点"],
    "C": ["下个交易日待办", "今天市场怎么走", "板块", "最可能的解释", "各方怎么看", "和之前的联系",
          "对持仓的影响", "本周重要事件", "明天验证什么"],
    "D": ["判断", "两项关键证据", "最有力的相反证据", "对持仓 / 计划的影响"],
    "E": ["范围", "候选表", "逐个分析", "最值得先查的一项"],
    "F": ["判断与观察期限", "关键驱动", "估值与市场预期", "最大反方证据", "什么会改变判断"],
    "G": ["判定", "检查表", "仓位与止损", "机会本身"],
    "H": ["执行", "本周市场", "板块", "证伪记录", "影子记录", "配置", "下周日历"],
    "W": [],
}
E_TABLE_COLUMNS = ["标的", "发现来源", "机会假设与依据", "研究判断", "计划状态", "下一步核查"]
E_ANGLES = ["市场", "新闻", "产业", "判断"]
DEEP = ["商业模式", "盈利质量", "价格隐含"]          # opportunity.md §3a
G_LINES = ["信号", "大盘过滤", "卫星仓", "单只上限", "风险档位", "冷却期", "财报", "你的券商持仓", "美元可用现金"]
G_EXECUTION = ("你的券商持仓", "美元可用现金")      # broker facts: never a reason for 数据不足 (SKILL.md G)
VERDICTS = ("值得深评", "不成立", "证据不足", "支持", "保留", "线索")
# G fields: 「计划仓位上限：N 股」 and 「系统止损价：$P」 (also 「止损 P 美元」), parsed as fields, prices as Decimal
STOP_LABEL = re.compile(r"(系统止损价|止损价|止损)(?!距离|线|规则|信号|位)\s*[：:]?\s*")
PRICE = re.compile(r"(?:US)?\$\s*(\d{1,3}(?:,\d{3})+(?:\.\d+)?|\d+(?:\.\d+)?)|(\d{1,3}(?:,\d{3})+(?:\.\d+)?|\d+(?:\.\d+)?)\s*美元")
CLAUSE_END = re.compile(r"[，。；;\n]|,(?!\d{3})")
OLD_STOP = ("上次", "此前", "之前", "原来", "原", "旧", "历史", "以前")
PENDING = re.compile(r"待确认|待定|待查|❔|\?|？")


def stop_price(text: str):
    """The plan's current stop price (Decimal), or None with the reason. Each clause labelled 止损 / 止损价 /
    系统止损价 (not one marked 上次 / 此前 / 原 …) must be exactly one positive price with its currency (thousands
    separators allowed); an explicit 止损价 line with anything pending fails; all current stops must agree."""
    from decimal import Decimal
    prices, bad = [], []
    for m in STOP_LABEL.finditer(text):
        if any(text[max(0, m.start() - len(w)): m.start()] == w for w in OLD_STOP):
            continue
        rest = text[m.end():]
        clause = CLAUSE_END.split(rest, maxsplit=1)[0].strip()
        line = rest.split("\n", 1)[0]
        pm = PRICE.fullmatch(clause)
        value = Decimal((pm.group(1) or pm.group(2)).replace(",", "")) if pm else None
        explicit = m.group(1) != "止损" or m.group(0).rstrip().endswith(("：", ":"))
        if value and value > 0 and not (explicit and PENDING.search(line)):
            prices.append(value)
        elif explicit or (value is not None):
            bad.append(f"{m.group(1)}：{line.strip()[:30] or '（空）'}")
    if bad:
        return None, "止损价不是一个确定的正价格：" + "；".join(bad)
    if not prices:
        return None, "没有「系统止损价：$价格」"
    if len(set(prices)) > 1:
        return None, f"止损价互相矛盾：{sorted(set(prices))}"
    return prices[0], ""


SHARE_LABEL = re.compile(r"(计划仓位上限|实际可下单股数)\s*[：:]?\s*")
SHARES = re.compile(r"(\d{1,3}(?:,\d{3})+|\d+)\s*股")


def plan_shares(text: str) -> tuple[int | None, str]:
    """「计划仓位上限：N 股」 as a field: every current label (not one marked 原 / 上次 / 此前 …) must be exactly one
    positive share count with no pending marker on its line, all equal; 「实际可下单股数」, when a number, must lie
    within it (it never stands in for the plan's cap)."""
    caps, bad, broker = [], [], []
    for m in SHARE_LABEL.finditer(text):
        if any(text[max(0, m.start() - len(w)): m.start()] == w for w in OLD_STOP):
            continue
        line = re.split(r"[。；;\n]", text[m.end():], maxsplit=1)[0]     # the field's sentence (「5 股，待确认」)
        clause = re.split(r"[，]|,(?!\d{3})", line, maxsplit=1)[0].strip()
        clause = re.sub(r"\s*[（(][^）)]*[）)]\s*$", "", clause)      # 「5 股（单只上限决定）」: the reason may follow
        n = SHARES.fullmatch(clause)
        value = int(n.group(1).replace(",", "")) if n else None
        if m.group(1) == "计划仓位上限":
            if value and value > 0 and not PENDING.search(line):
                caps.append(value)
            else:
                bad.append(line.strip()[:30] or "（空）")
        else:           # 实际可下单股数: exactly 「N 股」 (checked against the cap) or pending only (待确认（需现金 ≥ $X）)
            if value is not None and not PENDING.search(line):
                broker.append(value)
            elif not (value is None and PENDING.match(clause) and not re.search(r"\d\s*股", clause)):
                bad.append(f"实际可下单股数：{line.strip()[:30] or '（空）'}（只能写「N 股」或「待确认（…）」）")
    if bad:
        return None, "股数字段不是确定的股数：" + "；".join(bad)
    if not caps:
        return None, "没有「计划仓位上限：N 股」"
    if len(set(caps)) > 1:
        return None, f"计划仓位上限互相矛盾：{sorted(set(caps))}"
    over = [b for b in broker if b > caps[0]]
    if over:
        return None, f"实际可下单股数 {over[0]} 超过计划仓位上限 {caps[0]}"
    return caps[0], ""


F_SHORT = ["额外依据", "什么结果会削弱"]           # opportunity.md §4 lines
STATE_ONLY = ("状态没变", "状态未变")              # an analysed signal outside its zone: one line only
VALUATION_PATH = ("implied_screen", "隐含增速")    # the price-implied screen as an outside path


@dataclass
class Item:
    name: str
    ok: bool
    detail: str = ""
    excusable: bool = True       # memory, data time, sources and run binding: never excused by 未做
    warn: bool = False           # research-quality check: shown, never blocks (two tiers, user's plan 2026-12-21)


# Research-quality checks warn instead of blocking (user's plan 2026-12-21): execution (待执行, data time, G hard
# rules, plan status), records (memory, shadow, falsifiers) and sources still block.
RESEARCH = re.compile(r"^(估值|期限类型|专业复核|§3a|范围：价格隐含|范围：非事件|先查：关键核查|\S+：研究判断|"
                      r"\S+：市场 / 新闻 / 产业 / 判断|\S+：深评)")


def blocking(item: "Item") -> bool:
    return not item.ok and not item.warn


RUN_HEAD = re.compile(r"^## \d{1,2}:\d{2}", re.M)    # one answer = one `## HH:MM（纽约）…` section


def section(text: str, start: str | None) -> str:
    """The last run section `## HH:MM…` (or the one whose heading starts with `start`); the whole text if none."""
    heads = [m.start() for m in RUN_HEAD.finditer(text)]
    if not heads:
        if start:
            raise SystemExit(f"no section starting with {start!r}")
        return text
    if start:
        hit = [h for h in heads if text[h + 3:].startswith(start)]
        if not hit:
            raise SystemExit(f"no section starting with {start!r}")
        h = hit[-1]
    else:
        h = heads[-1]
    nxt = [x for x in heads if x > h]
    return text[h: nxt[0] if nxt else len(text)]


def label_pos(text: str, label: str) -> int:
    """Position of a section label: a heading, a bold label or a `label：` line start; -1 if absent."""
    pat = rf"^\s*(?:#+\s*|[-*]\s*)?(?:\*\*)?{re.escape(label)}(?:\*\*)?\s*(?:[：:（(]|$)"
    m = re.search(pat, text, re.M)
    return m.start() if m else -1


def block(text: str, label: str, labels: list[str]) -> str:
    """Text from `label` to the next of `labels` that follows it."""
    p = label_pos(text, label)
    if p < 0:
        return ""
    later = [q for q in (label_pos(text[p + 1:], x) for x in labels if x != label) if q >= 0]
    return text[p: p + 1 + min(later)] if later else text[p:]


def table_rows(text: str) -> tuple[list[str], list[list[str]]]:
    lines = [ln.strip() for ln in text.splitlines() if ln.strip().startswith("|")]
    if len(lines) < 2:
        return [], []
    cells = [[c.strip() for c in ln.strip("|").split("|")] for ln in lines]
    head, body = cells[0], [c for c in cells[2:] if any(c)]
    return head, body


def ticker_of(cell: str) -> str:
    """The row's key: a ticker or a `theme-<name>` at the start of the cell; "" when the cell starts otherwise."""
    m = re.match(r"[*\s]*(theme-[a-z0-9\-]+|[A-Z][A-Z0-9.\-/]{0,15})(?=[\s*（(：:|]|$)", cell)
    return m.group(1) if m else ""


def verdict_label(cell: str) -> str:
    """The row's formal research label: the last label in the cell not negated (「不支持」 is not 支持)."""
    found = re.findall(r"(?<![不未无非])(" + "|".join(VERDICTS) + ")", cell)
    return found[-1] if found else ""


TICKER = r"[A-Z][A-Z0-9.]{0,5}(?:-[A-Z])?"


def member_list(text: str) -> list[str]:
    """Tickers of a member list: each piece (split at 、，,；;：:/ and spaces before a CJK word) counts only when it
    starts with a ticker (「政府 IT 服务」 is a name, not IT; BRK-B is one ticker)."""
    out = []
    for piece in re.split(r"[、，,；;：:/]", text):
        m = re.match(rf"\s*\**({TICKER})(?![A-Za-z0-9.\-])", piece)
        if m and m.group(1) not in out:
            out.append(m.group(1))
    return out


def theme_members(theme: str, cell: str = "") -> list[str]:
    """Members of a theme: the watch file's 「- 成员：」 line (the structured list), else the table cell's
    parentheses."""
    path = JOURNAL / "watch" / f"{theme}.md"
    text = path.read_text(encoding="utf-8") if path.exists() else ""
    m = re.search(r"^-\s*成员：(.+)$", text, re.M)
    if m:
        return member_list(m.group(1))
    m = re.search(r"[（(]([^）)]+)[）)]", cell)
    return member_list(m.group(1)) if m else []


def shadow_rows(run: str | None = None, day: str | None = None) -> list[dict]:
    path = JOURNAL / "shadow.csv"
    if not path.exists():
        return []
    with path.open(encoding="utf-8") as f:
        return [r for r in csv.DictReader(f)
                if (run is None or (r.get("run_id") or "") == run) and (day is None or r.get("date") == day)]


def common(text: str) -> list[Item]:
    return [Item("数据时间行", bool(re.search(r"数据时间：(纽约 \d{1,2}:\d{2} / 新加坡 \d{1,2}:\d{2}|休市)", text)),
                 "需要「数据时间：纽约 HH:MM / 新加坡 HH:MM（…）」或「数据时间：休市…」", excusable=False)]


def sections(text: str, fmt: str) -> list[Item]:
    out, last = [], -1
    for s in SECTIONS[fmt]:
        p = label_pos(text, s)
        out.append(Item(f"段落「{s}」", p >= 0, "缺少" if p < 0 else ("顺序不对" if p < last else "")))
        if p >= 0 and p < last:
            out[-1].ok = False
        last = max(last, p)
    return out


def check_e(text: str, day: str, run: str = "") -> list[Item]:
    out = []
    scope = block(text, "范围", SECTIONS["E"])
    outside = [ln for ln in scope.splitlines() if "外部" in ln]
    out.append(Item("范围：Scout 路径", "Scout" in scope, "范围里没有写 Scout 部分"))
    out.append(Item("范围：至少一条外部路径（来源｜时段｜新线索 N 条）",
                    any("｜" in ln and re.search(r"新线索\s*\d+", ln) for ln in outside),
                    "外部路径要写成「外部：来源 ｜ 时段 ｜ 新线索 N 条」"))
    out.append(Item("范围：价格隐含增速筛选作为一条路径", any(k in scope for k in VALUATION_PATH),
                    "没有用 implied_screen（或写明为什么不用）"))
    out.append(Item("范围：每日候选一行", "每日候选" in scope, "缺每日候选（只当背景）一行"))
    # user's request 2026-12-17: discovery is not only events; the valuation (or industry) angle is read top-down
    # as a discovery path, saying how many of its top rows were looked at, not only used to check event names
    out.append(Item("范围：非事件角度（估值 / 行业）作为发现路径，写明看了前几名",
                    any("｜" in ln and re.search(r"新线索\s*\d+", ln) and re.search(r"前\s*\d+", ln)
                        and any(k in ln for k in (*VALUATION_PATH, "估值", "行业")) for ln in outside),
                    "要有一行「外部：估值筛选 / 行业 … 前 N 名 ｜ 时段 ｜ 新线索 N 条」（discovery.md §1）"))

    head, rows = table_rows(block(text, "候选表", SECTIONS["E"]))
    missing_cols = [c for c in E_TABLE_COLUMNS if c not in head]
    no_rows = "候选表：无" in text or "候选表：无。" in text
    out.append(Item("候选表：固定列", no_rows or not missing_cols, f"缺列：{'、'.join(missing_cols)}"))
    if no_rows:
        return out
    bad = [r[0] for r in rows if r and not ticker_of(r[0])]
    out.append(Item("候选表：标的以代码或 theme- 开头", not bad,
                    f"改成「代码 …」或「theme-<主题>（…）」：{'、'.join(bad)}"))
    tickers = [ticker_of(r[0]) for r in rows if r and ticker_of(r[0])]
    out.append(Item("候选表：至少一行", bool(tickers), "表里没有候选"))
    idx = {c: head.index(c) for c in E_TABLE_COLUMNS if c in head}
    for r, t in zip(rows, tickers):
        if "计划状态" in idx:
            cell = r[idx["计划状态"]] if idx["计划状态"] < len(r) else ""
            out.append(Item(f"{t}：计划状态", bool(cell.strip()), "计划状态为空"))
        if "研究判断" in idx:
            cell = r[idx["研究判断"]] if idx["研究判断"] < len(r) else ""
            label_only = cell.strip() in VERDICTS
            out.append(Item(f"{t}：研究判断不是只有标签", bool(cell.strip()) and not label_only,
                            "研究判断要写一句判断加标签"))
            out.append(Item(f"{t}：研究判断有正式标签", bool(verdict_label(cell)),
                            f"结尾写一个标签：{' / '.join(VERDICTS)}"))

    analysis = block(text, "逐个分析", SECTIONS["E"])
    shadow = shadow_rows(run=run) if run else []
    deep = {r["ticker"] for r in shadow if r.get("depth") == "深评"} | \
           {r.get("theme_key") for r in shadow if r.get("depth") == "深评" and r.get("theme_key")}
    for i, t in enumerate(tickers):
        m = re.search(rf"^.*\b{re.escape(t)}\b.*$", analysis, re.M)
        if not m:
            out.append(Item(f"{t}：逐个分析块", False, "逐个分析里没有这只"))
            continue
        others = [re.search(rf"^.*\b{re.escape(o)}\b.*$", analysis[m.end():], re.M) for o in tickers if o != t]
        ends = [m.end() + x.start() for x in others if x]
        body = analysis[m.start(): min(ends) if ends else len(analysis)]
        if any(s in body for s in STATE_ONLY):
            out.append(Item(f"{t}：只写状态变化（已分析过的信号）", True))
            continue
        miss = [a for a in E_ANGLES if a not in body]
        out.append(Item(f"{t}：市场 / 新闻 / 产业 / 判断", not miss, f"缺：{'、'.join(miss)}"))
        if t in deep:
            miss = [a for a in DEEP if a not in body]
            out.append(Item(f"{t}：深评做了 §3a（商业模式、盈利质量、价格隐含）", not miss, f"缺：{'、'.join(miss)}"))
    ranked = tickers[0] if tickers else ""
    first = block(text, "最值得先查的一项", SECTIONS["E"])
    out.append(Item(f"先查：排第一的 {ranked or '（表里没有候选）'}",
                    bool(ranked) and bool(re.search(rf"先查\s*{re.escape(ranked)}", first)),
                    "要写「先查 X：…」，X 是表里第一行"))
    out.append(Item("先查：关键核查已做（市场看法 / 额外依据 / 什么结果会削弱它）",
                    all(k in first for k in ("市场看法", "额外依据", "什么结果会削弱")),
                    "三行：市场看法 / 额外依据 / 什么结果会削弱它"))
    names = {r["ticker"] for r in shadow}
    for r_, t in zip(rows, tickers):
        if t.startswith("theme-"):
            want = theme_members(t, r_[0])
            got = {r["ticker"] for r in shadow if r.get("theme_key") == t}
            lost = sorted(set(want) - got)
            ok = bool(got) and not lost
            why = (f"本次 run 缺 theme_key={t} 的成员 shadow 行：{'、'.join(lost) or '全部'}"
                   f"（每个成员一行：analyst_record shadow add --ticker X --theme {t}）")
        else:
            ok = any(t in n.split("/") for n in names)
            why = f"本次 run 没有 {t} 的 shadow 行（analyst_record shadow add --ticker {t}）"
        out.append(Item(f"{t}：shadow.csv 有本次的记录", ok, why))
    return out


def check_f(text: str, day: str) -> list[Item]:
    miss = [a for a in DEEP if a not in text]
    out = [Item("§3a：商业模式、盈利质量、价格隐含预期", not miss, f"缺：{'、'.join(miss)}")]
    horizon = block(text, "判断与观察期限", SECTIONS["F"])
    out.append(Item("观察期限写了日期或时长",
                    bool(re.search(r"(至|到)\s*\d{4}-\d{2}-\d{2}|\d+\s*个交易日|下次财报[^\n]*\d{4}-\d{2}", horizon)),
                    "「判断与观察期限」里要有截止日期（至 YYYY-MM-DD）或交易日数"))
    out.append(Item("什么会改变判断：有阈值或日期", bool(re.search(r"什么会改变判断[^\n]*\d", text)) or
                    bool(re.search(r"\d", block(text, "什么会改变判断", SECTIONS["F"]))),
                    "要写指标、方向或阈值、观察日"))
    return out


def execution_mode(text):
    return re.findall(r"^交易类型[：:]\s*(核心买入|核心卖出|卫星卖出)\s*$", block(text, "判定", SECTIONS["G"]), re.M)


def execution_checks(text, mode, verdict):
    core = mode.startswith("核心")
    buy = mode.endswith("买入")
    keys = (["大盘过滤", "月末收盘", "核心目标"] if core else ["退出规则", "收盘触发"]) + [
        "执行时点", "券商持仓", "未成交订单", "成交状态"]
    if buy:
        keys.append("美元可用现金")
    check = block(text, "检查表", SECTIONS["G"])
    size = block(text, "仓位与止损", SECTIONS["G"])
    out = []
    for key in keys:
        matches = [ln for ln in check.splitlines() if key in ln and re.search("[✅❌⚠️❔]", ln)]
        ok = len(matches) == 1 and sum(x in matches[0] for x in keys) == 1
        if verdict == "符合计划" and key in keys[:keys.index("券商持仓")]:
            ok = ok and "✅" in matches[0] and not re.search("待确认|未知|❔|❌", matches[0])
        out.append(Item(f"执行核对：{key}", ok, "单独一行，标明核实状态与时间", excusable=False))
    out.append(Item("执行核对：判定与标记一致", ("❌" in check) == (verdict == "不符合计划"), "检查硬规则", False))
    if core:
        out.append(Item("核心仓无个股止损", "不设回落止损" in size and not re.search(r"止损价[：:]\s*\$?\d", size),
                        "写「不设回落止损」", False))
    if verdict == "符合计划":
        ok = plan_shares(size)[0] is not None if buy else bool(re.search(r"剩余股数[：:]\s*[\d,.]+\s*股", size))
        out.append(Item("执行核对：数量", ok, "买入写计划仓位上限，卖出核对剩余股数", False))
    else:
        out.append(Item("未通过不报新增仓位", "计划仓位上限" not in size, "不推算买入股数", False))
    return out


def check_g(text: str, day: str) -> list[Item]:
    out = []
    verdict = block(text, "判定", SECTIONS["G"])
    v = next((x for x in ("不符合计划", "数据不足，暂无法判定", "计划未覆盖", "符合计划") if x in verdict), None)
    out.append(Item("判定是四种之一", v is not None, "符合计划 / 不符合计划 / 计划未覆盖 / 数据不足，暂无法判定"))
    modes = execution_mode(text)
    if modes:
        return out + execution_checks(text, modes[0], v)
    checks = block(text, "检查表", SECTIONS["G"])
    lines = checks.splitlines()
    own = {x: next((i for i, ln in enumerate(lines) if x in ln and sum(y in ln for y in G_LINES) == 1), -1)
           for x in G_LINES}
    pos = [checks.find(x) for x in G_LINES]
    miss = [x for x in G_LINES if own[x] < 0]
    out.append(Item("检查表：九行齐全（每项单独一行）", not miss, f"缺或没有单独成行：{'、'.join(miss)}"))
    unmarked = [x for x in G_LINES if own[x] >= 0 and not re.search(r"[✅❌⚠️❔]", lines[own[x]])]
    out.append(Item("检查表：每行有标记（✅ / ❌ / ⚠️ / ❔）", not unmarked, f"没有标记：{'、'.join(unmarked)}"))
    found = [p for p in pos if p >= 0]
    out.append(Item("检查表：顺序", found == sorted(found), "顺序：信号 / 买入区 → 大盘过滤 → … → 美元可用现金"))
    if v and v != "不符合计划":
        out.append(Item("只有「不符合计划」才有 ❌", "❌" not in checks, "判定不是不符合计划，检查表却有 ❌"))
    if v == "不符合计划":
        out.append(Item("不符合计划至少有一个 ❌", "❌" in checks, "判定不符合计划，检查表却没有 ❌"))
    if v == "符合计划":
        plan_lines = [lines[own[x]] for x in G_LINES if own[x] >= 0 and x not in G_EXECUTION]
        pending = [ln.strip()[:20] for ln in plan_lines if re.search(r"❔|待确认", ln)]
        out.append(Item("符合计划时计划参数没有待确认项", not pending,
                        f"计划参数待确认时判定应为「数据不足，暂无法判定」：{'、'.join(pending)}"
                        "（券商持仓和美元现金待确认不影响判定，写在「实际可下单股数」）"))
    size = block(text, "仓位与止损", SECTIONS["G"])
    if v == "符合计划":
        body = re.sub(r"^\s*(?:#+\s*|\*\*)?仓位与止损(?:\*\*)?\s*[：:]?", "", size, count=1)
        shares, why_n = plan_shares(body)
        stop, why = stop_price(body)
        out.append(Item("符合计划的仓位写了股数", shares is not None, why_n + "（计划仓位上限：N 股；实际可下单股数不能代替）"))
        out.append(Item("符合计划的止损写了价格", stop is not None,
                        why + "（单独写「系统止损价：$80.00」；距离、百分比、现金金额、待确认都不算）"))
    if v == "计划未覆盖":
        out.append(Item("计划未覆盖的仓位写法", "本次买入无对应规则仓位" in size, "要写「本次买入无对应规则仓位」"))
    elif v == "不符合计划":
        out.append(Item("不符合计划的仓位写法", "计划不允许本次买入，无计划仓位" in size, "要写「计划不允许本次买入，无计划仓位」"))
    elif v and v.startswith("数据不足"):
        out.append(Item("数据不足的仓位写法", "判定前不给仓位" in size, "要写「判定前不给仓位」"))
    own = block(text, "机会本身", SECTIONS["G"])
    out.append(Item("机会本身：判断、额外依据、窗口内事件", all(k in own for k in ("额外依据", "窗口内事件")),
                    "短式：判断 — 主要理由；额外依据：有/无；窗口内事件：MM-DD / 无"))
    return out


def check_c(text: str, day: str, run: str = "") -> list[Item]:
    new = [e["id"] for e in rec.events(run) if e.get("op") == "falsifier.add"] if run else []
    out = [Item("本次写了证伪命题（analyst_record falsifier add）", bool(new),
                "本次 run 没有新写的证伪项（analyst_record --run <run_id> falsifier add …）")]
    if new:
        verify = block(text, "明天验证什么", SECTIONS["C"])
        absent = [i for i in new if not re.search(rf"\b{i}\b", verify)]
        out.append(Item("「明天验证什么」引用了本次写的每个证伪编号", not absent, f"没有引用：{'、'.join(absent)}"))
    return out


def check_b(text: str, day: str, run: str = "") -> list[Item]:
    return []


MEMORY_LINE = re.compile(r"^\s*[-*]?\s*(?:\*\*)?记忆(?:\*\*)?\s*[：:](.*)$", re.M)
RECALL_PATH = re.compile(r"journal/data/recall_(\d{4}-\d{2}-\d{2})_[^\s）)，,`；;]+\.md")
RUN_ID = re.compile(r"run_id\s*[：:]\s*`?(\d{8}-\d{6}-[0-9a-f]{4})")
RECALL_MAX_DAYS = 4         # a close note for Friday's session is written on Saturday / Sunday morning


def note_keys(fmt: str, note: Path, text: str) -> list[str]:
    """The recall keys a note must cover: `market` for market formats, the stock for F / G, every table row for E."""
    if fmt in "ACDH":
        return ["market"]
    if fmt in "FG":
        m = re.match(r"\d{4}-\d{2}-\d{2}-(theme-[a-z0-9\-]+?|[A-Z0-9][A-Z0-9.]*(?:-[A-Z])?)(?:-[a-z][a-z\-]*)?\.md$",
                     note.name)
        return [m.group(1)] if m else []
    if fmt == "E":
        _, rows = table_rows(block(text, "候选表", SECTIONS["E"]))
        return [ticker_of(r[0]) for r in rows if r and ticker_of(r[0])]
    return []


REVIEW_STATES = ("成立", "获得支持", "与观察一致", "削弱", "出现反证", "被证伪", "无关", "过期", "进展", "未到期",
                 "证据不足", "无法区分", "属实", "不属实")
REVIEW_ANY = {"无关", "未到期", "进展", "证据不足"}       # allowed for every id: no verdict yet
REVIEW_COLUMNS = ["编号", "本次状态", "新证据", "对原判断的影响"]
EMPTY_CELL = {"", "-", "—", "–", "无", "/", "n/a", "N/A"}
OPENS_FILE = ("值得深评", "支持")         # research verdicts that open a watch file


def falsifier_kinds() -> dict[str, str | None]:
    path = JOURNAL / "falsifiers.md"
    out = {}
    for ln in (path.read_text(encoding="utf-8").splitlines() if path.exists() else []):
        cells = [c.strip() for c in ln.strip().strip("|").split("|")]
        if ln.startswith("|") and cells and re.fullmatch(r"F\d{3,}", cells[0]) and len(cells) > 2:
            out[cells[0]] = rec.kind_of(cells[2])
    return out


def review_allowed(i: str, kinds: dict) -> set[str]:
    kind = kinds.get(i) if i.startswith("F") else None
    if kind:
        return (rec.STATES[kind] - rec.INTERIM) | REVIEW_ANY
    return set(REVIEW_STATES)


def pack_header(text: str) -> dict[str, str]:
    head = text.split("\n---\n", 1)[0]
    return {m.group(1): m.group(2).strip() for m in re.finditer(r"^([a-z_0-9]+):\s*(.*)$", head, re.M)}


def ids_of(v: str) -> list[str]:
    return [x for x in re.split(r"[,\s]+", v or "") if x and x != "无"]


def citing_sections(run: str, note: Path, this: str) -> list[str]:
    """Other run sections (any journal note) that cite `run`; `this` is the checked section's text."""
    out = []
    for f in sorted(JOURNAL.glob("*.md")):
        text = f.read_text(encoding="utf-8")
        if run not in text:
            continue
        heads = [m.start() for m in RUN_HEAD.finditer(text)] or [0]
        for a, b in zip(heads, heads[1:] + [len(text)]):
            sec = text[a:b]
            if run in sec and not (f.resolve() == note.resolve() and sec.strip() == this.strip()):
                out.append(f"{f.name} {sec.splitlines()[0][:20] if sec else ''}")
    return out


def memory(fmt: str, note: Path, text: str, day: str) -> tuple[list[Item], str]:
    """The run binding: 「记忆：」 line with a recall pack and `run_id：` of this run; pack unaltered and logged; keys
    covered; not cited by another section; the 记忆复核 table for this note's open ids; the run's own writes."""
    from datetime import date as _d
    m = MEMORY_LINE.search(text)
    if not m:
        return [Item("记忆：引用回忆包", False,
                     "缺「记忆：journal/data/recall_….md；run_id：…；和以前比的变化」一行（先运行 scout.jobs.analyst_recall）")], ""
    packs = [(JOURNAL / "data" / Path(p.group(0)).name, p.group(1)) for p in RECALL_PATH.finditer(m.group(1))]
    out = [Item("记忆：引用回忆包", bool(packs), "「记忆：」行里没有 journal/data/recall_….md 路径")]
    if not packs:
        return out, ""
    missing = [str(p) for p, _ in packs if not p.exists()]
    out.append(Item("记忆：回忆包存在", not missing, f"不存在：{'、'.join(missing)}"))
    if day:
        late = [str(p) for p, d in packs if not 0 <= (_d.fromisoformat(d) - _d.fromisoformat(day)).days <= RECALL_MAX_DAYS]
        out.append(Item("记忆：回忆包是这次生成的", not late, f"日期不在笔记日期后 {RECALL_MAX_DAYS} 天内：{'、'.join(late)}"))
    rest = RUN_ID.sub("", RECALL_PATH.sub("", m.group(1)))
    out.append(Item("记忆：写了和以前比的变化", len(re.sub(r"[\s；;，,、。]", "", rest)) >= 8, "路径之后要写和以前比有什么变化"))

    logged = {e["run_id"]: e for e in rec.events() if e.get("op") == "recall"}
    keys, by_key, all_ids, runs, bad = set(), {}, [], [], []
    for p, _ in packs:
        if not p.exists():
            continue
        body = p.read_text(encoding="utf-8")
        h = pack_header(body)
        if not all(k in h for k in ("run_id", "keys", "open_ids", "open_ids_by_key", "sha256")):
            bad.append(f"{p.name}：头部缺 run_id / keys / open_ids / open_ids_by_key / sha256")
            continue
        e = logged.get(h["run_id"])
        from scout.jobs.analyst_recall import body_hash
        if body_hash(body) != h["sha256"]:
            bad.append(f"{p.name}：正文和 sha256 不符（回忆包被改过）")
        elif not e or Path(e.get("path", "")).name != p.name or e.get("header") != h:
            bad.append(f"{p.name}：头部（keys / open_ids / open_ids_by_key / mode / cutoff …）和 record_log 里 "
                       f"run {h['run_id']} 的登记不符")
        if h.get("mode") != "live":
            bad.append(f"{p.name}：是回放包（--cutoff），不能作为实时分析的回忆")
        runs.append(h["run_id"])
        keys |= {x.strip() for x in h["keys"].split(",") if x.strip()}
        for part in h["open_ids_by_key"].split(";"):
            k, _, v = part.partition("=")
            by_key.setdefault(k.strip(), []).extend(ids_of(v))
        all_ids += ids_of(h["open_ids"])
    out.append(Item("记忆：回忆包未被改动且有记录", not bad, "；".join(bad)))
    cited = RUN_ID.findall(text)
    out.append(Item("记忆：笔记写了本次 run_id", bool(runs) and all(r in cited for r in runs),
                    f"笔记里要写「run_id：{'、'.join(runs) or '…'}」"))
    need_keys = note_keys(fmt, note, text)
    need = [k for k in need_keys if k not in keys]
    out.append(Item("记忆：回忆包覆盖本笔记的对象", not need, f"回忆包没有：{'、'.join(need)}"))
    reused = [c for r in runs for c in citing_sections(r, note, text)
              if fmt not in "FG" or Path(c.split()[0]).name == note.name]
    out.append(Item("记忆：回忆包只属于这一次分析", not reused,
                    f"run 已被其他一节引用：{'、'.join(reused[:3])}（每次回答重新运行 analyst_recall）"))

    ids = [i for k in need_keys for i in by_key.get(k, [])] if fmt in "EFG" else all_ids
    ids = list(dict.fromkeys(ids))
    if ids:
        head, rows = table_rows(block(text, "记忆复核", SECTIONS[fmt] + ["记忆复核", "来源"]))
        cols = [c for c in REVIEW_COLUMNS if c not in head]
        out.append(Item("记忆复核：表格列（编号 / 本次状态 / 新证据 / 对原判断的影响）", not cols,
                        f"缺「记忆复核」表或列：{'、'.join(cols)}"))
        if not cols:
            ix = {c: head.index(c) for c in REVIEW_COLUMNS}
            got = {}
            for r in rows:
                r = r + [""] * (len(head) - len(r))
                got.setdefault(r[ix["编号"]].strip("* "), r)
            absent = [i for i in ids if i not in got]
            out.append(Item("记忆复核：开着的编号逐条复核", not absent, f"表里没有：{'、'.join(absent)}"))
            kinds = falsifier_kinds()
            badst = [f"{i}（{got[i][ix['本次状态']].strip('* ')}）" for i in ids
                     if i in got and got[i][ix["本次状态"]].strip("* ") not in review_allowed(i, kinds)]
            out.append(Item("记忆复核：状态合法（按证伪项类型）", not badst,
                            f"{'、'.join(badst)}：解释类不能写成立（获得支持 / 与观察一致 / 出现反证 / 无法区分），"
                            "预期类用 成立 / 被证伪 / 过期，事实类用 属实 / 不属实；未结论用 无关 / 未到期 / 进展 / 证据不足"))
            empty = [i for i in ids if i in got and (got[i][ix["新证据"]].strip() in EMPTY_CELL
                                                    or got[i][ix["对原判断的影响"]].strip() in EMPTY_CELL)]
            out.append(Item("记忆复核：每条有新证据和影响", not empty,
                            f"新证据或影响为空：{'、'.join(empty)}（没有新证据就写「本次没有新证据：查了 …」）"))

    run = runs[0] if runs else ""
    if fmt in "EFG":
        wrote = {e.get("key") for r in runs for e in rec.events(r) if e.get("op") in ("timeline", "watch.new")}
        stale = [k for k in need_keys if (JOURNAL / "watch" / f"{k}.md").exists() and k not in wrote]
        out.append(Item("档案：本次对象的观察档案由本次追加了时间线", not stale,
                        f"本次 run 没有写时间线：{'、'.join(stale)}（analyst_record --run {run or '<run_id>'} timeline）"))
    if fmt == "E":
        head, rows = table_rows(block(text, "候选表", SECTIONS["E"]))
        if "研究判断" in head:
            j = head.index("研究判断")
            new = [ticker_of(r[0]) for r in rows if r and ticker_of(r[0]) and j < len(r)
                   and verdict_label(r[j]) in OPENS_FILE
                   and not (JOURNAL / "watch" / f"{ticker_of(r[0])}.md").exists()]
            out.append(Item("档案：值得深评 / 支持的标的已建档", not new,
                            f"没有观察档案：{'、'.join(new)}（analyst_record watch new）"))
    for it in out:
        it.excusable = False
    return out, run


def w_run(day: str) -> str:
    """The watch update run a W check is about: the latest run that froze a list for review date `day` and is not
    closed yet; else the latest such run (already closed)."""
    closed = {e["run_id"] for e in rec.events() if e.get("op") == "run.close"}
    plans = [e for e in rec.events() if e.get("op") == "watch.plan" and e.get("review") == day]
    open_ = [e for e in plans if e["run_id"] not in closed]
    return (open_ or plans or [{}])[-1].get("run_id", "")


def check_w(note: Path, day: str) -> list[Item]:
    run = w_run(day)
    if not run:
        return [Item(f"本次运行冻结了新加坡 {day} 的待检查名单（analyst_record index plan）", False,
                     "先 analyst_record due --review <新加坡日期>，analyst_recall 这些文件，再 index plan", excusable=False)]
    return check_w_run(run, day)


def check_w_run(run: str, day: str) -> list[Item]:
    """The watch update of `run`: it froze a list for `day` once, its recall pack is intact and covers the list,
    every listed file got a timeline line from this run dated the frozen session (and the line is in the file), and
    the list was frozen before any INDEX edit of the run. All items are not excusable."""
    evs = rec.events()
    mine = [(i, e) for i, e in enumerate(evs) if e.get("run_id") == run]
    plans = [(i, e) for i, e in mine if e.get("op") == "watch.plan"]
    out = [Item(f"run {run} 冻结了新加坡 {day} 的名单（一次）", len(plans) == 1 and plans[0][1].get("review") == day,
                f"run {run} 的 index plan：{[e.get('review') for _, e in plans] or '无'}")]
    if not out[0].ok:
        return [_nx(i) for i in out]
    pi, plan = plans[0]
    keys, session = plan.get("keys", []), plan.get("session", "")
    recall = [e for _, e in mine if e.get("op") == "recall"]
    problem = ""
    if not recall:
        problem = "没有 recall"
    else:
        from scout.jobs.analyst_recall import body_hash
        r = recall[-1]
        path = JOURNAL / "data" / Path(r.get("path", "")).name
        body = path.read_text(encoding="utf-8") if path.exists() and r.get("path") else ""
        if not body:
            problem = f"回忆包不存在：{r.get('path')}"
        elif body_hash(body) != r.get("sha256") or (r.get("header") and pack_header(body) != r["header"]):
            problem = f"回忆包被改过：{path.name}"
        elif not set(keys) <= set(r.get("keys", [])):
            problem = f"回忆包缺：{'、'.join(sorted(set(keys) - set(r.get('keys', []))))}"
    out.append(Item("回忆包存在、未改动且覆盖名单", not problem, problem))
    session_runs = {run, *plan.get("inherited", [])}
    wrote = {}
    for e in evs:
        if e.get("op") == "timeline" and e.get("session") == session and e.get("run_id") in session_runs:
            path = JOURNAL / "watch" / f"{e.get('key')}.md"
            if path.exists() and e.get("line", "") in timeline_lines(path.read_text(encoding="utf-8")):
                wrote[e["key"]] = True
    held = [k for k in keys if re.search(rf"^\|\s*\[{re.escape(k)}\][^\n]*\|\s*持仓\s*\|", plan_index(), re.M)]
    out.append(Item("持仓：每个都有本次时间线", all(k in wrote for k in held),
                    f"缺 {session} 的时间线：{'、'.join(k for k in held if k not in wrote)}"))
    lost = [k for k in keys if k not in wrote]
    out.append(Item("名单上的每个文件都有本次时间线（日期 = 冻结的交易日）", not lost,
                    f"缺 {session} 的时间线：{'、'.join(lost)}（run {run}；没有变化也写一行：查了什么、没有发现什么；"
                    "只算「事件时间线」一节里的行）"))
    early = [e.get("op") for i, e in mine if i < pi and e.get("op") in ("index.set", "index.stamp")]
    out.append(Item("名单冻结在本次改 INDEX 之前", not early, "index plan 要在任何 index 改动之前运行"))
    return [_nx(i) for i in out]


def timeline_lines(text: str) -> list[str]:
    m = re.search(r"^## 事件时间线[^\n]*\n(.*?)(?=^## |\Z)", text, re.M | re.S)
    return m.group(1).splitlines() if m else []


def _nx(item: Item) -> Item:
    item.excusable = False
    return item


def plan_index() -> str:
    idx = JOURNAL / "watch" / "INDEX.md"
    return idx.read_text(encoding="utf-8") if idx.exists() else ""


REVIEW_ITEMS = ("估值三角", "期限一致", "时点证据", "最强反方", "口径一致")
REVIEW_LABEL = "专业复核"


def quality_key(fmt: str, note: Path, text: str) -> str:
    """The stock whose verdict needs a valuation pack: F / G the note's stock; E the 先查 lead (a theme: none)."""
    if fmt in "FG":
        keys = note_keys(fmt, note, text)
        return keys[0] if keys and not keys[0].startswith("theme-") else ""
    m = re.search(r"先查\s*([A-Z][A-Z0-9.\-]{0,9})(?=[\s：:（(，,]|$)", block(text, "最值得先查的一项", SECTIONS["E"]))
    return m.group(1) if m else ""


def check_quality(fmt: str, note: Path, text: str, run: str) -> list[Item]:
    """Analysis quality (user's decision 2026-12-18): a stock verdict (F, G's 机会本身, E's 先查 lead) rests on a
    valuation pack made by `scout.jobs.valuation --run <run>` in this run and cited by path; F states its horizon
    type and covers the three valuation angles; G / E give 估值 and 时点 lines; every F / G / E note ends with a
    专业复核 list (the five professional checks, each ✅ or ⚠️ with a reason). Structural: the content of the
    valuation is the analyst's, its numbers are the tool's."""
    out = []
    key = quality_key(fmt, note, text)
    if fmt == "G":
        from scout.levels import is_core
        modes = execution_mode(text)
        if modes or is_core(key):
            valid = len(modes) == 1 and bool(key) and is_core(key) == modes[0].startswith("核心")
            return [Item("交易类型匹配标的", valid, "在判定段写明核心买入、核心卖出或卫星卖出", False),
                    Item("执行依据", "规则依据" in block(text, "机会本身", SECTIONS["G"]),
                         "机会本身写规则依据及执行风险", False)]
    if fmt == "E" and not key:
        return out                          # no stock lead (候选表：无, or a theme): nothing to value
    if key:
        packs = [e for e in rec.events(run or "-") if e.get("op") == "valuation" and e.get("ticker") == key]
        cited = [e for e in packs if Path(e.get("path", "")).name in text]
        ok, why = False, f"本次 run 没有 {key} 的估值包：.venv/bin/python -m scout.jobs.valuation {key} --peers A,B,C --run {run or '<run_id>'}"
        if packs and not cited:
            why = f"笔记没有引用本次的估值包（{Path(packs[-1]['path']).name}）"
        for e in cited:
            path = JOURNAL / "data" / Path(e["path"]).name
            if not path.exists():
                why = f"估值包不存在：{path}"
            elif hashlib.sha256(path.read_text(encoding="utf-8").encode("utf-8")).hexdigest()[:16] != e.get("sha256"):
                why = f"估值包被改过：{path.name}"
            else:
                ok = True
        out.append(Item(f"估值：{key} 的估值包由本次 run 生成并被引用", ok, why))
    if fmt == "F":
        val = block(text, "估值与市场预期", SECTIONS["F"])
        miss = [a for a in ("历史区间", "同行", "情景") if a not in val]
        out.append(Item("估值三角：历史区间、同行、情景", not miss, f"「估值与市场预期」缺：{'、'.join(miss)}"))
        horizon = block(text, "判断与观察期限", SECTIONS["F"])
        out.append(Item("期限类型（长期 / 事件）", bool(re.search(r"期限类型[：:]\s*(长期|事件)", horizon)),
                        "「判断与观察期限」写「期限类型：长期（1–3 年）」或「期限类型：事件（≤ 60 个交易日）」"))
    elif key:
        part = block(text, "机会本身", SECTIONS["G"]) if fmt == "G" else block(text, "最值得先查的一项", SECTIONS["E"])
        miss = [a for a in ("估值：", "时点：") if a not in part]
        if fmt == "E":                 # user's review 2026-12-21: the trend confirmation a value lead would need
            miss += [a for a in ("入场条件：",) if a not in part]
        where = "机会本身" if fmt == "G" else "最值得先查的一项"
        out.append(Item("估值与时点两行", not miss, f"「{where}」缺：{'、'.join(miss)}（各一行，数字来自估值包；E 另写入场条件，valuation.md §4）"))
    rv = block(text, REVIEW_LABEL, [REVIEW_LABEL, "来源", "记忆复核"])
    lines = rv.splitlines()
    miss = [x for x in REVIEW_ITEMS if not any(x in ln and re.search(r"✅|⚠️", ln) for ln in lines)]
    out.append(Item("专业复核：五项逐条标记", bool(rv) and not miss,
                    f"缺「{REVIEW_LABEL}」或其中的：{'、'.join(miss) or '全部'}（每项一行，✅ 或 ⚠️ 加理由）"))
    return out


def citation_items(fmt: str, note: Path, text: str, run_id: str) -> list[Item]:
    """Layers 1–5 (user's decision 2026-12-22): decision numbers carry verified citations (blocking), other
    sections the same as a warning, and F / G need an independent verification of exactly this section."""
    from scout.jobs import analyst_cite as cite

    if fmt not in cite.DECISION:
        return []
    srcs = cite.sources_index()
    decision = "\n".join(block(text, label, SECTIONS[fmt]) for label in cite.DECISION[fmt])
    bad = cite.check_block(decision, srcs)
    out = [Item("引用：决策段落的数字都有出处（数据 / 来源 / 推算 / 假设）", not bad,
                "；".join(bad[:4]) + (f"；另 {len(bad) - 4} 处" if len(bad) > 4 else "")
                + "（references/citations.md）", excusable=False)]
    rest = text
    for chunk in filter(None, decision.split("\n")):
        rest = rest.replace(chunk, "")
    soft = cite.check_block(rest, srcs)
    out.append(Item("引用（研究段落）：数字有出处", not soft, "；".join(soft[:3]), warn=bool(soft)))
    if fmt in "FG":
        from scout.jobs import analyst_verify

        ok, why = analyst_verify.status(run_id, note, text)
        out.append(Item("独立复核：本节逐条复核记录及文件一致（身份未认证）", ok, why, excusable=False))
    return out


EXTRA = {"E": check_e, "F": lambda t, d, r="": check_f(t, d), "G": lambda t, d, r="": check_g(t, d),
         "C": check_c, "B": check_b}
NO_CHANGE = re.compile(r"规则状态与上次（纽约 (\d{1,2}:\d{2})）相同")


def full_b(sec: str) -> list[str]:
    """What a section lacks to count as a full B snapshot (empty = full)."""
    if NO_CHANGE.search(sec):
        return ["它本身也是无变化的一行"]
    miss = [i.name for i in common(sec) + sections(sec, "B") if not i.ok]
    rules = block(sec, "规则与订单状态", SECTIONS["B"])
    if rules and re.search(r"❔|待确认", rules):
        miss.append("规则与订单状态有待确认项")
    return miss


def run(fmt: str, note: Path, start: str | None, day: str | None, run_id: str | None = None) -> list[Item]:
    text = note.read_text(encoding="utf-8")
    m = re.search(r"(\d{4}-\d{2}-\d{2})", note.name)
    if fmt == "W":
        return check_w_run(run_id, day or datetime_today()) if run_id else check_w(note, day or datetime_today())
    day = day or (m.group(1) if m else "")
    full = text
    text = section(text, start)
    same = NO_CHANGE.search(text) if fmt == "B" else None
    if same:
        heads = [x for x in RUN_HEAD.finditer(full) if x.start() < full.find(text)]
        prev = [x for x in heads if full[x.start() + 3:].startswith(same.group(1))]
        if not prev:
            lack = [f"没有更早的「## {same.group(1)}」一节"]
        else:
            a = prev[-1].start()
            b = next((x.start() for x in RUN_HEAD.finditer(full) if x.start() > a), len(full))
            lack = full_b(full[a:b])
        return common(text) + [Item("B 无变化：引用的上一节是完整的 B 快照", not lack,
                                    "；".join(lack) + "（无变化的写法只能接在完整快照之后）")]
    items = common(text) + sections(text, fmt)
    if fmt in "FG":
        items.append(Item("本次分析有自己的标题（## HH:MM（纽约）…）", bool(RUN_HEAD.search(full)),
                          "每次回答以「## HH:MM（纽约）<格式>」开一节；同一天的追问另开一节，只检查最后一节"))
    run_id = ""
    if fmt != "B":
        mem, run_id = memory(fmt, note, text, day)
    items += EXTRA.get(fmt, lambda t, d, r="": [])(text, day, run_id)
    if fmt in "EFG":
        items += check_quality(fmt, note, text, run_id)
    if fmt != "B":
        items += mem
    for it in items:
        if not it.ok and RESEARCH.match(it.name):
            it.warn = True
    items += citation_items(fmt, note, text, run_id)
    items.append(Item("来源", bool(re.search(r"^\s*(?:[-*]\s*)?(?:#+\s*)?(?:\*\*)?来源|https?://", text, re.M)),
                      "没有列来源（单独一行「来源：…」或链接；表格列名「发现来源」不算）", excusable=False))
    return items


def datetime_today() -> str:
    from datetime import date as _d
    return _d.today().isoformat()


GATE_LINE = re.compile(r"^\s*skill 核对：\s*([A-HW])\s+(\S+\.md)(?:\s+--section\s+[\"“]?([^\"”\s]+)[\"”]?)?"
                       r"(?:\s+--run\s+(\d{8}-\d{6}-[0-9a-f]{4}))?\s+(\d+)\s*/\s*(\d+)\s*通过\s*$", re.M)
MAX_BLOCKS = 3      # consecutive blocks per session; then the answer goes out with a visible warning
NOT_EXCUSABLE = ("数据时间行", "来源", "记忆", "本次分析有自己的标题", "INDEX：", "本次 run", "本次运行", "回忆包")
TAIL_LINE = re.compile(r"^\s*(skill 核对：|未做（|[-*]\s*未做（)")


def turn_text(transcript: Path) -> str:
    """Fallback when the hook input has no `last_assistant_message`: the assistant text since the last user message."""
    texts: list[str] = []
    for line in transcript.read_text(encoding="utf-8").splitlines():
        try:
            e = json.loads(line)
        except ValueError:
            continue
        content = (e.get("message") or {}).get("content")
        if e.get("type") == "user":
            real = isinstance(content, str) or (isinstance(content, list) and any(
                isinstance(b, dict) and b.get("type") == "text" for b in content))
            if real:
                texts = []
        elif e.get("type") == "assistant" and isinstance(content, list):
            texts += [b.get("text", "") for b in content if isinstance(b, dict) and b.get("type") == "text"]
    return "\n".join(texts)


def excused(item: Item, answer: str) -> bool:
    """A failed step is excused only when the answer names it: 「未做（<step name>：reason）」."""
    if not item.excusable or item.name.startswith(NOT_EXCUSABLE):
        return False
    return re.search(rf"未做（{re.escape(item.name)}\s*[：:]\s*[^）\s][^）\n]*）", answer) is not None


def run_keys(note: Path, start: str | None) -> list[str]:
    """Stock keys of the recall runs a note cites (to see whether every object got its own checked note)."""
    try:
        text = section(note.read_text(encoding="utf-8"), start)
    except SystemExit:
        return []
    runs = set(RUN_ID.findall(text))
    last = {e["run_id"]: e for e in rec.events() if e.get("op") == "recall" and e.get("run_id") in runs}
    return [k for e in last.values() for k in e.get("keys", []) if k != "market"]


def w_answer_run(answer: str, given: str | None) -> str:
    """The watch-update run an answer is about: the gate line's `--run`, else none (the answer is refused, and no
    run is checked or closed on its behalf)."""
    return given or ""          # only the gate line's --run: never a run id found elsewhere in the answer


RUN_ID_ANY = re.compile(r"(\d{8}-\d{6}-[0-9a-f]{4})")


def note_runs(fmt: str, note: Path, start: str | None) -> set[str]:
    """Run ids a checked note section stands on (W: resolved per answer in `w_answer_run`)."""
    if fmt == "W":
        r = w_run(datetime_today())
        return {r} if r else set()
    try:
        return set(RUN_ID.findall(section(note.read_text(encoding="utf-8"), start)))
    except SystemExit:
        return set()


def close_runs(answer: str) -> None:
    """Mark the runs of an answer that went out as closed: they cannot write or back another answer."""
    runs = set()
    for g in GATE_LINE.finditer(answer):
        if g.group(1) == "W":
            r = w_answer_run(answer, g.group(4))
            runs |= {r} if r else set()
        elif Path(g.group(2)).exists():
            runs |= note_runs(g.group(1), Path(g.group(2)), g.group(3))
    if runs:
        with rec.locked():
            closed = {e["run_id"] for e in rec.events() if e.get("op") == "run.close"}
            for r in sorted(runs - closed):
                rec.log_event(r, "run.close")


def gate(answer: str) -> str | None:
    """None when the answer may go out; otherwise the reason to send back.

    Gated: any answer with a data-time line or a `skill 核对` line. Each `skill 核对：<格式> <笔记> [--section] N/N 通过`
    line stands alone on its line and is checked (one per note, e.g. one per holding); the answer has a data-time
    line and ends with these lines (and 未做 lines); N/N equals the real result; each failed step is fixed or named in
    「未做（<step>：reason）」 (never data time, sources, memory). For F / G, every stock of the cited recall runs needs
    its own checked note."""
    mentioned = [ln for ln in answer.splitlines() if "skill 核对" in ln]
    gates = list(GATE_LINE.finditer(answer))
    if "⚠️ 待执行" in answer and not answer.lstrip().startswith("⚠️ 待执行"):
        return "⚠️ 待执行（含有条件）必须在回答第一行"
    if "数据时间：" not in answer and not mentioned:
        return None
    if not gates:
        return ("这是 scout-analyst 格式的回答（有数据时间行），按 SKILL.md Step 5：先把笔记写进 journal/，运行 "
                "`.venv/bin/python -m scout.jobs.analyst_check <格式> <笔记> [--section HH:MM]`，"
                "回答最后写 `skill 核对：<格式> <笔记路径> [--section HH:MM] N/N 通过`（每份笔记单独一行）。")
    problems = []
    if not re.search(r"数据时间：(纽约 \d{1,2}:\d{2} / 新加坡 \d{1,2}:\d{2}|休市)", answer):
        problems.append("回答本身要有「数据时间：纽约 HH:MM / 新加坡 HH:MM」一行")
    broken = [ln.strip()[:60] for ln in mentioned if not GATE_LINE.match(ln)]
    if broken:
        problems.append(f"核对行格式不对（必须单独成行：skill 核对：<格式> <笔记> [--section HH:MM] N/N 通过）：{broken[0]}")
    tail = answer[gates[0].start():].strip().splitlines()
    extra = [ln for ln in tail if ln.strip() and not TAIL_LINE.match(ln)]
    if extra:
        problems.append(f"skill 核对行必须在回答最后（之后只能有其他核对行和「未做（…）」行），之后还有：{extra[0][:60]}")
    covered, expected, runs = set(), set(), set()
    closed = {e["run_id"] for e in rec.events() if e.get("op") == "run.close"}
    for g in gates:
        fmt, note, start, wrun, n, total = (g.group(1), Path(g.group(2)), g.group(3), g.group(4), g.group(5),
                                            g.group(6))
        if fmt == "W":
            wrun = w_answer_run(answer, wrun)
        if not note.exists():
            problems.append(f"{note}：笔记不存在；先写笔记再检查。")
            continue
        if fmt == "W" and not wrun:
            problems.append(f"{note}：W 的核对行要写明 run：`skill 核对：W journal/watch/INDEX.md --run <run_id> N/N 通过`"
                            "（不写就不检查、也不关闭任何 run）")
            continue
        try:
            items = run(fmt, note, start, None, wrun if fmt == "W" else None)
            if fmt != "W":
                body = section(note.read_text(encoding="utf-8"), start)
                if re.search(r"^⚠️ 待执行", body, re.M) and not answer.lstrip().startswith("⚠️ 待执行"):
                    problems.append(f"{note}：回答遗漏首行待执行提醒")
        except SystemExit as exc:
            problems.append(f"{note}：{exc}")
            continue
        cited = {wrun} if fmt == "W" and wrun else note_runs(fmt, note, start) if fmt != "W" else set()
        if fmt == "W" and not any(e.get("op") == "index.stamp" for e in rec.events(wrun or "-")):
            problems.append(f"{note}：W run {wrun or '?'} 还没有完成印记（检查通过后 analyst_record --run <id> index stamp）；"
                            "核对行写 `skill 核对：W journal/watch/INDEX.md --run <run_id> N/N 通过`")
        elif fmt == "W" and not rec.stamp_shown():
            problems.append(f"{note}：日志里有完成印记，INDEX 上没有（写入中断）：重跑 `analyst_record --run {wrun} index stamp`"
                            "（按日志补回 INDEX）后再回答")
        runs |= cited
        done = sorted(cited & closed)
        if done:
            problems.append(f"{note}：run {'、'.join(done)} 的回答已经放行过；新的回答要重新 analyst_recall、另开一节")
        if fmt in "FG":
            text = note.read_text(encoding="utf-8")
            covered |= set(note_keys(fmt, note, text))
            expected |= set(run_keys(note, start))
        failed = [i for i in items if blocking(i)]
        real = (len(items) - len(failed), len(items))
        if (int(n), int(total)) != real:
            problems.append(f"{note}：核对行要写实际结果 {real[0]}/{real[1]} 通过（写的是 {n}/{total}）")
        open_ = [i for i in failed if not excused(i, answer)]
        if open_:
            problems.append(f"analyst_check {fmt} {note} 未通过（{real[0]}/{real[1]}）：\n"
                            + "\n".join(f"❌ {i.name}" + (f"：{i.detail}" if i.detail else "") for i in open_))
    if len(runs) > 1:
        problems.append(f"一次回答只能用一个 run（这次引用了 {'、'.join(sorted(runs))}）：多只持仓用同一次批量 analyst_recall")
    lost = sorted(expected - covered)
    if lost:
        problems.append(f"回忆包里的 {'、'.join(lost)} 没有对应的核对行（每只一份笔记、一行核对）")
    if not problems:
        return None
    return ("\n".join(problems) + "\n补齐笔记后重跑；做不到的步骤在回答里逐项写「未做（<步骤名>：原因）」"
            "（数据时间、来源、记忆不能免）。")


def hook_stat(data: dict, answer: str, outcome: str, attempt: int, reason: str) -> None:
    """One line per gated answer in journal/hook_stats.jsonl (git-ignored) for the observation period: outcome
    (pass / reject / warn / error), attempt number, the cited formats and runs, the problems. Never fails the hook."""
    if "数据时间：" not in answer and "skill 核对" not in answer:
        return
    try:
        lines = [g.group(0).strip() for g in GATE_LINE.finditer(answer)]
        row = {"ts": rec.now().isoformat(timespec="seconds"), "session": data.get("session_id", ""),
               "outcome": outcome, "attempt": attempt, "gate_lines": lines,
               "problems": [p for p in reason.splitlines() if p.strip()][:12]}
        with open(JOURNAL / "hook_stats.jsonl", "a", encoding="utf-8") as f:
            f.write(json.dumps(row, ensure_ascii=False) + "\n")
    except Exception:
        pass


def hook_main(stdin: str) -> int:
    """Claude Code Stop hook. Reads `last_assistant_message` (the transcript may not hold the final message yet).
    Exit 2 with the reason on stderr sends the answer back; after MAX_BLOCKS in a row the answer goes out with a
    `systemMessage` telling the user the check did not pass."""
    data, answer, n = {}, "", 1
    try:
        data = json.loads(stdin or "{}")
        answer = data.get("last_assistant_message")
        if answer is None and data.get("transcript_path"):
            answer = turn_text(Path(data["transcript_path"]))
        reason = gate(answer or "")
        counter = Path(tempfile.gettempdir()) / f"analyst_gate_{data.get('session_id', 'x')}"
        n = int(counter.read_text()) + 1 if counter.exists() else 1
        if reason is None:
            counter.unlink(missing_ok=True)
            close_runs(answer or "")
            hook_stat(data, answer or "", "pass", n, "")      # after the close: a failed close is an error, not a pass
            return 0
        if n > MAX_BLOCKS:
            counter.unlink(missing_ok=True)
            close_runs(answer or "")
            hook_stat(data, answer or "", "warn", n, reason)
            print(json.dumps({"systemMessage": f"⚠️ scout-analyst 检查连续 {MAX_BLOCKS} 次未通过，这条回答没有通过核对，"
                                               f"不要当作完整分析：\n{reason[:800]}"}, ensure_ascii=False))
            return 0
        counter.write_text(str(n))
        hook_stat(data, answer or "", "reject", n, reason)
        print(reason, file=sys.stderr)
        return 2
    except Exception as exc:  # never lock the session because the gate itself broke
        hook_stat(data if isinstance(data, dict) else {}, answer or "", "error", n, f"{type(exc).__name__}: {exc}")
        print(json.dumps({"systemMessage": f"⚠️ scout-analyst 检查钩子出错，这条回答未经核对：{exc}"}, ensure_ascii=False))
        return 0


def main(argv: list[str] | None = None) -> int:
    argv = sys.argv[1:] if argv is None else argv
    if argv[:1] == ["--hook"]:
        return hook_main(sys.stdin.read())
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument("format", choices=sorted(SECTIONS))
    ap.add_argument("note", type=Path)
    ap.add_argument("--section", help="start of the `## ` heading to check (default: the last one)")
    ap.add_argument("--date", help="YYYY-MM-DD for shadow / falsifier lookups (default: from the file name)")
    ap.add_argument("--run", default=None, help="W: the watch-update run to check (its run_id)")
    a = ap.parse_args(argv)
    items = run(a.format, a.note, a.section, a.date, a.run)
    for it in items:
        mark = "✅ " if it.ok else "⚠️ " if it.warn else "❌ "
        print(mark + it.name + ("" if it.ok or not it.detail else f"：{it.detail}") + ("（研究类，只告警）" if it.warn else ""))
    failed = sum(blocking(it) for it in items)
    print(f"\n{len(items) - failed}/{len(items)} 通过" + ("" if not failed else "；先补齐 ❌ 项，或在回答里写明「未做（原因）」"))
    return 1 if failed else 0


if __name__ == "__main__":
    sys.exit(main())

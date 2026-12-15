"""Check an analyst note against the scout-analyst skill before the answer goes to the user (analyst tool).

    .venv/bin/python -m scout.jobs.analyst_check E journal/2026-12-09-intraday.md
    .venv/bin/python -m scout.jobs.analyst_check F journal/2026-12-09-CHWY.md
    .venv/bin/python -m scout.jobs.analyst_check C journal/2026-12-09.md

Formats A-H as in `.claude/skills/scout-analyst/SKILL.md`. For notes appended to `YYYY-MM-DD-intraday.md`
(B, D, E) the last `## ` section is checked unless `--section` names the start of another heading. Prints one
line per required step (✅ / ❌ with what is missing) and exits 1 when any step fails. Structural only: it checks
that each required step is present in the note, never whether the analysis is right. Every format but B needs a
「记忆：」line citing a recall pack (`scout.jobs.analyst_recall`) of its date that covers the note's stock(s) or
`market`, and the note must mention every open hypothesis / falsifier id in that pack. Reads the note, the pack,
`journal/shadow.csv` and `journal/falsifiers.md`; writes nothing. No database, no network.

`--hook` is the Claude Code Stop hook (`.claude/settings.json`): it reads the hook input on stdin, and when the
answer has a data-time line it requires `skill 核对：<格式> <笔记> …` and a passing check (exit 2 blocks the answer).
"""
from __future__ import annotations

import argparse
import csv
import json
import re
import sys
import tempfile
from dataclasses import dataclass
from pathlib import Path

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
}
E_TABLE_COLUMNS = ["标的", "发现来源", "机会假设与依据", "研究判断", "计划状态", "下一步核查"]
E_ANGLES = ["市场", "新闻", "产业", "判断"]
DEEP = ["商业模式", "盈利质量", "价格隐含"]          # opportunity.md §3a
G_LINES = ["信号", "大盘过滤", "卫星仓", "单只上限", "风险档位", "冷却期", "财报", "你的券商持仓", "美元可用现金"]
F_SHORT = ["额外依据", "什么结果会削弱"]           # opportunity.md §4 lines
STATE_ONLY = ("状态没变", "状态未变")              # an analysed signal outside its zone: one line only
VALUATION_PATH = ("implied_screen", "隐含增速")    # the price-implied screen as an outside path


@dataclass
class Item:
    name: str
    ok: bool
    detail: str = ""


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


def shadow_rows(day: str) -> list[dict]:
    path = JOURNAL / "shadow.csv"
    if not path.exists():
        return []
    with path.open(encoding="utf-8") as f:
        return [r for r in csv.DictReader(f) if r.get("date") == day]


def common(text: str) -> list[Item]:
    return [Item("数据时间行", bool(re.search(r"数据时间：(纽约 \d{1,2}:\d{2} / 新加坡 \d{1,2}:\d{2}|休市)", text)),
                 "需要「数据时间：纽约 HH:MM / 新加坡 HH:MM（…）」或「数据时间：休市…」")]


def sections(text: str, fmt: str) -> list[Item]:
    out, last = [], -1
    for s in SECTIONS[fmt]:
        p = label_pos(text, s)
        out.append(Item(f"段落「{s}」", p >= 0, "缺少" if p < 0 else ("顺序不对" if p < last else "")))
        if p >= 0 and p < last:
            out[-1].ok = False
        last = max(last, p)
    return out


def check_e(text: str, day: str) -> list[Item]:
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
            label_only = cell.strip() in {"线索", "值得深评", "支持", "保留", "证据不足", "不成立"}
            out.append(Item(f"{t}：研究判断不是只有标签", bool(cell.strip()) and not label_only,
                            "研究判断要写一句判断加标签"))

    analysis = block(text, "逐个分析", SECTIONS["E"])
    shadow = shadow_rows(day)
    deep = {r["ticker"] for r in shadow if r.get("depth") == "深评"}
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
    for t in tickers:
        out.append(Item(f"{t}：shadow.csv 有今天的记录", any(t in n.split("/") for n in names),
                        f"journal/shadow.csv 没有 {day} 的 {t}"))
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


def check_g(text: str, day: str) -> list[Item]:
    out = []
    verdict = block(text, "判定", SECTIONS["G"])
    v = next((x for x in ("不符合计划", "数据不足，暂无法判定", "计划未覆盖", "符合计划") if x in verdict), None)
    out.append(Item("判定是四种之一", v is not None, "符合计划 / 不符合计划 / 计划未覆盖 / 数据不足，暂无法判定"))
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
        out.append(Item("符合计划时没有待确认项", not re.search(r"❔|待确认", checks),
                        "有待确认项时判定应为「数据不足，暂无法判定」"))
    size = block(text, "仓位与止损", SECTIONS["G"])
    if v == "符合计划":
        out.append(Item("符合计划的仓位写了股数和止损", bool(re.search(r"\d+\s*股", size)) and "止损" in size
                        and bool(re.search(r"\d", size)), "要写股数、金额和止损价"))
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


def check_c(text: str, day: str) -> list[Item]:
    path = JOURNAL / "falsifiers.md"
    rows = path.read_text(encoding="utf-8") if path.exists() else ""
    mmdd = day[5:]
    new = re.findall(rf"^\|\s*(F\d{{3,}})\s*\|\s*{mmdd}\s*\|", rows, re.M)       # not "12-15 盘中" rows
    out = [Item("falsifiers.md 有今天写的命题（带编号）", bool(new), f"journal/falsifiers.md 没有写于 {mmdd}、带编号 F### 的条目")]
    if new:
        out.append(Item("笔记引用了今天新写的证伪编号", any(re.search(rf"\b{i}\b", text) for i in new),
                        f"「明天验证什么」要写明编号（今天写的：{'、'.join(new)}）"))
    return out


def check_b(text: str, day: str) -> list[Item]:
    return []


MEMORY_LINE = re.compile(r"^\s*[-*]?\s*(?:\*\*)?记忆(?:\*\*)?\s*[：:](.*)$", re.M)
RECALL_PATH = re.compile(r"journal/data/recall_(\d{4}-\d{2}-\d{2})_[^\s）)，,`]+\.md")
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
REVIEW_COLUMNS = ["编号", "本次状态", "新证据", "对原判断的影响"]
EMPTY_CELL = {"", "-", "—", "–", "无", "/", "n/a", "N/A"}
OPENS_FILE = ("值得深评", "支持")         # research verdicts that open a watch file


def watch_dated(key: str, day: str) -> bool:
    """The watch file's timeline has a line dated `day` or later."""
    path = JOURNAL / "watch" / f"{key}.md"
    text = path.read_text(encoding="utf-8") if path.exists() else ""
    m = re.search(r"^## 事件时间线[^\n]*\n(.*?)(?=^## |\Z)", text, re.M | re.S)
    dates = re.findall(r"^\s*-\s*(\d{4}-\d{2}-\d{2})", m.group(1) if m else "", re.M)
    return bool(dates) and max(dates) >= day


def memory(fmt: str, note: Path, text: str, day: str) -> list[Item]:
    """「记忆：」line citing a recall pack of this note's date with the right keys; a 「记忆复核」 table with a state,
    new evidence and an effect for every open id in the pack; the watch files of the note's stocks updated."""
    from datetime import date as _d
    m = MEMORY_LINE.search(text)
    if not m:
        return [Item("记忆：引用回忆包", False,
                     "缺「记忆：journal/data/recall_….md；和以前比的变化」一行（先运行 scout.jobs.analyst_recall）")]
    packs = [(JOURNAL / "data" / Path(p.group(0)).name, p.group(1)) for p in RECALL_PATH.finditer(m.group(1))]
    out = [Item("记忆：引用回忆包", bool(packs), "「记忆：」行里没有 journal/data/recall_….md 路径")]
    if not packs:
        return out
    missing = [str(p) for p, _ in packs if not p.exists()]
    out.append(Item("记忆：回忆包存在", not missing, f"不存在：{'、'.join(missing)}"))
    if day:
        late = [str(p) for p, d in packs if not 0 <= (_d.fromisoformat(d) - _d.fromisoformat(day)).days <= RECALL_MAX_DAYS]
        out.append(Item("记忆：回忆包是这次生成的", not late, f"日期不在笔记日期后 {RECALL_MAX_DAYS} 天内：{'、'.join(late)}"))
    rest = RECALL_PATH.sub("", m.group(1))
    out.append(Item("记忆：写了和以前比的变化", len(re.sub(r"[\s；;，,、。]", "", rest)) >= 8, "路径之后要写和以前比有什么变化"))
    keys, ids, malformed = set(), [], []
    for p, _ in packs:
        if p.exists():
            head = p.read_text(encoding="utf-8")[:4000]
            k = re.search(r"^keys:\s*(.*)$", head, re.M)
            i = re.search(r"^open_ids:\s*(.*)$", head, re.M)
            if not (k and i):
                malformed.append(str(p))
                continue
            keys |= {x.strip() for x in k.group(1).split(",") if x.strip()}
            ids += [x.strip() for x in i.group(1).split(",") if x.strip() and x.strip() != "无"]
    out.append(Item("记忆：回忆包格式（keys / open_ids）", not malformed, f"缺 keys 或 open_ids 行：{'、'.join(malformed)}"))
    need_keys = note_keys(fmt, note, text)
    need = [k for k in need_keys if k not in keys]
    out.append(Item("记忆：回忆包覆盖本笔记的对象", not need, f"回忆包没有：{'、'.join(need)}"))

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
            bad = [i for i in ids if i in got and got[i][ix["本次状态"]].strip("* ") not in REVIEW_STATES]
            out.append(Item("记忆复核：状态合法", not bad,
                            f"{'、'.join(bad)} 的状态要是 {' / '.join(REVIEW_STATES)} 之一"))
            empty = [i for i in ids if i in got and (got[i][ix["新证据"]].strip() in EMPTY_CELL
                                                    or got[i][ix["对原判断的影响"]].strip() in EMPTY_CELL)]
            out.append(Item("记忆复核：每条有新证据和影响", not empty,
                            f"新证据或影响为空：{'、'.join(empty)}（没有新证据就写「本次没有新证据：查了 …」）"))

    if fmt in "EFG":
        stale = [k for k in need_keys if (JOURNAL / "watch" / f"{k}.md").exists() and not watch_dated(k, day)]
        out.append(Item("档案：本次对象的观察档案已追加时间线", not stale,
                        f"没有 {day} 的时间线：{'、'.join(stale)}（analyst_record timeline）"))
    if fmt == "E":
        head, rows = table_rows(block(text, "候选表", SECTIONS["E"]))
        if "研究判断" in head:
            j = head.index("研究判断")
            new = [ticker_of(r[0]) for r in rows if r and ticker_of(r[0]) and j < len(r)
                   and any(v in r[j] for v in OPENS_FILE)
                   and not (JOURNAL / "watch" / f"{ticker_of(r[0])}.md").exists()]
            out.append(Item("档案：值得深评 / 支持的标的已建档", not new,
                            f"没有观察档案：{'、'.join(new)}（analyst_record watch new）"))
    return out


EXTRA = {"E": check_e, "F": check_f, "G": check_g, "C": check_c, "B": check_b}


def run(fmt: str, note: Path, start: str | None, day: str | None) -> list[Item]:
    text = note.read_text(encoding="utf-8")
    m = re.search(r"(\d{4}-\d{2}-\d{2})", note.name)
    day = day or (m.group(1) if m else "")
    full = text
    text = section(text, start)
    same = re.search(r"规则状态与上次（纽约 (\d{1,2}:\d{2})）相同", text) if fmt == "B" else None
    if same:
        prev = [h for h in re.findall(r"^## (\d{1,2}:\d{2})", full, re.M)][:-1]
        return common(text) + [Item("B 无变化：引用的上一节存在且是完整的一节", same.group(1) in prev,
                                    f"今天的笔记里没有更早的「## {same.group(1)}」一节；无变化的写法只能接在完整快照之后")]
    items = common(text) + sections(text, fmt)
    if fmt in "FG":
        items.append(Item("本次分析有自己的标题（## HH:MM（纽约）…）", bool(RUN_HEAD.search(full)),
                          "每次回答以「## HH:MM（纽约）<格式>」开一节；同一天的追问另开一节，只检查最后一节"))
    items += EXTRA.get(fmt, lambda t, d: [])(text, day)
    if fmt != "B":
        items += memory(fmt, note, text, day)
    items.append(Item("来源", bool(re.search(r"来源|https?://", text)), "没有列来源"))
    return items


GATE = re.compile(r"skill 核对：\s*([A-H])\s+(\S+\.md)(?:\s+--section\s+[\"“]?([^\"”\s]+)[\"”]?)?"
                  r"(?:\s+(\d+)\s*/\s*(\d+)\s*通过)?")
MAX_BLOCKS = 3      # consecutive blocks per session; then the answer goes out with a visible warning
NOT_EXCUSABLE = ("数据时间行", "来源", "记忆：引用回忆包", "记忆：回忆包存在", "记忆：回忆包格式", "本次分析有自己的标题")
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
    if item.name.startswith(NOT_EXCUSABLE):
        return False
    return re.search(rf"未做（{re.escape(item.name)}\s*[：:][^）\n]*\S", answer) is not None


def gate(answer: str) -> str | None:
    """None when the answer may go out; otherwise the reason to send back.

    Gated: any answer with a data-time line or a `skill 核对` line. Every `skill 核对：<格式> <笔记> [--section] N/N 通过`
    line is checked (one per note, e.g. one per holding); the answer ends with these lines (and 未做 lines), its N/N
    equals the real result, and each failed step is either fixed or named in 「未做（<step>：reason）」. Data time,
    sources and the recall pack can never be excused."""
    gates = list(GATE.finditer(answer))
    if "数据时间：" not in answer and not gates:
        return None
    if not gates:
        return ("这是 scout-analyst 格式的回答（有数据时间行），按 SKILL.md Step 5：先把笔记写进 journal/，运行 "
                "`.venv/bin/python -m scout.jobs.analyst_check <格式> <笔记> [--section HH:MM]`，"
                "回答最后写 `skill 核对：<格式> <笔记路径> [--section HH:MM] N/N 通过`（每份笔记一行）。")
    problems = []
    tail = answer[gates[0].start():].strip().splitlines()
    extra = [ln for ln in tail if ln.strip() and not TAIL_LINE.match(ln)]
    if extra:
        problems.append(f"skill 核对行必须在回答最后（之后只能有其他核对行和「未做（…）」行），之后还有：{extra[0][:60]}")
    for g in gates:
        fmt, note, start, n, total = g.group(1), Path(g.group(2)), g.group(3), g.group(4), g.group(5)
        if not note.exists():
            problems.append(f"{note}：笔记不存在；先写笔记再检查。")
            continue
        try:
            items = run(fmt, note, start, None)
        except SystemExit as exc:
            problems.append(f"{note}：{exc}")
            continue
        failed = [i for i in items if not i.ok]
        real = (len(items) - len(failed), len(items))
        if n is None or (int(n), int(total)) != real:
            problems.append(f"{note}：核对行要写实际结果 {real[0]}/{real[1]} 通过（写的是 {n or '?'}/{total or '?'}）")
        open_ = [i for i in failed if not excused(i, answer)]
        if open_:
            problems.append(f"analyst_check {fmt} {note} 未通过（{real[0]}/{real[1]}）：\n"
                            + "\n".join(f"❌ {i.name}" + (f"：{i.detail}" if i.detail else "") for i in open_))
    if not problems:
        return None
    return ("\n".join(problems) + "\n补齐笔记后重跑；做不到的步骤在回答里逐项写「未做（<步骤名>：原因）」"
            "（数据时间、来源、回忆包不能免）。")


def hook_main(stdin: str) -> int:
    """Claude Code Stop hook. Reads `last_assistant_message` (the transcript may not hold the final message yet).
    Exit 2 with the reason on stderr sends the answer back; after MAX_BLOCKS in a row the answer goes out with a
    `systemMessage` telling the user the check did not pass."""
    try:
        data = json.loads(stdin or "{}")
        answer = data.get("last_assistant_message")
        if answer is None and data.get("transcript_path"):
            answer = turn_text(Path(data["transcript_path"]))
        reason = gate(answer or "")
        counter = Path(tempfile.gettempdir()) / f"analyst_gate_{data.get('session_id', 'x')}"
        if reason is None:
            counter.unlink(missing_ok=True)
            return 0
        n = int(counter.read_text()) + 1 if counter.exists() else 1
        if n > MAX_BLOCKS:
            counter.unlink(missing_ok=True)
            print(json.dumps({"systemMessage": f"⚠️ scout-analyst 检查连续 {MAX_BLOCKS} 次未通过，这条回答没有通过核对，"
                                               f"不要当作完整分析：\n{reason[:800]}"}, ensure_ascii=False))
            return 0
        counter.write_text(str(n))
        print(reason, file=sys.stderr)
        return 2
    except Exception as exc:  # never lock the session because the gate itself broke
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
    a = ap.parse_args(argv)
    items = run(a.format, a.note, a.section, a.date)
    for it in items:
        print(("✅ " if it.ok else "❌ ") + it.name + ("" if it.ok or not it.detail else f"：{it.detail}"))
    failed = sum(not it.ok for it in items)
    print(f"\n{len(items) - failed}/{len(items)} 通过" + ("" if not failed else "；先补齐 ❌ 项，或在回答里写明「未做（原因）」"))
    return 1 if failed else 0


if __name__ == "__main__":
    sys.exit(main())

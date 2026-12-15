"""Recall pack for the analyst: everything the journal already says about a stock, a theme or the market (analyst tool).

    .venv/bin/python -m scout.jobs.analyst_recall ULTA
    .venv/bin/python -m scout.jobs.analyst_recall CHWY LULU ADBE --alias CHWY=Chewy
    .venv/bin/python -m scout.jobs.analyst_recall market

Reads `journal/` only (git-ignored notes; no database, no network) and writes
`journal/data/recall_<date>_<keys>.md`, printing its path. Per key: the watch file (`journal/watch/<KEY>.md`: 现状,
长期摘要, open and closed hypotheses with their ids `H-<KEY>-n`), open and closed falsifiers that name it
(`journal/falsifiers.md`, ids `F001`...), every shadow row (`journal/shadow.csv`: earlier verdicts), and every line
of every note that mentions it, oldest first. `market` instead lists every open falsifier, the latest close note's
「明天验证什么」, the latest weekly note's 「下周」 part and the watch index.

The first lines are machine-readable: `keys:` and `open_ids:` (open hypotheses and falsifiers). `analyst_check`
requires a note to cite a recall pack of its date with the right keys and to mention every open id in it, so earlier
propositions cannot be dropped silently. Scout's own history of the stock (ledger judgments, rule signals, events,
trades) comes from `analyst.py ticker X`, not from here.
"""
from __future__ import annotations

import argparse
import csv
import re
import sys
from datetime import date
from pathlib import Path

JOURNAL = Path("journal")
OPEN_STATES = {"", "开着"}
SNIPPET = 220


def falsifiers() -> list[dict]:
    """Rows of journal/falsifiers.md with an id column: 编号 | 写于 | 解释 | 证伪条件 | 检查期限 | 状态 | 结果."""
    path = JOURNAL / "falsifiers.md"
    if not path.exists():
        return []
    out = []
    for line in path.read_text(encoding="utf-8").splitlines():
        cells = [c.strip() for c in line.strip().strip("|").split("|")]
        if line.strip().startswith("|") and cells and re.fullmatch(r"F\d{3,}", cells[0]):
            cells += [""] * (7 - len(cells))
            out.append(dict(zip(("id", "written", "claim", "condition", "due", "state", "result"), cells)))
    return out


def is_open(f: dict) -> bool:
    return f["state"] in OPEN_STATES


def watch_sections(text: str) -> dict[str, str]:
    parts = re.split(r"^## ", text, flags=re.M)
    return {p.split("\n", 1)[0].strip(): p.split("\n", 1)[1] if "\n" in p else "" for p in parts[1:]}


def hypotheses(text: str) -> list[tuple[str, str, bool]]:
    """(id, text up to the next hypothesis or section, open?) for each `**假设 H-…**` in a watch file."""
    out = []
    for name, body in watch_sections(text).items():
        is_open_sec = name.startswith("开着的假设")
        for m in re.finditer(r"\*\*假设\s+(H-[A-Za-z0-9.\-]+)\*\*", body):
            nxt = re.search(r"\*\*假设\s+H-", body[m.end():])
            chunk = body[m.start(): m.end() + (nxt.start() if nxt else len(body) - m.end())].strip()
            out.append((m.group(1), chunk, is_open_sec or name.startswith("开着")))
    return out


def aliases(key: str, extra: list[str]) -> list[str]:
    names = list(extra)
    w = JOURNAL / "watch" / f"{key}.md"
    if w.exists():
        m = re.match(r"#\s*[^（(\n]+[（(]([^）)\n]+)[）)]", w.read_text(encoding="utf-8"))
        if m and not m.group(1).startswith("主题"):
            names.append(m.group(1).strip())
    for n in list(names):
        first = n.split()[0]
        if len(first) >= 4 and first not in names:
            names.append(first)
    return names


def matcher(key: str, names: list[str]):
    pats = [re.compile(re.escape(n), re.I) for n in names]
    if len(key) > 1:
        tick = re.compile(rf"(?<![A-Za-z0-9$/]){re.escape(key)}(?![A-Za-z0-9])")
    else:   # one letter: only as a word of its own next to spaces, CJK or punctuation (not "S&P", "A 盘前" is noise we accept)
        tick = re.compile(rf"(?:(?<=^)|(?<=[\s（(｜|、，：]))(?:\*\*)?{re.escape(key)}(?:\*\*)?(?=[\s）)｜|、，：（(])")

    def hit(line: str, own_file: bool) -> bool:
        if any(p.search(line) for p in pats):
            return True
        return bool(tick.search(line)) or (len(key) == 1 and own_file and line.strip() != "")
    return hit


def note_date(path: Path, line: str) -> str:
    m = re.match(r"\s*[-*]\s*(\d{4}-\d{2}-\d{2})", line) or re.match(r"(\d{4}-\d{2}-\d{2})", path.name)
    return m.group(1) if m else "----------"


def mentions(key: str, names: list[str]) -> list[tuple[str, str, int, str]]:
    hit = matcher(key, names)
    files = sorted(JOURNAL.glob("*.md")) + sorted((JOURNAL / "watch").glob("*.md"))
    out = []
    for f in files:
        if f.name in ("falsifiers.md",) or f == JOURNAL / "watch" / f"{key}.md":
            continue
        own = bool(re.search(rf"-{re.escape(key)}(-|\.md)", f.name))
        for i, line in enumerate(f.read_text(encoding="utf-8").splitlines(), 1):
            if hit(line, own) and line.strip():
                out.append((note_date(f, line), str(f), i, line.strip()[:SNIPPET]))
    return sorted(out)


def shadow(key: str) -> list[dict]:
    path = JOURNAL / "shadow.csv"
    if not path.exists():
        return []
    with path.open(encoding="utf-8") as f:
        return [r for r in csv.DictReader(f) if key in (r.get("ticker") or "").split("/")]


def latest(pattern: str) -> Path | None:
    files = sorted(p for p in JOURNAL.glob(pattern) if re.fullmatch(r"\d{4}-\d{2}-\d{2}(-weekly)?\.md", p.name))
    return files[-1] if files else None


def part(text: str, label: str) -> str:
    m = re.search(rf"^.*{label}.*$", text, re.M)
    if not m:
        return "（没有这一节）"
    nxt = re.search(r"^(#+ |\*\*[^*\n]+\*\*\s*$)", text[m.end() + 1:], re.M)
    return text[m.start(): m.end() + 1 + (nxt.start() if nxt else len(text) - m.end() - 1)].strip()


def stock_block(key: str, extra: list[str]) -> tuple[list[str], list[str]]:
    names = aliases(key, extra)
    lines, open_ids = [f"## {key}" + (f"（{'、'.join(names)}）" if names else "")], []
    w = JOURNAL / "watch" / f"{key}.md"
    if w.exists():
        text = w.read_text(encoding="utf-8")
        secs = watch_sections(text)
        lines += [f"### 档案 {w}", secs.get("现状", "（无现状）").strip()]
        summary = next((v for k, v in secs.items() if k.startswith("长期摘要")), "")
        lines += ["### 长期摘要", summary.strip() or "（还没有：时间线未满 60 个交易日或未压缩）"]
        hyps = hypotheses(text)
        for hid, chunk, op in hyps:
            if op:
                open_ids.append(hid)
        lines += ["### 开着的假设"] + ([c for _, c, op in hyps if op] or ["（无）"])
        lines += ["### 已关闭的假设"] + ([c for _, c, op in hyps if not op] or ["（无）"])
        timeline = next((v for k, v in secs.items() if k.startswith("事件时间线")), "")
        entries = [ln for ln in timeline.splitlines() if ln.strip().startswith("-")]
        lines += [f"### 事件时间线（共 {len(entries)} 条，读档案原文看全部；最近 5 条）"] + entries[-5:]
    else:
        lines += ["### 档案", f"（没有 {w}：第一次记录）"]
    hit = matcher(key, names)
    fs = [f for f in falsifiers() if hit(f["claim"] + " " + f["condition"], False)]
    open_ids += [f["id"] for f in fs if is_open(f)]
    lines += ["### 证伪项（提到它的）"] + ([f"- {f['id']}｜写于 {f['written']}｜{f['claim']}｜条件：{f['condition']}｜"
                                     f"期限 {f['due']}｜{f['state'] or '开着'}｜{f['result']}" for f in fs] or ["（无）"])
    rows = shadow(key)
    lines += ["### 以前的判断（shadow.csv）"] + ([f"- {r.get('date')}｜{r.get('origin') or ''}｜{r.get('depth') or ''}｜"
                                             f"{r.get('verdict') or ''}｜{r.get('main_reason') or ''}｜{r.get('note') or ''}"
                                             for r in rows] or ["（无）"])
    ms = mentions(key, names)
    lines += [f"### 笔记里的提及（共 {len(ms)} 条，按日期）"] + ([f"- {d}｜{f}:{i}｜{s}" for d, f, i, s in ms] or ["（无）"])
    return lines, open_ids


def market_block() -> tuple[list[str], list[str]]:
    fs = falsifiers()
    opened = [f for f in fs if is_open(f)]
    lines = ["## market", "### 开着的证伪项（每一条都要在笔记里按编号写结论或进展）"]
    lines += [f"- {f['id']}｜写于 {f['written']}｜{f['claim']}｜条件：{f['condition']}｜期限 {f['due']}｜{f['result']}"
              for f in opened] or ["（无）"]
    closed = [f for f in fs if not is_open(f)]
    lines += [f"### 已结论的证伪项（共 {len(closed)} 条，最近 10 条）"]
    lines += [f"- {f['id']}｜{f['written']}｜{f['claim'][:80]}｜{f['state']}" for f in closed[-10:]] or ["（无）"]
    c = latest("????-??-??.md")
    lines += [f"### 上一份收盘笔记 {c}", part(c.read_text(encoding="utf-8"), "明天验证什么") if c else "（无）"]
    h = latest("????-??-??-weekly.md")
    lines += [f"### 上一份周复盘 {h}", part(h.read_text(encoding="utf-8"), "下周") if h else "（无）"]
    idx = JOURNAL / "watch" / "INDEX.md"
    if idx.exists():
        lines += ["### 观察索引", "\n".join(ln for ln in idx.read_text(encoding="utf-8").splitlines() if ln.startswith("|"))]
    return lines, [f["id"] for f in opened]


def build(keys: list[str], alias: dict[str, list[str]], day: str) -> tuple[str, Path]:
    body, open_ids = [], []
    for k in keys:
        lines, ids = market_block() if k == "market" else stock_block(k, alias.get(k, []))
        body += lines + [""]
        open_ids += [i for i in ids if i not in open_ids]
    head = [f"# 回忆包（{day}）", f"keys: {', '.join(keys)}", f"open_ids: {', '.join(open_ids) or '无'}", "",
            "开着的假设和证伪项每一条都要在笔记里按编号出现（成立 / 削弱 / 无关 / 过期 / 进展）；笔记的「记忆：」行引用本文件。", ""]
    name = "-".join(k.replace("/", "_") for k in keys)[:80]
    return "\n".join(head + body), JOURNAL / "data" / f"recall_{day}_{name}.md"


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument("keys", nargs="+", help="tickers, watch file stems (theme-pqc) or 'market'")
    ap.add_argument("--alias", action="append", default=[], help="KEY=Company name (repeatable)")
    ap.add_argument("--date", default=date.today().isoformat())
    a = ap.parse_args(argv)
    alias: dict[str, list[str]] = {}
    for s in a.alias:
        k, _, v = s.partition("=")
        alias.setdefault(k.strip(), []).append(v.strip())
    keys = [k if k == "market" or k.startswith("theme-") else k.upper() for k in a.keys]
    text, path = build(keys, alias, a.date)
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(text, encoding="utf-8")
    print(path)
    return 0


if __name__ == "__main__":
    sys.exit(main())

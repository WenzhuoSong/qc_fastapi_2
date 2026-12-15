"""Recall pack for the analyst: what the journal already says about a stock, a theme or the market (analyst tool).

    .venv/bin/python -m scout.jobs.analyst_recall ULTA
    .venv/bin/python -m scout.jobs.analyst_recall CHWY LULU theme-govit --alias CHWY=Chewy
    .venv/bin/python -m scout.jobs.analyst_recall market
    .venv/bin/python -m scout.jobs.analyst_recall market --cutoff 2026-12-01      # as the journal stood then

Reads `journal/` only (git-ignored notes; no database, no network). Each call writes a new, never overwritten
snapshot `journal/data/recall_<date>_<HHMMSS>_<keys>.md` and prints its path; its header records `generated_at`,
`cutoff`, `keys`, `open_ids` and a `sha256` of the body, so a note keeps pointing at exactly what it read.

Layers, in reading order:
1. 必读: the watch file's 现状, open hypotheses (`H-<KEY>-n`), open falsifiers that name the key (`F###`), the
   open hypotheses of every theme the stock belongs to (theme files list `- 成员：`), the last verdicts and the
   last timeline lines. For `market`: every open falsifier, the last close note's 明天验证什么, the last weekly's
   下周日历 (by heading; a missing heading is a warning, never a stand-in line).
2. 相关: 长期摘要, closed hypotheses, closed falsifiers, every shadow verdict; a theme also gets each member's
   verdicts and open ids, kept per member.
3. 追溯: an index of every earlier note line mentioning the key (file, date, line numbers) with the newest lines
   quoted; open the file for the rest.

`--cutoff` keeps notes dated on or before it (file-name date, timeline / shadow dates, falsifier 写于). The watch
file's 现状 is always today's version (marked when cutoff < today). The first lines are machine-readable;
`analyst_check` requires a note to cite a pack of its date with the right keys and to review every open id in it.
Scout's own history of the stock (ledger judgments, rule signals, events, trades) comes from `analyst.py ticker X`.
"""
from __future__ import annotations

import argparse
import csv
import hashlib
import re
import sys
from datetime import date, datetime
from pathlib import Path

JOURNAL = Path("journal")
OPEN_STATES = {"", "开着"}
SNIPPET = 200
QUOTED = 20            # newest mention lines quoted in layer 3
LAST_TIMELINE = 5
LAST_VERDICTS = 3
HYP = re.compile(r"\*\*假设\s+(H-[A-Za-z0-9.\-]+?-\d+)(?:｜([^*]+))?\*\*")


# --- journal readers ---------------------------------------------------------------------------------------------

def falsifiers(cutoff: str | None = None) -> list[dict]:
    """Rows of journal/falsifiers.md: 编号 | 写于 | 解释 | 证伪条件 | 检查期限 | 状态 | 结果; written on / before cutoff."""
    path = JOURNAL / "falsifiers.md"
    if not path.exists():
        return []
    out = []
    for line in path.read_text(encoding="utf-8").splitlines():
        cells = [c.strip() for c in line.strip().strip("|").split("|")]
        if line.strip().startswith("|") and cells and re.fullmatch(r"F\d{3,}", cells[0]):
            cells += [""] * (7 - len(cells))
            f = dict(zip(("id", "written", "claim", "condition", "due", "state", "result"), cells))
            if cutoff is None or written_on_or_before(f["written"], cutoff):
                out.append(f)
    return out


def written_on_or_before(written: str, cutoff: str) -> bool:
    m = re.match(r"(?:(\d{4})-)?(\d{2})-(\d{2})", written)
    if not m:
        return True
    year = m.group(1) or cutoff[:4]
    d = f"{year}-{m.group(2)}-{m.group(3)}"
    if not m.group(1) and d > cutoff and int(m.group(2)) > int(cutoff[5:7]):
        d = f"{int(year) - 1}-{m.group(2)}-{m.group(3)}"        # December row read with a January cutoff
    return d <= cutoff


def is_open(f: dict) -> bool:
    return f["state"] in OPEN_STATES


def watch_sections(text: str) -> dict[str, str]:
    parts = re.split(r"^## ", text, flags=re.M)
    return {p.split("\n", 1)[0].strip(): p.split("\n", 1)[1] if "\n" in p else "" for p in parts[1:]}


def hypotheses(text: str) -> list[tuple[str, str, bool]]:
    """(id, text up to the next hypothesis, open?) for each `**假设 H-…[｜类型]**` in a watch file."""
    out = []
    for name, body in watch_sections(text).items():
        for m in HYP.finditer(body):
            nxt = HYP.search(body, m.end())
            chunk = body[m.start(): nxt.start() if nxt else len(body)].strip()
            out.append((m.group(1), chunk, name.startswith("开着")))
    return out


def watch_text(key: str) -> str:
    w = JOURNAL / "watch" / f"{key}.md"
    return w.read_text(encoding="utf-8") if w.exists() else ""


def members(theme: str) -> list[str]:
    text = watch_text(theme)
    m = re.search(r"^-\s*成员：(.+)$", text, re.M) or re.match(r"#[^（(\n]*[（(]([^）)\n]+)[）)]", text)
    return re.findall(r"(?<![A-Za-z0-9])[A-Z][A-Z0-9.]{0,5}(?![A-Za-z0-9])", m.group(1)) if m else []


def themes_of(key: str) -> list[str]:
    return [p.stem for p in sorted((JOURNAL / "watch").glob("theme-*.md")) if key in members(p.stem)]


def aliases(key: str, extra: list[str]) -> list[str]:
    names = list(extra)
    m = re.match(r"#\s*[^（(\n]+[（(]([^）)\n]+)[）)]", watch_text(key))
    if m and not key.startswith("theme-"):
        names.append(m.group(1).strip())
    for n in list(names):
        first = n.split()[0]
        if len(first) >= 4 and first not in names:
            names.append(first)
    return names


def matcher(key: str, names: list[str]):
    pats = [re.compile(re.escape(n), re.I) for n in names]
    if key.startswith("theme-") or len(key) > 1:
        tick = re.compile(rf"(?<![A-Za-z0-9$/\-]){re.escape(key)}(?![A-Za-z0-9])")
    else:   # one letter: only as a word of its own next to spaces, CJK or punctuation (not "S&P")
        tick = re.compile(rf"(?:(?<=^)|(?<=[\s（(｜|、，：]))(?:\*\*)?{re.escape(key)}(?:\*\*)?(?=[\s）)｜|、，：（(])")

    def hit(line: str, own_file: bool) -> bool:
        if any(p.search(line) for p in pats):
            return True
        return bool(tick.search(line)) or (len(key) == 1 and own_file and line.strip() != "")
    return hit


def line_date(path: Path, line: str) -> str:
    m = re.match(r"\s*[-*]\s*(\d{4}-\d{2}-\d{2})", line) or re.match(r"(\d{4}-\d{2}-\d{2})", path.name)
    return m.group(1) if m else "----------"


def mentions(key: str, names: list[str], cutoff: str) -> list[tuple[str, str, int, str]]:
    hit = matcher(key, names)
    files = sorted(JOURNAL.glob("*.md")) + sorted((JOURNAL / "watch").glob("*.md"))
    out = []
    for f in files:
        if f.name == "falsifiers.md" or f == JOURNAL / "watch" / f"{key}.md":
            continue
        fd = re.match(r"(\d{4}-\d{2}-\d{2})", f.name)
        if fd and fd.group(1) > cutoff:
            continue
        own = bool(re.search(rf"-{re.escape(key)}(-|\.md)", f.name))
        for i, line in enumerate(f.read_text(encoding="utf-8").splitlines(), 1):
            if line.strip() and hit(line, own):
                d = line_date(f, line)
                if d <= cutoff or d.startswith("-"):
                    out.append((d, str(f), i, line.strip()[:SNIPPET]))
    return sorted(out)


def shadow(key: str, cutoff: str) -> list[dict]:
    path = JOURNAL / "shadow.csv"
    if not path.exists():
        return []
    with path.open(encoding="utf-8") as f:
        return [r for r in csv.DictReader(f)
                if key in (r.get("ticker") or "").split("/") and (r.get("date") or "") <= cutoff]


def heading_part(text: str, label: str) -> str | None:
    """The part under a heading or bold-label line containing `label`, up to the next heading / bold label."""
    m = re.search(rf"^(?:#+[^\n]*{label}[^\n]*|\*\*[^*\n]*{label}[^*\n]*\*\*[^\n]*)$", text, re.M)
    if not m:
        return None
    nxt = re.search(r"^(#+ |\*\*[^*\n]+\*\*\s*[：:]?\s*$)", text[m.end() + 1:], re.M)
    return text[m.start(): m.end() + 1 + (nxt.start() if nxt else len(text) - m.end() - 1)].strip()


def latest(kind: str, cutoff: str) -> Path | None:
    pat = r"\d{4}-\d{2}-\d{2}-weekly\.md" if kind == "weekly" else r"\d{4}-\d{2}-\d{2}\.md"
    files = sorted(p for p in JOURNAL.glob("*.md") if re.fullmatch(pat, p.name) and p.name[:10] <= cutoff)
    return files[-1] if files else None


def fmt_f(f: dict) -> str:
    return (f"- {f['id']}｜写于 {f['written']}｜{f['claim']}｜条件：{f['condition']}｜期限 {f['due']}｜"
            f"{f['state'] or '开着'}｜{f['result']}")


def fmt_s(r: dict) -> str:
    return (f"- {r.get('date')}｜{r.get('origin') or ''}｜{r.get('depth') or ''}｜{r.get('verdict') or ''}｜"
            f"{r.get('main_reason') or ''}｜{r.get('note') or ''}")


# --- blocks ------------------------------------------------------------------------------------------------------

def stock_block(key: str, extra: list[str], cutoff: str, today: str) -> tuple[list[str], list[str]]:
    names = aliases(key, extra)
    text = watch_text(key)
    secs = watch_sections(text) if text else {}
    hyps = hypotheses(text) if text else []
    hit = matcher(key, names)
    fs = [f for f in falsifiers(cutoff) if hit(f["claim"] + " " + f["condition"], False)]
    rows = shadow(key, cutoff)
    open_ids = [h for h, _, op in hyps if op] + [f["id"] for f in fs if is_open(f)]

    L = [f"## {key}" + (f"（{'、'.join(names)}）" if names else "")]
    L.append("### 第一层（必读）")
    if text:
        stamp = "（今天的版本）" if cutoff < today else ""
        L += [f"#### 档案 journal/watch/{key}.md 现状{stamp}", secs.get("现状", "（无现状）").strip()]
        L += ["#### 开着的假设"] + ([c for _, c, op in hyps if op] or ["（无）"])
    else:
        L += ["#### 档案", f"（没有 journal/watch/{key}.md：第一次记录）"]
    L += ["#### 开着的证伪项（提到它的）"] + ([fmt_f(f) for f in fs if is_open(f)] or ["（无）"])
    for th in ([] if key.startswith("theme-") else themes_of(key)):
        t_open = [(h, c) for h, c, op in hypotheses(watch_text(th)) if op]
        open_ids += [h for h, _ in t_open if h not in open_ids]
        L += [f"#### 所属主题 {th} 的开着的假设"] + ([c for _, c in t_open] or ["（无）"])
    if key.startswith("theme-"):
        for m in members(key):
            m_open = [(h, c) for h, c, op in hypotheses(watch_text(m)) if op]
            m_rows = shadow(m, cutoff)
            open_ids += [h for h, _ in m_open if h not in open_ids]
            L += [f"#### 成员 {m}：判断 {len(m_rows)} 条，最近：" + (fmt_s(m_rows[-1])[2:] if m_rows else "无")]
            L += [c for _, c in m_open]
    L += [f"#### 最近的判断（shadow.csv，最近 {LAST_VERDICTS} 条）"] + ([fmt_s(r) for r in rows[-LAST_VERDICTS:]] or ["（无）"])
    if text:
        timeline = next((v for k, v in secs.items() if k.startswith("事件时间线")), "")
        entries = [ln for ln in timeline.splitlines() if ln.strip().startswith("-") and line_date(Path("x"), ln) <= cutoff]
        L += [f"#### 事件时间线（共 {len(entries)} 条，最近 {LAST_TIMELINE} 条）"] + entries[-LAST_TIMELINE:]

    L.append("### 第二层（相关时读）")
    if text:
        summary = next((v for k, v in secs.items() if k.startswith("长期摘要")), "")
        L += ["#### 长期摘要", summary.strip() or "（无）"]
        L += ["#### 已关闭的假设"] + ([c for _, c, op in hyps if not op] or ["（无）"])
    L += ["#### 已结论的证伪项（提到它的）"] + ([fmt_f(f) for f in fs if not is_open(f)] or ["（无）"])
    L += [f"#### 全部判断（shadow.csv，{len(rows)} 条）"] + ([fmt_s(r) for r in rows] or ["（无）"])

    ms = mentions(key, names, cutoff)
    by_file: dict[str, list[int]] = {}
    for _, f, i, _ in ms:
        by_file.setdefault(f, []).append(i)
    L.append(f"### 第三层（追溯：{len(ms)} 行，{len(by_file)} 个文件）")
    L += ["#### 文件索引"] + ([f"- {f}：第 {'、'.join(map(str, ls[:12]))}{' …' if len(ls) > 12 else ''} 行（{len(ls)}）"
                              for f, ls in by_file.items()] or ["（无）"])
    L += [f"#### 最新 {min(QUOTED, len(ms))} 行原文"] + [f"- {d}｜{f}:{i}｜{s}" for d, f, i, s in ms[-QUOTED:]]
    return L, open_ids


def market_block(cutoff: str) -> tuple[list[str], list[str]]:
    fs = falsifiers(cutoff)
    opened = [f for f in fs if is_open(f)]
    L = ["## market", "### 第一层（必读）", "#### 开着的证伪项（每一条都要在记忆复核表里写本次状态）"]
    L += [fmt_f(f) for f in opened] or ["（无）"]
    c = latest("close", cutoff)
    part = heading_part(c.read_text(encoding="utf-8"), "明天验证什么") if c else None
    L += [f"#### 上一份收盘笔记 {c or '（无）'}：明天验证什么", part or "⚠️ 没找到「明天验证什么」一节"]
    h = latest("weekly", cutoff)
    part = heading_part(h.read_text(encoding="utf-8"), "下周日历") if h else None
    L += [f"#### 上一份周复盘 {h or '（无）'}：下周日历", part or "⚠️ 没找到「下周日历」一节"]
    idx = JOURNAL / "watch" / "INDEX.md"
    if idx.exists():
        L += ["#### 观察索引（今天的版本）",
              "\n".join(ln for ln in idx.read_text(encoding="utf-8").splitlines() if ln.startswith("|"))]
    closed = [f for f in fs if not is_open(f)]
    L += [f"### 第二层：已结论的证伪项（{len(closed)} 条，最近 10 条）"]
    L += [f"- {f['id']}｜{f['written']}｜{f['claim'][:80]}｜{f['state']}" for f in closed[-10:]] or ["（无）"]
    return L, [f["id"] for f in opened]


def build(keys: list[str], alias: dict[str, list[str]], cutoff: str, now: datetime) -> tuple[str, Path]:
    today = now.date().isoformat()
    body, open_ids = [], []
    for k in keys:
        lines, ids = market_block(cutoff) if k == "market" else stock_block(k, alias.get(k, []), cutoff, today)
        body += lines + [""]
        open_ids += [i for i in ids if i not in open_ids]
    text = "\n".join(body)
    head = [f"# 回忆包（截至 {cutoff}）", f"keys: {', '.join(keys)}", f"open_ids: {', '.join(open_ids) or '无'}",
            f"generated_at: {now.isoformat(timespec='seconds')}", f"cutoff: {cutoff}",
            f"sha256: {hashlib.sha256(text.encode('utf-8')).hexdigest()[:16]}", "",
            "读法：先第一层，再按需要读第二、三层；先写下冻结的假设和削弱条件，再独立看今天的新证据，最后比较。"
            "open_ids 每一条都要在笔记的「记忆复核」表里写本次状态、新证据和影响。", ""]
    name = "-".join(k.replace("/", "_") for k in keys)[:80]
    path = JOURNAL / "data" / f"recall_{cutoff}_{now:%H%M%S}_{name}.md"
    n = 1
    while path.exists():
        n += 1
        path = path.with_name(f"recall_{cutoff}_{now:%H%M%S}-{n}_{name}.md")
    return "\n".join(head) + text, path


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument("keys", nargs="+", help="tickers, watch file stems (theme-pqc) or 'market'")
    ap.add_argument("--alias", action="append", default=[], help="KEY=Company name (repeatable)")
    ap.add_argument("--cutoff", "--date", dest="cutoff", default=None,
                    help="YYYY-MM-DD: only what the journal held on or before this date (default today)")
    a = ap.parse_args(argv)
    now = datetime.now().astimezone()
    cutoff = a.cutoff or now.date().isoformat()
    alias: dict[str, list[str]] = {}
    for s in a.alias:
        k, _, v = s.partition("=")
        alias.setdefault(k.strip().upper(), []).append(v.strip())
    keys = [k if k == "market" or k.startswith("theme-") else k.upper() for k in a.keys]
    text, path = build(keys, alias, cutoff, now)
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(text, encoding="utf-8")
    print(path)
    return 0


if __name__ == "__main__":
    sys.exit(main())

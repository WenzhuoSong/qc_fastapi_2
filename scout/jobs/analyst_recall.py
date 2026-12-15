"""Recall pack for the analyst: what the journal already says about a stock, a theme or the market (analyst tool).

    .venv/bin/python -m scout.jobs.analyst_recall ULTA
    .venv/bin/python -m scout.jobs.analyst_recall CHWY LULU theme-govit --alias CHWY=Chewy
    .venv/bin/python -m scout.jobs.analyst_recall market
    .venv/bin/python -m scout.jobs.analyst_recall market --cutoff 2026-12-01      # replay: as known on that date

Reads `journal/` only (no database, no network). Each call starts one **run**: it prints the run id and writes a new
snapshot `journal/data/recall_<date>_<HHMMSS>-<rand>_<keys>.md` (created exclusively, never overwritten) and a
`recall` event in `journal/record_log.jsonl`. The header (`run_id`, `mode`, `keys`, `open_ids`, `open_ids_by_key`,
`generated_at`, `cutoff`, `sha256` of everything after the `---` line) is what `analyst_check` verifies; the note
cites the run id, and every write of the analysis goes through `analyst_record --run <run_id>`.

Layers, in reading order: 1 必读 (现状, open hypotheses incl. the stock's themes, open falsifiers naming it, last
verdicts and timeline lines; for `market`: open falsifiers, the last close note's 明天验证什么, the last weekly's
下周日历 by heading, the watch index), 2 相关 (长期摘要, closed hypotheses and falsifiers, every verdict; a theme adds
each member's verdicts, open hypotheses and open falsifiers), 3 追溯 (an index of every earlier note line that
mentions the key, newest quoted).

**Replay mode** (`--cutoff` before today) shows only what was known on the cutoff date: notes and timeline lines
dated on or before it (undated lines dropped), shadow rows by date, hypotheses frozen by then and closed only if
closed by then, falsifiers written by then with their state rebuilt from `record_log.jsonl` events, or for older
rows from the dated fragments of their result text (an undated sentence takes the date before it; text of unknown
date is hidden; a row whose verdict came later shows as 开着); 现状, 长期摘要
and the watch index are left out (only today's version exists). A replay run is read-only (analyst_record refuses
it, analyst_check refuses its pack as evidence for a live note). What it cannot see: a note edited after its date
(the journal has no history before the event log) — say so when a replay is used to judge past research.
"""
from __future__ import annotations

import argparse
import csv
import hashlib
import json
import re
import secrets
import sys
from datetime import date, datetime
from pathlib import Path

from scout.jobs import analyst_record as rec

JOURNAL = Path("journal")
OPEN_STATES = {"", "开着"}
SNIPPET = 200
QUOTED = 20
LAST_TIMELINE = 5
LAST_VERDICTS = 3
HYP = re.compile(r"\*\*假设\s+(H-[A-Za-z0-9.\-]+?-\d+)(?:｜([^*]+))?\*\*")


# --- dates -------------------------------------------------------------------------------------------------------

def first_year() -> int:
    """The year the journal starts (earliest dated note); falsifier rows without a year count on from it."""
    years = [int(p.name[:4]) for p in JOURNAL.glob("*.md") if re.match(r"\d{4}-\d{2}-\d{2}", p.name)]
    return min(years) if years else date.today().year


def mmdd_dates(text: str, year: int, after_month: int | None = None) -> list[str]:
    out = []
    for m in re.finditer(r"(?<!\d)(\d{2})-(\d{2})(?!\d)", text):
        mo = int(m.group(1))
        if not 1 <= mo <= 12:
            continue
        y = year + (1 if after_month is not None and mo < after_month - 6 else 0)
        out.append(f"{y}-{m.group(1)}-{m.group(2)}")
    return out


# --- falsifiers --------------------------------------------------------------------------------------------------

def falsifiers(cutoff: str | None = None, replay: bool = False) -> list[dict]:
    """Rows of journal/falsifiers.md (编号 | 写于 | 解释 | 证伪条件 | 检查期限 | 状态 | 结果), each with `written_date`
    (years assigned in file order from the journal's first year, rolling over when the month goes back). With
    `cutoff`, only rows written by then; in replay mode the state and result are rebuilt as of the cutoff."""
    path = JOURNAL / "falsifiers.md"
    if not path.exists():
        return []
    rows, year, last_month = [], first_year(), 0
    for line in path.read_text(encoding="utf-8").splitlines():
        cells = [c.strip() for c in line.strip().strip("|").split("|")]
        if not (line.strip().startswith("|") and cells and re.fullmatch(r"F\d{3,}", cells[0])):
            continue
        cells += [""] * (7 - len(cells))
        f = dict(zip(("id", "written", "claim", "condition", "due", "state", "result"), cells))
        m = re.match(r"(?:(\d{4})-)?(\d{2})-(\d{2})", f["written"])
        if m:
            mo = int(m.group(2))
            if m.group(1):
                year = int(m.group(1))
            elif mo < last_month - 6:
                year += 1
            last_month = mo
            f["written_date"] = f"{year}-{m.group(2)}-{m.group(3)}"
        else:
            f["written_date"] = ""
        rows.append(f)
    if cutoff is None:
        return rows
    rows = [f for f in rows if not f["written_date"] or f["written_date"] <= cutoff]
    if replay:          # a row exists from the day the tool recorded it, whatever date was written in it
        recorded = {e["id"]: e.get("recorded") or rec.ny_date(e["ts"]) for e in rec.events()
                    if e.get("op") == "falsifier.add"}
        rows = [f for f in rows if recorded.get(f["id"], "") <= cutoff]
    return [as_of(f, cutoff) for f in rows] if replay else rows


def dated_parts(text: str, year: int, month: int) -> list[tuple[str, str]]:
    """Split a result cell into (date, fragment): fragments split at ；/; and each dated by its own leading MM-DD,
    else the previous fragment's date; fragments before any date get '' (unknown)."""
    out, cur = [], ""
    for p in (x for x in re.split(r"[；;]", text) if x.strip()):
        ds = mmdd_dates(p.strip()[:12], year, month)
        if ds and re.match(r"\s*(?:\d{4}-)?\d{2}-\d{2}", p):
            cur = ds[0]
        out.append((cur, p))
    return out


def text_as_of(state: str, result: str, f: dict, cutoff: str) -> tuple[str, str]:
    """A state / result text as known at the end of `cutoff`: fragments dated later or undated are dropped; a
    verdict state stands only when the last kept fragment was dated and nothing was dropped after it."""
    year = int(f["written_date"][:4]) if f["written_date"] else first_year()
    month = int(f["written_date"][5:7]) if f["written_date"] else 1
    parts = dated_parts(result, year, month)
    kept = [p for d, p in parts if d and d <= cutoff]
    if state not in OPEN_STATES and len(kept) < len(parts):
        state = f"开着（截至 {cutoff}）"
    elif state not in OPEN_STATES and not kept:
        state = f"开着（截至 {cutoff}）"
    return state, "；".join(kept)


def as_of(f: dict, cutoff: str) -> dict:
    """The row as it stood at the end of `cutoff`. Rows touched by analyst_record: the logged baseline (text before
    the first logged update, dated as below) plus logged updates up to the cutoff (New York dates). Older rows: the
    dated fragments of the result text."""
    f = dict(f)
    evs = [e for e in rec.events() if e.get("id") == f["id"]
           and e.get("op") in ("falsifier.add", "falsifier.baseline", "falsifier.update")]
    if not evs:
        f["state"], f["result"] = text_as_of(f["state"], f["result"], f, cutoff)
        return f
    base = next((e for e in evs if e["op"] == "falsifier.baseline"), None)
    state, result = text_as_of(base["state"], base["result"], f, cutoff) if base else ("开着", "")
    for e in evs:
        if e["op"] == "falsifier.update" and rec.ny_date(e["ts"]) <= cutoff:
            state = e["state"]
            result = "；".join(x for x in (result, e["result"]) if x)
    f["state"], f["result"] = state, result
    return f


def is_open(f: dict) -> bool:
    return f["state"] in OPEN_STATES or f["state"].startswith("开着")


# --- watch files -------------------------------------------------------------------------------------------------

def watch_sections(text: str) -> dict[str, str]:
    parts = re.split(r"^## ", text, flags=re.M)
    return {p.split("\n", 1)[0].strip(): p.split("\n", 1)[1] if "\n" in p else "" for p in parts[1:]}


def hypotheses(text: str, cutoff: str | None = None) -> list[tuple[str, str, bool]]:
    """(id, text, open?) for each `**假设 H-…[｜类型]**`. With `cutoff`: only those frozen by then, and one closed
    after the cutoff counts as open (its result line removed)."""
    out = []
    for name, body in watch_sections(text).items():
        for m in HYP.finditer(body):
            nxt = HYP.search(body, m.end())
            chunk = body[m.start(): nxt.start() if nxt else len(body)].strip()
            is_open_ = name.startswith("开着")
            if cutoff:
                frozen = re.search(r"（(\d{4}-\d{2}-\d{2})[^）]*冻结", chunk)
                if frozen and frozen.group(1) > cutoff:
                    continue
                closed = re.search(r"\*\*结果\*\*：[^（\n]*（(\d{4}-\d{2}-\d{2})）", chunk)
                if not is_open_ and closed and closed.group(1) > cutoff:
                    is_open_, chunk = True, chunk[: closed.start()].strip()
            out.append((m.group(1), chunk, is_open_))
    return out


def watch_text(key: str, cutoff: str | None = None) -> str:
    w = JOURNAL / "watch" / f"{key}.md"
    if not w.exists():
        return ""
    text = w.read_text(encoding="utf-8")
    if cutoff:
        first = re.search(r"首次记录：(\d{4}-\d{2}-\d{2})", text)
        if first and first.group(1) > cutoff:
            return ""
    return text


def members(theme: str, cutoff: str | None = None) -> list[str]:
    """A theme's members (structured `- 成员：` line, else the title's parentheses); none before the theme existed.
    Replays use today's member list for a theme that existed then (the list has no history of its own)."""
    from scout.jobs.analyst_check import member_list
    text = watch_text(theme, cutoff)
    m = re.search(r"^-\s*成员：(.+)$", text, re.M) or re.match(r"#[^（(\n]*[（(]([^）)\n]+)[）)]", text)
    return member_list(m.group(1)) if m else []


def themes_of(key: str, cutoff: str | None = None) -> list[str]:
    return [p.stem for p in sorted((JOURNAL / "watch").glob("theme-*.md")) if key in members(p.stem, cutoff)]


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
    return m.group(1) if m else ""


def late_lines(cutoff: str) -> set[tuple[str, str]]:
    """(watch key, timeline line) pairs first written after `cutoff` (New York date of the first logged write,
    whatever date the line shows): every replay path hides them."""
    first: dict[tuple[str, str], str] = {}
    for e in rec.events():
        if e.get("op") == "timeline" and not e.get("repeat"):
            k = (e.get("key", ""), (e.get("line") or "").strip())
            d = e.get("recorded") or rec.ny_date(e["ts"])
            first[k] = min(first.get(k, d), d)
    return {k for k, d in first.items() if d > cutoff}


def mentions(key: str, names: list[str], cutoff: str, replay: bool) -> list[tuple[str, str, int, str]]:
    hit = matcher(key, names)
    files = sorted(JOURNAL.glob("*.md")) + sorted((JOURNAL / "watch").glob("*.md"))
    out = []
    late = late_lines(cutoff) if replay else set()
    for f in files:
        if f.name == "falsifiers.md" or f == JOURNAL / "watch" / f"{key}.md":
            continue
        fd = re.match(r"(\d{4}-\d{2}-\d{2})", f.name)
        if fd and fd.group(1) > cutoff:
            continue
        own = bool(re.search(rf"-{re.escape(key)}(-|\.md)", f.name))
        for i, line in enumerate(f.read_text(encoding="utf-8").splitlines(), 1):
            if line.strip() and hit(line, own):
                if f.parent.name == "watch" and (f.stem, line.strip()) in late:
                    continue
                d = line_date(f, line)
                if (d and d <= cutoff) or (not d and not replay):
                    out.append((d or "----------", str(f), i, line.strip()[:SNIPPET]))
    return sorted(out)


def shadow(key: str, cutoff: str) -> list[dict]:
    path = JOURNAL / "shadow.csv"
    if not path.exists():
        return []
    with path.open(encoding="utf-8") as f:
        return [r for r in csv.DictReader(f)
                if key in (r.get("ticker") or "").split("/") and (r.get("date") or "") <= cutoff]


def heading_part(text: str, label: str) -> str | None:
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

def falsifiers_for(key: str, names: list[str], cutoff: str, replay: bool) -> list[dict]:
    hit = matcher(key, names)
    return [f for f in falsifiers(cutoff, replay) if hit(f["claim"] + " " + f["condition"], False)]


def stock_block(key: str, extra: list[str], cutoff: str, replay: bool) -> tuple[list[str], list[str]]:
    names = aliases(key, extra)
    cut = cutoff if replay else None
    text = watch_text(key, cut)
    secs = watch_sections(text) if text else {}
    hyps = hypotheses(text, cut) if text else []
    fs = falsifiers_for(key, names, cutoff, replay)
    rows = shadow(key, cutoff)
    open_ids = [h for h, _, op in hyps if op] + [f["id"] for f in fs if is_open(f)]

    L = [f"## {key}" + (f"（{'、'.join(names)}）" if names else "")]
    L.append("### 第一层（必读）")
    if text:
        if replay:
            L += [f"#### 档案 journal/watch/{key}.md", "（回放模式：现状只有今天的版本，不显示）"]
        else:
            L += [f"#### 档案 journal/watch/{key}.md 现状", secs.get("现状", "（无现状）").strip()]
        L += ["#### 开着的假设"] + ([c for _, c, op in hyps if op] or ["（无）"])
    else:
        L += ["#### 档案", f"（没有 journal/watch/{key}.md：第一次记录）"]
    L += ["#### 开着的证伪项（提到它的）"] + ([fmt_f(f) for f in fs if is_open(f)] or ["（无）"])
    for th in ([] if key.startswith("theme-") else themes_of(key, cut)):
        t_open = [(h, c) for h, c, op in hypotheses(watch_text(th, cut), cut) if op]
        open_ids += [h for h, _ in t_open if h not in open_ids]
        L += [f"#### 所属主题 {th} 的开着的假设"] + ([c for _, c in t_open] or ["（无）"])
        if replay:
            L.append("（回放：主题成员名单没有历史版本，这里按今天的名单把本股归入该主题）")
    if key.startswith("theme-") and text:
        if replay:
            L.append("（回放：主题成员名单没有历史版本，下面用的是今天的名单）")
        for m in members(key, cut):
            m_open = [(h, c) for h, c, op in hypotheses(watch_text(m, cut), cut) if op]
            m_fs = [f for f in falsifiers_for(m, aliases(m, []), cutoff, replay) if is_open(f)]
            m_rows = shadow(m, cutoff)
            open_ids += [h for h, _ in m_open if h not in open_ids] + [f["id"] for f in m_fs if f["id"] not in open_ids]
            L += [f"#### 成员 {m}：判断 {len(m_rows)} 条，最近：" + (fmt_s(m_rows[-1])[2:] if m_rows else "无")]
            L += [c for _, c in m_open] + [fmt_f(f) for f in m_fs]
    L += [f"#### 最近的判断（shadow.csv，最近 {LAST_VERDICTS} 条）"] + ([fmt_s(r) for r in rows[-LAST_VERDICTS:]] or ["（无）"])
    if text:
        timeline = next((v for k, v in secs.items() if k.startswith("事件时间线")), "")
        later = {ln for k, ln in late_lines(cutoff) if k == key} if replay else set()
        entries = [ln for ln in timeline.splitlines() if ln.strip().startswith("-")
                   and (line_date(Path("x"), ln) or "9999") <= cutoff and ln.strip() not in later]
        L += [f"#### 事件时间线（共 {len(entries)} 条，最近 {LAST_TIMELINE} 条）"] + entries[-LAST_TIMELINE:]

    L.append("### 第二层（相关时读）")
    if text:
        summary = next((v for k, v in secs.items() if k.startswith("长期摘要")), "")
        L += ["#### 长期摘要", "（回放模式：不显示）" if replay else (summary.strip() or "（无）")]
        L += ["#### 已关闭的假设"] + ([c for _, c, op in hyps if not op] or ["（无）"])
    L += ["#### 已结论的证伪项（提到它的）"] + ([fmt_f(f) for f in fs if not is_open(f)] or ["（无）"])
    L += [f"#### 全部判断（shadow.csv，{len(rows)} 条）"] + ([fmt_s(r) for r in rows] or ["（无）"])

    ms = mentions(key, names, cutoff, replay)
    by_file: dict[str, list[int]] = {}
    for _, f, i, _ in ms:
        by_file.setdefault(f, []).append(i)
    L.append(f"### 第三层（追溯：{len(ms)} 行，{len(by_file)} 个文件）")
    L += ["#### 文件索引"] + ([f"- {f}：第 {'、'.join(map(str, ls[:12]))}{' …' if len(ls) > 12 else ''} 行（{len(ls)}）"
                              for f, ls in by_file.items()] or ["（无）"])
    L += [f"#### 最新 {min(QUOTED, len(ms))} 行原文"] + [f"- {d}｜{f}:{i}｜{s}" for d, f, i, s in ms[-QUOTED:]]
    return L, open_ids


def market_block(cutoff: str, replay: bool) -> tuple[list[str], list[str]]:
    fs = falsifiers(cutoff, replay)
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
    if idx.exists() and not replay:
        L += ["#### 观察索引",
              "\n".join(ln for ln in idx.read_text(encoding="utf-8").splitlines() if ln.startswith("|"))]
    closed = [f for f in fs if not is_open(f)]
    L += [f"### 第二层：已结论的证伪项（{len(closed)} 条，最近 10 条）"]
    L += [f"- {f['id']}｜{f['written']}｜{f['claim'][:80]}｜{f['state']}" for f in closed[-10:]] or ["（无）"]
    return L, [f["id"] for f in opened]


def build(keys: list[str], alias: dict[str, list[str]], cutoff: str, stamp: datetime,
          run_id: str | None = None) -> tuple[str, Path, str]:
    today = stamp.date().isoformat()
    replay = cutoff < today
    run_id = run_id or f"{stamp:%Y%m%d-%H%M%S}-{secrets.token_hex(2)}"
    body, open_ids, by_key = [], [], []
    for k in keys:
        lines, ids = market_block(cutoff, replay) if k == "market" else stock_block(k, alias.get(k, []), cutoff, replay)
        body += lines + [""]
        open_ids += [i for i in ids if i not in open_ids]
        by_key.append(f"{k}={' '.join(ids) or '无'}")
    text = "\n".join(body)
    head = [f"# 回忆包（{'回放，截至 ' + cutoff if replay else '截至 ' + cutoff}）", f"run_id: {run_id}",
            f"mode: {'replay' if replay else 'live'}", f"keys: {', '.join(keys)}",
            f"open_ids: {', '.join(open_ids) or '无'}", f"open_ids_by_key: {'; '.join(by_key)}",
            f"generated_at: {stamp.isoformat(timespec='seconds')}", f"cutoff: {cutoff}",
            f"sha256: {hashlib.sha256(text.encode('utf-8')).hexdigest()[:16]}", "",
            "读法：先第一层，再按需要读第二、三层；先写下冻结的假设和削弱条件，再独立看今天的新证据，最后比较。"
            "笔记写 `run_id：" + run_id + "`，记忆复核表覆盖本笔记对象的 open_ids；所有写入用 analyst_record --run " + run_id + "。",
            "---", ""]
    name = "-".join(k.replace("/", "_") for k in keys)[:80]
    path = JOURNAL / "data" / f"recall_{cutoff}_{stamp:%H%M%S}-{run_id[-4:]}_{name}.md"
    return "\n".join(head) + text, path, run_id


def header(pack: str) -> dict[str, str]:
    """The pack's `name: value` header lines (everything above `---`); the checker compares them with the log."""
    head = pack.split("\n---\n", 1)[0]
    return {m.group(1): m.group(2).strip() for m in re.finditer(r"^([a-z_0-9]+):\s*(.*)$", head, re.M)}


def body_hash(pack: str) -> str | None:
    """sha256 (16 hex) of everything after the header's `---` line; None when the pack has no such line."""
    i = pack.find("\n---\n")
    return hashlib.sha256(pack[i + 5:].encode("utf-8")).hexdigest()[:16] if i >= 0 else None


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument("keys", nargs="+", help="tickers, watch file stems (theme-pqc) or 'market'")
    ap.add_argument("--alias", action="append", default=[], help="KEY=Company name (repeatable)")
    ap.add_argument("--cutoff", "--date", dest="cutoff", default=None,
                    help="YYYY-MM-DD; before today = replay mode (only what was known then)")
    a = ap.parse_args(argv)
    stamp = datetime.now().astimezone()
    cutoff = a.cutoff or stamp.date().isoformat()
    alias: dict[str, list[str]] = {}
    for s in a.alias:
        k, _, v = s.partition("=")
        alias.setdefault(k.strip().upper(), []).append(v.strip())
    keys = [k if k == "market" or k.startswith("theme-") else k.upper() for k in a.keys]
    for _ in range(5):
        text, path, run_id = build(keys, alias, cutoff, stamp)
        path.parent.mkdir(parents=True, exist_ok=True)
        try:
            with open(path, "x", encoding="utf-8") as f:     # exclusive: two runs never share a file
                f.write(text)
            break
        except FileExistsError:
            continue
    else:
        raise SystemExit("could not create a unique recall file")
    with rec.locked():
        head = header(text)
        rec.log_event(run_id, "recall", keys=keys, path=str(path), cutoff=cutoff, mode=head.get("mode"),
                      sha256=body_hash(text), open_ids=head.get("open_ids", ""), header=head)
    print(f"run_id: {run_id}\n{path}")
    return 0


if __name__ == "__main__":
    sys.exit(main())

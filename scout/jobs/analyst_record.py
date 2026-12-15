"""Write the analyst's memory: ids, states and watch files, under one lock (analyst tool).

    .venv/bin/python -m scout.jobs.analyst_record falsifier add --written 12-16 --kind 预期 \\
        --claim "S 的 +20% 不会持续跑赢 IGV" --condition "到 2027-01-05 跑赢 IGV 超过 5 个百分点" --due 2027-01-05
    .venv/bin/python -m scout.jobs.analyst_record falsifier update F013 --state 开着 --result "12-16：相对 IGV +1.2%"
    .venv/bin/python -m scout.jobs.analyst_record hypothesis add ULTA --type 经营 --text "…" --weakens "…" \\
        --window "20 个交易日，至 2027-01-14" --benchmark XRT
    .venv/bin/python -m scout.jobs.analyst_record hypothesis close H-ULTA-1 --outcome 削弱 --note "…"
    .venv/bin/python -m scout.jobs.analyst_record timeline ULTA --text "收盘 631.53 … → 对 H-ULTA-1：无关"
    .venv/bin/python -m scout.jobs.analyst_record watch new CHWY --title Chewy --kind 个股 --direction 看多 \\
        --status 活跃 --source "EDGAR 8-K 2.02" --plan "计划未覆盖" --next 2026-12-20 [--members "A、B"]

Every write takes `journal/.analyst_record.lock`, reads the file fresh, and replaces it atomically, so scheduled
runs and a live session cannot hand out the same id or lose each other's lines. Ids are the highest existing + 1 and
never reused. States are checked by kind (user's decision 2026-12-16, after the review): an explanation is never
"成立" — 获得支持 / 与观察一致 / 出现反证 / 无法区分 / 证据不足; only 预期 lines (direction, threshold, deadline in
advance) take 成立 / 被证伪 / 过期 and count toward a hit rate; 事实 lines are 属实 / 不属实. Hypotheses carry a type
— 经营 (does the business do it), 定价 (did the market under-price it against frozen expectations), 价格 (relative
return in a window vs a benchmark) — judged separately. Prints the id or the file written.
"""
from __future__ import annotations

import argparse
import fcntl
import os
import re
import sys
import tempfile
from contextlib import contextmanager
from datetime import datetime
from pathlib import Path

JOURNAL = Path("journal")
KINDS = ("事实", "解释", "预期")
STATES = {
    "事实": {"开着", "属实", "不属实"},
    "解释": {"开着", "获得支持", "与观察一致", "出现反证", "无法区分", "证据不足"},
    "预期": {"开着", "成立", "被证伪", "过期"},
}
LEGACY_STATES = {"开着", "成立", "被证伪", "过期", "部分成立", "获得支持", "出现反证", "证据不足"}
HYP_TYPES = ("经营", "定价", "价格")
HYP_OUTCOMES = ("成立", "削弱", "被证伪", "过期")
WATCH_SECTIONS = ("现状", "长期摘要", "开着的假设", "事件时间线（只追加）", "已关闭")


@contextmanager
def locked():
    JOURNAL.mkdir(exist_ok=True)
    with open(JOURNAL / ".analyst_record.lock", "w") as fh:
        fcntl.flock(fh, fcntl.LOCK_EX)
        try:
            yield
        finally:
            fcntl.flock(fh, fcntl.LOCK_UN)


def write_atomic(path: Path, text: str) -> None:
    fd, tmp = tempfile.mkstemp(dir=path.parent, prefix=f".{path.name}.")
    with os.fdopen(fd, "w", encoding="utf-8") as f:
        f.write(text)
    os.replace(tmp, path)


def today() -> str:
    return datetime.now().astimezone().date().isoformat()


# --- falsifiers --------------------------------------------------------------------------------------------------

def kind_of(claim: str) -> str | None:
    m = re.match(r"\s*(事实|解释|预期)\s*[：:]", claim)
    return m.group(1) if m else None


def falsifier_add(written: str, kind: str, claim: str, condition: str, due: str) -> str:
    if kind not in KINDS:
        raise SystemExit(f"--kind must be one of {KINDS}")
    for name, v in (("claim", claim), ("condition", condition), ("due", due), ("written", written)):
        if not v.strip() or "|" in v:
            raise SystemExit(f"--{name} must be non-empty and contain no '|'")
    if kind == "预期" and not re.search(r"\d", condition):
        raise SystemExit("a 预期 line needs a threshold or date in --condition, written in advance")
    path = JOURNAL / "falsifiers.md"
    with locked():
        text = path.read_text(encoding="utf-8")
        ids = [int(x) for x in re.findall(r"^\|\s*F(\d{3,})\s*\|", text, re.M)]
        fid = f"F{(max(ids) if ids else 0) + 1:03d}"
        row = f"| {fid} | {written} | {kind}：{claim.removeprefix(kind + '：')} | {condition} | {due} | 开着 | |"
        lines = text.rstrip("\n").splitlines()
        last = max((i for i, ln in enumerate(lines) if ln.startswith("|")), default=len(lines) - 1)
        lines.insert(last + 1, row)
        write_atomic(path, "\n".join(lines) + "\n")
    return fid


def falsifier_update(fid: str, state: str, result: str) -> str:
    path = JOURNAL / "falsifiers.md"
    with locked():
        lines = path.read_text(encoding="utf-8").splitlines()
        for i, ln in enumerate(lines):
            cells = [c.strip() for c in ln.strip().strip("|").split("|")]
            if ln.startswith("|") and cells and cells[0] == fid:
                cells += [""] * (7 - len(cells))
                kind = kind_of(cells[2])
                allowed = STATES[kind] if kind else LEGACY_STATES
                if state not in allowed:
                    raise SystemExit(f"{fid} is {kind or 'an unlabelled line'}: state must be one of {sorted(allowed)}")
                if "|" in result:
                    raise SystemExit("--result must contain no '|'")
                cells[5] = state
                cells[6] = "；".join(x for x in (cells[6], result.strip()) if x)
                lines[i] = "| " + " | ".join(cells[:7]) + " |"
                write_atomic(path, "\n".join(lines) + "\n")
                return fid
    raise SystemExit(f"{fid} not found in {path}")


# --- watch files -------------------------------------------------------------------------------------------------

def watch_path(key: str) -> Path:
    return JOURNAL / "watch" / f"{key}.md"


def split_sections(text: str) -> tuple[str, list[tuple[str, str]]]:
    parts = re.split(r"^## ", text, flags=re.M)
    return parts[0], [(p.split("\n", 1)[0].strip(), p.split("\n", 1)[1] if "\n" in p else "") for p in parts[1:]]


def join_sections(head: str, secs: list[tuple[str, str]]) -> str:
    return head + "".join(f"## {n}\n{b if b.endswith(chr(10)) else b + chr(10)}" for n, b in secs)


def section_index(secs: list[tuple[str, str]], prefix: str) -> int:
    for i, (n, _) in enumerate(secs):
        if n.startswith(prefix):
            return i
    raise SystemExit(f"watch file has no 「{prefix}」 section")


def strip_none(body: str) -> str:
    return re.sub(r"^（无）\s*$\n?", "", body, flags=re.M)


def hypothesis_add(key: str, htype: str, text: str, weakens: str, window: str, benchmark: str, evidence: str) -> str:
    if htype not in HYP_TYPES:
        raise SystemExit(f"--type must be one of {HYP_TYPES}")
    if htype == "价格" and not (window.strip() and benchmark.strip()):
        raise SystemExit("a 价格 hypothesis needs --window and --benchmark")
    path = watch_path(key)
    with locked():
        if not path.exists():
            raise SystemExit(f"{path} does not exist: create it with `watch new {key}` first")
        full = path.read_text(encoding="utf-8")
        nums = [int(n) for n in re.findall(rf"\*\*假设\s+H-{re.escape(key)}-(\d+)", full)]
        hid = f"H-{key}-{(max(nums) if nums else 0) + 1}"
        stamp = datetime.now().astimezone().strftime("%Y-%m-%d %H:%M")
        chunk = (f"**假设 {hid}｜{htype}**（{stamp} 冻结）：{text}\n\n"
                 + (f"**已核实证据**：{evidence}\n\n" if evidence else "")
                 + f"**什么结果会削弱它**：{weakens}\n\n"
                 + (f"**观察期限**：{window}" + (f"；基准：{benchmark}" if benchmark else "") + "\n\n" if window else ""))
        head, secs = split_sections(full)
        i = section_index(secs, "开着的假设")
        secs[i] = (secs[i][0], strip_none(secs[i][1]).rstrip("\n") + ("\n" if secs[i][1].strip() else "") + "\n" + chunk)
        write_atomic(path, join_sections(head, secs))
    return hid


def hypothesis_close(hid: str, outcome: str, note: str) -> str:
    if outcome not in HYP_OUTCOMES:
        raise SystemExit(f"--outcome must be one of {HYP_OUTCOMES}")
    m = re.fullmatch(r"H-(.+)-\d+", hid)
    if not m:
        raise SystemExit("hypothesis id looks like H-<KEY>-n")
    path = watch_path(m.group(1))
    with locked():
        head, secs = split_sections(path.read_text(encoding="utf-8"))
        i, j = section_index(secs, "开着的假设"), section_index(secs, "已关闭")
        body = secs[i][1]
        hm = re.search(rf"\*\*假设\s+{re.escape(hid)}(?:｜[^*]+)?\*\*", body)
        if not hm:
            raise SystemExit(f"{hid} is not open in {path}")
        nxt = re.search(r"\*\*假设\s+H-", body[hm.end():])
        end = hm.end() + nxt.start() if nxt else len(body)
        chunk = body[hm.start(): end].rstrip()
        rest = (body[: hm.start()] + body[end:]).strip()
        secs[i] = (secs[i][0], (rest or "（无）") + "\n\n")
        closed = strip_none(secs[j][1]).strip()
        secs[j] = (secs[j][0], (closed + "\n\n" if closed else "") + f"{chunk}\n\n**结果**：{outcome}（{today()}）：{note}\n")
        write_atomic(path, join_sections(head, secs))
    return hid


def timeline(key: str, text: str, day: str | None) -> str:
    path = watch_path(key)
    line = f"- {day or today()} {text.strip()}"
    with locked():
        if not path.exists():
            raise SystemExit(f"{path} does not exist: create it with `watch new {key}` first")
        head, secs = split_sections(path.read_text(encoding="utf-8"))
        i = section_index(secs, "事件时间线")
        if line in secs[i][1].splitlines():
            return str(path)
        secs[i] = (secs[i][0], secs[i][1].rstrip("\n") + "\n" + line + "\n\n")
        write_atomic(path, join_sections(head, secs))
    return str(path)


def watch_new(key: str, title: str, kind: str, direction: str, status: str, source: str, plan: str,
              window: str, nxt: str, members: str) -> str:
    path = watch_path(key)
    with locked():
        if path.exists():
            raise SystemExit(f"{path} exists")
        path.parent.mkdir(parents=True, exist_ok=True)
        stamp = datetime.now().astimezone().strftime("%Y-%m-%d %H:%M")
        now = [f"- 发现来源：{source}", f"- 计划状态：{plan}", f"- 观察期限：{window or '待定'}", f"- 下次检查：{nxt}"]
        if members:
            now.insert(0, f"- 成员：{members}")
        name = f"主题：{title}（{members}）" if kind == "主题" else f"{key}（{title}）"
        text = (f"# {name}\n\n类型：{kind}｜方向：{direction}｜状态：{status}｜首次记录：{stamp}\n\n## 现状\n"
                + "\n".join(now) + "\n\n## 长期摘要\n（无）\n\n## 开着的假设\n（无）\n\n## 事件时间线（只追加）\n"
                + f"- {today()} 建档\n\n## 已关闭\n（无）\n")
        write_atomic(path, text)
        idx = JOURNAL / "watch" / "INDEX.md"
        if idx.exists():
            lines = idx.read_text(encoding="utf-8").splitlines()
            last = max((i for i, ln in enumerate(lines) if ln.startswith("|")), default=len(lines) - 1)
            lines.insert(last + 1, f"| [{key}]({key}.md) | {name} | {direction} | {status} | {source} | {plan} | {nxt} |")
            write_atomic(idx, "\n".join(lines) + "\n")
    return str(path)


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    sub = ap.add_subparsers(dest="what", required=True)
    f = sub.add_parser("falsifier").add_subparsers(dest="op", required=True)
    fa = f.add_parser("add")
    for a in ("written", "kind", "claim", "condition", "due"):
        fa.add_argument(f"--{a}", required=True)
    fu = f.add_parser("update")
    fu.add_argument("id")
    fu.add_argument("--state", required=True)
    fu.add_argument("--result", required=True)
    h = sub.add_parser("hypothesis").add_subparsers(dest="op", required=True)
    ha = h.add_parser("add")
    ha.add_argument("key")
    for a in ("type", "text", "weakens"):
        ha.add_argument(f"--{a}", required=True)
    for a in ("window", "benchmark", "evidence"):
        ha.add_argument(f"--{a}", default="")
    hc = h.add_parser("close")
    hc.add_argument("id")
    hc.add_argument("--outcome", required=True)
    hc.add_argument("--note", required=True)
    t = sub.add_parser("timeline")
    t.add_argument("key")
    t.add_argument("--text", required=True)
    t.add_argument("--date")
    w = sub.add_parser("watch").add_subparsers(dest="op", required=True)
    wn = w.add_parser("new")
    wn.add_argument("key")
    for a in ("title", "kind", "direction", "status", "source", "plan", "next"):
        wn.add_argument(f"--{a}", required=True)
    for a in ("window", "members"):
        wn.add_argument(f"--{a}", default="")
    a = ap.parse_args(argv)
    if a.what == "falsifier" and a.op == "add":
        out = falsifier_add(a.written, a.kind, a.claim, a.condition, a.due)
    elif a.what == "falsifier":
        out = falsifier_update(a.id, a.state, a.result)
    elif a.what == "hypothesis" and a.op == "add":
        out = hypothesis_add(a.key, a.type, a.text, a.weakens, a.window, a.benchmark, a.evidence)
    elif a.what == "hypothesis":
        out = hypothesis_close(a.id, a.outcome, a.note)
    elif a.what == "timeline":
        out = timeline(a.key, a.text, a.date)
    else:
        out = watch_new(a.key, a.title, a.kind, a.direction, a.status, a.source, a.plan, a.window, getattr(a, "next"),
                        a.members)
    print(out)
    return 0


if __name__ == "__main__":
    sys.exit(main())

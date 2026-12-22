"""Did the scheduled analyst tasks produce what they owe? (user's decision 2026-12-18: a missed run must be seen,
not discovered by chance — the 12-17 pre-open run fired late while the Mac slept and exited without a note.)

    .venv/bin/python -m scout.jobs.analyst_tasks [--days 10]

Read-only. For each New York trading day in the window, the outputs each task owes (journal files and sections,
the watch update's completion stamp in the log), plus the weekly and holdings reviews on their weekends, and the
Stop hook's outcomes (journal/hook_stats.jsonl). Missing = the file or section is not there; it does not judge
quality. The close review (C) starts its 下个交易日待办 with the misses of the last 5 days; the weekly review (H)
reports the week's completion rate.
"""
from __future__ import annotations

import argparse
import json
import re
import sys
from collections import Counter
from datetime import date, datetime, time, timedelta
from pathlib import Path
from zoneinfo import ZoneInfo

from scout.market_calendar import is_us_equity_trading_day

JOURNAL = Path("journal")
# all seven scheduled tasks exist from here on (W's log stamp, E and the weekend reviews started later than C);
# earlier days are history, not misses
TRACKED_FROM = {"sessions": date(2026, 12, 16), "weekends": date(2026, 12, 19)}
# What is owed when, by New York session. Change it on the day a task is paused, resumed or moved, or a task that is
# not supposed to run is reported as missed: B was paused 2026-12-21, E became weekly (Friday's session) the same day.
PAUSED = {"B 盘中": [(date(2026, 12, 21), None)]}
WEEKLY = {"E 机会": date(2026, 12, 21)}


SGT = ZoneInfo("Asia/Singapore")
# The tasks run on Singapore's clock: when each should have its output, an hour or two after its slot. New York's side of it
# moves with daylight saving, and a week that ends on Thursday still gets its Saturday runs.
READY = {"C": time(9, 0), "W": time(9, 30), "E": time(10, 0), "H": time(12, 0), "F": time(12, 0)}


def due_at(task: str, d: date) -> datetime:
    """When `task` owes its output for New York session `d` (H and F: `d` is the weekend day in Singapore)."""
    k = task[0]
    if k not in READY:                                # A and B belong to the session itself
        return datetime.combine(d, time(9, 30) if k == "A" else time(16, 0), ZoneInfo("America/New_York"))
    if k in "CW":
        d += timedelta(days=1)
    elif k == "E":                                    # daily until it became weekly, then the Saturday after
        d += timedelta(days=(5 - d.weekday()) if d >= WEEKLY["E 机会"] else 1)
    return datetime.combine(d, READY[k], SGT)


def pending(task: str, d: date, at: datetime | None) -> bool:
    """Its slot for `d` has not passed yet: neither done nor missed."""
    return bool(at) and at < due_at(task, d)


def owed(task: str, d: date) -> bool:
    from scout.market_calendar import next_us_equity_trading_day

    if any(a <= d and (b is None or d <= b) for a, b in PAUSED.get(task, [])):
        return False
    since = WEEKLY.get(task)
    if since and d >= since:                 # the week's last session (Thursday when Friday is a holiday)
        return next_us_equity_trading_day(d).isocalendar()[:2] != d.isocalendar()[:2]
    return True


def label(task: str, d: date, ok: bool) -> tuple[str, bool]:
    """(cell, missed). The run log says how a run went; without an entry only the file is known."""
    from scout.jobs import analyst_runs

    if not owed(task, d):
        return ("✅" if ok else "—"), False
    how = analyst_runs.outcome(task[0], d.isoformat())
    if how in ("补跑", "部分完成", "开盘后完成"):
        return f"🕘 {how}", False
    if how in ("失败", "中断"):
        return f"❌ {how}", True
    return ("✅", False) if ok or how == "按时" else ("❌", True)


def _has(path: Path, pattern: str | None = None) -> bool:
    if not path.exists():
        return False
    return True if pattern is None else bool(re.search(pattern, path.read_text(encoding="utf-8"), re.M))


def stamped_sessions() -> set[str]:
    log = JOURNAL / "record_log.jsonl"
    out = set()
    for ln in (log.read_text(encoding="utf-8").splitlines() if log.exists() else []):
        try:
            e = json.loads(ln)
        except ValueError:
            continue
        if e.get("op") == "index.stamp" and e.get("session"):
            out.add(e["session"])
    return out


def day_status(d: date, stamps: set[str]) -> dict[str, bool]:
    """What the tasks owe for New York trading day `d` (files are named by the New York session date)."""
    s = d.isoformat()
    intraday = JOURNAL / f"{s}-intraday.md"
    return {
        "A 盘前": _has(JOURNAL / f"{s}-preopen.md", r"^## (?:0?[0-8]:[0-5]\d|0?9:[0-2]\d)（纽约）(?:A )?盘前"),
        "B 盘中": _has(intraday, r"^## \d{1,2}:\d{2}（纽约）(B )?盘中"),
        "C 盘后": _has(JOURNAL / f"{s}.md", r"下个交易日待办"),
        "W 观察更新": s in stamps,
        "E 机会": _has(intraday, r"^## \d{1,2}:\d{2}（纽约）E "),
    }


def weekend_status(sat: date) -> dict[str, bool]:
    """H on Saturday (Singapore), F holdings review on Sunday: named by their own date."""
    sun = sat + timedelta(days=1)
    from scout.levels import is_core
    snapshot = JOURNAL / "data" / f"weekly_{sat.isoformat()}.json"
    try:
        rows = json.loads(snapshot.read_text(encoding="utf-8"))["get_holdings"]["持仓"]
        names = {r["代码"] for r in rows if not is_core(r["代码"])}
        reviewed = all(_has(JOURNAL / f"{sun}-{name}.md", r"^## \d{1,2}:\d{2}（纽约）F ") for name in names)
    except (OSError, KeyError, TypeError, ValueError):
        reviewed = False
    return {"H 周复盘": _has(JOURNAL / f"{sat.isoformat()}-weekly.md", "影子记录"),
            "F 持仓复核": reviewed}


def hook_summary(since: date) -> dict:
    path = JOURNAL / "hook_stats.jsonl"
    rows = []
    for ln in (path.read_text(encoding="utf-8").splitlines() if path.exists() else []):
        try:
            e = json.loads(ln)
        except ValueError:
            continue
        if e.get("ts", "")[:10] >= since.isoformat():
            rows.append(e)
    final = [e for e in rows if e.get("outcome") in ("pass", "warn", "error")]
    first = [e for e in final if e.get("attempt") == 1 and e.get("outcome") == "pass"]
    return {"answers": len(final), "first_pass": len(first), "outcomes": dict(Counter(e.get("outcome") for e in rows)),
            "rejections": [p for e in rows if e.get("outcome") == "reject" for p in e.get("problems", [])[:2]][-8:]}


def report(today: date, days: int, at: datetime | None = None) -> tuple[str, list[str]]:
    """The last `days` completed sessions; with `at` (New York) today's counts once it has closed."""
    from scout.market_filter import completed

    stamps = stamped_sessions()
    first = 0 if at and completed(at) == today else 1
    trading = [today - timedelta(days=i) for i in range(first, days * 2 + 1)]
    trading = [d for d in trading if is_us_equity_trading_day(d) and d >= TRACKED_FROM["sessions"]][:days]
    lines = ["| 交易日（纽约） | " + " | ".join(day_status(today, stamps)) + " |",
             "|---" * 6 + "|"]
    missed = []
    for d in sorted(trading):
        st = day_status(d, stamps)
        cells = {k: ("待跑", False) if pending(k, d, at) and not v and owed(k, d) else label(k, d, v) for k, v in st.items()}
        lines.append(f"| {d} | " + " | ".join(c for c, _ in cells.values()) + " |")
        missed += [f"{d} {k}" + (f"（{c[2:]}）" if c[2:] else "") for k, (c, bad) in cells.items() if bad]
    sats = sorted({d + timedelta(days=(5 - d.weekday()) % 7) for d in trading if (at or d + timedelta(days=(5 - d.weekday()) % 7) < today)
                   and d + timedelta(days=(5 - d.weekday()) % 7) >= TRACKED_FROM["weekends"]})
    weekend_count = 0
    for sat in sats:
        for k, v in weekend_status(sat).items():
            day = sat + timedelta(days=k.startswith("F"))
            if not v and (pending(k, day, at) if at else day >= today):
                continue
            weekend_count += 1
            lines.append(f"- {sat} 周末 {k}：{'✅' if v else '❌'}")
            if not v:
                missed.append(f"{sat} {k}")
    due = sum(owed(k, d) and (v or not pending(k, d, at)) for d in trading for k, v in day_status(d, stamps).items()) + weekend_count
    lines.append(f"\n完成 {due - len(missed)} / {due}（— 为当天不该跑：停用或改为每周；盘前按纽约开盘前标题，持仓按周六快照逐只核对卫星仓，缺快照按未核实计，不代表消息送达）。")
    h = hook_summary(min(trading) if trading else today)
    lines.append(f"检查钩子（同一时段）：最终回答 {h['answers']} 条，第一次就通过 {h['first_pass']} 条；结果计数 {h['outcomes']}")
    if h["rejections"]:
        lines.append("最近的退回原因：" + "；".join(r[:60] for r in h["rejections"]))
    return "\n".join(lines), missed


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument("--days", type=int, default=10, help="New York trading days to look back (default 10)")
    ap.add_argument("--today", help="YYYY-MM-DD (New York; default today)")
    a = ap.parse_args(argv)
    at = None if a.today else datetime.now(ZoneInfo("America/New_York"))
    text, missed = report(at.date() if at else date.fromisoformat(a.today), a.days, at)
    print(text)
    print("漏掉：" + ("、".join(missed) if missed else "无"))
    return 0


if __name__ == "__main__":
    sys.exit(main())

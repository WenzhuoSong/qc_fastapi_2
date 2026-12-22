"""Start, resume and finish a scheduled analyst task (plan_claude_analyst_v1, P0.1).

    .venv/bin/python -m scout.jobs.analyst_runs start A
    .venv/bin/python -m scout.jobs.analyst_runs mark A --token <token> --stage due|note
    .venv/bin/python -m scout.jobs.analyst_runs mark A --token <token> --stage done --note journal/2026-12-22-preopen.md
    .venv/bin/python -m scout.jobs.analyst_runs mark A --token <token> --stage failed --why "…"

A note on disk only proves that something was written. `start` decides from `journal/task_runs.jsonl` under the
journal lock: run / catch-up / resume (an earlier run stopped half way) / busy (another instance started less than
STALE_MINUTES ago) / done (finished: check the due items again, nothing else) / outside (not in the window). `done`
is accepted only when `analyst_check` finds no blocking failure in the note. Times are New York times.
"""
from __future__ import annotations

import argparse
import json
import re
import sys
import uuid
from datetime import date, datetime, time, timedelta
from pathlib import Path

from scout.jobs import analyst_record as rec

STALE_MINUTES = 60
STALE = {"A": 20}            # before the open an hour's lock would outlive the open; a live run beats (--stage beat)
FORMATS = {"A": "A", "B": "B", "C": "C", "E": "E", "H": "H"}


def log_path() -> Path:
    return rec.JOURNAL / "task_runs.jsonl"


def events(task: str | None = None, session: str | None = None) -> list[dict]:
    p, out = log_path(), []
    for ln in p.read_text(encoding="utf-8").splitlines() if p.exists() else []:
        try:
            e = json.loads(ln)
        except ValueError:
            continue                                  # a torn line is an unfinished write, not a finished run
        if (task is None or e.get("task") == task) and (session is None or e.get("session") == session):
            out.append(e)
    return out


def append(row: dict, at: datetime) -> None:
    p = log_path()
    p.parent.mkdir(parents=True, exist_ok=True)
    with open(p, "a", encoding="utf-8") as f:
        f.write(json.dumps({"ts": at.isoformat(timespec="seconds"), **row}, ensure_ascii=False) + "\n")


def session_of(task: str, at: datetime) -> str:
    """A and B belong to today's New York session, the rest to the last completed one."""
    return at.date().isoformat() if task in ("A", "B") else rec.last_session(at)


def window(task: str, at: datetime) -> str:
    """run | catch-up | outside | holiday for the tasks tied to the clock."""
    from scout.market_calendar import is_us_equity_trading_day, us_equity_early_close

    if task not in ("A", "B"):
        return "run"
    if not is_us_equity_trading_day(at.date()):
        return "holiday"
    t, last = at.time(), time(12, 30) if us_equity_early_close(at.date()) else time(15, 30)
    if task == "A":
        return "run" if time(8, 55) <= t < time(9, 20) else "catch-up" if time(9, 20) <= t < last else "outside"
    return "run" if time(9, 40) <= t < last else "outside"


def note_for(task: str, session: str) -> Path | None:
    name = {"A": f"{session}-preopen.md", "C": f"{session}.md"}.get(task)
    return rec.JOURNAL / name if name else None


def state(task: str, session: str, at: datetime) -> dict:
    ev = events(task, session)
    if any(e["event"] == "done" for e in ev):
        return {"action": "done", "at": [e for e in ev if e["event"] == "done"][-1]["ts"]}
    starts = [e for e in ev if e["event"] == "start"]
    if starts:
        last = starts[-1]
        mine = [e for e in ev if e.get("token") == last["token"]]
        if mine[-1]["event"] == "failed":
            return {"action": "resume", "stage": last_stage(ev), "why": mine[-1].get("why")}
        if at - datetime.fromisoformat(mine[-1]["ts"]) < timedelta(minutes=STALE.get(task, STALE_MINUTES)):
            return {"action": "busy", "since": last["ts"]}
        return {"action": "resume", "stage": last_stage(ev), "why": "上次运行中断，没有完成记录"}
    note = note_for(task, session)
    if note and note.exists():
        return {"action": "resume", "stage": "note", "why": "笔记存在但没有完成记录"}
    return {"action": "run"}


def last_stage(ev: list[dict]) -> str:
    done = [e.get("stage") for e in ev if e["event"] == "stage" and e.get("stage") != "beat"]
    return "note" if "note" in done else "due" if "due" in done else "start"


SAY = {"done": "已完成：只复查待办，有新的到期事项就提醒，不重写笔记",
       "busy": "另一个实例在运行或刚中断：只核对待办并报告，不写笔记",
       "holiday": "今天美股休市：跳过",
       "outside": "不在运行窗口：不写笔记，仍先核对待办",
       "resume": "续跑：先核对待办，再从上次停下的地方接着写，不要另起一节重写已完成的内容",
       "catch-up": "补跑：已过开盘，先查到期事项是否已成交，笔记和回答写明原定与实际时间",
       "late": "已过预定时间但还没开盘：先核对并发出待办（开盘单美东 09:25 前才来得及），再写笔记；不要写成已开盘",
       "run": "正常运行"}


def start(task: str, at: datetime | None = None) -> dict:
    at = at or rec.ny_now()
    session, w = session_of(task, at), window(task, at)
    with rec.locked():
        st = state(task, session, at)
        out = {"task": task, "session": session, "now_ny": at.isoformat(timespec="minutes"), **st}
        if w == "holiday":
            out["action"] = "holiday"
        elif st["action"] in ("run", "resume"):
            if w == "outside":
                out["action"] = "outside"
            else:
                out["late"] = w == "catch-up"
                if st["action"] == "run" and w == "catch-up":
                    out["action"] = "catch-up"
                out["token"] = uuid.uuid4().hex[:8]
                append({"task": task, "session": session, "event": "start", "token": out["token"], "late": out["late"],
                        "resumed": st["action"] == "resume"}, at)
    before_open = task == "A" and at.time() < time(9, 30)
    out["say"] = SAY["late" if out["action"] == "catch-up" and before_open else out["action"]]
    return out


def blocking_failures(task: str, note: Path, undone: str = "") -> list[str]:
    """Failed checks left after the ones named as 未做 with a reason; what the Stop hook never excuses stays."""
    from scout.jobs import analyst_check as ac

    named = "".join(f"未做（{x.strip()}）" for x in re.split(r"[;；]", undone) if x.strip())
    return [i.name for i in ac.run(FORMATS[task], note, None, None) if ac.blocking(i) and not ac.excused(i, named)]


def belongs(task: str, session: str, note: Path) -> bool:
    """The note must be this session's own file (H writes under the day it runs)."""
    want = note_for(task, session)
    if want is None:
        want = rec.JOURNAL / f"{session}-intraday.md" if task in ("B", "E") else None
    if want is None:
        m = re.fullmatch(r"(\d{4}-\d{2}-\d{2})-weekly\.md", note.name)
        return bool(m) and note.resolve().parent == rec.JOURNAL.resolve() and m[1] >= session
    return note.resolve() == want.resolve()


def mark(task: str, token: str, stage: str, note: Path | None = None, why: str = "", undone: str = "",
         at: datetime | None = None) -> None:
    at = at or rec.ny_now()
    mine = [e for e in events(task) if e.get("token") == token]
    if not mine:
        raise SystemExit(f"没有这次运行：{task} {token}")
    if any(e["event"] in ("done", "failed") for e in mine):
        raise SystemExit("这次运行已经结束")
    starts = [e for e in events(task, mine[0]["session"]) if e["event"] == "start"]
    if starts[-1]["token"] != token:
        raise SystemExit("这次运行已被后来的运行接管：停止写入，由接管的一次完成")
    row = {"task": task, "session": mine[0]["session"], "token": token}
    if stage in ("due", "note", "beat"):
        row.update(event="stage", stage=stage)
    elif stage == "failed":
        if not why.strip():
            raise SystemExit("--why：写明失败原因")
        row.update(event="failed", why=why.strip())
    else:
        if not any(e.get("stage") == "due" for e in mine):
            raise SystemExit("还没有核对待办（--stage due），不能算完成")
        if not note or not note.is_file():
            raise SystemExit("--note：完成的笔记路径")
        if not belongs(task, mine[0]["session"], note):
            raise SystemExit(f"{note} 不是 {mine[0]['session']} 这个交易日的笔记")
        bad = blocking_failures(task, note, undone)
        if bad:
            raise SystemExit("笔记检查未通过，不能算完成：" + "；".join(bad))
        row.update(event="done", note=str(note), late=mine[0].get("late", False), **({"undone": undone} if undone else {}))
    with rec.locked():
        append(row, at)


def outcome(task: str, session: str) -> str | None:
    """For analyst_tasks: 按时 / 补跑 / 失败 / 中断, None when the run log knows nothing."""
    ev = events(task, session)
    done = [e for e in ev if e["event"] == "done"]
    if done:
        last, open_ = done[-1], datetime.fromisoformat(f"{session}T09:30").replace(tzinfo=rec.NY)
        if last.get("undone"):
            return "部分完成"
        if last.get("late"):
            return "补跑"
        return "开盘后完成" if task == "A" and datetime.fromisoformat(last["ts"]) >= open_ else "按时"
    if not ev:
        return None
    return "失败" if ev[-1]["event"] == "failed" else "中断"


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    sub = ap.add_subparsers(dest="cmd", required=True)
    s = sub.add_parser("start")
    s.add_argument("task", choices=sorted(FORMATS))
    m = sub.add_parser("mark")
    m.add_argument("task", choices=sorted(FORMATS))
    m.add_argument("--token", required=True)
    m.add_argument("--stage", required=True, choices=["due", "note", "beat", "done", "failed"])
    m.add_argument("--note", type=Path)
    m.add_argument("--why", default="")
    m.add_argument("--undone", default="", help="checks reported as 未做: '<step name>：<reason>', several separated by ；")
    a = ap.parse_args(argv)
    if a.cmd == "start":
        print(json.dumps(start(a.task), ensure_ascii=False))
        return 0
    mark(a.task, a.token, a.stage, a.note, a.why, a.undone)
    print("已记录")
    return 0


if __name__ == "__main__":
    sys.exit(main())

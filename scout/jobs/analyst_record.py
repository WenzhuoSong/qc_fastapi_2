"""Write the analyst's memory: ids, states, shadow rows and watch files, under one lock, with an event log.

    .venv/bin/python -m scout.jobs.analyst_record --run <run_id> falsifier add --written 12-16 --kind 预期 \\
        --claim "S 的 +20% 不会持续" --direction 不跑赢 --threshold "超过 5 个百分点" --benchmark IGV --deadline 2027-01-05
    .venv/bin/python -m scout.jobs.analyst_record --run <run_id> falsifier add --written 12-16 --kind 解释 \\
        --claim "…" --condition "…" --due 12-18
    .venv/bin/python -m scout.jobs.analyst_record --run <run_id> falsifier update F013 --state 开着 --result "12-16：…"
    .venv/bin/python -m scout.jobs.analyst_record --run <run_id> hypothesis add ULTA --type 经营 --text "…" --weakens "…"
    .venv/bin/python -m scout.jobs.analyst_record --run <run_id> hypothesis close H-ULTA-1 --outcome 削弱 --note "…"
    .venv/bin/python -m scout.jobs.analyst_record --run <run_id> timeline ULTA --text "… → 对 H-ULTA-1：无关"
    .venv/bin/python -m scout.jobs.analyst_record --run <run_id> watch new CHWY --title Chewy --kind 个股 ...
    .venv/bin/python -m scout.jobs.analyst_record --run <run_id> index ULTA --status 持仓 --next 2026-12-17
    .venv/bin/python -m scout.jobs.analyst_record --run <run_id> shadow add --ticker SAIC --theme theme-govit \\
        --origin "peer report" --depth 深评 --verdict 保留 --main-reason "…" [--field rule=… ...]

`--run` is the run id printed by `analyst_recall` (one per answer). A run is **registered** by its recall, is
**live** only if that recall was not a replay, and is **closed** when the Stop hook lets its answer out; only a
registered, live, open run may write, and the run is validated before any file is touched. Every write takes
`journal/.analyst_record.lock`, reads the files fresh, replaces them atomically, and appends one event to
`journal/record_log.jsonl` (time, run id, operation, id, key, fields). The log is append-only: it is what
`analyst_check` uses to see what this run actually wrote, and what `analyst_recall --cutoff` uses to rebuild a
falsifier's state as it stood on a date (the first logged update of an older row stores its text before the
change as a baseline). Ids are the highest existing + 1 and never reused.

The watch update freezes its to-do list first: `due --review YYYY-MM-DD` (read-only) prints the files due — every
持仓 file, and 活跃 / 观察 / 休眠 files whose 下次检查 date is on or before the review date (Singapore) or says 每个交易日;
after the recall, `index plan --session <NY trading day> --review <SG date>` logs that list (refused if the recall
missed one); `analyst_check W` checks against the frozen list, and `index stamp` is written only after it passes.

States are checked by kind (user's decision 2026-12-16): an explanation is never 成立 — 获得支持 / 与观察一致 /
出现反证 / 无法区分 / 证据不足; a 预期 line is written with direction, threshold, benchmark and an ISO deadline in
advance and takes 成立 / 被证伪 / 过期 (only these count toward a hit rate); 事实 lines are 属实 / 不属实. Hypotheses
are typed 经营 / 定价 / 价格. Shadow rows add `theme_key` and `run_id` columns (older rows keep them empty): a theme
is one row per member stock with the same `theme_key`, so scoring counts the theme once.
"""
from __future__ import annotations

import argparse
import csv
import fcntl
import io
import json
import os
import re
import sys
import tempfile
from contextlib import contextmanager
from datetime import date, datetime
from pathlib import Path
from zoneinfo import ZoneInfo

NY = ZoneInfo("America/New_York")
SGT = ZoneInfo("Asia/Singapore")


def ny_stamp() -> str:
    """The New York time of a write as written into the notes (freeze dates, first record, closings)."""
    return ny_now().strftime("%Y-%m-%d %H:%M") + " 纽约"


def last_session(at: datetime | None = None) -> str:
    """The latest US equity session closed by `at` (New York): before 16:00 the day before, then back to a
    trading day."""
    from datetime import timedelta
    from scout.market_calendar import is_us_equity_trading_day
    from scout.market_calendar import us_equity_early_close
    t = (at or ny_now()).astimezone(NY)
    d = t.date()
    close = 13 if us_equity_early_close(d) else 16
    if not is_us_equity_trading_day(d) or t.hour < close:
        d -= timedelta(days=1)
    while not is_us_equity_trading_day(d):
        d -= timedelta(days=1)
    return d.isoformat()

JOURNAL = Path("journal")
KINDS = ("事实", "解释", "预期")
INTERIM = {"开着"}
STATES = {
    "事实": {"开着", "属实", "不属实"},
    "解释": {"开着", "获得支持", "与观察一致", "出现反证", "无法区分", "证据不足"},
    "预期": {"开着", "成立", "被证伪", "过期"},
}
LEGACY_STATES = {"开着", "成立", "被证伪", "过期", "部分成立", "获得支持", "出现反证", "证据不足", "与观察一致"}
HYP_TYPES = ("经营", "定价", "价格")
HYP_OUTCOMES = ("成立", "削弱", "被证伪", "过期")
SHADOW_EXTRA = ("theme_key", "run_id")
INDEX_FIELDS = {"direction": 2, "status": 3, "plan": 5, "next": 6}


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


def now() -> datetime:
    return datetime.now().astimezone()


def ny_now() -> datetime:
    return now().astimezone(NY)


def ny_date(ts: str) -> str:
    """New York date of a logged timestamp (cutoffs are New York session dates)."""
    try:
        return datetime.fromisoformat(ts).astimezone(NY).date().isoformat()
    except ValueError:
        return ts[:10]


def run_state(run: str | None) -> str:
    """'' when the run may write; otherwise why not (call with the lock held or before writing)."""
    if not run:
        return "--run <run_id> is required (the id analyst_recall printed for this answer)"
    evs = events(run)
    recall = [e for e in evs if e.get("op") == "recall"]
    if not recall:
        return f"run {run} is not registered: start the answer with analyst_recall"
    if recall[-1].get("mode") == "replay":
        return f"run {run} is a replay (--cutoff): replays are read-only"
    if any(e.get("op") == "run.close" for e in evs):
        return f"run {run} is closed (its answer already went out): run analyst_recall again"
    plans = [e for e in evs if e.get("op") == "watch.plan"]
    if plans:
        done = [e for e in events() if e.get("op") == "index.stamp" and e.get("session") == plans[-1]["session"]]
        if any(e["run_id"] == run for e in done):
            return f"run {run} has stamped session {plans[-1]['session']} complete: it writes nothing more"
        if done:
            return (f"run {run} is superseded: session {plans[-1]['session']} was completed by run "
                    f"{done[-1]['run_id']}")
    return ""


def require_run(run: str | None) -> None:
    why = run_state(run)
    if why:
        raise SystemExit(why)


def log_event(run: str | None, op: str, **fields) -> None:
    """Append one event (caller holds the lock and has validated the run where it writes)."""
    if not run:
        raise SystemExit("--run <run_id> is required (the id analyst_recall printed for this answer)")
    with open(JOURNAL / "record_log.jsonl", "a", encoding="utf-8") as f:
        f.write(json.dumps({"ts": now().isoformat(timespec="seconds"), "run_id": run, "op": op, **fields},
                           ensure_ascii=False) + "\n")


def events(run: str | None = None) -> list[dict]:
    path = JOURNAL / "record_log.jsonl"
    if not path.exists():
        return []
    out = []
    for line in path.read_text(encoding="utf-8").splitlines():
        try:
            e = json.loads(line)
        except ValueError:
            continue
        if run is None or e.get("run_id") == run:
            out.append(e)
    return out


def clean(name: str, v: str) -> str:
    if not v.strip() or "|" in v or "\n" in v:
        raise SystemExit(f"--{name} must be non-empty, one line, without '|'")
    return v.strip()


# --- falsifiers --------------------------------------------------------------------------------------------------

def kind_of(claim: str) -> str | None:
    m = re.match(r"\s*(事实|解释|预期)\s*[：:]", claim)
    return m.group(1) if m else None


def falsifier_add(run: str, written: str, kind: str, claim: str, condition: str = "", due: str = "",
                  direction: str = "", threshold: str = "", benchmark: str = "", deadline: str = "") -> str:
    if kind not in KINDS:
        raise SystemExit(f"--kind must be one of {KINDS}")
    require_run(run)
    claim, written = clean("claim", claim), clean("written", written)
    today = ny_now().date()
    if kind == "预期":
        for n, v in (("direction", direction), ("threshold", threshold), ("benchmark", benchmark), ("deadline", deadline)):
            clean(n, v)
        if not re.search(r"\d", threshold):
            raise SystemExit("--threshold needs a number (e.g. 超过 5 个百分点)")
        try:
            dl = date.fromisoformat(deadline)
        except ValueError:
            raise SystemExit("--deadline must be YYYY-MM-DD") from None
        if dl <= today:
            raise SystemExit(f"--deadline {deadline} is not after today ({today}, New York): not a prediction")
        condition = f"方向：{direction}；阈值：{threshold}；基准：{benchmark}；期限：{deadline}"
        wm = re.match(r"(\d{2})-(\d{2})", written)
        if not wm or wm.group(0) != today.strftime("%m-%d"):
            condition += f"；补录于 {today}（不计命中率）"
        due = deadline
    else:
        condition, due = clean("condition", condition), clean("due", due)
    path = JOURNAL / "falsifiers.md"
    with locked():
        require_run(run)
        text = path.read_text(encoding="utf-8")
        ids = [int(x) for x in re.findall(r"^\|\s*F(\d{3,})\s*\|", text, re.M)]
        fid = f"F{(max(ids) if ids else 0) + 1:03d}"
        row = f"| {fid} | {written} | {kind}：{claim.removeprefix(kind + '：')} | {condition} | {due} | 开着 | |"
        lines = text.rstrip("\n").splitlines()
        last = max((i for i, ln in enumerate(lines) if ln.startswith("|")), default=len(lines) - 1)
        lines.insert(last + 1, row)
        write_atomic(path, "\n".join(lines) + "\n")
        log_event(run, "falsifier.add", id=fid, kind=kind, written=written, claim=claim, condition=condition, due=due,
                  recorded=today.isoformat())
    return fid


def falsifier_update(run: str, fid: str, state: str, result: str) -> str:
    path = JOURNAL / "falsifiers.md"
    result = clean("result", result)
    require_run(run)
    with locked():
        require_run(run)
        lines = path.read_text(encoding="utf-8").splitlines()
        for i, ln in enumerate(lines):
            cells = [c.strip() for c in ln.strip().strip("|").split("|")]
            if ln.startswith("|") and cells and cells[0] == fid:
                cells += [""] * (7 - len(cells))
                kind = kind_of(cells[2])
                allowed = STATES[kind] if kind else LEGACY_STATES
                if state not in allowed:
                    raise SystemExit(f"{fid} is {kind or 'an unlabelled line'}: state must be one of {sorted(allowed)}")
                if not any(e.get("id") == fid and e.get("op") in ("falsifier.add", "falsifier.update", "falsifier.baseline")
                           for e in events()):
                    log_event(run, "falsifier.baseline", id=fid, state=cells[5], result=cells[6])
                cells[5] = state
                cells[6] = "；".join(x for x in (cells[6], result) if x)
                lines[i] = "| " + " | ".join(cells[:7]) + " |"
                write_atomic(path, "\n".join(lines) + "\n")
                log_event(run, "falsifier.update", id=fid, state=state, result=result)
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


def hypothesis_add(run: str, key: str, htype: str, text: str, weakens: str, window: str = "", benchmark: str = "",
                   evidence: str = "") -> str:
    if htype not in HYP_TYPES:
        raise SystemExit(f"--type must be one of {HYP_TYPES}")
    if htype == "价格" and not (window.strip() and benchmark.strip()):
        raise SystemExit("a 价格 hypothesis needs --window and --benchmark")
    path = watch_path(key)
    require_run(run)
    with locked():
        require_run(run)
        if not path.exists():
            raise SystemExit(f"{path} does not exist: create it with `watch new {key}` first")
        full = path.read_text(encoding="utf-8")
        nums = [int(n) for n in re.findall(rf"\*\*假设\s+H-{re.escape(key)}-(\d+)", full)]
        hid = f"H-{key}-{(max(nums) if nums else 0) + 1}"
        stamp = ny_stamp()
        chunk = (f"**假设 {hid}｜{htype}**（{stamp} 冻结）：{text}\n\n"
                 + (f"**已核实证据**：{evidence}\n\n" if evidence else "")
                 + f"**什么结果会削弱它**：{weakens}\n\n"
                 + (f"**观察期限**：{window}" + (f"；基准：{benchmark}" if benchmark else "") + "\n\n" if window else ""))
        head, secs = split_sections(full)
        i = section_index(secs, "开着的假设")
        body = strip_none(secs[i][1]).strip()
        secs[i] = (secs[i][0], (body + "\n\n" if body else "") + chunk)
        write_atomic(path, join_sections(head, secs))
        log_event(run, "hypothesis.add", id=hid, key=key, type=htype, text=text, weakens=weakens, window=window,
                  benchmark=benchmark)
    return hid


def hypothesis_close(run: str, hid: str, outcome: str, note: str) -> str:
    if outcome not in HYP_OUTCOMES:
        raise SystemExit(f"--outcome must be one of {HYP_OUTCOMES}")
    m = re.fullmatch(r"H-(.+)-\d+", hid)
    if not m:
        raise SystemExit("hypothesis id looks like H-<KEY>-n")
    path = watch_path(m.group(1))
    require_run(run)
    with locked():
        require_run(run)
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
        day = ny_now().date().isoformat()
        secs[j] = (secs[j][0], (closed + "\n\n" if closed else "") + f"{chunk}\n\n**结果**：{outcome}（{day}）：{note}\n")
        write_atomic(path, join_sections(head, secs))
        log_event(run, "hypothesis.close", id=hid, key=m.group(1), outcome=outcome, note=note)
    return hid


def timeline(run: str, key: str, text: str, day: str | None) -> str:
    path = watch_path(key)
    day = day or ny_now().date().isoformat()
    date.fromisoformat(day)
    line = f"- {day} {clean('text', text)}"
    require_run(run)
    with locked():
        require_run(run)
        if not path.exists():
            raise SystemExit(f"{path} does not exist: create it with `watch new {key}` first")
        head, secs = split_sections(path.read_text(encoding="utf-8"))
        i = section_index(secs, "事件时间线")
        if line not in secs[i][1].splitlines():
            secs[i] = (secs[i][0], secs[i][1].rstrip("\n") + "\n" + line + "\n\n")
            # log first: a failed log leaves the file unchanged, so a retry is a first write again (its real date);
            # a failed file write after the log leaves an event whose line is absent, which a retry writes
            log_event(run, "timeline", key=key, line=line, session=day, recorded=ny_now().date().isoformat())
            write_atomic(path, join_sections(head, secs))
        elif not any(e.get("op") == "timeline" and e.get("key") == key and e.get("line") == line
                     and e.get("run_id") == run for e in events(run)):
            # the line was already there (written earlier): this run confirms it, the first record keeps its date
            log_event(run, "timeline", key=key, line=line, session=day, repeat=True)
    return str(path)


def watch_new(run: str, key: str, title: str, kind: str, direction: str, status: str, source: str, plan: str,
              window: str, nxt: str, members: str) -> str:
    path = watch_path(key)
    require_run(run)
    with locked():
        require_run(run)
        if path.exists():
            raise SystemExit(f"{path} exists")
        path.parent.mkdir(parents=True, exist_ok=True)
        stamp = ny_stamp()
        cur = [f"- 发现来源：{source}", f"- 计划状态：{plan}", f"- 观察期限：{window or '待定'}", f"- 下次检查：{nxt}"]
        if members:
            cur.insert(0, f"- 成员：{members}")
        name = f"主题：{title}（{members}）" if kind == "主题" else f"{key}（{title}）"
        text = (f"# {name}\n\n类型：{kind}｜方向：{direction}｜状态：{status}｜首次记录：{stamp}\n\n## 现状\n"
                + "\n".join(cur) + "\n\n## 长期摘要\n（无）\n\n## 开着的假设\n（无）\n\n## 事件时间线（只追加）\n"
                + f"- {ny_now().date().isoformat()} 建档\n\n## 已关闭\n（无）\n")
        idx = JOURNAL / "watch" / "INDEX.md"
        new_idx = None
        if idx.exists():
            lines = idx.read_text(encoding="utf-8").splitlines()
            last = max((i for i, ln in enumerate(lines) if ln.startswith("|")), default=len(lines) - 1)
            lines.insert(last + 1, f"| [{key}]({key}.md) | {name} | {direction} | {status} | {source} | {plan} | {nxt} |")
            new_idx = "\n".join(lines) + "\n"
        write_atomic(path, text)                   # both files are prepared before either is replaced
        if new_idx is not None:
            write_atomic(idx, new_idx)
        log_event(run, "watch.new", key=key, title=title, kind=kind, status=status)
    return str(path)


def index_set(run: str, key: str, **fields: str) -> str:
    idx = JOURNAL / "watch" / "INDEX.md"
    require_run(run)
    with locked():
        require_run(run)
        lines = idx.read_text(encoding="utf-8").splitlines()
        for i, ln in enumerate(lines):
            cells = [c.strip() for c in ln.strip().strip("|").split("|")]
            if ln.startswith("|") and cells and re.match(rf"\[{re.escape(key)}\]", cells[0]):
                for f, v in fields.items():
                    if v:
                        cells[INDEX_FIELDS[f]] = clean(f, v)
                lines[i] = "| " + " | ".join(cells) + " |"
                write_atomic(idx, "\n".join(lines) + "\n")
                log_event(run, "index.set", key=key, **{k: v for k, v in fields.items() if v})
                return str(idx)
    raise SystemExit(f"no INDEX row for {key}")


def index_stamp(run: str, text: str | None = None) -> str:
    """Write the INDEX's 「最近一次更新：…」 line, the watch update's completion stamp. The tool writes it (Singapore
    time now, the frozen New York session, the run); a text passed in may only repeat that session. Refused unless
    the run froze a list and the W check of that list passes (inside the lock, so nothing changes in between)."""
    from scout.jobs import analyst_check as ac
    idx = JOURNAL / "watch" / "INDEX.md"
    with locked():
        if any(e.get("op") == "index.stamp" for e in events(run)):
            # a retry: the log says done; make the INDEX show the latest completion in the log (a write may have
            # failed after the log; an older run's retry never puts its own, older stamp back)
            repair_stamp()
            return str(idx)
        require_run(run)
        plans = [e for e in events(run) if e.get("op") == "watch.plan"]
        if not plans:
            raise SystemExit(f"run {run} froze no list (index plan): nothing to stamp")
        plan = plans[-1]
        stamps = [e for e in events() if e.get("op") == "index.stamp"]
        done = [e for e in stamps if e.get("session") == plan["session"]]
        if done:
            raise SystemExit(f"session {plan['session']} was already completed by run {done[-1]['run_id']}; "
                             f"run {run} is superseded")
        newer = [e for e in stamps if e.get("session", "") > plan["session"]]
        if newer:
            raise SystemExit(f"a later session {newer[-1]['session']} is already stamped (run "
                             f"{newer[-1]['run_id']}); run {run} of {plan['session']} cannot overwrite it")
        owed = [k for e in events() if e.get("op") == "watch.plan" and e.get("session") == plan["session"]
                for k in e.get("keys", [])]
        extra = sorted(set(owed) - set(plan["keys"]))
        if extra:
            raise SystemExit(f"the session {plan['session']} owes {extra} (frozen by a later run), not in run "
                             f"{run}'s list: finish it in the run that froze the full list")
        said = re.findall(r"数据\s*(\d{4}-\d{2}-\d{2})", text or "")
        if any(d != plan["session"] for d in said):
            raise SystemExit(f"the stamp text names {said}, the frozen session is {plan['session']}")
        failed = [i for i in ac.check_w_run(run, plan["review"]) if not i.ok]
        if failed:
            raise SystemExit("not stamped, the W check fails:\n" + "\n".join(f"❌ {i.name}：{i.detail}" for i in failed))
        sg = now().astimezone(SGT).strftime("%Y-%m-%d %H:%M")
        line = f"最近一次更新：{sg} 新加坡（数据 {plan['session']} 收盘）（run_id：{run}）"
        body = stamp_body(idx.read_text(encoding="utf-8"), line)
        # log first: if the log cannot be written nothing changes; if the INDEX write fails after it, a retry of
        # `index stamp` by this run repairs the INDEX from the log (the log is the record of completion)
        log_event(run, "index.stamp", session=plan["session"], review=plan["review"], text=line)
        write_atomic(idx, body)
    return str(idx)


def latest_stamp() -> dict | None:
    """The log's completion of the latest session (the log, not the INDEX, is the record of completion)."""
    stamps = [e for e in events() if e.get("op") == "index.stamp"]
    return max(reversed(stamps), key=lambda e: e.get("session", "")) if stamps else None


def stamp_shown() -> bool:
    """True when the INDEX shows the log's latest completion stamp (or nothing was ever stamped)."""
    last = latest_stamp()
    return not last or last["text"] in (JOURNAL / "watch" / "INDEX.md").read_text(encoding="utf-8")


def repair_stamp() -> bool:
    """Write the log's latest completion stamp into the INDEX when it is missing there. Call with the lock held."""
    if stamp_shown():
        return False
    idx = JOURNAL / "watch" / "INDEX.md"
    write_atomic(idx, stamp_body(idx.read_text(encoding="utf-8"), latest_stamp()["text"]))
    return True


def stamp_state(session: str) -> str:
    """What the watch update should do for a New York session: 'run' when the log has no completion for it (an INDEX
    stamp without a log entry does not count); 'repaired' when the log has it and the INDEX did not show the latest
    completion (now written); 'skip' when both agree."""
    date.fromisoformat(session)
    with locked():
        if not any(e.get("op") == "index.stamp" and e.get("session") == session for e in events()):
            return "run"
        return "repaired" if repair_stamp() else "skip"


def stamp_body(body: str, line: str) -> str:
    return re.sub(r"^最近一次更新：.*$", line, body, flags=re.M) if re.search(r"^最近一次更新：", body, re.M) \
        else body.rstrip("\n") + "\n\n" + line + "\n"


def due_keys(review: str, text: str | None = None) -> list[str]:
    """Watch files the update must cover on `review` (Singapore date): every 持仓 file; 活跃 / 观察 / 休眠 files whose
    下次检查 cell has a date on or before `review`, or says 每个交易日 / 每日."""
    idx = JOURNAL / "watch" / "INDEX.md"
    text = idx.read_text(encoding="utf-8") if text is None else text
    out = []
    for ln in text.splitlines():
        cells = [c.strip() for c in ln.strip().strip("|").split("|")]
        km = re.match(r"\[([^\]]+)\]", cells[0]) if ln.startswith("|") and cells else None
        if not km or len(cells) < 7:
            continue
        nd = re.search(r"\d{4}-\d{2}-\d{2}", cells[6])
        if cells[3] == "持仓" or (cells[3] in ("活跃", "观察", "休眠") and (
                (nd and nd.group(0) <= review) or re.search(r"每个交易日|每日|每天", cells[6]))):
            out.append(km.group(1))
    return out


def session_events(session: str) -> list[dict]:
    return [e for e in events() if e.get("session") == session and e.get("op") in ("watch.plan", "index.stamp")]


def index_plan(run: str, session: str, review: str) -> list[str]:
    """Freeze the watch update's to-do list for a New York session, once per run, before any INDEX edit. The list
    belongs to the session: a retry inherits every file an earlier, unfinished run of the same session had to do
    (edits to the INDEX in between cannot drop one); a session already stamped complete takes no new list. The
    session must be the latest closed one and the review date Singapore's today."""
    for d in (session, review):
        date.fromisoformat(d)
    if session != last_session():
        raise SystemExit(f"--session {session} is not the latest closed New York session ({last_session()})")
    if review != now().astimezone(SGT).date().isoformat():
        raise SystemExit(f"--review {review} is not today in Singapore ({now().astimezone(SGT).date()})")
    require_run(run)
    with locked():
        require_run(run)
        if any(e.get("op") == "watch.plan" for e in events(run)):
            raise SystemExit(f"run {run} already froze its list; a run freezes once")
        earlier = session_events(session)
        if any(e["op"] == "index.stamp" for e in earlier):
            raise SystemExit(f"session {session} is already stamped complete")
        keys = []
        for k in [k for e in earlier if e["op"] == "watch.plan" for k in e.get("keys", [])] + due_keys(review):
            if k not in keys:
                keys.append(k)
        recall = [e for e in events(run) if e.get("op") == "recall"][-1]
        missed = [k for k in keys if k not in recall.get("keys", [])]
        if missed:
            raise SystemExit(f"the recall of run {run} misses {missed} (the session's list, inherited from earlier "
                             f"runs included): rerun analyst_recall with {' '.join(keys)}")
        log_event(run, "watch.plan", keys=keys, session=session, review=review,
                  inherited=[e["run_id"] for e in earlier if e["op"] == "watch.plan"])
    return keys


# --- shadow ------------------------------------------------------------------------------------------------------

def shadow_add(run: str, fields: dict[str, str]) -> str:
    path = JOURNAL / "shadow.csv"
    require_run(run)
    with locked():
        require_run(run)
        text = path.read_text(encoding="utf-8") if path.exists() else ""
        rows = list(csv.reader(io.StringIO(text)))
        header = rows[0] if rows else ["date", "judged_at", "ticker"]
        for extra in SHADOW_EXTRA:
            if extra not in header:
                header.append(extra)
        fixed = [k for k in ("date", "judged_at", "run_id") if k in fields]
        if fixed:
            raise SystemExit(f"{fixed} are set by the tool (New York time of this write), never by hand")
        unknown = [k for k in fields if k not in header]
        if unknown:
            raise SystemExit(f"unknown shadow column(s): {unknown}; columns: {header}")
        fields = {**fields, "run_id": run}
        t = ny_now()
        fields["date"] = t.date().isoformat()
        fields["judged_at"] = t.strftime("%Y-%m-%d %H:%M ") + "纽约"
        for need in ("ticker", "depth", "verdict"):
            if not fields.get(need):
                raise SystemExit(f"--{need} is required")
        body = [r + [""] * (len(header) - len(r)) for r in rows[1:]]
        new = [fields.get(c, "") for c in header]
        ix = {c: i for i, c in enumerate(header)}
        same = [r for r in body if r[ix["run_id"]] == run and r[ix["ticker"]] == fields["ticker"]
                and r[ix["theme_key"]] == fields.get("theme_key", "")]
        if same:        # one row per (run, theme, ticker): a retry with the same content is a no-op
            keep = [c for c in header if c not in ("date", "judged_at")]
            if all(same[0][ix[c]] == new[ix[c]] for c in keep):
                return fields["ticker"]
            raise SystemExit(f"run {run} already has a different shadow row for {fields['ticker']} "
                             f"(theme {fields.get('theme_key') or '-'}): one row per run, theme and ticker")
        body.append(new)
        out = io.StringIO()
        w = csv.writer(out, lineterminator="\n")
        w.writerow(header)
        w.writerows(body)
        write_atomic(path, out.getvalue())
        log_event(run, "shadow.add", key=fields["ticker"], theme_key=fields.get("theme_key", ""),
                  verdict=fields["verdict"], depth=fields["depth"], date=fields["date"], judged_at=fields["judged_at"])
    return fields["ticker"]


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument("--run", default="", help="run id from analyst_recall (every write needs one)")
    sub = ap.add_subparsers(dest="what", required=True)
    f = sub.add_parser("falsifier").add_subparsers(dest="op", required=True)
    fa = f.add_parser("add")
    for a in ("written", "kind", "claim"):
        fa.add_argument(f"--{a}", required=True)
    for a in ("condition", "due", "direction", "threshold", "benchmark", "deadline"):
        fa.add_argument(f"--{a}", default="")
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
    ix = sub.add_parser("index")
    ix.add_argument("key", help="ticker / theme key; 'stamp' for the completion stamp (written by the tool); "
                                "'plan' with --session --review to freeze the watch update's list; "
                                "'state' with --session (no run): run | repaired | skip")
    for a in ("direction", "status", "plan", "next", "text", "session", "review"):
        ix.add_argument(f"--{a}", default="")
    du = sub.add_parser("due", help="read-only: the watch files due on a review date")
    du.add_argument("--review", required=True)
    sh = sub.add_parser("shadow").add_subparsers(dest="op", required=True)
    sa = sh.add_parser("add")
    sa.add_argument("--ticker", required=True)
    sa.add_argument("--theme", default="", help="theme key when the row belongs to a theme")
    for a in ("origin", "depth", "verdict", "main-reason", "scout-signal", "catalyst", "trap", "window", "benchmark",
              "note"):
        sa.add_argument(f"--{a}", default="")
    sa.add_argument("--field", action="append", default=[], help="column=value for any other shadow column")
    a = ap.parse_args(argv)
    r = a.run
    if a.what == "falsifier" and a.op == "add":
        out = falsifier_add(r, a.written, a.kind, a.claim, a.condition, a.due, a.direction, a.threshold, a.benchmark,
                            a.deadline)
    elif a.what == "falsifier":
        out = falsifier_update(r, a.id, a.state, a.result)
    elif a.what == "hypothesis" and a.op == "add":
        out = hypothesis_add(r, a.key, a.type, a.text, a.weakens, a.window, a.benchmark, a.evidence)
    elif a.what == "hypothesis":
        out = hypothesis_close(r, a.id, a.outcome, a.note)
    elif a.what == "timeline":
        out = timeline(r, a.key, a.text, a.date)
    elif a.what == "watch":
        out = watch_new(r, a.key, a.title, a.kind, a.direction, a.status, a.source, a.plan, a.window,
                        getattr(a, "next"), a.members)
    elif a.what == "due":
        out = " ".join(due_keys(a.review))
    elif a.what == "index" and a.key == "state":
        out = stamp_state(a.session)
    elif a.what == "index" and a.key == "plan":
        out = " ".join(index_plan(r, a.session, a.review))
    elif a.what == "index":
        out = index_stamp(r, a.text or None) if a.key == "stamp" else index_set(
            r, a.key, direction=a.direction, status=a.status, plan=a.plan, next=getattr(a, "next"))
    else:
        fields = {"ticker": a.ticker, "theme_key": a.theme, "origin": a.origin, "depth": a.depth, "verdict": a.verdict,
                  "main_reason": a.main_reason, "scout_signal_at_discovery": a.scout_signal, "catalyst": a.catalyst,
                  "trap": a.trap, "window": a.window, "benchmark": a.benchmark, "note": a.note}
        fields = {k: v for k, v in fields.items() if v}
        for kv in a.field:
            k, _, v = kv.partition("=")
            fields[k.strip()] = v.strip()
        out = shadow_add(r, fields)
    print(out)
    return 0


if __name__ == "__main__":
    sys.exit(main())

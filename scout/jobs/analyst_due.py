"""What the user's rules require now, checked first and kept until it is settled (plan_claude_analyst_v1, P0.1).

    railway run -s Postgres .venv/bin/python -m scout.jobs.prod_read scout/jobs/analyst_due.py
    .venv/bin/python -m scout.jobs.analyst_due last                       # Scout unreachable: the last known open items, no counts
    .venv/bin/python -m scout.jobs.analyst_due last --view                # only look at the local record
    .venv/bin/python -m scout.jobs.analyst_due note --key sell:15:2026-12-31 --filled 0 --working 2 \\
        --observed 2026-12-31T22:10+08:00 --evidence "用户 22:10 说已挂开盘单"

The first command reads Scout (read-only), prints the due lines and writes `journal/data/due_<time>.json`: due
actions, holdings, settings, the filter state and bar (`analyst_spy` and `analyst_risk` start from it). It does not
depend on the daily pack, news or valuation, so a failure there never delays a due sale.

`journal/due_log.jsonl` (append-only) keeps every item across days, keyed by the trade, the side and the trigger
session: seen once however often the check runs, closed only on evidence — Scout's record shows no shares left, or
the rule itself changed. An item Scout stops listing while the shares are still held stays open, marked for review.
`note` records what the user or the broker's own page says about orders: cumulative shares filled and shares working
now (a cancel is working 0). Shares due are counted from what was held at the trigger (Scout's remaining plus the sells
it recorded since), so it does not matter whether Scout or the note is updated first. A restore closes only against the
target `analyst_spy restore` fixed from the broker's net value, never against Scout's account setting. Signal, order and
position are separate states: when the signal ends (the filter turns again, the shares are gone) the item stops asking for
new orders but stays open until the orders and fills on record are accounted for. `decide` is the one judgement of
whether an item may carry a share count; the reminder lines and both `analyst_spy` calculators read it, so they cannot
disagree. A report, a push or a theoretical open price is never evidence of a fill.
"""
from __future__ import annotations

import argparse
import asyncio
import json
import math
import os
import re
import secrets
import sys
from datetime import date, datetime, time, timedelta
from pathlib import Path
from zoneinfo import ZoneInfo

from scout.jobs import analyst_record as rec

SGT = ZoneInfo("Asia/Singapore")
READ_MINUTES = 60              # a share count needs Scout read this recently; rereading takes seconds
ATTEMPT = "SCOUT_READ_ATTEMPT"


def log_path() -> Path:
    return rec.JOURNAL / "due_log.jsonl"


def events() -> list[dict]:
    p = log_path()
    out = []
    for i, ln in enumerate(p.read_text(encoding="utf-8").splitlines() if p.exists() else [], 1):
        if not ln.strip():
            continue
        try:
            out.append(json.loads(ln))
        except ValueError:
            raise SystemExit(f"{p} 第 {i} 行损坏：执行状态未知，先修复记录，不能当作没有待办")
    return out


def append(row: dict) -> None:
    p = log_path()
    p.parent.mkdir(parents=True, exist_ok=True)
    with open(p, "a", encoding="utf-8") as f:
        f.write(json.dumps({"ts": rec.ny_now().isoformat(timespec="seconds"), **row}, ensure_ascii=False) + "\n")


def read_path() -> Path:
    return rec.JOURNAL / "due_read.json"


def read_state() -> dict:
    try:
        r = json.loads(read_path().read_text(encoding="utf-8"))
        return r if isinstance(r, dict) else {}
    except (OSError, ValueError):
        return {}


def mark_read(failed: str | None = None, attempt: str | None = None) -> bool:
    """How the last attempt to read Scout ended. Kept in a file because the calculators run as new processes: a snapshot
    from before a failure is still on disk and looks like today's (sixth audit 2026-12-22). A numbered attempt speaks only
    while it is the latest one, so a read that comes back late cannot cover a newer failure."""
    now, old = rec.ny_now().isoformat(timespec="seconds"), read_state()
    if attempt and old.get("attempt") != attempt:
        return False
    read_path().parent.mkdir(parents=True, exist_ok=True)
    rec.write_atomic(read_path(), json.dumps({"ok": not failed, "why": failed, "ts": now, "attempt": attempt,
                                              "last_ok": old.get("last_ok") if failed else now}, ensure_ascii=False))
    return True


def begin_read() -> str:
    """Noted before anything can fail: a read that never finishes (preflight timeout, killed process) counts as failed
    (seventh audit 2026-12-22). `prod_read` calls it before it touches the database."""
    attempt = secrets.token_hex(6)
    with rec.locked():
        read_path().parent.mkdir(parents=True, exist_ok=True)
        rec.write_atomic(read_path(), json.dumps({"ok": False, "why": "开始读取后没有完成", "ts": rec.ny_now().isoformat(timespec="seconds"),
                                                  "attempt": attempt, "last_ok": read_state().get("last_ok")}, ensure_ascii=False))
    return attempt


def unread(at: datetime | None = None) -> str | None:
    """Why Scout's record cannot carry a share count now: the last read failed or never finished, or it is an hour old. Only
    a successful read (`merge`) lifts it; fresh prices do not."""
    if not read_path().exists():
        return "没有读取 Scout 的记录：先跑 analyst_due" if log_path().exists() else None
    try:
        r = json.loads(read_path().read_text(encoding="utf-8"))
        ok, last = r["ok"], datetime.fromisoformat(r["last_ok"]).astimezone(rec.NY) if r["last_ok"] else None
    except (OSError, ValueError, KeyError, TypeError):
        return "读取 Scout 的状态文件损坏：重跑 analyst_due"
    when = f"最后读到是 {last:%m-%d %H:%M} 纽约" if last else "从未读到过"
    if not ok:
        return f"最近一次没读到 Scout（{when}），余仓和信号可能已变：先重跑 analyst_due"
    now = at or rec.ny_now()
    if not last or last.date() != now.date():
        return f"今天还没读过 Scout（{when}）：先跑 analyst_due"
    return f"Scout 记录已超过 {READ_MINUTES} 分钟（{when}）：先重跑 analyst_due" if now - last > timedelta(minutes=READ_MINUTES) else None


def ledger() -> dict[str, dict]:
    """Per key the state after every event: the item, first / last seen, the latest order note, closed or not."""
    out: dict[str, dict] = {}
    for e in events():
        k = e["key"]
        it = out.setdefault(k, {"key": k, "first_seen": e["ts"], "closed": None, "order": None, "origin": None, "cores": [], "others": 0.0})
        if e["op"] == "seen":
            if it["closed"]:                          # a new round: old fills and the old target do not carry over
                it.update(order=None, target=None, origin=None, check=None, dispute=None, cores=[], others=0.0)
            it.update({x: e.get(x) for x in ("ticker", "remaining", "text", "trade_id", "trigger", "block", "doubt")}, last_seen=e["ts"],
                      closed=None, review=None, ended=None, core=None)
            if e.get("remaining") is not None:
                it["origin"] = max(it.get("origin") or 0, held_at_trigger(it, e))
        elif e["op"] == "confirm":
            it["block"] = None
        elif e["op"] == "target":
            it["target"] = {x: e.get(x) for x in ("shares", "net_value", "price", "ts")}
        elif e["op"] == "review":
            it.update(review=e["why"], core=e.get("core"), doubt=e.get("doubt"))
        elif e["op"] == "ended":
            it.update(ended=e["why"], core=e.get("core"), remaining=e.get("remaining", it.get("remaining")))
        elif e["op"] == "check":
            it["check"] = {"ok": not e.get("why"), "why": e.get("why"), "ts": e["ts"]}
        elif e["op"] == "note":
            # `ts` is when the broker was seen, not when it was typed in: that decides how long the note counts
            it["order"] = {**{x: e.get(x) for x in ("filled", "working", "evidence", "behind")}, "ts": e.get("observed") or e["ts"], "recorded": e["ts"]}
            if it.get("dispute") and moment(it["order"]["ts"]) >= moment(it["dispute"]["ts"]):
                it["dispute"] = None
        elif e["op"] == "dispute":
            it["dispute"] = {"why": e["why"], "ts": e["ts"]}
        elif e["op"] == "closed":
            it.update(closed=e["why"], settled=bool(e.get("settled")))
            for y in out.values():                    # an earlier signal's fills on the same lot are not this one's
                if (y is not it and not y["closed"] and it.get("trade_id") and y.get("trade_id") == it["trade_id"]
                        and y["origin"] is not None and it["origin"] is not None):
                    before = max(0.0, it["origin"] - y["origin"]) if y["trigger"] > it["trigger"] else 0.0
                    n = max(0.0, (it["order"] or {}).get("filled", 0.0) - before)
                    y.update(others=y["others"] + n, origin=max(0.0, y["origin"] - n))
        o, core = it.get("order"), e.get("core")
        if core is None and e["op"] == "seen" and k.startswith("restore:"):
            core = 0.0                                # Scout lists a restore when it holds no core
        if o and o.get("behind") is not None and core is not None:
            # a confirmed lag may only shrink; made up, widened or reversed it is spent, and a later difference is a new question
            o["behind"] = core if o["behind"] - SAME <= core < o["filled"] - SAME else None
        if e.get("core") is not None:
            it["cores"] = [*it["cores"], e["core"]]
    return out


def moment(ts: str) -> datetime:
    return datetime.fromisoformat(ts).astimezone(rec.NY)


def held_at_trigger(it: dict, row: dict) -> float:
    """Shares held when the signal came: what is left plus the sells Scout recorded since, less those of another signal."""
    return row["remaining"] + max(0.0, (row.get("recorded") or 0) - it.get("others", 0.0))


def open_items() -> list[dict]:
    return [x for x in ledger().values() if not x["closed"]]


def closing(item: dict, snap: dict) -> str | None:
    """Why an item Scout no longer lists is settled, or None while the evidence is missing."""
    key, held = item["key"], {str(h["id"]): h for h in snap["holdings"]}
    mf = snap["filter"]
    if key.startswith("sell:"):
        h = held.get(str(item["trade_id"]))
        if not h:
            return "Scout 交易记录里这笔已没有余仓"
        if h["core"] and mf and not mf["off"]:
            return "大盘过滤已恢复正常，核心仓不再需要转现金"
        return None
    if key.startswith("restore:"):
        if mf and mf["off"]:
            return "大盘过滤又转为避险"
        return "核心仓已到核定的目标股数（差额不足 1 股）" if restore_complete(item, snap) else None
    if key.startswith("filter:"):
        return "过滤状态已能读到" if mf else None
    return None                                       # reconcile: only an explicit note settles it


def restore_complete(item: dict, snap: dict) -> bool:
    """Target, broker and Scout agree and nothing is working. Without a target fixed from the broker's net value it is
    never complete by itself, and shares beyond the target or beyond the broker's fills are a difference to explain."""
    core = [h for h in snap["holdings"] if h["core"]]
    if not item.get("target") or not item.get("order") or any(h["ticker"] != "SPY" for h in core):
        return False
    return restore_gap({**item, "core": sum(h["remaining"] for h in core)}) is None


SAME = 0.01                                           # shares; fractional fills are typed rounded


def whole(target: dict) -> int:
    """The most whole shares the target allows: 81.8 is 81, for the first order and for every later comparison."""
    return math.floor(target["shares"] + 1e-9)


def mismatch(it: dict) -> str | None:
    """Broker fills and Scout's core differ and nobody has said why. Fills Scout has not recorded yet are fine once
    confirmed as just that (`note --scout-behind`): that difference, while Scout catches up (`behind` is the core it had
    reached), and no other. A difference of unknown origin carries no share count."""
    o, core = it.get("order"), it.get("core") or 0
    if not o or abs(core - o["filled"]) <= SAME or o["filled"] > core and o.get("behind") is not None and core >= o["behind"] - SAME:
        return None
    return (f"台账累计成交 {o['filled']:g} 股，Scout 记录 {core:g} 股，相差 {abs(core - o['filled']):g} 股：两边先对齐"
            + ("；确认只是 Scout 还没补录，记录时加 --scout-behind" if o["filled"] > core else ""))


def restore_gap(it: dict) -> str | None:
    """What still separates target, broker and Scout on a restore; None when all three agree."""
    t, o, core = it.get("target"), it.get("order"), it.get("core") or 0
    if not o:
        return "还没有券商记录"
    total = o["filled"] + o["working"]
    if t and total - whole(t) > SAME:
        return (f"成交加挂单 {total:g} 股，比整股上限 {whole(t)} 股多 {total - whole(t):g} 股："
                + ("先在券商核对并处理多出的挂单" if o["working"] else "人工核对原因，不自动反向卖出"))
    why = mismatch(it)
    if why:
        return why
    if not t:
        return "目标股数还没按券商净值核定（analyst_spy restore）"
    if o["working"]:
        return f"还有 {o['working']:g} 股挂着"
    if whole(t) - o["filled"] >= 1 - 1e-9:
        return "买回还没到核定的目标"
    return f"Scout 还有 {o['filled'] - core:g} 股没补录" if abs(core - o["filled"]) > SAME else None


def loose(it: dict) -> str | None:
    """What is still unaccounted for once an item's signal has ended; None when nothing is. An order placed on the old
    signal does not disappear with it, and a fill Scout has not recorded is a position nobody watches. Computed from the
    item every time, so a new broker note never stands beside an old sentence."""
    o, sell = it.get("order"), it["key"].startswith("sell:")
    if not sell and not it["key"].startswith("restore:"):
        return None
    if not o:
        return None if sell and not it.get("remaining") else "没有券商记录：先看有没有这个信号留下的挂单或成交"
    if it.get("dispute"):
        return it["dispute"]["why"]
    if o["working"]:
        return f"台账还有 {o['working']:g} 股{'卖' if sell else '买'}单挂着：到券商核对，撤单或成交后更新记录"
    if sell and it.get("origin") is None and o["filled"]:
        return "触发时的持股没有读清：对照券商成交和 Scout 记录"
    # shares bought may since have been sold on a later signal: any count Scout showed after the purchase will do
    seen = [it["origin"] - (it.get("remaining") or 0) if it.get("origin") is not None else 0.0] if sell else it.get("cores") or [0]
    if any(abs(x - o["filled"]) <= SAME for x in seen):
        # an order placed after the last note is on no record: only a full fill, or a look at the broker today, ends it
        full = it["origin"] if sell else whole(it["target"]) if it.get("target") else None
        old = stale(o, rec.ny_now())
        if full and full - o["filled"] < SAME or not old:
            return None
        return f"{old}：再看一次有没有后来挂的单或成交，用 analyst_due note 记下"
    return f"台账累计成交 {o['filled']:g} 股，Scout 记录 {seen[-1]:g} 股：两边先对齐"


def doubt(key: str, row: dict | None, snap: dict) -> str | None:
    """Why the snapshot itself cannot carry a share count for this item."""
    if row and row.get("mixed"):
        return "持仓与卖出记录对不上，余仓待核（重跑 analyst_due）"
    from scout.levels import is_core

    if not snap["filter"] and (key.startswith("restore:") or row and key.startswith("sell:") and is_core(row["ticker"])):
        return "大盘过滤状态读不到"
    return None


def blocked(key: str, snap: dict, before: dict) -> str | None:
    """Why an empty core is a question about the record, not a live restore signal. Only the latest month-end decision
    can start a restore; one already open keeps going (it is not judged again)."""
    since, mf = key.split(":", 1)[1], snap["filter"] or {}
    if key in before or f"reconcile:{since}" in before:
        return "这次恢复此前已处理或已有核心仓，现在 Scout 却没有核心持仓：先核对持仓记录是否缺失"
    if since != str(mf.get("month_end")):
        return f"过滤恢复是 {since} 的旧信号，最近的月末判定 {mf.get('month_end')} 没有新的恢复：先核对为什么没有核心仓"
    return None


def unlisted(state: dict[str, dict], listed: set[str], snap: dict) -> list[dict]:
    """What the snapshot changes on the open items Scout no longer lists."""
    rows, core = [], sum(h["remaining"] for h in snap["holdings"] if h["core"])
    for k, it in state.items():
        if k in listed or it["closed"]:
            continue
        why = it.get("ended") or closing(it, snap)
        if why:
            h = next((x for x in snap["holdings"] if str(x["id"]) == str(it.get("trade_id"))), None)
            now = {"why": why, "core": core, **({"remaining": h["remaining"] if h else 0.0} if k.startswith("sell:") else {})}
            if not loose({**it, **now, "cores": [*it["cores"], core]}):
                rows.append({"op": "closed", "key": k, **now})
            elif (it.get("ended"), it.get("core"), it.get("remaining")) != (why, core, now.get("remaining", it.get("remaining"))):
                rows.append({"op": "ended", "key": k, **now})
            continue
        why, unsure = "Scout 不再列出，但还没有成交或规则变化的证据", doubt(k, None, snap)
        if k.startswith("restore:"):
            why = "已有核心仓：" + (restore_gap({**it, "core": core}) or "核心仓里有 SPY 以外的 ETF，人工核对")
        if (it.get("review"), it.get("core"), it.get("doubt")) != (why, core, unsure):
            rows.append({"op": "review", "key": k, "why": why, "core": core, "doubt": unsure})
    return rows


def merge(snap: dict, attempt: str | None = None) -> list[dict]:
    """Bring the log up to this snapshot; returns the open items. Running it again on the same facts adds nothing."""
    with rec.locked():
        before = ledger()
        listed = set()
        for a in snap["due"]:
            old = before.get(a["key"])
            if a["key"].startswith("reconcile:") and (a["key"].replace("reconcile:", "restore:") in before
                                                      or old and old.get("settled")):
                continue                              # the restore item covers it, or it was checked and settled
            listed.add(a["key"])
            a = {**{k: v for k, v in a.items() if k != "mixed"}, "doubt": doubt(a["key"], a, snap)}
            if a["key"].startswith("restore:"):
                a = {**a, "block": old.get("block") if old and not old["closed"] else blocked(a["key"], snap, before)}
            if (not old or old["closed"] or old.get("review") or old.get("ended") or old.get("text") != a["text"] or old.get("doubt") != a["doubt"]
                    or old.get("remaining") != a.get("remaining")
                    or a.get("remaining") is not None and held_at_trigger(old, a) > (old.get("origin") or 0) + 1e-9):
                append({"op": "seen", **a})
        for _ in range(4):                            # closing one item can settle another on the same shares
            rows = unlisted(ledger(), listed, snap)
            for row in sorted(rows, key=lambda r: r["op"] == "closed"):
                append(row)
            if not any(r["op"] == "closed" for r in rows):
                break
        mark_read(attempt=attempt)
    return open_items()


def uncovered(item: dict) -> dict:
    """Shares still without an order: what was held at the trigger, less cumulative fills, less working orders; the same
    whichever of Scout and the note was updated first. `conflict` (then left is None) when Scout's
    record cannot follow from the note: the broker's page decides, not arithmetic."""
    rem, o = item.get("remaining"), item.get("order")
    if rem is None:
        return {"left": None, "working": (o or {}).get("working") or 0, "unrecorded": 0}
    if not o:
        return {"left": rem, "working": 0, "unrecorded": 0}
    base = item.get("origin") or rem
    recorded, filled = base - rem, o["filled"] or 0
    if recorded > filled + 1e-9:
        return {"left": None, "working": o["working"] or 0, "unrecorded": None,
                "conflict": f"Scout 余仓从 {base:g} 变为 {rem:g} 股，与记录的累计成交 {filled:g} 股对不上"}
    unrecorded = filled - recorded
    return {"left": max(0.0, rem - unrecorded - (o["working"] or 0)), "working": o["working"] or 0, "unrecorded": unrecorded}


def stale(o: dict, at: datetime) -> str | None:
    """A note carries a statement about orders only on its own day and not across the open: working orders may have filled
    by then, and after "nothing working" one may have been placed."""
    noted = datetime.fromisoformat(o["ts"]).astimezone(rec.NY)
    opening = datetime.combine(at.date(), time(9, 30), rec.NY)
    if noted.date() != at.date() or noted < opening <= at:
        return f"券商记录停在 {noted:%m-%d %H:%M} 纽约，之后可能{'已成交' if o['working'] else '挂过单或成交'}"
    return None


def is_core_item(it: dict) -> bool:
    from scout.levels import is_core

    return it["key"].startswith("restore:") or it["key"].startswith("sell:") and is_core(it.get("ticker") or "")


def unsettled(it: dict, items: list[dict]) -> str | None:
    """Orders or fills of another item on the same position that are not accounted for: the other side of the core, or an
    earlier signal on the same shares. New shares are counted only without them."""
    sell = it["key"].startswith("sell:")
    for x in items:
        other = x["key"].startswith("sell:")
        same = is_core_item(it) and is_core_item(x) or sell and other and x.get("ticker") == it.get("ticker")
        if x["key"] == it["key"] or not same or not (x.get("ended") or other != sell):
            continue
        why = loose(x)
        if why:
            side = "相反方向的" if other != sell else "之前的"
            return f"同一持仓还有{side}{'卖出' if other else '买回'}事项没核清（{x['key']}，{why}）"
    return None


def after_fills(items: list[dict]) -> float | None:
    """The core position if every working order on record fills; None while any part of it is unknown."""
    core = [x for x in items if is_core_item(x)]
    sells, buys = [x for x in core if x["key"].startswith("sell:")], [x for x in core if x["key"].startswith("restore:")]
    if unread() or any(not x.get("order") or x.get("doubt") or x.get("dispute") or stale(x["order"], rec.ny_now()) for x in core) \
            or any(mismatch(x) for x in buys if not x.get("ended")):
        return None
    n, lots = 0.0, {}
    for x in sells:
        u = uncovered(x)
        if u["unrecorded"] is None or x.get("remaining") is None:
            return None
        lots[x.get("trade_id")] = x["remaining"]      # two signals on one lot are one holding
        n -= u["unrecorded"] + u["working"]
    n += sum(lots.values())
    if not sells:
        n = max((x.get("core") or 0 for x in buys), default=0.0)
    for x in buys:
        o = x["order"]
        seen = max([0.0, *(c for c in (*(x.get("cores") or []), x.get("core") or 0) if c <= o["filled"] + SAME)])
        n += max(0.0, o["filled"] - seen) + o["working"]
    return n


def decide(it: dict, items: list[dict], at: datetime | None = None) -> dict:
    """The one judgement of an item, read by the reminder and by both calculators. `kind`: `ended`, `record` (not a live
    signal), `hold` (the evidence does not carry a share count), `orders` (the trigger stands, the broker's state is not known
    now), `unchecked` (not recomputed outside Scout yet), `ok`. Only `ok` carries `left` (sells); why says what is missing."""
    o, u = it.get("order"), uncovered(it)
    sell = it["key"].startswith("sell:")

    def out(kind: str, why: str | None = None) -> dict:
        return {"kind": kind, "why": why, "left": u["left"] if kind == "ok" else None, "after": after_fills(items) if is_core_item(it) else None}

    if it.get("ended"):
        return out("ended", loose(it) or "挂单和成交已核清，重跑 analyst_due 后结案")
    if it.get("block"):
        return out("record", it["block"])
    if not sell and not it["key"].startswith("restore:"):
        return out("ok")
    why = unread(at) or (it.get("dispute") or {}).get("why") or it.get("doubt") or unsettled(it, items) or u.get("conflict") or (it.get("review") if sell else mismatch(it))
    if why:
        return out("hold", why)
    chk, at = it.get("check"), at or rec.ny_now()
    if chk and not chk["ok"]:                         # the latest outcome counts, whichever command produced it
        return out("hold", f"触发没有通过独立复算（{chk['why']}）")
    # an agreement holds for the day it was reached: tomorrow's reminder comes before tomorrow's recomputation
    checked = bool(chk) and datetime.fromisoformat(chk["ts"]).astimezone(rec.NY).date() == at.date()
    todo = f"触发今天还没独立复算：先跑 analyst_spy {'sell ' + (it.get('ticker') or '') if sell else 'restore'}"
    if sell and it.get("remaining") is None:
        return out("hold", "余仓未知")
    if not o:
        return out("orders", "成交状态未知：先核对券商，再决定是否下单" + ("" if checked else f"；{todo}"))
    old = stale(o, at)
    if old and (not sell or u["working"] or u["left"]):
        over = o["filled"] + o["working"] - whole(it["target"]) if not sell and it.get("target") else 0
        return out("orders", f"订单状态待重新确认：{old}，更新记录前不给数量"
                   + (f"；当时成交加挂单比整股上限 {whole(it['target'])} 股多 {over:g} 股，一并核对" if over > SAME else ""))
    if not checked and (not sell or u["left"]):
        return out("unchecked", todo)
    return out("ok")


def headline(it: dict, d: dict) -> str:
    """The first line alone must be safe to act on: the event, then either the one share count that is confirmed or what is
    missing. Scout's own sentence, with its count of shares held, is never repeated (audits of 2026-12-22)."""
    sell, day, text = it["key"].startswith("sell:"), it["key"].rsplit(":", 1)[-1], it.get("text") or ""
    name = f"{it.get('ticker') or 'SPY'} 卖出" if sell else "SPY 买回"
    if d["kind"] == "ended":
        return f"⚠️ 待执行（有条件）：{name}（{day}）的信号已结束（{it['ended']}），不再为它下新单。{d['why']}"
    if d["kind"] == "record":
        return f"⚠️ 待执行（有条件）：核对核心仓，不是新的买回信号。{d['why']}"
    if not sell and not it["key"].startswith("restore:"):
        return text or f"⚠️ 待执行（有条件）：{it['key']}"
    plan = re.search(r"\d{4}-\d\d-\d\d \d\d:\d\d 美东[^。]*", text)
    why = re.search(r"\d{4}-\d\d-\d\d ([^，。]*)，卖出记录", text)
    what = f"（触发日 {day}{'，' + why[1] if why else ''}）"
    when = (f"。计划开盘 {plan[0]}" if plan else "") + (f"。{how[0]}" if (how := re.search(r"要按计划的开盘价成交[^。]*", text)) else "")
    if d["kind"] in ("hold", "orders", "unchecked"):
        sure = sell and d["kind"] == "orders" and "独立复算" not in d["why"]
        held = f"。Scout 记录余仓 {it['remaining']:g} 股，不是下单数量" if sell and d["kind"] != "hold" and it.get("remaining") else ""
        return (f"⚠️ 待执行{'' if sure else '（有条件）'}：{name}{what}待核，暂不给新增{'卖出' if sell else '买回'}数量。原因：{d['why']}"
                + ("。先核对券商持仓和挂单" if d["kind"] == "hold" else "") + when + held)
    if not sell:
        t, gap = it.get("target"), restore_gap(it)
        return (f"⚠️ 待执行（有条件）：{day} 过滤恢复后的 SPY 买回还没结案。Scout 记录核心 {it.get('core') or 0:g} 股，"
                + (f"核定目标 {whole(t)} 股（理论 {t['shares']:.2f}）" if t else "目标股数还没按券商净值核定") + (f"；{gap}" if gap else "")
                + ("。还差多少用 analyst_spy restore 算" + when if not t or whole(t) - (it["order"]["filled"] + it["order"]["working"]) >= 1 - 1e-9 else ""))
    if d["left"]:
        return f"⚠️ 待执行：{name}，还有 {d['left']:g} 股没有挂单{what}{when}"
    return f"⚠️ 待执行：{name}{what}，" + ("余量都已挂单，核对成交，不要重复下单" if it["order"]["working"] else "已报成交，Scout 还没记录，请补录卖出")


def lines(items: list[dict]) -> list[str]:
    out = []
    for it in sorted(items, key=lambda x: (not x["key"].startswith("sell:"), x["first_seen"])):
        d, o = decide(it, items), it.get("order")
        text = headline(it, d)
        if o:
            text += f"。订单（{'历史记录，' if stale(o, rec.ny_now()) else ''}{o['ts'][:16]} 纽约{'看到，' + o['recorded'][5:16].replace('T', ' ') + ' 补录' if (o.get('recorded') or o['ts'])[:16] != o['ts'][:16] else ''}，依据：{o['evidence']}）：累计成交 {o['filled']:g} 股，挂单中 {o['working']:g} 股"
        if it.get("review") and not it["key"].startswith(("sell:", "restore:")):
            text += f"（{it['review']}，仍需核对）"
        if o and o["working"] and is_core_item(it):
            text += (f"；现有挂单全部成交后，核心仓为 {d['after']:g} 股" if d["after"] is not None else "；现有挂单全部成交后的核心仓：待核")
        out.append(text)
    return out


def seen_at(observed: str | None, evidence: str) -> datetime:
    """When the broker's page was looked at. `now` only for a look just taken: evidence that names another time of day (in New
    York or Singapore) is an older look written down late, and does not become fresh by being typed again."""
    now = rec.ny_now().replace(microsecond=0)
    if observed and observed != "now":
        try:
            t = datetime.fromisoformat(observed)
        except ValueError:
            raise SystemExit(f"--observed {observed} 不是时间：写成 2026-12-22T22:10+08:00，或 now")
        if t.tzinfo is None:
            raise SystemExit("--observed 要带时区：新加坡 +08:00，纽约冬令时 -05:00、夏令时 -04:00")
        if t > now + timedelta(minutes=1):
            raise SystemExit(f"--observed {observed} 在将来")
        return t.astimezone(rec.NY)
    said = [int(h) * 60 + int(m) for h, m in re.findall(r"(?<!\d)([01]?\d|2[0-3])[:：]([0-5]\d)(?!\d)", evidence)]
    clocks = [c.hour * 60 + c.minute for c in (now, now.astimezone(SGT))]
    if said and not any(min(abs(a - b), 1440 - abs(a - b)) <= 10 for a in said for b in clocks):
        raise SystemExit("依据里写的时间不是现在：用 --observed 写明看到券商页面的时间和时区，例如 2026-12-22T22:05+08:00")
    return now


def dispute(sell: bool, ticker: str, working: float | None) -> None:
    """The user gives a number of working shares the ledger does not have. Which one is right is not known, so neither carries a
    count, in any later command, until the broker is looked at again (seventh audit 2026-12-22: only that one call refused)."""
    if working is None or not math.isfinite(working) or working < 0:
        return
    with rec.locked():
        rows = [x for x in open_items() if x.get("order") and x["key"].startswith("sell:" if sell else "restore:")
                and (not sell or x.get("ticker") == ticker.upper())]
        noted = sum(x["order"]["working"] for x in rows)
        if abs(noted - working) > 1e-9:
            for x in rows:
                append({"op": "dispute", "key": x["key"], "why": f"计算时给的挂单数 {working:g} 股与台账的 {noted:g} 股不同，还没核清：看一次券商，"
                        "用 analyst_due note --observed now 记下"})


def add_note(key: str, filled: float, working: float, evidence: str, settled: bool = False, correct: bool = False,
             scout_behind: bool = False, observed: str | None = None) -> None:
    if not evidence.strip():
        raise SystemExit("--evidence：写明依据（用户原话和时间，或券商页面的时间）")
    if not all(math.isfinite(x) and x >= 0 for x in (filled, working)):
        raise SystemExit("股数须为有限的非负数")
    seen = seen_at(observed, evidence)
    with rec.locked():
        it = ledger().get(key)
        if not it or it["closed"]:
            raise SystemExit(f"没有开着的事项 {key}；开着的：{'、'.join(x['key'] for x in open_items()) or '无'}")
        if it.get("order") and seen < moment(it["order"]["ts"]):
            raise SystemExit(f"台账里已有更晚的券商记录（{it['order']['ts'][:16]} 纽约）：{seen:%m-%d %H:%M} 看到的不能替换它")
        core = it.get("core") or 0.0
        if scout_behind and (not key.startswith("restore:") or filled <= core + SAME):
            raise SystemExit(f"--scout-behind 只用于买回，而且券商累计成交要多于 Scout 记录的 {core:g} 股")
        base, prev = it.get("origin"), it.get("order")    # shares held at the trigger
        if prev and filled < prev["filled"] and not correct:
            raise SystemExit(f"累计成交不能变小：上次记录 {prev['filled']:g} 股；上次记错了就加 --correct，并在依据里写明")
        if base is not None and filled + working > base + 1e-9:
            raise SystemExit(f"成交加挂单 {filled + working:g} 股，超过应处理的 {base:g} 股：先核对是否重复下单")
        if settled and (working or not it.get("ended") and (key.startswith(("sell:", "filter:")) or key.startswith("restore:") and not it.get("review"))):
            raise SystemExit("不能结清：还有挂单，或 Scout 还没有这笔成交（先补录；卖出以 Scout 持仓记录为准）")
        append({"op": "note", "key": key, "filled": filled, "working": working, "evidence": evidence.strip(),
                "observed": seen.isoformat(timespec="seconds"), **({"corrects": prev["filled"]} if correct and prev else {}), **({"behind": core} if scout_behind else {})})
        if settled:
            append({"op": "closed", "key": key, "why": f"已核对：{evidence.strip()}", "settled": True})
        elif it.get("ended") and not loose(ledger()[key]):
            append({"op": "closed", "key": key, "why": f"{it['ended']}；挂单和成交已核清"})


def confirm(key: str, evidence: str) -> None:
    """The user says a blocked restore is a buy-back that was never finished: it may carry a quantity again."""
    if not evidence.strip():
        raise SystemExit("--evidence：写明用户的确认原话和时间")
    with rec.locked():
        it = ledger().get(key)
        if not it or it["closed"] or not it.get("block"):
            raise SystemExit(f"{key} 不是需要确认的恢复事项")
        append({"op": "confirm", "key": key, "evidence": evidence.strip()})


def set_check(key: str, why: str | None) -> None:
    """The outcome of recomputing the trigger outside Scout (None = agrees), so that the reminder says what the
    calculator says."""
    with rec.locked():
        it = ledger().get(key)
        old = (it or {}).get("check") or {}
        same = old and old["why"] == why and old["ts"][:10] == rec.ny_now().isoformat()[:10]
        if it and not it["closed"] and not same:
            append({"op": "check", "key": key, "why": why})


def set_target(key: str, shares: float, net_value: float, price: float) -> None:
    with rec.locked():
        t = (ledger().get(key) or {}).get("target")
        if not t or (t["shares"], t["net_value"]) != (shares, net_value):
            append({"op": "target", "key": key, "shares": shares, "net_value": net_value, "price": price})


# ── reading Scout ──

async def held_and_sells() -> tuple[list[dict], dict[int, list[dict]]]:
    """Open trades and their sells as one moment. Two queries can straddle a sale being recorded (10 held, then 4 sold,
    read as 14); the trade row carries its own sum of sells, so the pair is read again until they agree."""
    from scout import db, portfolio

    held, sells = [], {}
    for _ in range(3):
        held, sells = await portfolio.trades(open_only=True), {}
        for t in held:
            sells[t["id"]] = await db.fetch_all("SELECT sold_on, shares FROM scout.trade_sells WHERE trade_id = :i", {"i": t["id"]})
        if not any(mixed(t, sells[t["id"]]) for t in held):
            break
    return held, sells


def mixed(t: dict, sells: list[dict]) -> bool:
    total = sum(x["shares"] for x in sells)
    return abs(total - (t.get("sold_shares") or 0)) > 1e-6 or total > t["shares"] + 1e-6


async def snapshot() -> dict:
    from scout import execution, market_filter, portfolio
    from scout.levels import is_core

    held, sold = await held_and_sells()
    mf, settings = await market_filter.current(), await portfolio.get_settings()
    session = market_filter.completed()
    due = []
    by_id = {str(t["id"]): t for t in held}
    for a in execution.actions(held, mf, settings=settings):
        tid = a["key"].split(":")[1] if a["key"].startswith("sell:") else None
        t, day = by_id.get(tid), a["key"].rsplit(":", 1)[-1]
        bad = bool(t) and mixed(t, sold[t["id"]])     # still no single moment: the reminder stays, no share count
        t = None if bad else t
        due.append({"key": a["key"], "text": a["text"], "mixed": bad, "trade_id": tid, "ticker": by_id[tid]["ticker"] if tid else "SPY",
                    "trigger": day, "remaining": portfolio.metrics(t)["remaining"] if t else None,
                    "recorded": sum(x["shares"] for x in sold[t["id"]] if str(x["sold_on"]) > day) if t else None})
    rows = []
    for t in held:
        m, pl = portfolio.metrics(t), t.get("plan") or {}
        rows.append({"id": t["id"], "ticker": t["ticker"], "core": is_core(t["ticker"]), "opened_on": str(t["opened_on"]),
                     "entry": t["entry_price"], "remaining": m["remaining"], "last_close": t.get("last_close"),
                     "last_date": str(t.get("last_date")), "stop": t.get("stop"), "stop_hit": pl.get("stop_hit"),
                     "sector": t.get("sector"), "industry": t.get("industry")})
    keep = ("account_size", "satellite_max_pct", "satellite_used", "core_used", "max_position_pct", "risk_pct")
    return {"made": rec.ny_now().isoformat(timespec="seconds"), "session": str(session), "due": due, "holdings": rows,
            "settings": {k: settings.get(k) for k in keep}, "filter": mf,
            "bar_next_month_end": await market_filter.bar_for(rec.ny_now().date())}


def save(snap: dict) -> Path:
    p = rec.JOURNAL / "data" / f"due_{rec.ny_now():%Y-%m-%d_%H%M%S_%f}.json"
    p.parent.mkdir(parents=True, exist_ok=True)
    rec.write_atomic(p, json.dumps(snap, ensure_ascii=False, default=str, indent=1))
    return p


def latest() -> tuple[Path, dict] | None:
    files = sorted((rec.JOURNAL / "data").glob("due_*.json"))
    return (files[-1], json.loads(files[-1].read_text(encoding="utf-8"))) if files else None


def show(items: list[dict]) -> None:
    for ln in lines(items):
        print(ln)
    if not items:
        print("规则要求的动作：无（持仓、止损、大盘过滤都已读到）")


def show_last(view: bool = False) -> int:
    """The open items without Scout: first, so that a due sale is never lost, and without a share count. `view` only looks
    at the local record; otherwise this is the answer to a read that failed, and is remembered as one."""
    if not view and not (unread() or "").startswith("最近一次没读到"):
        mark_read("Scout 没读到")
    got = latest()
    when = got[1]["made"][:16].replace("T", " ") if got else "从未成功"
    for ln in lines(open_items()):
        print(ln)
    print(f"只看本地记录；最后一次核对 {when} 纽约" if view else
          f"⚠️ 待执行（有条件）：执行状态未知，这次没读到 Scout；最后一次核对 {when} 纽约，之后可能有新的待办。先看券商持仓和挂单")
    return 0 if view else 2


async def check() -> int:
    attempt = os.environ.pop(ATTEMPT, None) or begin_read()
    try:
        snap = json.loads(json.dumps(await snapshot(), ensure_ascii=False, default=str))
    except Exception as exc:                          # the type only: a message may carry the database address
        mark_read(type(exc).__name__, attempt)
        return show_last()
    if read_state().get("attempt") != attempt:
        print("这次读取开始后又有一次更新的读取：这份结果不用，以更新的一次为准")
        return 2
    path = save(snap)
    show(merge(snap, attempt))
    print(f"数据：{path}（Scout {snap['session']} 收盘）")
    return 0


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    sub = ap.add_subparsers(dest="cmd")
    sub.add_parser("last").add_argument("--view", action="store_true", help="look at the local record; not a failed read")
    n = sub.add_parser("note")
    n.add_argument("--key", required=True)
    n.add_argument("--filled", type=float, required=True, help="cumulative shares filled")
    n.add_argument("--working", type=float, required=True, help="shares in working orders now (0 after a cancel)")
    n.add_argument("--evidence", required=True)
    n.add_argument("--observed", help="when the broker's page was looked at: ISO time with its zone, or now")
    n.add_argument("--settled", action="store_true", help="close a reconcile or partly recorded restore item after checking")
    n.add_argument("--scout-behind", action="store_true", help="restore: fills beyond Scout's record are confirmed, only not recorded there yet")
    n.add_argument("--correct", action="store_true", help="the last cumulative count was entered wrong; the evidence says why")
    c = sub.add_parser("confirm-restore", help="the user confirmed that an old restore was never finished")
    c.add_argument("--key", required=True)
    c.add_argument("--evidence", required=True)
    a = ap.parse_args(argv)
    if a.cmd == "confirm-restore":
        confirm(a.key, a.evidence)
        show(open_items())
        return 0
    if a.cmd == "last":
        return show_last(a.view)
    if a.cmd == "note":
        if not a.observed:
            raise SystemExit("要写 --observed：看到券商页面的时间（带时区，如 2026-12-22T22:05+08:00）；用户说刚刚看的才写 now，不知道就先问")
        add_note(a.key, a.filled, a.working, a.evidence, a.settled, a.correct, a.scout_behind, a.observed)
        show(open_items())
        return 0
    return asyncio.run(check())


if __name__ == "__main__":
    sys.exit(main())

"""What the user's rules require now, checked first and kept until it is settled (plan_claude_analyst_v1, P0.1).

    railway run -s Postgres .venv/bin/python -m scout.jobs.prod_read scout/jobs/analyst_due.py
    .venv/bin/python -m scout.jobs.analyst_due last                       # Scout unreachable: the last known open items
    .venv/bin/python -m scout.jobs.analyst_due note --key sell:15:2026-12-31 --filled 0 --working 2 \\
        --evidence "用户 22:10 说已挂开盘单"

The first command reads Scout (read-only), prints the due lines and writes `journal/data/due_<time>.json`: due
actions, holdings, settings, the filter state and bar (`analyst_spy` and `analyst_risk` start from it). It does not
depend on the daily pack, news or valuation, so a failure there never delays a due sale.

`journal/due_log.jsonl` (append-only) keeps every item across days, keyed by the trade, the side and the trigger
session: seen once however often the check runs, closed only on evidence — Scout's record shows no shares left, or
the rule itself changed. An item Scout stops listing while the shares are still held stays open, marked for review.
`note` records what the user or the broker's own page says about orders: cumulative shares filled and shares working
now (a cancel is working 0). A report, a push or a theoretical open price is never evidence of a fill.
"""
from __future__ import annotations

import argparse
import asyncio
import json
import math
import sys
from datetime import date, datetime
from pathlib import Path
from zoneinfo import ZoneInfo

from scout.jobs import analyst_record as rec

SGT = ZoneInfo("Asia/Singapore")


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


def ledger() -> dict[str, dict]:
    """Per key the state after every event: the item, first / last seen, the latest order note, closed or not."""
    out: dict[str, dict] = {}
    for e in events():
        k = e["key"]
        it = out.setdefault(k, {"key": k, "first_seen": e["ts"], "closed": None, "order": None})
        if e["op"] == "seen":
            it.update({x: e.get(x) for x in ("ticker", "remaining", "text", "trade_id", "trigger")}, last_seen=e["ts"],
                      closed=None, review=None)
        elif e["op"] == "review":
            it["review"] = e["why"]
        elif e["op"] == "note":
            it["order"] = {x: e.get(x) for x in ("filled", "working", "evidence", "ts", "remaining")}
        elif e["op"] == "closed":
            it.update(closed=e["why"], settled=bool(e.get("settled")))
    return out


def open_items() -> list[dict]:
    return [x for x in ledger().values() if not x["closed"]]


def closing(item: dict, snap: dict) -> str | None:
    """Why an item Scout no longer lists is settled, or None while the evidence is missing."""
    key, held = item["key"], {str(h["id"]): h for h in snap["holdings"]}
    mf = snap["filter"]
    core = any(h["core"] for h in snap["holdings"])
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
        return "核心仓已到目标（按 Scout 设置估算，差额不足 1 股）" if core and restore_complete(item, snap) else None
    if key.startswith("filter:"):
        return "过滤状态已能读到" if mf else None
    return None                                       # reconcile: only an explicit note settles it


def restore_complete(item: dict, snap: dict) -> bool:
    """One share bought is not a completed restore: the core must stand within one share of its target, with no
    order working."""
    s, core = snap["settings"], [h for h in snap["holdings"] if h["core"]]
    account, cap = s.get("account_size"), s.get("satellite_max_pct")
    if not account or cap is None or any(not h.get("last_close") for h in core) or (item.get("order") or {}).get("working"):
        return False
    target = account - max(account * cap, s.get("satellite_used") or 0)
    return target - sum(h["remaining"] * h["last_close"] for h in core) < min(h["last_close"] for h in core)


def merge(snap: dict) -> list[dict]:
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
            if (not old or old["closed"] or old.get("review")
                    or (old.get("remaining"), old.get("text")) != (a.get("remaining"), a["text"])):
                append({"op": "seen", **a})
        for k, it in before.items():
            if k in listed or it["closed"]:
                continue
            why = closing(it, snap)
            if why:
                append({"op": "closed", "key": k, "why": why})
            elif not it.get("review"):
                append({"op": "review", "key": k, "why": "已有部分核心仓，买回还没到目标" if k.startswith("restore:")
                        else "Scout 不再列出，但还没有成交或规则变化的证据"})
    return open_items()


def uncovered(item: dict) -> dict:
    """Shares still without an order: Scout's remaining shares, less fills Scout has not recorded yet, less working
    orders. A fill recorded in Scout since the note is not deducted twice. `conflict` (then left is None) when Scout's
    record cannot follow from the note: the broker's page decides, not arithmetic."""
    rem, o = item.get("remaining"), item.get("order")
    if rem is None:
        return {"left": None, "working": (o or {}).get("working") or 0, "unrecorded": 0}
    if not o:
        return {"left": rem, "working": 0, "unrecorded": 0}
    base = o["remaining"] if o.get("remaining") is not None else rem
    recorded, filled = base - rem, o["filled"] or 0
    if recorded < -1e-9 or recorded > filled + 1e-9:
        return {"left": None, "working": o["working"] or 0, "unrecorded": None,
                "conflict": f"Scout 余仓从 {base:g} 变为 {rem:g} 股，与记录的累计成交 {filled:g} 股对不上"}
    unrecorded = filled - recorded
    return {"left": max(0.0, rem - unrecorded - (o["working"] or 0)), "working": o["working"] or 0, "unrecorded": unrecorded}


def lines(items: list[dict]) -> list[str]:
    out = []
    for it in sorted(items, key=lambda x: (not x["key"].startswith("sell:"), x["first_seen"])):
        text = it.get("text") or f"⚠️ 待执行（有条件）：{it['key']}"
        u, o = uncovered(it), it.get("order")
        if o:
            text += (f"。订单（{o['ts'][:16]} 纽约，依据：{o['evidence']}）：累计成交 {o['filled']:g} 股，挂单中 {o['working']:g} 股")
            if u.get("conflict"):
                text += f"；{u['conflict']}：先看券商成交，更新记录前不给数量"
            elif u["left"] is not None:
                text += (f"；还有 {u['left']:g} 股没有挂单" if u["left"] else "；余量都已挂单，核对成交，不要重复下单" if u["working"]
                         else "；已报成交，Scout 还没记录，请补录卖出")
        elif it["key"].startswith("sell:"):
            text += "。成交状态未知：先核对券商，再决定是否下单"
        if it.get("review"):
            text += f"（{it['review']}，仍需核对）"
        out.append(text)
    return out


def add_note(key: str, filled: float, working: float, evidence: str, settled: bool = False) -> None:
    if not evidence.strip():
        raise SystemExit("--evidence：写明依据（用户原话和时间，或券商页面的时间）")
    if not all(math.isfinite(x) and x >= 0 for x in (filled, working)):
        raise SystemExit("股数须为有限的非负数")
    with rec.locked():
        it = ledger().get(key)
        if not it or it["closed"]:
            raise SystemExit(f"没有开着的事项 {key}；开着的：{'、'.join(x['key'] for x in open_items()) or '无'}")
        rem, prev = it.get("remaining"), it.get("order")
        if prev and filled < prev["filled"]:
            raise SystemExit(f"累计成交不能变小：上次记录 {prev['filled']:g} 股")
        base = prev["remaining"] if prev and prev.get("remaining") is not None else rem    # shares before any fill
        if base is not None and filled + working > base + 1e-9:
            raise SystemExit(f"成交加挂单 {filled + working:g} 股，超过应处理的 {base:g} 股：先核对是否重复下单")
        if settled and (working or key.startswith(("sell:", "filter:")) or key.startswith("restore:") and not it.get("review")):
            raise SystemExit("不能结清：还有挂单，或 Scout 还没有这笔成交（先补录；卖出以 Scout 持仓记录为准）")
        append({"op": "note", "key": key, "filled": filled, "working": working, "evidence": evidence.strip(), "remaining": base})
        if settled:
            append({"op": "closed", "key": key, "why": f"已核对：{evidence.strip()}", "settled": True})


# ── reading Scout ──

async def snapshot() -> dict:
    from scout import execution, market_filter, portfolio
    from scout.levels import is_core

    held, mf, settings = (await portfolio.trades(open_only=True), await market_filter.current(), await portfolio.get_settings())
    session = market_filter.completed()
    due = []
    by_id = {str(t["id"]): t for t in held}
    for a in execution.actions(held, mf, settings=settings):
        tid = a["key"].split(":")[1] if a["key"].startswith("sell:") else None
        t = by_id.get(tid)
        due.append({"key": a["key"], "text": a["text"], "trade_id": tid, "ticker": t["ticker"] if t else "SPY",
                    "trigger": a["key"].rsplit(":", 1)[-1], "remaining": portfolio.metrics(t)["remaining"] if t else None})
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


def show_last() -> int:
    got = latest()
    when = got[1]["made"][:16].replace("T", " ") if got else "从未成功"
    print(f"⚠️ 待执行（有条件）：执行状态未知，这次没读到 Scout；最后一次核对 {when} 纽约。先看券商持仓和挂单")
    for ln in lines(open_items()):
        print(ln)
    return 2


async def check() -> int:
    snap = json.loads(json.dumps(await snapshot(), ensure_ascii=False, default=str))
    path = save(snap)
    show(merge(snap))
    print(f"数据：{path}（Scout {snap['session']} 收盘）")
    return 0


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    sub = ap.add_subparsers(dest="cmd")
    sub.add_parser("last")
    n = sub.add_parser("note")
    n.add_argument("--key", required=True)
    n.add_argument("--filled", type=float, required=True, help="cumulative shares filled")
    n.add_argument("--working", type=float, required=True, help="shares in working orders now (0 after a cancel)")
    n.add_argument("--evidence", required=True)
    n.add_argument("--settled", action="store_true", help="close a reconcile or partly recorded restore item after checking")
    a = ap.parse_args(argv)
    if a.cmd == "last":
        return show_last()
    if a.cmd == "note":
        add_note(a.key, a.filled, a.working, a.evidence, a.settled)
        show(open_items())
        return 0
    return asyncio.run(check())


if __name__ == "__main__":
    sys.exit(main())

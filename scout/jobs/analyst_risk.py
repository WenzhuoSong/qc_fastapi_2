"""Combined exposure and fixed stress cases for the weekly review (plan_claude_analyst_v1, P2).

    .venv/bin/python -m scout.jobs.analyst_risk [--b0 journal/data/b0_holdings.json]

Starts from the latest `analyst_due` snapshot. Looks through SPY with State Street's own daily holdings file, so a
stock held directly and inside SPY is counted once with both parts shown. B0 is included only from a file the user
supplies ({"asof": "YYYY-MM-DD", the New York session whose closes it is valued at; or the time it was made, with its zone, plus
"session": "YYYY-MM-DD"; "basis" if not "close", "holdings": [{"ticker": "X", "value_usd": 123.0}]}); without it the output says B0 is
missing and gives no combined total. The shocks are illustrations fixed here, not rules, limits or forecasts, and no
stop is assumed to fill at its price.
"""
from __future__ import annotations

import argparse
import json
import math
import re
import sys
from datetime import date, datetime
from pathlib import Path

from scout.jobs import analyst_record as rec
from scout.levels import is_core

SHOCKS = {"核心 −10%，卫星 −20%": (0.10, 0.20), "核心 −20%，卫星 −35%": (0.20, 0.35)}
GAP = 0.25                     # a single satellite opening this much lower, past its stop
SPY_LIKE = {"SPY", "VOO", "IVV", "SPLG"}    # the same index: State Street's SPY weights stand for all four


def parse_holdings(rows: list[list[str]]) -> tuple[str | None, dict[str, float]]:
    asof, out = None, {}
    for r in rows:
        m = re.search(r"As of (\d{2}-[A-Z][a-z]{2}-\d{4})", " ".join(r))
        if m:
            asof = datetime.strptime(m[1], "%d-%b-%Y").date().isoformat()
        if len(r) >= 5 and re.fullmatch(r"[A-Z][A-Z.]{0,6}", r[1] or ""):
            try:
                w = float(r[4]) / 100
            except ValueError:
                continue
            if 0 < w < 1:
                out[r[1]] = out.get(r[1], 0.0) + w
    return asof, out


def load_b0(path: Path | None) -> dict | None:
    if not path:
        return None
    d = json.loads(path.read_text(encoding="utf-8"))
    if not d.get("asof") or not isinstance(d.get("holdings"), list):
        raise SystemExit("B0 文件要有 asof 和 holdings")
    out: dict[str, float] = {}
    for h in d["holdings"]:
        v = h.get("value_usd")
        if not isinstance(v, (int, float)) or not math.isfinite(v) or v < 0:
            raise SystemExit(f"B0 持仓 {h.get('ticker')} 的 value_usd 无效")
        out[h["ticker"].upper()] = out.get(h["ticker"].upper(), 0.0) + float(v)
    return {"asof": d["asof"], "session": d.get("session"), "basis": d.get("basis"), "values": out}


def valuation_day(asof: str, session: str | None = None, basis: str | None = None) -> tuple[str | None, str | None]:
    """(New York session whose closes the file is valued at, None) or (None, why it cannot be told). When a file was made and
    what it is valued at are two things: a time of day alone says only the first (sixth audit 2026-12-22)."""
    from scout.jobs.analyst_spy import completed
    from scout.market_calendar import is_us_equity_trading_day, previous_us_equity_trading_day

    try:
        made = datetime.fromisoformat(asof) if len(asof) > 10 else None
        day = date.fromisoformat(session or asof[:10])
    except (TypeError, ValueError):
        raise SystemExit(f"B0 的 asof {asof} 或 session {session} 不是日期")
    if made and made.tzinfo is None:
        raise SystemExit(f"B0 的 asof {asof} 有时间但没有时区：写成 2026-12-22T08:00:00+08:00，或只写估值的纽约交易日")
    if basis not in (None, "close"):
        return None, f"按 {basis} 估值，不是收盘"
    if made and not session:
        return None, f"只写了生成时间 {asof}，没有写按哪个纽约交易日的收盘估值（加 \"session\": \"YYYY-MM-DD\"）"
    if session and (not is_us_equity_trading_day(day) or day > (completed(made.astimezone(rec.NY)) if made else date.fromisoformat(asof))):
        return None, f"估值日 {session} 不是交易日，或文件（{asof}）生成时还没有收盘"
    return str(day if is_us_equity_trading_day(day) else previous_us_equity_trading_day(day)), None


def exposure(snap: dict, weights: dict[str, float] | None, b0: dict | None, lost: str | None = None) -> dict:
    account = snap["settings"].get("account_size")
    old = {h["ticker"]: h.get("last_date") for h in snap["holdings"] if h.get("last_close") and str(h.get("last_date")) != snap["session"]}
    missing = [h["ticker"] for h in snap["holdings"] if not h.get("last_close")] + list(old)      # an old price is no price today
    direct: dict[str, dict] = {}
    for h in snap["holdings"]:
        if h.get("last_close") and h["ticker"] not in old:
            d = direct.setdefault(h["ticker"], {"value": 0.0, "core": h["core"], "sector": h.get("sector")})
            d["value"] += h["last_close"] * h["remaining"]
    core = sum(d["value"] for d in direct.values() if d["core"])
    sat = sum(d["value"] for d in direct.values() if not d["core"])
    through = sum(d["value"] for t, d in direct.items() if t in SPY_LIKE)
    stale = None
    if b0:
        day, unclear = valuation_day(b0["asof"], b0.get("session"), b0.get("basis"))
        if day != snap["session"]:
            stale, b0 = f"B0 {unclear}：没有计入" if unclear else f"B0 按 {day} 收盘估值（文件写 {b0['asof']}），Scout 是 {snap['session']} 收盘：不同一天，没有计入", None
    held = b0["values"] if b0 else {}
    through += sum(v for t, v in held.items() if t in SPY_LIKE)
    names = []
    for t in [*(t for t, d in direct.items() if not d["core"]), *(t for t in held if t not in direct and not is_core(t))]:
        d = direct.get(t, {"value": 0.0, "sector": None})
        inside = through * weights.get(t, 0.0) if weights else None
        b = held.get(t, 0.0) if b0 else None
        names.append({"代码": t, "板块": d["sector"], "直接持有": d["value"], "SPY 内": inside, "B0": b,
                      "已知合计": d["value"] + (inside or 0) + (b or 0)})
    cap = snap["settings"].get("satellite_max_pct")
    out = {"账户（用户设置的规模）": account, "核心": core, "卫星": sat, "缺价": missing, "价格过期": old, "个股": names,
           "卫星剩余额度": account * cap - sat if account and cap is not None and not missing and not lost else None,
           "B0 覆盖": f"{b0['asof']}，{len(b0['values'])} 只" if b0 else stale or "未提供：以下都不含 B0，不能当作全部资产"}
    if b0:
        out["B0 与 Scout 重复的个股"] = sorted(set(b0["values"]) & {t for t, d in direct.items() if not d["core"]})
        out["B0 总额"] = sum(b0["values"].values())
    cases = []
    for label, (c, s) in SHOCKS.items():
        loss = core * c + sat * s
        cases.append({"范围": "只含 Scout", "情景": label, "损失": loss, "占账户": loss / account if account else None,
                      "最大来源": "核心" if core * c >= sat * s else "卫星"})
        if b0:                                       # no share of net value: B0's own is not known here
            wide = sum(v * (c if is_core(t) else s) for t, v in held.items())
            cases.append({"范围": "Scout + B0", "情景": label, "损失": loss + wide, "其中 B0": wide, "占账户": None})
    for n in names:
        loss = (n["直接持有"] + (n["B0"] or 0)) * GAP
        cases.append({"范围": "Scout + B0" if b0 else "只含 Scout", "情景": f"{n['代码']} 开盘跳空 −{GAP:.0%}，越过止损", "损失": loss, "占账户": loss / account if account and not b0 else None,
                      "最大来源": n["代码"]})
    out["压力情景"] = cases if not missing else []
    out["说明"] = "情景幅度是固定示例，不是规则或预测；没有假设止损按价成交" + ("；有持仓缺价或价格不是当天的，没有计入，不给组合情景" if missing else "")
    if lost:                                          # a dated look back, not the room to buy into now
        out["持仓状态"] = f"待核，以下是 {snap['made'][:16].replace('T', ' ')} 纽约的旧快照，只作历史查看：{lost}"
        out["说明"] += "；没有读到最新持仓，不给卫星剩余额度，情景按旧快照计算"
    if held:
        out["说明"] += "；B0 按文件市值，除标普 500 ETF 外的 ETF 没有穿透，现金和挂单没有计入，缺 B0 净值所以不给合并占比"
    return out


def main(argv: list[str] | None = None) -> int:
    from scout.jobs import analyst_due, analyst_spy

    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument("--b0", type=Path)
    a = ap.parse_args(argv)
    got = analyst_due.latest()
    if not got:
        raise SystemExit("先跑 analyst_due（没有 Scout 快照）")
    path, snap = got
    if snap["session"] != str(analyst_spy.completed()):
        raise SystemExit(f"最新的 Scout 快照停在 {snap['session']}，应为 {analyst_spy.completed()}：先重跑 analyst_due")
    lost, asof, weights = analyst_due.unread(), None, None
    try:
        asof, weights = parse_holdings(analyst_spy.sheet(analyst_spy.download("holdings-daily-us-en-spy.xlsx")))
    except Exception as exc:
        print(f"SPY 成分没有取到（{type(exc).__name__}）：SPY 内重叠未知")
    r = {"made": rec.ny_now().isoformat(timespec="seconds"), "Scout 收盘": snap["session"], "SPY 成分日期": asof,
         **exposure(snap, weights or None, load_b0(a.b0), lost), "未了结事项": analyst_due.lines(analyst_due.open_items())}
    out = rec.JOURNAL / "data" / f"risk_{rec.ny_now():%Y-%m-%d_%H%M%S_%f}.json"
    rec.write_atomic(out, json.dumps(r, ensure_ascii=False, indent=1))
    print(json.dumps(r, ensure_ascii=False, indent=1))
    print(f"数据：{out}（来自 {path}）")
    return 2 if lost else 0


if __name__ == "__main__":
    sys.exit(main())

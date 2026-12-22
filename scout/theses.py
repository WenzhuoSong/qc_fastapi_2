"""Thesis cards and the four exits for satellite stocks (user's plan 2026-12-21,
journal/skill-draft/plan_stock_lifecycle_v1.md).

Each satellite holding carries a card written at the buy: bear / base / bull value from the analyst's valuation
pack, two or three business tests checked at reports, a deadline. After every close the to-do list shows how far
each holding is from its four exits and raises the ones that fired:
1. stop: close below 80 % of the highest close since the buy (the existing rule, raised by `execution`);
2. beyond take-profit: close above the bull value while history and peers also say expensive → sell;
3. realised: close at or above the base value → revalue within REVALUE_SESSIONS sessions, else sell;
4. unlikely: business tests missed at a report, or the deadline passed → sell.
Exits 2–4 are untested: until the user enables them (ENFORCE) they only ask for a review. A level fires only when
the price comes up through it after the card took effect; a backfilled card never fires; every line carries the cost
and P&L, and "止盈" is used only above cost (2026-12-21: DE, bought at 662, was told 超过止盈 at 622.73).
"""
from __future__ import annotations

from datetime import date

from scout import db

REVALUE_SESSIONS = 2
ENFORCE = False     # exits 2–4 only ask for a review until the user confirms them (2026-12-22 review: they are untested)


async def active() -> dict[str, dict]:
    rows = await db.fetch_all("SELECT * FROM scout.stock_theses WHERE superseded_at IS NULL ORDER BY id")
    return {r["ticker"]: r for r in rows}


def crossed_up(closes: list[tuple[date, float]], level: float, since: date) -> tuple[str, date | None]:
    """('below' | 'crossed' | 'already_above', first day of the current run at or above the level).
    A level counts only when the price came up through it after the card took effect: a card whose first close
    is already at or above the level says nothing new (2026-12-21: DE's backfilled card fired on its first day)."""
    seen = [(d, c) for d, c in closes if d >= since]
    if not seen:
        return "below", None
    run = None
    for d, c in seen:
        if c >= level:
            run = run or d
        else:
            run = None
    if seen[0][1] >= level and all(c >= level for _, c in seen):
        return "already_above", run
    return ("crossed", run) if run else ("below", None)


def vs_cost(close: float, cost: float | None) -> str:
    return f"成本 {cost:.2f}，{'浮盈' if close >= cost else '浮亏'} {(close / cost - 1) * 100:+.1f}%" if cost else "成本未知"


def exits(card: dict, close: float, cost: float | None, today: date, closes: list[tuple[date, float]]) -> list[dict]:
    """Exits 2–4 as {exit, text}; the stop stays with `execution`. A backfilled card never fires; with ENFORCE off
    every exit asks for a review, never a sale. "止盈" only above cost."""
    t, out, since = card["ticker"], [], card["written_on"]
    act = "按方案卖出" if ENFORCE and not card.get("backfilled") else "复核（出口 2–4 尚未启用，不是卖出信号）"
    money = vs_cost(close, cost)
    for level, name in ((card["bull"], "乐观价值"), (card["base"], "基准价值")):
        state, run = crossed_up(closes, level, since)
        if state == "already_above":
            out.append({"exit": 0, "text": f"{t} 论点卡不一致：写卡时股价已高于{name} {level:.2f}（{money}）→ 重做论点卡"})
            break
        if state == "crossed" and not card.get("backfilled"):
            label = ("超过止盈" if cost and close > cost else "高于乐观价值") if name == "乐观价值" else "达到基准价值"
            out.append({"exit": 2 if name == "乐观价值" else 3,
                        "text": f"{t} {label}：收盘 {close:.2f} 自 {run} 起高于{name} {level:.2f}（{money}）→ {act}"})
            break
    if card.get("backfilled"):
        return out
    if card.get("kpi_failed"):
        out.append({"exit": 4, "text": f"{t} 很难兑现：财报经营指标两项以上未达标（{money}）→ {act}"})
    if card.get("deadline") and today > card["deadline"]:
        out.append({"exit": 4, "text": f"{t} 论点期限 {card['deadline']} 已过（{money}）→ {act}"})
    return out


def distance_line(card: dict | None, ticker: str, close: float, stop: float | None, earnings: date | None,
                  cost: float | None = None) -> str:
    """One line per holding: cost and P&L, then how far each exit is."""
    pct = lambda lvl: f"{(lvl / close - 1) * 100:+.1f}%"
    parts = [f"{ticker} {close:.2f}（{vs_cost(close, cost)}）"]
    if stop:
        parts.append(f"止损 {stop:.2f}（{pct(stop)}）")
    if card:
        parts.append(f"基准 {card['base']:.2f}（{pct(card['base'])}）")
        parts.append(f"乐观 {card['bull']:.2f}（{pct(card['bull'])}）")
        if card.get("deadline"):
            parts.append(f"期限 {card['deadline']}")
    else:
        parts.append("无论点卡")
    if earnings:
        parts.append(f"财报 {earnings:%m-%d}")
    return "｜".join(parts)


async def rows(held: list[dict], today: date) -> tuple[list[dict], list[dict]]:
    """(rows for fired exits 2–4, one info row per satellite holding)."""
    from scout import levels, portfolio

    cards = await active()
    urgent, info = [], []
    for t in held:
        tk = t["ticker"]
        if levels.is_core(tk) or portfolio.metrics(t)["remaining"] <= 0:
            continue
        card = cards.get(tk)
        bars = await db.fetch_all("SELECT date, close FROM scout.bars_daily WHERE ticker = :t AND date <= :d ORDER BY date DESC LIMIT 260",
                                  {"t": tk, "d": today})
        if not bars:
            continue
        closes = [(r["date"], float(r["close"])) for r in reversed(bars)]
        close = closes[-1][1]
        stop = t.get("stop")
        ev = await db.fetch_one("SELECT event_date FROM scout.market_events WHERE event_type = 'earnings' AND ticker = :t "
                                "AND event_date >= :d ORDER BY event_date LIMIT 1", {"t": tk, "d": today})
        cost = t.get("entry_price")
        info.append({"key": f"exits:{tk}:{today}", "text": distance_line(card, tk, close, stop, (ev or {}).get("event_date"), cost),
                     "buttons": []})
        if not card:
            continue
        for e in exits(card, close, cost, closes[-1][0], closes):
            key = f"exit{e['exit']}:{tk}:{card['id']}"
            urgent.append({"key": key, "text": "⚠️ 个股出口：" + e["text"], "buttons": [("👌 已处理", f"td2:{key}")]})
    return urgent, info

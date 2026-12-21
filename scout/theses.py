"""Thesis cards and the four exits for satellite stocks (user's plan 2026-12-21,
journal/skill-draft/plan_stock_lifecycle_v1.md).

Each satellite holding carries a card written at the buy: bear / base / bull value from the analyst's valuation
pack, two or three business tests checked at reports, a deadline. After every close the to-do list shows how far
each holding is from its four exits and raises the ones that fired:
1. stop: close below 80 % of the highest close since the buy (the existing rule, raised by `execution`);
2. beyond take-profit: close above the bull value while history and peers also say expensive → sell;
3. realised: close at or above the base value → revalue within REVALUE_SESSIONS sessions, else sell;
4. unlikely: business tests missed at a report, or the deadline passed → sell.
Exits 2–4 are the user's rule, not tested by Scout; every one is recorded so the plan can be judged later.
"""
from __future__ import annotations

from datetime import date

from scout import db

REVALUE_SESSIONS = 2


async def active() -> dict[str, dict]:
    rows = await db.fetch_all("SELECT * FROM scout.stock_theses WHERE superseded_at IS NULL ORDER BY id")
    return {r["ticker"]: r for r in rows}


def first_at_or_above(closes: list[tuple[date, float]], level: float, since: date) -> date | None:
    """The first session after the card was written whose close reached the level, in the run that is still on."""
    first = None
    for d, c in closes:
        if d < since:
            continue
        if c >= level:
            first = first or d
        else:
            first = None
    return first


def exits(card: dict, close: float, today: date, hit_base_on: date | None, sessions_since_hit: int | None) -> list[dict]:
    """Triggered exits 2–4 as {exit, text}; the stop stays with `execution`."""
    t, out = card["ticker"], []
    if close > card["bull"]:
        if card.get("also_high"):
            out.append({"exit": 2, "text": f"{t} 超过止盈：收盘 {close:.2f} 高于乐观价值 {card['bull']:.2f}，历史和同行也偏高 → 按方案卖出"})
        else:
            out.append({"exit": 3, "text": f"{t} 收盘 {close:.2f} 高于乐观价值 {card['bull']:.2f}，但论点卡记历史 / 同行不偏高 → 重新估值后决定（按出口 3 处理）"})
    elif close >= card["base"]:
        late = sessions_since_hit is not None and sessions_since_hit >= REVALUE_SESSIONS
        out.append({"exit": 3, "text": f"{t} 已经兑现：收盘 {close:.2f} 达到基准价值 {card['base']:.2f}（{hit_base_on} 起）→ "
                                       + ("已过 2 个交易日仍无新论点卡，按方案卖出" if late else "2 个交易日内重新估值；没有新证据就卖出")})
    if card.get("kpi_failed"):
        out.append({"exit": 4, "text": f"{t} 很难兑现：财报经营指标两项以上未达标 → 按方案卖出"})
    if card.get("deadline") and today > card["deadline"]:
        out.append({"exit": 4, "text": f"{t} 很难兑现：论点期限 {card['deadline']} 已过 → 按方案卖出，除非新论点卡写明进展"})
    return out


def distance_line(card: dict | None, ticker: str, close: float, stop: float | None, earnings: date | None) -> str:
    """One line per holding: how far each exit is."""
    pct = lambda lvl: f"{(lvl / close - 1) * 100:+.1f}%"
    parts = [f"{ticker} {close:.2f}"]
    if stop:
        parts.append(f"止损 {stop:.2f}（{pct(stop)}）")
    if card:
        parts.append(f"基准 {card['base']:.2f}（{pct(card['base'])}）")
        parts.append(f"乐观 {card['bull']:.2f}（{pct(card['bull'])}）")
        if card.get("deadline"):
            parts.append(f"期限 {card['deadline']}")
    else:
        parts.append("缺论点卡（按方案要补）")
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
        info.append({"key": f"exits:{tk}:{today}", "text": distance_line(card, tk, close, stop, (ev or {}).get("event_date")),
                     "buttons": []})
        if not card:
            continue
        hit = first_at_or_above(closes, card["base"], card["written_on"])
        since = sum(1 for d, _ in closes if hit and d > hit) if hit else None
        for e in exits(card, close, closes[-1][0], hit, since):
            key = f"exit{e['exit']}:{tk}:{card['id']}"
            urgent.append({"key": key, "text": "⚠️ 个股出口：" + e["text"], "buttons": [("👌 已处理", f"td2:{key}")]})
    return urgent, info

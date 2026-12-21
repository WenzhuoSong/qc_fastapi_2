"""Market filter for the user's buys: Faber's 10-month rule on SPY (the user's decision, 2026-10-31).

Risk is off while the latest month-end close of SPY is below the mean of the last 10 month-end
closes; then the plan says no new buys. Core exits at the next open. Satellites keep their own exit
(the 20 % trailing stop). The same rule as `exit_redeploy.market_off`, which the Sharadar recheck
of `exit_redeploy` (1999–2026) tested: with the filter max drawdown −22 % instead of −54 % and 2008
−7 % instead of −35 %, at about 1.5 pp a year less return, and behind holding after 2012 (SPY alone,
2003–2026: −34 % vs −55 %, 10.4 % vs 11.3 % a year; since 2013 12.1 % vs 15.0 % with the same −34 %,
the 2020 crash was too fast for a monthly rule).
"""
from __future__ import annotations

from datetime import date, datetime, time
import math

from scout.market_calendar import (MARKET_TZ, MARKET_CLOSE, is_us_equity_trading_day,
                                   next_us_equity_trading_day, previous_us_equity_trading_day, us_equity_early_close)

from scout import db
from scout.universe import BENCHMARK

MONTHS = 10


def _month_end(dates: list[date], t: int) -> bool:
    """Whether session t is the last of its month (the last session asks the trading calendar)."""
    d = dates[t]
    return d.day >= 24 and is_us_equity_trading_day(d) and next_us_equity_trading_day(d).month != d.month


def completed(now: datetime | None = None) -> date:
    now = (now or datetime.now(MARKET_TZ)).astimezone(MARKET_TZ)
    d = now.date()
    close = time(13) if us_equity_early_close(d) else MARKET_CLOSE
    return d if is_us_equity_trading_day(d) and now.time() >= close else previous_us_equity_trading_day(d)


def prior_end(d: date) -> date:
    return previous_us_equity_trading_day(d.replace(day=1))


def valid(c):
    return c is not None and math.isfinite(c) and c > 0


def states(dates: list[date], closes: list[float]) -> list[dict]:
    """Per session after its close: {off, month_end close, mean} of the latest month end so far
    (off False until MONTHS month ends exist)."""
    ends: list[float] = []
    cur = {"off": False, "close": None, "mean": None, "month_end": None}
    out = []
    last_end = None
    for t, (d, c) in enumerate(zip(dates, closes)):
        end = _month_end(dates, t)
        if (last_end and (d.year, d.month) != (last_end.year, last_end.month) and prior_end(d) != last_end) or (end and not valid(c)):
            ends.clear()
            last_end = None
            cur = {"off": False, "close": None, "mean": None, "month_end": None}
        if end and valid(c):
            last_end = d
            ends.append(float(c))
            if len(ends) >= MONTHS:
                m = sum(ends[-MONTHS:]) / MONTHS
                cur = {"off": c < m, "close": float(c), "mean": m, "month_end": d}
        out.append({"date": d, **cur})
    return out


def summary(dates: list[date], closes: list[float]) -> dict | None:
    """The state after the last close, since when it holds, and whether it changed at this close."""
    st = states(dates, closes)
    if not st or st[-1]["mean"] is None:
        return None
    last = st[-1]
    since = None                            # the last flip (state changes only at a month-end close)
    for prev, s in zip(st, st[1:]):
        if s["mean"] is None:
            since = None
        elif prev["mean"] is not None and s["off"] != prev["off"]:
            since = s["date"]
    return {**last, "gap": last["close"] / last["mean"] - 1, "since": since, "changed_today": since == last["date"]}


async def current(on: date | None = None) -> dict | None:
    """Require the latest completed close at or before the requested session."""
    d = completed()
    if on and on < d:
        d = on if is_us_equity_trading_day(on) else previous_us_equity_trading_day(on)
    rows = await db.fetch_all(
        "SELECT date, close FROM scout.bars_daily WHERE ticker = :t AND (CAST(:d AS DATE) IS NULL OR date <= :d) "
        "ORDER BY date", {"t": BENCHMARK, "d": d})
    if not rows or rows[-1]["date"] != d or not valid(rows[-1]["close"]):
        return None
    state = summary([r["date"] for r in rows], [r["close"] for r in rows])
    if state:
        state["basis"] = "Scout bars_daily 收盘序列，须核复权及分红，勿直接对比券商未复权历史"
    return state


def month_end_bar(dates: list[date], closes: list[float], today: date) -> float | None:
    """The close SPY must stay at or above at this month's end for the filter to stay on: off when the month-end
    close c < mean(previous MONTHS − 1 month ends + c), i.e. c < mean of the previous MONTHS − 1."""
    lookup = dict(zip(dates, closes))
    end, total = today, 0.0
    for _ in range(MONTHS - 1):
        end = prior_end(end)
        if not valid(lookup.get(end)):
            return None
        total += float(lookup[end])
    return total / (MONTHS - 1)


async def bar_for(today: date) -> float | None:
    rows = await db.fetch_all("SELECT date, close FROM scout.bars_daily WHERE ticker = :t AND date < :d ORDER BY date",
                              {"t": BENCHMARK, "d": today})
    return month_end_bar([r["date"] for r in rows], [r["close"] for r in rows], today)


WATCH_SESSIONS = 10    # user's request 2026-12-21 (widened from 5 the same day): warn in the last sessions before a month end ...
WATCH_SIGMAS = 2.0     # ... while SPY is within this many sigmas (daily sigma × √sessions left) of the bar


def month_end_watch(dates: list[date], closes: list[float], today: date) -> dict | None:
    """Before the month-end close decides the filter: the bar SPY must close at or above, how far the latest
    close is from it in sigmas of the sessions left, and what happens either way. None outside the window,
    on the month-end session itself (the close decides), when far from the bar, or when data is missing."""
    end = today
    while next_us_equity_trading_day(end).month == today.month:
        end = next_us_equity_trading_day(end)
    left = 0
    d = today
    while d < end:
        d = next_us_equity_trading_day(d)
        left += 1
    if not dates or dates[-1] != today or not 0 < left <= WATCH_SESSIONS or not valid(closes[-1]):
        return None
    bar = month_end_bar(dates, closes, end)
    tail = [c for c in closes[-64:] if valid(c)]
    if bar is None or len(tail) < 40:
        return None
    rets = [math.log(b / a) for a, b in zip(tail, tail[1:])]
    mu = sum(rets) / len(rets)
    sigma = math.sqrt(sum((r - mu) ** 2 for r in rets) / (len(rets) - 1))
    close = float(closes[-1])
    gap = close / bar - 1
    z = gap / (sigma * math.sqrt(left))
    if abs(z) > WATCH_SIGMAS:
        return None
    return {"bar": bar, "close": close, "gap": gap, "z": z, "sigma": sigma, "left": left, "month_end": end,
            "act_on": next_us_equity_trading_day(end), "below": close < bar}


def watch_text(w: dict) -> str:
    return (f"⚠️ 月末过滤临近：SPY 最新收盘 {w['close']:.2f}，{'低于' if w['below'] else '高于'}月末过滤线 {w['bar']:.2f} "
            f"{abs(w['gap']) * 100:.1f}%（{w['z']:+.1f} 个剩余期波动），本月还剩 {w['left']} 个交易日。"
            f"{w['month_end']:%m-%d} 收盘低于 {w['bar']:.2f} → 转避险，{w['act_on']:%m-%d} 开盘核心 SPY 卖出转现金、暂停新买；"
            f"收在线上 → 不变。过滤线按 Scout 复权收盘（规则检验的口径）。")


DAY_BAND = 0.015       # on the month-end session, push the live gap once when SPY is within this of the bar


def is_month_end(day: date) -> bool:
    return next_us_equity_trading_day(day).month != day.month


def day_text(price: float, bar: float, day: date) -> str | None:
    """Month-end session, afternoon: the live price against the bar (the close decides, not this price)."""
    gap = price / bar - 1
    if abs(gap) > DAY_BAND:
        return None
    act = next_us_equity_trading_day(day)
    return (f"⚠️ 今天是月末：SPY 现价 {price:.2f}，月末过滤线 {bar:.2f}（{gap * 100:+.2f}%）。今天收盘决定："
            f"收盘低于 {bar:.2f} → 转避险，{act:%m-%d} 开盘核心 SPY 卖出转现金、暂停新买；收在线上 → 不变。"
            f"现价不算数，以 Scout 收盘后的结果为准；离线 0.1% 以内时先核对官方收盘。")


async def watch_now() -> dict | None:
    d = completed()
    rows = await db.fetch_all("SELECT date, close FROM scout.bars_daily WHERE ticker = :t AND date <= :d ORDER BY date",
                              {"t": BENCHMARK, "d": d})
    return month_end_watch([r["date"] for r in rows], [r["close"] for r in rows], d)


def text(s: dict | None) -> str:
    if not s:
        return "大盘过滤：SPY 收盘或连续十个月末数据不足，状态未知，暂停新买并核对原待办"
    head = (f"大盘过滤：{'避险，按计划不新买入' if s['off'] else '正常，仍须检查其余买入规则'}"
            f"（SPY {s['month_end']:%m-%d} 月末收盘 {s['close']:.2f}，10 个月均值 {s['mean']:.2f}，{s['gap'] * 100:+.1f}%")
    return head + (f"；自 {s['since']:%Y-%m-%d} 起）" if s.get("since") else "）")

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


def text(s: dict | None) -> str:
    if not s:
        return "大盘过滤：SPY 收盘或连续十个月末数据不足，状态未知，暂停新买并核对原待办"
    head = (f"大盘过滤：{'避险，按计划不新买入' if s['off'] else '正常，仍须检查其余买入规则'}"
            f"（SPY {s['month_end']:%m-%d} 月末收盘 {s['close']:.2f}，10 个月均值 {s['mean']:.2f}，{s['gap'] * 100:+.1f}%")
    return head + (f"；自 {s['since']:%Y-%m-%d} 起）" if s.get("since") else "）")

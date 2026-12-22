"""Live prices saved as a file, so a number in a note has something to cite (plan_claude_analyst_v1, P1.1).

    .venv/bin/python -m scout.jobs.analyst_quotes SPY QQQ DE ULTA ES=F ^VIX

Yahoo, one file per call (`journal/data/quotes_<time>.json`, never overwritten): per symbol the last trade with its
own time and session, the previous regular close with its date (unadjusted), the move and that move in the symbol's
own daily sigmas (63 sessions, split- and dividend-adjusted), currency, and what is missing. A quote older than
STALE_MINUTES while the market is open (an hour before the open) is marked 过时; pre / after-hours prices are never presented as a close.
IBKR prices the analyst reads by hand can be added with `--manual 'SYM=price@HH:MM'` and keep that label.
"""
from __future__ import annotations

import argparse
import json
import math
import re
import statistics
import sys
from datetime import date, datetime, time, timedelta
from pathlib import Path

from scout.jobs import analyst_record as rec
from scout.market_calendar import is_us_equity_trading_day, previous_us_equity_trading_day, us_equity_early_close

STALE_MINUTES = 20
PRE_STALE_MINUTES = 60      # thin trading before the open, but last night's print is not a pre-market price
SIGMA_DAYS = 63
EQUITY_FUTURES = {"ES=F", "NQ=F", "RTY=F", "YM=F", "MES=F", "MNQ=F"}


def session_at(t: datetime) -> str:
    t = t.astimezone(rec.NY)
    if not is_us_equity_trading_day(t.date()):
        return "休市"
    close = time(13) if us_equity_early_close(t.date()) else time(16)
    return "盘前" if t.time() < time(9, 30) else "盘中" if t.time() < close else "盘后"


def previous_session(at: datetime) -> date:
    """The regular close a move is measured from: the last session closed before today's regular session ends."""
    d, close = at.date(), time(13) if us_equity_early_close(at.date()) else time(16)
    if is_us_equity_trading_day(d) and at.time() >= close:
        return d
    return previous_us_equity_trading_day(d)


def too_old(when: datetime, at: datetime) -> str | None:
    age, now = (at - when).total_seconds() / 60, session_at(at)
    if now == "盘中" and age > STALE_MINUTES or now == "盘前" and age > PRE_STALE_MINUTES:
        return f"{age:.0f} 分钟前，只作参考，没有当前报价"
    return None


def row(symbol: str, last: float | None, last_at: datetime | None, closes: dict[date, float],
        adjusted: dict[date, float], currency: str | None, at: datetime) -> dict:
    out: dict = {"代码": symbol, "币种": currency, "来源": "Yahoo（yfinance）"}
    missing = []
    valid = last is not None and math.isfinite(last) and last > 0
    if not valid or last_at is None:
        return {**out, "缺": ["没有有效报价"]}
    if last_at > at:
        return {**out, "缺": ["报价时间在未来，不用"]}
    ny = last_at.astimezone(rec.NY)
    out.update({"最新": round(last, 4), "报价时间纽约": ny.isoformat(timespec="minutes"), "时段": session_at(ny)})
    late = too_old(last_at, at)
    if late:
        out["过时"] = late
    us = not re.search(r"=F$|=X$|^\^(?:N225|HSI|GDAXI|STOXX)", symbol)
    future = symbol.endswith("=F")
    trade_day = ny.date() + timedelta(days=1) if future and ny.time() >= time(17) else ny.date()   # the evening belongs to the next session
    ref = previous_session(at)
    if us and ref == ny.date() and session_at(ny) == "盘后":
        base_day = ref                                  # after hours: the move since today's close
    else:
        base_day = max((d for d in closes if d < trade_day), default=None)
        if us and base_day != previous_us_equity_trading_day(ny.date()):
            missing.append(f"缺 {previous_us_equity_trading_day(ny.date())} 的收盘，不算涨跌")
            base_day = None
    if future:
        from scout.premarket import in_roll_window

        if symbol in EQUITY_FUTURES and in_roll_window(trade_day):
            missing.append("股指期货换月窗口：上次收盘可能是旧合约，不给涨跌，用 SPY / QQQ / IWM 盘前价对照")
            base_day = None
        else:
            missing.append("连续合约：换月日的涨跌可能混了两个合约")
    if base_day in closes:
        base = closes[base_day]
        out.update({"上次收盘": round(base, 4), "上次收盘日": str(base_day), "涨跌": last / base - 1})
        days = sorted(d for d in adjusted if d <= base_day)[-(SIGMA_DAYS + 1):]
        rets = [math.log(adjusted[b] / adjusted[a]) for a, b in zip(days, days[1:])]
        if len(rets) >= 40 and statistics.stdev(rets) > 0:
            sigma = statistics.stdev(rets)
            out.update({"日波动σ": sigma, "几个σ": math.log(last / base) / sigma})
        else:
            missing.append("历史不足，不算σ")
    if missing:
        out["缺"] = missing
    return out


def fetch(symbol: str, at: datetime) -> dict:
    import yfinance as yf

    t = yf.Ticker(symbol)
    try:
        daily = t.history(period="6mo", auto_adjust=False, actions=False)
        ok = {i.date(): r for i, r in daily.iterrows() if math.isfinite(float(r["Close"])) and float(r["Close"]) > 0}
        closes = {d: float(r["Close"]) for d, r in ok.items()}
        adjusted = {d: float(r["Adj Close"]) for d, r in ok.items()}
        intra = t.history(period="5d", interval="5m", prepost=True, auto_adjust=False, actions=False)
        intra = intra[intra["Close"].notna()]
        last = float(intra["Close"].iloc[-1]) if len(intra) else None
        when = intra.index[-1].to_pydatetime() if len(intra) else None
        return row(symbol, last, when, closes, adjusted, (t.history_metadata or {}).get("currency"), at)
    except Exception as exc:
        return {"代码": symbol, "缺": [f"取数失败：{type(exc).__name__}"]}


def manual(text: str, at: datetime) -> dict:
    m = re.fullmatch(r"([\w.^=-]+)=(\d+(?:\.\d+)?)@(\d{1,2}:\d{2})", text.strip())
    if not m:
        raise SystemExit("--manual 的格式：SPY=731.20@09:05（纽约时间）")
    try:
        when = datetime.combine(at.astimezone(rec.NY).date(), time.fromisoformat(m[3].zfill(5)), rec.NY)
    except ValueError:
        raise SystemExit(f"--manual 的时间无效：{m[3]}")
    if float(m[2]) <= 0:
        raise SystemExit("--manual 的价格要大于 0")
    if when > at + timedelta(minutes=1):
        raise SystemExit(f"--manual 的时间 {m[3]} 还没到（现在纽约 {at.astimezone(rec.NY):%H:%M}）：填纽约时间")
    out = {"代码": m[1].upper(), "最新": float(m[2]), "报价时间纽约": when.isoformat(timespec="minutes"), "时段": session_at(when),
           "来源": "IBKR，人工读取", "缺": ["是否延迟报价未知，没有机器核对"]}
    late = too_old(when, at)
    return {**out, "过时": late} if late else out


def save(rows: list[dict], at: datetime) -> Path:
    p = rec.JOURNAL / "data" / f"quotes_{at:%Y-%m-%d_%H%M%S_%f}.json"
    p.parent.mkdir(parents=True, exist_ok=True)
    rec.write_atomic(p, json.dumps({"抓取时间纽约": at.isoformat(timespec="seconds"), "说明": "上次收盘未复权；σ 用复权收盘；5 分钟线，时间是该段开始",
                                    "报价": rows}, ensure_ascii=False, indent=1))
    return p


def main(argv: list[str] | None = None) -> int:
    from concurrent.futures import ThreadPoolExecutor

    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument("symbols", nargs="+")
    ap.add_argument("--manual", action="append", default=[])
    a = ap.parse_args(argv)
    at = rec.ny_now()
    with ThreadPoolExecutor(max_workers=6) as ex:
        rows = list(ex.map(lambda s: fetch(s, at), dict.fromkeys(s.upper() for s in a.symbols)))
    rows += [manual(m, at) for m in a.manual]
    path = save(rows, at)
    for r in rows:
        move = f" {r['涨跌']:+.2%}" + (f"（{r['几个σ']:+.1f}σ）" if "几个σ" in r else "") if "涨跌" in r else ""
        print(f"{r['代码']} {r.get('最新', '—')}{move} {r.get('时段', '')} {r.get('报价时间纽约', '')}"
              + (f" 过时 {r['过时']}" if r.get("过时") else "") + (f" 缺：{'；'.join(r['缺'])}" if r.get("缺") else ""))
    print(f"数据：{path}")
    return 0


if __name__ == "__main__":
    sys.exit(main())

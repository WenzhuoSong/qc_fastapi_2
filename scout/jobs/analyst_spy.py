"""The SPY filter and the satellite stops, recomputed outside Scout (plan_claude_analyst_v1, P0.2).

    .venv/bin/python -m scout.jobs.analyst_spy check                                  # after a fresh analyst_due
    .venv/bin/python -m scout.jobs.analyst_spy restore --net-value 15400 --cash 11600 --working 0
    .venv/bin/python -m scout.jobs.analyst_spy sell SPY --working 0

`check` never reads Scout's prices or its filter code. Prices: Yahoo's unadjusted closes (rounded to the cent) and
distributions, from which the total-return series is built here. Second source: the daily NAV State Street publishes
for SPY (its own file, not Yahoo), put through the same rule. The result is compared with Scout's state and bar in the
latest `analyst_due` snapshot; it says 一致 only when they agree, never averages them.

Rule (the user's, unchanged): at the last session of a month the close is compared with the mean of the last ten
month-end closes, itself included; strictly below = risk off, equal or above = normal. Between month ends the line is
the mean of the previous nine, a warning only. Satellites: a close strictly below 80 % of the highest close since the
buy → sell all at the next open. Quantities are checks, not orders: whole shares, and refused while an input is unknown.
"""
from __future__ import annotations

import argparse
import io
import json
import math
import re
import sys
import zipfile
from datetime import date, datetime, time, timedelta
from pathlib import Path
from xml.etree import ElementTree

from scout.jobs import analyst_record as rec
from scout.market_calendar import (is_us_equity_trading_day, next_us_equity_trading_day, previous_us_equity_trading_day,
                                   us_equity_early_close)

MONTHS = 10
KEEP = 0.80
TIE = 1e-9                  # float noise from the dividend factors is not "strictly below"
CLOSE_CALL = 0.0005         # within 0.05 % of the line: read the exchange's official close before acting
NAV_CLOSE = 0.01            # a NAV further than this from the close means a wrong bar or a missing split
SSGA = "https://www.ssga.com/us/en/intermediary/library-content/products/fund-data/etfs/us/"


# ── the rule, written from its definition (no import from scout.market_filter on purpose) ──

def is_month_end(d: date) -> bool:
    return is_us_equity_trading_day(d) and next_us_equity_trading_day(d).month != d.month


def previous_month_end(d: date) -> date:
    return previous_us_equity_trading_day(d.replace(day=1))


def total_return(closes: dict[date, float], dividends: dict[date, float]) -> dict[date, float]:
    """Closes scaled for the distributions that went ex after each date (latest close unchanged)."""
    days, factor, out = sorted(closes), 1.0, {}
    for i in range(len(days) - 1, -1, -1):
        d = days[i]
        out[d] = closes[d] * factor
        paid = dividends.get(d, 0.0)
        if paid and i:
            factor *= 1 - paid / closes[days[i - 1]]
    return out


def month_ends(series: dict[date, float], last: date, n: int) -> list[date] | None:
    """The n latest month-end sessions up to `last`, None when one is missing from the series."""
    end = last if is_month_end(last) else previous_month_end(last)
    out = []
    for _ in range(n):
        if end not in series:
            return None
        out.append(end)
        end = previous_month_end(end)
    return out[::-1]


def below(close: float, line: float) -> bool:
    return close < line * (1 - TIE)


def evaluate(series: dict[date, float], last: date) -> dict:
    """State at the latest decided month end, when it last flipped, and the line for the coming one."""
    ends = month_ends(series, last, MONTHS)
    if not ends:
        return {"known": False, "why": "月末收盘不连续，缺月时不判定"}
    decided = ends[-1]
    mean = sum(series[d] for d in ends) / MONTHS
    off = below(series[decided], mean)
    prev = month_ends(series, previous_month_end(decided), MONTHS)
    was = below(series[prev[-1]], sum(series[d] for d in prev) / MONTHS) if prev else None
    out = {"known": True, "decided_on": str(decided), "close": series[decided], "mean": mean, "off": off,
           "was_off": was, "changed": None if was is None else was != off, "act_on": str(next_us_equity_trading_day(decided))}
    coming = next_us_equity_trading_day(last)
    while not is_month_end(coming):
        coming = next_us_equity_trading_day(coming)
    nine = month_ends(series, previous_month_end(coming), MONTHS - 1)
    if nine:
        line = sum(series[d] for d in nine) / (MONTHS - 1)
        left, d = 0, last
        while d < coming:
            d, left = next_us_equity_trading_day(d), left + 1
        out["next"] = {"month_end": str(coming), "line": line, "latest": series[last], "gap": series[last] / line - 1,
                       "sessions_left": left, "below_now": below(series[last], line)}
    return out


def dividend_gap(dividends: dict[date, float], last: date) -> str | None:
    """SPY goes ex on the third Friday of March, June, September and December (fund prospectus schedule, seen in every
    record of the last year). A date that has passed without a recorded distribution means Yahoo has not caught up."""
    for back in range(0, 12):
        y, m = (last.year, last.month - back) if last.month > back else (last.year - 1, last.month - back + 12)
        if m % 3:
            continue
        first = date(y, m, 1)
        ex = first + timedelta(days=(4 - first.weekday()) % 7 + 14)
        while not is_us_equity_trading_day(ex):
            ex = previous_us_equity_trading_day(ex)
        if ex <= last and not any(abs((d - ex).days) <= 5 for d in dividends):
            return f"{ex} 前后应有的季度分红还没有记录"
    return None


# ── sources ──

def completed(at: datetime | None = None) -> date:
    at = at or rec.ny_now()
    d = at.date()
    close = time(13) if us_equity_early_close(d) else time(16)
    return d if is_us_equity_trading_day(d) and at.time() >= close else previous_us_equity_trading_day(d)


def yahoo(ticker: str, start: date, last: date) -> tuple[dict[date, float], dict[date, float]]:
    import yfinance as yf

    df = yf.Ticker(ticker).history(start=start.isoformat(), end=(last + timedelta(days=1)).isoformat(),
                                   auto_adjust=False, actions=True)
    closes = {i.date(): round(float(r["Close"]), 2) for i, r in df.iterrows()
              if math.isfinite(float(r["Close"])) and float(r["Close"]) > 0}
    divs = {i.date(): float(r["Dividends"]) for i, r in df.iterrows() if float(r["Dividends"] or 0) > 0}
    return closes, divs


def sheet(data: bytes) -> list[list[str]]:
    """The first worksheet of an .xlsx as text rows (standard library only)."""
    ns = "{http://schemas.openxmlformats.org/spreadsheetml/2006/main}"
    z = zipfile.ZipFile(io.BytesIO(data))
    if sum(i.file_size for i in z.infolist()) > 50_000_000:
        raise ValueError("文件过大")
    shared = []
    if "xl/sharedStrings.xml" in z.namelist():
        shared = ["".join(t.text or "" for t in s.iter(f"{ns}t")) for s in ElementTree.fromstring(z.read("xl/sharedStrings.xml"))]
    rows = []
    for row in ElementTree.fromstring(z.read("xl/worksheets/sheet1.xml")).iter(f"{ns}row"):
        cells = []
        for c in row:
            v = c.find(f"{ns}v")
            text = v.text if v is not None else "".join(c.itertext())
            cells.append(shared[int(text)] if c.get("t") == "s" else (text or ""))
        rows.append(cells)
    return rows


def download(name: str) -> bytes:
    import httpx

    r = httpx.get(SSGA + name, timeout=40, follow_redirects=True, headers={"User-Agent": "scout-analyst research"})
    r.raise_for_status()
    return r.content


def parse_nav(rows: list[list[str]]) -> dict[date, float]:
    out = {}
    for r in rows:
        if len(r) >= 2 and re.fullmatch(r"\d{2}-[A-Z][a-z]{2}-\d{4}", r[0]):
            try:
                out[datetime.strptime(r[0], "%d-%b-%Y").date()] = float(r[1])
            except ValueError:
                continue
    return out


# ── the comparison ──

def compare(mine: dict, nav: dict | None, scout: dict, last: date) -> dict:
    """一致 / 不一致 / 待核 and every reason."""
    why, bad = [], False
    if not mine["known"]:
        return {"verdict": "待核", "why": [mine["why"]]}
    mf = scout.get("filter")
    if not mf:
        why.append("Scout 的过滤状态读不到")
    elif str(mf["month_end"]) != mine["decided_on"]:
        why.append(f"判定月份不同：Scout {mf['month_end']}，独立复算 {mine['decided_on']}")
    elif bool(mf["off"]) != mine["off"]:
        bad = True
        why.append(f"状态相反：Scout {'避险' if mf['off'] else '正常'}，独立复算 {'避险' if mine['off'] else '正常'}")
    line, theirs = (mine.get("next") or {}).get("line"), scout.get("bar_next_month_end")
    # Scout's bar is for the month of the day it was read; on a decided month end the two name different months
    if line and theirs and mine["next"]["month_end"][:7] == str(scout.get("made", ""))[:7] and abs(line - theirs) > 0.02:
        why.append(f"过滤线相差 {line - theirs:+.2f}：Scout {theirs:.4f}，独立复算 {line:.4f}（复权或分红口径未对齐）")
    if nav is None:
        why.append("发行方净值没有取到，只有一个价格来源")
    elif not nav["known"]:
        why.append("发行方净值月末不完整")
    elif nav["decided_on"] != mine["decided_on"]:
        why.append(f"发行方净值还没更新到 {mine['decided_on']}")
    elif nav["off"] != mine["off"]:
        bad = True
        why.append("按发行方净值判定的状态相反")
    if abs(mine["close"] / mine["mean"] - 1) < CLOSE_CALL:
        why.append("收盘离均值不到 0.05%：先看交易所官方收盘价，再决定")
    if last < date.fromisoformat(mine["decided_on"]):
        why.append("最新收盘早于判定日")
    return {"verdict": "不一致" if bad else "待核" if why else "一致", "why": why}


def satellite(h: dict, closes: dict[date, float], dividends: dict[date, float]) -> dict:
    """The 20 % trailing stop from unadjusted closes and, where a dividend fell in the holding period, from
    total-return closes (what Scout's refreshed bars show)."""
    opened = date.fromisoformat(h["opened_on"])

    def walk(series):
        top = hit = None
        for d in sorted(x for x in series if x >= opened):
            top = series[d] if top is None else max(top, series[d])
            if hit is None and below(series[d], round(KEEP * top, 2)):
                hit = str(d)
        return {"top": top, "stop": round(KEEP * top, 2) if top else round(KEEP * h["entry"], 2), "hit": hit}

    raw, adj = walk(closes), walk(total_return(closes, dividends))
    last = max(closes)
    out = {"ticker": h["ticker"], "remaining": h["remaining"], "last_date": str(last), "close": closes[last],
           "entry": h["entry"], "raw": raw, "adjusted": adj, "scout_stop": h.get("stop"), "scout_hit": h.get("stop_hit"),
           "distance": raw["stop"] / closes[last] - 1, "pnl_pct": closes[last] / h["entry"] - 1}
    why = []
    if bool(raw["hit"]) != bool(h.get("stop_hit")):
        why.append(f"触发状态不同：Scout {h.get('stop_hit') or '未触发'}，未复权复算 {raw['hit'] or '未触发'}")
    if bool(raw["hit"]) != bool(adj["hit"]):
        why.append("复权与未复权的触发结论不同，先核对分红口径")
    if h.get("stop") and min(abs(h["stop"] - raw["stop"]), abs(h["stop"] - adj["stop"])) > 0.02:
        why.append(f"止损价不同：Scout {h['stop']:.2f}，复算 {raw['stop']:.2f}（未复权）/ {adj['stop']:.2f}（复权）")
    return {**out, "verdict": "待核" if why else "一致", "why": why}


# ── quantities ──

def restore(mine: dict, snap: dict, *, net_value, cash, working, price, cash_net_of_orders=None) -> dict:
    """Whole SPY shares missing under the user's split, bounded by cash. Refuses while an input is unknown."""
    if not mine.get("known") or not snap.get("filter"):
        return {"shares": None, "why": "过滤状态未知，不给买回数量"}
    if mine["off"] or snap["filter"]["off"]:
        return {"shares": None, "why": "过滤处于避险或两边不一致，不买回"}
    if any(x is None for x in (net_value, cash, working)):
        return {"shares": None, "why": "缺账户净值、可用美元现金或未结买单，只能确认方向"}
    if not all(math.isfinite(x) and x >= 0 for x in (net_value, cash, working)) or not price or price <= 0:
        return {"shares": None, "why": "输入不是有效数字或没有有效报价"}
    if working and cash_net_of_orders is None:
        return {"shares": None, "why": "有未结买单，但不知道可用现金是否已扣除它"}
    core = sum(h["remaining"] for h in snap["holdings"] if h["core"])
    since = snap["filter"].get("since")
    fresh = since and rec.ny_now().date() <= next_us_equity_trading_day(date.fromisoformat(str(since))) + timedelta(days=7)
    if core and not fresh:
        return {"shares": None, "why": "过滤一直正常且已有核心仓：仓位漂移不触发追买"}
    cap = snap["settings"].get("satellite_max_pct")
    if cap is None:
        return {"shares": None, "why": "Scout 没有卫星上限设置，核心目标未知"}
    target = net_value - max(net_value * cap, snap["settings"].get("satellite_used") or 0)
    gap = max(0.0, target - core * price)
    free = cash if cash_net_of_orders or not working else max(0.0, cash - working * price)
    by_gap, by_cash = math.floor(gap / price) - working, math.floor(free / price)
    n = max(0, min(by_gap, by_cash))
    return {"shares": int(n), "target_usd": target, "gap_usd": gap, "by_gap": by_gap, "by_cash": by_cash, "price": price,
            "limit": "现金" if by_cash < by_gap else "目标缺口", "why": "核对估算，按参考价取整股；开盘价会不同"}


def sell(snap: dict, ticker: str, working: float) -> dict:
    """Shares still to be ordered, only when Scout lists a due sale of the ticker."""
    due = [d for d in snap["due"] if d["key"].startswith("sell:") and d["ticker"] == ticker.upper()]
    held = sum(h["remaining"] for h in snap["holdings"] if h["ticker"] == ticker.upper())
    if not due:
        return {"shares": None, "why": "规则现在不要求卖出"}
    n = sum(d["remaining"] for d in due)
    if working > n:
        return {"shares": 0, "why": f"在途卖单 {working:g} 股超过应卖的 {n:g} 股：核对是否重复下单"}
    return {"shares": n - working, "why": f"应卖 {n:g} 股，在途 {working:g} 股；Scout 记录持有 {held:g} 股，以券商为准"}


# ── output ──

def render(r: dict) -> list[str]:
    m, out = r["mine"], []
    if m["known"]:
        out.append(f"SPY 过滤（独立复算）：{'避险' if m['off'] else '正常'}；{m['decided_on']} 收盘 {m['close']:.4f}，"
                   f"十个月均值 {m['mean']:.4f}" + ("；本次状态改变，" + m["act_on"] + " 开盘执行" if m["changed"] else ""))
        n = m.get("next")
        if n:
            out.append(f"{n['month_end']} 收盘要守的线 {n['line']:.4f}，最新 {n['latest']:.2f}，偏离 {n['gap']:+.2%}，还剩 "
                       f"{n['sessions_left']} 个交易日（只是预警，{n['month_end']} 收盘才判定）")
    out.append(f"和 Scout 对照：{r['compare']['verdict']}" + (f"（{'；'.join(r['compare']['why'])}）" if r["compare"]["why"] else ""))
    for s in r["satellites"]:
        if s.get("error"):
            out.append(f"{s['ticker']}：{s['error']}")
            continue
        out.append(f"{s['ticker']} 收盘 {s['close']:.2f}，止损 {s['raw']['stop']:.2f}（最高收盘 {s['raw']['top'] or 0:.2f} 的 80%），"
                   f"距离 {s['distance']:+.1%}，{'已触发 ' + s['raw']['hit'] if s['raw']['hit'] else '未触发'}；{s['verdict']}"
                   + (f"（{'；'.join(s['why'])}）" if s["why"] else ""))
    return out


def check(snap: dict, at: datetime | None = None) -> dict:
    last = completed(at)
    closes, divs = yahoo("SPY", last - timedelta(days=420), last)
    gap = dividend_gap(divs, last)
    if last not in closes:
        mine = {"known": False, "why": f"Yahoo 还没有 {last} 的收盘"}
    else:
        mine = evaluate(total_return(closes, divs), last)
    nav = nav_error = None
    try:
        navs = {d: v for d, v in parse_nav(sheet(download("navhist-us-en-spy.xlsx"))).items() if d >= min(closes)}
        both = [d for d in navs if d in closes]
        far = [str(d) for d in both if abs(navs[d] / closes[d] - 1) > NAV_CLOSE]
        nav = evaluate(total_return(navs, {d: v for d, v in divs.items() if d in navs}), max(both)) if both else None
    except Exception as exc:
        far, nav_error = [], f"{type(exc).__name__}"
    cmp = compare(mine, nav, snap, last)
    if gap:
        cmp = {"verdict": "待核", "why": [*cmp["why"], gap + "，复权序列还不能定稿"]}
    recent_far = [d for d in far if d >= str(last - timedelta(days=320))]
    if recent_far:
        cmp["why"].append(f"净值与收盘相差超过 1% 的日子：{'、'.join(recent_far[-5:])}")
    sats = []
    for h in snap["holdings"]:
        if h["core"]:
            continue
        try:
            c, dv = yahoo(h["ticker"], date.fromisoformat(h["opened_on"]) - timedelta(days=7), last)
            if last not in c:
                raise ValueError(f"没有 {last} 的收盘")
            sats.append(satellite(h, c, dv))
        except Exception as exc:
            sats.append({"ticker": h["ticker"], "error": f"待核：行情没有取到（{exc}）"})
    ends = month_ends(closes, last, MONTHS) or []
    tr = total_return(closes, divs)
    return {"made": rec.ny_now().isoformat(timespec="seconds"), "session": str(last), "mine": mine, "nav": nav,
            "nav_error": nav_error, "compare": cmp, "satellites": sats, "scout": {k: snap.get(k) for k in ("made", "filter", "bar_next_month_end")},
            "month_ends": [{"date": str(d), "close": closes[d], "total_return": tr[d]} for d in ends],
            "dividends": {str(d): v for d, v in divs.items()},
            "sources": ["Yahoo 未复权收盘与分红（yfinance）", SSGA + "navhist-us-en-spy.xlsx"]}


def main(argv: list[str] | None = None) -> int:
    from scout.jobs import analyst_due

    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    sub = ap.add_subparsers(dest="cmd", required=True)
    sub.add_parser("check")
    b = sub.add_parser("restore")
    b.add_argument("--net-value", type=float)
    b.add_argument("--cash", type=float, help="USD available")
    b.add_argument("--working", type=float, help="shares in working SPY buy orders (0 = none, checked)")
    b.add_argument("--cash-net-of-orders", choices=["yes", "no"])
    s = sub.add_parser("sell")
    s.add_argument("ticker")
    s.add_argument("--working", type=float, required=True)
    a = ap.parse_args(argv)
    got = analyst_due.latest()
    if not got:
        raise SystemExit("先跑 analyst_due（没有 Scout 快照）")
    path, snap = got
    if snap["session"] != str(completed()):
        raise SystemExit(f"最新的 Scout 快照停在 {snap['session']}，应为 {completed()}：先重跑 analyst_due")
    if a.cmd == "sell":
        print(json.dumps(sell(snap, a.ticker, a.working), ensure_ascii=False))
        return 0
    r = check(snap)
    if a.cmd == "restore":
        q = restore(r["mine"], snap, net_value=a.net_value, cash=a.cash, working=a.working,
                    price=(r["mine"].get("next") or {}).get("latest"),
                    cash_net_of_orders=None if a.cash_net_of_orders is None else a.cash_net_of_orders == "yes")
        if r["compare"]["verdict"] == "不一致":
            q = {"shares": None, "why": "独立复算与 Scout 不一致，先核对再给数量"}
        r["restore"] = q
        print(json.dumps(q, ensure_ascii=False))
    out = rec.JOURNAL / "data" / f"spy_{rec.ny_now():%Y-%m-%d_%H%M%S_%f}.json"
    rec.write_atomic(out, json.dumps(r, ensure_ascii=False, default=str, indent=1))
    print("\n".join(render(r)))
    print(f"数据：{out}（对照 {path}）")
    return 0 if r["compare"]["verdict"] == "一致" and all(x.get("verdict") == "一致" for x in r["satellites"]) else 2


if __name__ == "__main__":
    sys.exit(main())

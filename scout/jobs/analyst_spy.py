"""The SPY filter and the satellite stops, recomputed outside Scout (plan_claude_analyst_v1, P0.2).

    .venv/bin/python -m scout.jobs.analyst_spy check                                  # after a fresh analyst_due
    .venv/bin/python -m scout.jobs.analyst_spy restore --net-value 15400 --cash 11600 --working 0
    .venv/bin/python -m scout.jobs.analyst_spy sell SPY                               # after analyst_due note

`check` never reads Scout's prices or its filter code. Prices: Yahoo's unadjusted closes (rounded to the cent) and
distributions, from which the total-return series is built here. Second source: the daily NAV State Street publishes
for SPY (its own file, not Yahoo), put through the same rule. The result is compared with Scout's state and bar in the
latest `analyst_due` snapshot; it says 一致 only when they agree, never averages them.

Rule (the user's, unchanged): at the last session of a month the close is compared with the mean of the last ten
month-end closes, itself included; strictly below = risk off, equal or above = normal. Between month ends the line is
the mean of the previous nine, a warning only. Satellites: a close strictly below 80 % of the highest close since the
buy → sell all at the next open. Quantities are checks, not orders: they start from the due ledger's fills and working
orders (`analyst_due note`, same day), and are refused while a condition or an input is missing.
"""
from __future__ import annotations

import argparse
import asyncio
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
SECOND_CLOSE = "https://stockanalysis.com/etf/spy/history/"     # prints ticker, close and its date in plain text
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
    if mf and "since" in mf and mine.get("changed") is not None and (str(mf["since"]) == mine["decided_on"]) != mine["changed"]:
        why.append(f"切换日对不上：Scout 记录最近一次切换在 {mf['since']}，独立复算 {mine['decided_on']} "
                   f"{'发生了' if mine['changed'] else '没有发生'}切换")
    line, theirs = (mine.get("next") or {}).get("line"), scout.get("bar_next_month_end")
    # Scout's bar is for the month of the day it was read; on a decided month end the two name different months
    if line and theirs and mine["next"]["month_end"][:7] == str(scout.get("made", ""))[:7] and abs(line - theirs) > 0.02:
        why.append(f"过滤线相差 {line - theirs:+.2f}：Scout {theirs:.4f}，独立复算 {line:.4f}（复权或分红口径未对齐）")
    if nav is None:
        why.append("发行方净值没有取到，只有一个价格来源")
    elif not nav["known"]:
        why.append("发行方净值月末不完整")
    elif nav["decided_on"] != mine["decided_on"]:
        why.append(f"发行方净值还没更新到 {mine['decided_on']}（通常晚一个交易日），也没有核对到第二个来源的收盘价")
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
    last, d, gaps = max(closes), opened, []
    while d <= last:
        if is_us_equity_trading_day(d) and d not in closes:
            gaps.append(str(d))
        d += timedelta(days=1)
    out = {"ticker": h["ticker"], "remaining": h["remaining"], "last_date": str(last), "close": closes[last],
           "entry": h["entry"], "raw": raw, "adjusted": adj, "scout_stop": h.get("stop"), "scout_hit": h.get("stop_hit"),
           "distance": raw["stop"] / closes[last] - 1, "pnl_pct": closes[last] / h["entry"] - 1}
    why = []
    if gaps:
        why.append(f"缺 {'、'.join(gaps[:5])} 的收盘，首次触发日不能确定")
    if raw["hit"] and h.get("stop_hit") and raw["hit"] != str(h["stop_hit"]):
        why.append(f"首次触发日不同：Scout {h['stop_hit']}，未复权复算 {raw['hit']}（执行日随之不同）")
    elif bool(raw["hit"]) != bool(h.get("stop_hit")):
        why.append(f"触发状态不同：Scout {h.get('stop_hit') or '未触发'}，未复权复算 {raw['hit'] or '未触发'}")
    if raw["hit"] != adj["hit"]:
        why.append("复权与未复权的触发结论不同，先核对分红口径")
    if h.get("stop") and min(abs(h["stop"] - raw["stop"]), abs(h["stop"] - adj["stop"])) > 0.02:
        why.append(f"止损价不同：Scout {h['stop']:.2f}，复算 {raw['stop']:.2f}（未复权）/ {adj['stop']:.2f}（复权）")
    return {**out, "verdict": "待核" if why else "一致", "why": why}


# ── quantities ──

def switched(m: dict | None, off: bool) -> str | None:
    """Why this evaluation does not show the filter turning into `off` at its month end; None when it does."""
    if not m or not m.get("known") or m.get("was_off") is None:
        return "前月或当月状态未知"
    if m["off"] == off and m["was_off"] != off:
        return None
    return f"{m['decided_on']} 前月{'避险' if m['was_off'] else '正常'}、当月{'避险' if m['off'] else '正常'}，不是{'转避险' if off else '恢复'}"


def event(r: dict, day: str, off: bool) -> str | None:
    """Why the switch the item stands on is not confirmed by both series, or None. The same state today does not show that
    anything happened (fourth audit 2026-12-22). An item left over from an earlier month is judged on its own month end."""
    if (r["mine"] or {}).get("decided_on") == day:
        m, n = r["mine"], r["nav"]
    else:
        try:
            d = date.fromisoformat(day)
            closes, divs = yahoo("SPY", d - timedelta(days=420), d)
            navs = {k: v for k, v in parse_nav(sheet(download("navhist-us-en-spy.xlsx"))).items() if min(closes) <= k <= d}
            if not is_month_end(d) or d not in closes or d not in navs:
                return f"{day} 不是月末或缺收盘、净值"
            m = evaluate(total_return(closes, divs), d)
            n = evaluate(total_return(navs, {k: v for k, v in divs.items() if k in navs}), d)
        except Exception as exc:
            return f"{day} 的行情没有取到（{type(exc).__name__}）"
    for label, x in (("收盘序列", m), ("发行方净值", n)):
        why = switched(x, off)
        if why:
            return f"{label}：{why}"
    return None


def restore(mine: dict, snap: dict, *, net_value, cash, working, price, verdict, item, cash_net_of_orders=None,
            at: datetime | None = None, retarget: bool = False, items: list[dict] | None = None) -> dict:
    """Whole SPY shares still to buy after a filter recovery, bounded by cash. Eligibility first (an open restore item,
    both computations agreeing, known orders), the number last; None whenever one of them is missing. Once shares are bought
    or working, the target fixed at the first check stays (a moving price must not turn into buying the drift)."""
    from scout.jobs.analyst_due import decide

    if not item:
        return {"shares": None, "why": "没有未结的过滤恢复事项：仓位漂移或一直正常都不触发买回"}
    d = decide(item, items or [item], at)
    if d["kind"] in ("ended", "record", "hold"):
        tail = "；用户确认是没做完的买回后，用 analyst_due confirm-restore 记录" if d["kind"] == "record" else ""
        return {"shares": None, "why": d["why"] + tail}
    if not mine.get("known") or not snap.get("filter"):
        return {"shares": None, "why": "过滤状态未知，不给买回数量"}
    if mine["off"] or snap["filter"]["off"]:
        return {"shares": None, "why": "过滤处于避险或两边不一致，不买回"}
    if verdict != "一致":
        return {"shares": None, "why": f"独立复算结果为{verdict}：保留提醒，核清前不给数量"}
    if any(x is None for x in (net_value, cash, working)):
        return {"shares": None, "why": "缺账户净值、可用美元现金或未结买单，只能确认方向"}
    if not all(math.isfinite(x) and x >= 0 for x in (net_value, cash, working)) or not price or price <= 0:
        return {"shares": None, "why": "输入不是有效数字或没有有效报价"}
    if net_value <= 0:                                # zero cash is possible, a zero account is a figure not read
        return {"shares": None, "why": "账户净值须大于零：先核对券商页面，目标不改"}
    if working and cash_net_of_orders is None:
        return {"shares": None, "why": "有未结买单，但不知道可用现金是否已扣除它"}
    if item["key"] != f"restore:{snap['filter'].get('since')}":
        return {"shares": None, "why": f"事项 {item['key']} 与 Scout 的恢复日 {snap['filter'].get('since')} 不符"}
    o, how = item.get("order"), f"先用 analyst_due note --key {item['key']} 记下券商显示的累计成交和挂单"
    if d["kind"] != "ok":
        return {"shares": None, "why": f"{d['why']}（{how}）" if d["kind"] == "orders" else d["why"]}
    if abs(working - o["working"]) > 1e-9:
        return {"shares": None, "why": f"挂单数 {working:g} 与台账的 {o['working']:g} 不同：{how}"}
    others = [h for h in snap["holdings"] if h["core"] and h["ticker"] != "SPY"]
    if others:
        return {"shares": None, "why": "核心仓里有 SPY 以外的 ETF：按市值人工核对，不给数量"}
    core = sum(h["remaining"] for h in snap["holdings"] if h["core"])
    if core > o["filled"] + 1e-9:
        return {"shares": None, "why": f"Scout 已有核心 {core:g} 股，多于台账的累计成交 {o['filled']:g} 股：先更新记录"}
    core = o["filled"]                                # broker fills count whether or not Scout has them yet
    cap = snap["settings"].get("satellite_max_pct")
    if cap is None:
        return {"shares": None, "why": "Scout 没有卫星上限设置，核心目标未知"}
    target = net_value - max(net_value * cap, snap["settings"].get("satellite_used") or 0)
    t = item.get("target")
    want, fixed = target / price, bool(t and (core or working) and not retarget)
    if fixed:
        if abs(net_value / t["net_value"] - 1) * t["shares"] >= 1:
            return {"shares": None, "why": f"净值 {net_value:,.0f} 与核定目标时的 {t['net_value']:,.0f} 相差超过 1 股："
                                           "核对哪个对，要改目标就加 --retarget"}
        want, net_value = t["shares"], t["net_value"]
    gap = max(0.0, (want - core) * price)
    free = cash if cash_net_of_orders or not working else max(0.0, cash - working * price)
    by_gap, by_cash = math.floor(want - core - working + 1e-9), math.floor(free / price)
    n = max(0, min(by_gap, by_cash))
    setting = snap["settings"].get("account_size")
    note = "" if setting and abs(net_value / setting - 1) * want < 1 else f"；Scout 设置的账户规模 {setting or '缺'} 与券商净值 {net_value:,.0f} 不同，以净值为准"
    over = core + working - want
    if over >= 1 - 1e-9:
        note = f"。注意：现有挂单全部成交后为 {core + working:g} 股，比目标多 {over:g} 股，先在券商核对并处理多出的挂单" + note
    return {"shares": int(n), "after_working": core + working, "over_target": round(over, 4) if over >= 1 - 1e-9 else 0, "target_shares": want, "net_value": net_value, "target_usd": want * price, "gap_usd": gap, "by_gap": by_gap, "by_cash": by_cash, "price": price,
            "limit": "现金" if by_cash < by_gap else "目标缺口", "why": "核对估算，按参考价取整股；开盘价会不同" + note}


def sell(snap: dict, ticker: str, items: list[dict], working: float | None = None, at: datetime | None = None) -> dict:
    """Shares still to be ordered: the same judgement as the reminder (analyst_due.decide), summed over the lots due."""
    from scout.jobs.analyst_due import decide, uncovered

    ticker, at = ticker.upper(), at or rec.ny_now()
    due = [d for d in snap["due"] if d["key"].startswith("sell:") and d["ticker"] == ticker]
    if not due:
        return {"shares": None, "why": "规则现在不要求卖出"}
    if any(h["core"] for h in snap["holdings"] if h["ticker"] == ticker) and not (snap["filter"] or {}).get("off"):
        return {"shares": None, "why": "大盘过滤状态未知或不是避险：保留提醒，核清前不给新增数量"}
    by_key = {x["key"]: x for x in items}
    if working is not None and len(due) > 1:
        return {"shares": None, "why": "这只股票有多笔应卖：逐笔用 analyst_due note 记录，不要传一个合计挂单数"}
    left = filled = queued = 0.0
    for row in due:
        it = by_key.get(row["key"])
        if not it or it.get("remaining") != row["remaining"]:
            return {"shares": None, "why": f"台账与快照不一致（{row['key']}）：重跑 analyst_due"}
        d, u, o = decide(it, items, at), uncovered(it), it.get("order")
        if d["kind"] != "ok":
            return {"shares": None, "why": d["why"]}
        if working is not None and not abs(working - o["working"]) <= 1e-9:
            return {"shares": None, "why": f"挂单数 {working:g} 与台账的 {o['working']:g} 不同：先用 analyst_due note --key {row['key']} 更新"}
        left, filled, queued = left + d["left"], filled + u["unrecorded"], queued + u["working"]
    n = sum(d["remaining"] for d in due)
    return {"shares": left, "why": f"Scout 余仓 {n:g} 股，减去未入账成交 {filled:g} 股、挂单 {queued:g} 股；以券商为准"}


def confirmed(snap: dict, ticker: str, last: date, **second) -> dict[str, str | None]:
    """Per due sale why its trigger is not confirmed outside Scout, None when it is. A stock's stop stands on its own
    prices; a missing SPY source never holds it up."""
    ticker, out, core = ticker.upper(), {}, None
    held = {str(h["id"]): h for h in snap["holdings"]}
    for d in snap["due"]:
        if not d["key"].startswith("sell:") or d["ticker"] != ticker:
            continue
        h, why = held.get(str(d["trade_id"])), None
        if not h:
            why = "快照里没有这笔持仓"
        elif h["core"]:
            since = str((snap["filter"] or {}).get("since"))
            if d["trigger"] != since:
                why = f"待办的触发日与过滤转避险日 {since} 不同"
            else:
                try:
                    core = core or check({**snap, "holdings": []}, **second)
                except Exception as exc:
                    why = f"行情没有取到（{type(exc).__name__}）"
                else:
                    c = core["compare"]
                    why = event(core, d["trigger"], True) if c["verdict"] == "一致" else f"独立复算{c['verdict']}：{'；'.join(c['why'])}"
        else:
            s = recheck(h, last)
            if s.get("error") or s["verdict"] != "一致":
                why = s.get("error") or f"独立复算待核：{'；'.join(s['why'])}"
            elif s["raw"]["hit"] != d["trigger"]:
                why = f"待办的触发日 {d['trigger']}，复算 {s['raw']['hit'] or '没有触发'}"
        out[d["key"]] = why
    return out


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
    if r.get("confirmed_close"):
        out.append(f"发行方净值还没有 {r['confirmed_close']['day']}：用 {r['confirmed_close']['source']} 上的收盘 {r['confirmed_close']['price']:.2f} 作第二来源")
    for s in r["satellites"]:
        if s.get("error"):
            out.append(f"{s['ticker']}：{s['error']}")
            continue
        out.append(f"{s['ticker']} 收盘 {s['close']:.2f}，止损 {s['raw']['stop']:.2f}（最高收盘 {s['raw']['top'] or 0:.2f} 的 80%），"
                   f"距离 {s['distance']:+.1%}，{'已触发 ' + s['raw']['hit'] if s['raw']['hit'] else '未触发'}；{s['verdict']}"
                   + (f"（{'；'.join(s['why'])}）" if s["why"] else ""))
    return out


def with_close(navs: dict[date, float], closes: dict[date, float], last: date, close: float | None) -> dict[date, float]:
    """State Street posts a day's NAV a session later (seen 2026-12-21), so on the decision evening its series lacks the
    deciding day. A close of the latest session read on another publisher's page stands in for that one day; it must be
    the same price as Yahoo's, or it is a conflict to settle, not a second source."""
    if close is None or last in navs:
        return navs
    if not math.isfinite(close) or last not in closes or abs(close / closes[last] - 1) > 0.0002:
        raise SystemExit(f"查证的收盘 {close} 与 Yahoo {last} 的 {closes.get(last)} 不同：先查清是哪一天、哪个口径")
    if last != next_us_equity_trading_day(max(navs)):
        raise SystemExit(f"净值停在 {max(navs)}，缺的不只是 {last} 一天：不能用一个收盘价补")
    return {**navs, last: close}


def page_close(page: str | None, day: date) -> float | None:
    """The regular close of `day` in SPY's own quote header: "NYSEARCA: SPY … price change (%) At close: Dec 21, 2026"."""
    m = re.search(rf"NYSEARCA: SPY\b.{{0,120}}?([\d,]+\.\d{{2}})\s*[-+−]?[\d.,]+\s*\([-+−]?[\d.]+%\)\s*At close:\s*{day:%b} {day.day}, {day.year}\b",
                  re.sub(r"\s+", " ", page or ""))
    return float(m[1].replace(",", "")) if m else None


DATES = r"\b(?:[A-Z][a-z]{2,8}\.? \d{1,2}, \d{4}|\d{4}-\d{2}-\d{2}|\d{1,2}/\d{1,2}/\d{4})\b"
OTHER_FIELD = r"(?i)\b(high|low|open(ed|ing)?|intraday|after[- ]?hours|pre[- ]?market|extended|previous|prior|prev|nav|bid|ask|average|volume|futures?|52[- ]week)\b|盘前|盘后|最高|最低|开盘|前收|净值"
CLOSE_FIELD = r"(?i)\b(at close|closed|close|closing price)\b|收盘"
NOT_TICKERS = {"SPY", "ETF", "USD", "US", "NYSE", "ARCA", "NYSEARCA", "SPDR", "EST", "EDT", "ET", "PM", "S", "P", "TRUST", "AT", "CLOSE"}


def quoted_close(page: str | None, quote: str, close: float, day: date) -> bool:
    """A price read by hand counts only when one passage of the page carries all of it: SPY and no other ticker, that day and
    no other, the regular close and no other field, and the price. That the words are on the page is a separate check."""
    from scout.jobs.analyst_source import status_of

    days = {f"{day:%b} {day.day}, {day.year}", f"{day:%B} {day.day}, {day.year}", str(day), f"{day:%m/%d/%Y}", f"{day.month}/{day.day}/{day.year}"}
    dates = {x.replace(".", "") for x in re.findall(DATES, quote)}
    tickers = set(re.findall(r"\b[A-Z]{1,5}\b|\bNYSEARCA\b", quote))
    return bool(page and status_of(quote, page) == ("verified", "exact")
                and "SPY" in tickers and tickers <= NOT_TICKERS and dates and dates <= days
                and re.search(CLOSE_FIELD, quote) and not re.search(OTHER_FIELD, quote)
                and re.findall(r"(?<![\d.,+−-])\d[\d,]*\.\d{2}(?![\d%])", quote) == [f"{close:,.2f}"])


def second_close(day: date, close: float | None, source: str | None, quote: str | None) -> dict | None:
    from scout.jobs.analyst_source import fetch

    if close is None:
        price = page_close(asyncio.run(fetch(SECOND_CLOSE)), day)
        return {"price": price, "source": SECOND_CLOSE, "day": str(day)} if price else None
    if not re.match(r"https?://[\w-]+(\.[\w-]+)+/", source or "") or re.match(r"https?://([\w.-]+\.)?yahoo\.", source or "") or not quote:
        raise SystemExit("--close 要带 --source（Yahoo 以外的网址）和 --quote（页面同一段原文，含 SPY、当天日期、收盘字样和价格）")
    if not quoted_close(asyncio.run(fetch(source)), quote, close, day):
        raise SystemExit(f"在 {source} 上没有核对到 {day} 收盘 {close:.2f} 的原文（同一段里要有 SPY、这一天、常规收盘和价格，不能是最高价、盘后价或别的代码）：不作为第二来源")
    return {"price": close, "source": source, "day": str(day), "quote": quote}


def recheck(h: dict, last: date) -> dict:
    try:
        c, dv = yahoo(h["ticker"], date.fromisoformat(h["opened_on"]) - timedelta(days=7), last)
        if last not in c:
            raise ValueError(f"没有 {last} 的收盘")
        return satellite(h, c, dv)
    except Exception as exc:
        return {"ticker": h["ticker"], "error": f"待核：行情没有取到（{exc}）"}


def check(snap: dict, at: datetime | None = None, close: float | None = None, source: str | None = None, quote: str | None = None) -> dict:
    last = completed(at)
    closes, divs = yahoo("SPY", last - timedelta(days=420), last)
    gap = dividend_gap(divs, last)
    if last not in closes:
        mine = {"known": False, "why": f"Yahoo 还没有 {last} 的收盘"}
    else:
        mine = evaluate(total_return(closes, divs), last)
    nav = nav_error = second = clash = None
    try:
        navs = {d: v for d, v in parse_nav(sheet(download("navhist-us-en-spy.xlsx"))).items() if d >= min(closes)}
        if last not in navs and last in closes:       # with the NAV there, an extra price is neither needed nor recorded
            second = second_close(last, close, source, quote)
            try:
                navs = with_close(navs, closes, last, second and second["price"])
            except SystemExit as exc:                 # read by the tool: a conflict to report, not a reason to stop
                if close is not None:
                    raise
                second, clash = None, str(exc)
        both = [d for d in navs if d in closes]
        far = [str(d) for d in both if abs(navs[d] / closes[d] - 1) > NAV_CLOSE]
        nav = evaluate(total_return(navs, {d: v for d, v in divs.items() if d in navs}), max(both)) if both else None
    except Exception as exc:
        far, nav_error, second = [], f"{type(exc).__name__}", None
    cmp = compare(mine, nav, snap, last)
    if clash:
        cmp = {**cmp, "why": [*cmp["why"], clash], "verdict": "待核" if cmp["verdict"] == "一致" else cmp["verdict"]}
    if gap:
        cmp = {"verdict": "待核", "why": [*cmp["why"], gap + "，复权序列还不能定稿"]}
    recent_far = [d for d in far if d >= str(last - timedelta(days=320))]
    if recent_far:
        cmp["why"].append(f"净值与收盘相差超过 1% 的日子：{'、'.join(recent_far[-5:])}")
        cmp["verdict"] = "待核" if cmp["verdict"] == "一致" else cmp["verdict"]
    sats = []
    for h in snap["holdings"]:
        if not h["core"]:
            sats.append(recheck(h, last))
    ends = month_ends(closes, last, MONTHS) or []
    tr = total_return(closes, divs)
    return {"made": rec.ny_now().isoformat(timespec="seconds"), "session": str(last), "mine": mine, "nav": nav,
            "nav_error": nav_error, "confirmed_close": second, "compare": cmp, "satellites": sats, "scout": {k: snap.get(k) for k in ("made", "filter", "bar_next_month_end")},
            "month_ends": [{"date": str(d), "close": closes[d], "total_return": tr[d]} for d in ends],
            "dividends": {str(d): v for d, v in divs.items()},
            "sources": ["Yahoo 未复权收盘与分红（yfinance）", SSGA + "navhist-us-en-spy.xlsx", *([second["source"]] if second else [])],
            "limits": "净值不是市场收盘价，只用来查异常；两条序列共用 Yahoo 的分红，分红错了两边会一起错"}


def main(argv: list[str] | None = None) -> int:
    from scout.jobs import analyst_due

    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    sub = ap.add_subparsers(dest="cmd", required=True)
    k = sub.add_parser("check")
    b = sub.add_parser("restore")
    b.add_argument("--net-value", type=float)
    b.add_argument("--cash", type=float, help="USD available")
    b.add_argument("--working", type=float, help="shares in working SPY buy orders (0 = none, checked)")
    b.add_argument("--cash-net-of-orders", choices=["yes", "no"])
    b.add_argument("--retarget", action="store_true", help="fix the target again from this net value and price")
    s = sub.add_parser("sell")
    s.add_argument("ticker")
    s.add_argument("--working", type=float, help="optional cross-check against the ledger")
    for x in (k, b, s):
        x.add_argument("--close", type=float, help="the latest session's close read outside Yahoo, while the NAV file lags")
        x.add_argument("--source", help="the page it was read on; opened and checked")
        x.add_argument("--quote", help="the page's own words with the day and the price")
    a = ap.parse_args(argv)
    got = analyst_due.latest()
    if not got:
        raise SystemExit("先跑 analyst_due（没有 Scout 快照）")
    path, snap = got
    if snap["session"] != str(completed()):
        raise SystemExit(f"最新的 Scout 快照停在 {snap['session']}，应为 {completed()}：先重跑 analyst_due")
    if a.cmd == "sell":
        rows = [d for d in snap["due"] if d["key"].startswith("sell:") and d["ticker"] == a.ticker.upper()]
        core = any(h["core"] for h in snap["holdings"] if h["ticker"] == a.ticker.upper())
        if rows and not (core and not (snap["filter"] or {}).get("off")):     # the outcome is kept: the reminder says the same
            for key, why in confirmed(snap, a.ticker, completed(), close=a.close, source=a.source, quote=a.quote).items():
                analyst_due.set_check(key, why)
        q = sell(snap, a.ticker, analyst_due.open_items(), a.working)
        q["Scout 记录持有"] = sum(h["remaining"] for h in snap["holdings"] if h["ticker"] == a.ticker.upper())
        print(json.dumps(q, ensure_ascii=False))
        return 0 if q["shares"] is not None else 2
    r = check(snap, close=a.close, source=a.source, quote=a.quote)
    if a.cmd == "restore":
        item = min((x for x in analyst_due.open_items() if x["key"].startswith("restore:")), key=lambda x: bool(x.get("ended")), default=None)
        if item and not item.get("ended") and r["compare"]["verdict"] == "一致":
            analyst_due.set_check(item["key"], event(r, item["key"].split(":", 1)[1], False))
        items = analyst_due.open_items()
        item = next((x for x in items if item and x["key"] == item["key"]), None)
        q = restore(r["mine"], snap, items=items, retarget=a.retarget, net_value=a.net_value, cash=a.cash, working=a.working, item=item,
                    verdict=r["compare"]["verdict"],
                    price=(r["mine"].get("next") or {}).get("latest"),
                    cash_net_of_orders=None if a.cash_net_of_orders is None else a.cash_net_of_orders == "yes")
        if q["shares"] is not None:
            analyst_due.set_target(item["key"], q["target_shares"], q["net_value"], q["price"])
        r["restore"] = q
        print(json.dumps(q, ensure_ascii=False))
    out = rec.JOURNAL / "data" / f"spy_{rec.ny_now():%Y-%m-%d_%H%M%S_%f}.json"
    rec.write_atomic(out, json.dumps(r, ensure_ascii=False, default=str, indent=1))
    print("\n".join(render(r)))
    print(f"数据：{out}（对照 {path}）")
    if a.cmd == "restore" and (q["shares"] is None or q["over_target"]):
        return 2
    return 0 if r["compare"]["verdict"] == "一致" and all(x.get("verdict") == "一致" for x in r["satellites"]) else 2


if __name__ == "__main__":
    sys.exit(main())

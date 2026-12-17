"""Valuation and timing pack for one stock (scout-analyst, user's decision 2026-12-18: every stock verdict rests on a
tool-made valuation, not on numbers typed into the note).

    .venv/bin/python -m scout.jobs.valuation TICKER --peers A,B,C [--run RUN_ID] [--scenario '{json}'] [--price P]

Python computes every number; the analyst names the peers (with a reason in the note) and may override the scenario
inputs (stating why). Five parts, each with its source and date:

1. 历史区间 — the stock's own P/E and P/S at each fiscal year end (SEC XBRL as filed, split-adjusted prices from
   Yahoo), today's value and its percentile among them (year-end points: coarse, the count is printed).
2. 同行 — the peers' trailing / forward P/E, EV/EBITDA, P/S, margins, growth (Yahoo snapshot) and their medians.
3. 预期 — Yahoo's analyst estimates and EPS revisions where it has them (a snapshot, not point in time).
4. 情景 — bear / base / bull: five-year revenue growth, net margin, exit P/E → value per share discounted at 8 / 9 /
   10 %; defaults come from the company's own record (growth: 5-year CAGR halved / as is / +50 %; margin and exit P/E:
   the 25th / 50th / 75th percentile of its own fiscal years), and a margin × exit P/E grid. Not a target price.
5. 时点 — the last 1 / 2 / 5 sessions in the stock's own daily sigmas, distance from the 52-week high / low and the
   50 / 200-day averages, the 1-year return, the stock's own history after moves at least as large over the same
   number of sessions (next 20 sessions vs SPY; descriptive, small n), and the Scout knowledge entries a rule-based
   reading of the move touches (e.g. 放量跳空 rejected).

Writes journal/data/valuation_<TICKER>_<YYYY-MM-DD>_<HHMMSS>.json and .md, prints the .md path; with --run the
pack is logged (op `valuation`, path, sha256) so analyst_check can require it for the run's F / G / E-lead stocks.
"""
from __future__ import annotations

import argparse
import hashlib
import json
import math
import statistics
import sys
from datetime import datetime
from pathlib import Path

import numpy as np
import pandas as pd

from scout.jobs import implied_expectations as ie

JOURNAL = Path("journal")
RATES = (0.08, 0.09, 0.10)
YEARS = 5
KNOWLEDGE = Path("scout/knowledge/learned.yaml")
# rule-based readings a sharp move touches (seed entries; the live status comes from get_knowledge)
MOVE_ENTRIES = ("power_gap_no_edge", "volume_shock_no_edge", "trend_breakout_no_edge",
                "breakout_needs_close_confirmation", "breakout_retest_selection")


def pct(x, digits=1):
    return "n/a" if x is None or (isinstance(x, float) and not math.isfinite(x)) else f"{x * 100:.{digits}f}%"


def num(x, digits=1):
    return "n/a" if x is None or (isinstance(x, float) and not math.isfinite(x)) else f"{x:.{digits}f}"


def percentile(value: float, history: list[float]) -> float | None:
    h = [v for v in history if v is not None and math.isfinite(v) and v > 0]
    if value is None or not h:
        return None
    return sum(v <= value for v in h) / len(h)


def quantile(values: list[float], q: float) -> float | None:
    v = sorted(x for x in values if x is not None and math.isfinite(x))
    return float(np.quantile(v, q)) if v else None


# --- 1. own history -----------------------------------------------------------------------------------------------

def split_factor(splits: pd.Series, when: pd.Timestamp) -> float:
    """Shares multiply by this after `when` (Yahoo split ratios after the date)."""
    if splits is None or splits.empty:
        return 1.0
    idx = splits.index.tz_localize(None) if splits.index.tz is not None else splits.index
    later = splits.values[idx > when]
    return float(np.prod(later)) if len(later) else 1.0


def own_history(facts: dict, closes: pd.Series, splits: pd.Series, price: float, ttm_ni: float | None,
                ttm_rev: float | None, shares_now: float | None) -> dict:
    _, ni_rows = ie.entries(facts, ie.FLOW["net_income"])
    _, rev_rows = ie.entries(facts, ie.FLOW["revenue"])
    _, sh_rows = ie.entries(facts, ie.FLOW["diluted_shares"], "shares")
    ni = {e["end"]: e["val"] for e in ie.annuals(ni_rows)}
    rev = {e["end"]: e["val"] for e in ie.annuals(rev_rows)}
    sh = {e["end"]: e["val"] for e in ie.annuals(sh_rows)}
    points = []
    med_sh = statistics.median(sh.values()) if sh else None
    ends = sorted(set(ni) & set(rev) & set(sh))
    # 52/53-week years file the same year under two ends a day or two apart: keep the later one
    ends = [e for i, e in enumerate(ends) if i + 1 == len(ends) or (pd.Timestamp(ends[i + 1]) - pd.Timestamp(e)).days > 20]
    for end in ends:
        if med_sh and not (med_sh / 5 <= sh[end] <= med_sh * 5):   # a share count in the wrong unit
            continue
        ts = pd.Timestamp(end)
        px = closes.loc[:ts]
        if px.empty or (ts - px.index[-1]).days > 10:
            continue
        shares = sh[end] * split_factor(splits, ts)          # onto today's split basis, like the prices
        mcap = float(px.iloc[-1]) * shares
        points.append({"fiscal_end": end, "price": round(float(px.iloc[-1]), 2),
                       "pe": mcap / ni[end] if ni[end] > 0 else None, "ps": mcap / rev[end],
                       "net_margin": ni[end] / rev[end]})
    now_mcap = price * shares_now if shares_now else None
    pe_now = now_mcap / ttm_ni if now_mcap and ttm_ni and ttm_ni > 0 else None
    ps_now = now_mcap / ttm_rev if now_mcap and ttm_rev else None
    pes = [p["pe"] for p in points if p["pe"] and p["pe"] <= 100]     # > 100: earnings near zero, not a multiple
    pss = [p["ps"] for p in points]
    return {"points": points, "pe_now": pe_now, "ps_now": ps_now, "market_cap": now_mcap,
            "pe_pctile": percentile(pe_now, pes), "ps_pctile": percentile(ps_now, pss),
            "pe_range": [quantile(pes, 0), quantile(pes, 0.5), quantile(pes, 1)] if pes else None,
            "ps_range": [quantile(pss, 0), quantile(pss, 0.5), quantile(pss, 1)] if pss else None,
            "margins": [p["net_margin"] for p in points],
            "basis": "GAAP 净利润（SEC XBRL 年报，按申报）；财年末收盘价（Yahoo，按拆股调整）；年末口径"}


# --- 2. peers / 3. expectations --------------------------------------------------------------------------------

PEER_FIELDS = {"trailingPE": "P/E(TTM)", "forwardPE": "P/E(远期)", "enterpriseToEbitda": "EV/EBITDA",
               "priceToSalesTrailing12Months": "P/S", "profitMargins": "净利率", "operatingMargins": "营业利润率",
               "revenueGrowth": "收入增速(季同比)", "returnOnEquity": "ROE"}


def snapshot(yf, ticker: str) -> dict:
    try:
        info = yf.Ticker(ticker).info or {}
    except Exception as exc:                            # a peer that fails is reported, not dropped silently
        return {"ticker": ticker, "error": str(exc)[:120]}
    row = {"ticker": ticker, "name": info.get("shortName")}
    for k in PEER_FIELDS:
        v = info.get(k)
        row[k] = float(v) if isinstance(v, (int, float)) and math.isfinite(v) else None
    return row


def expectations(yf, ticker: str) -> dict:
    t = yf.Ticker(ticker)
    out = {}
    info = {}
    try:
        info = t.info or {}
    except Exception:
        pass
    for k in ("targetMeanPrice", "targetLowPrice", "targetHighPrice", "numberOfAnalystOpinions",
              "recommendationKey", "forwardEps", "trailingEps"):
        out[k] = info.get(k)
    for attr in ("earnings_estimate", "revenue_estimate", "eps_revisions", "eps_trend"):
        try:
            df = getattr(t, attr)
            out[attr] = df.reset_index().to_dict("records") if isinstance(df, pd.DataFrame) and not df.empty else None
        except Exception as exc:
            out[attr] = f"未取得：{str(exc)[:80]}"
    return out


# --- 4. scenarios -------------------------------------------------------------------------------------------------

DIVIDENDS = ["PaymentsOfDividendsCommonStock", "PaymentsOfDividends"]


def scenario_value(rev0: float, g: float, margin: float, exit_pe: float, r: float, shares: float,
                   payout: float = 0.0) -> float:
    """Per share today: the cash returned in years 1..5 (net income × payout, dividends and buybacks) plus the exit
    value at year 5, both discounted at r. Leaving out the interim cash understates companies that return most of
    their earnings (2026-12-18, DE)."""
    interim = sum(rev0 * (1 + g) ** t * margin * payout / (1 + r) ** t for t in range(1, YEARS + 1))
    ni5 = rev0 * (1 + g) ** YEARS * margin
    return (interim + ni5 * exit_pe / (1 + r) ** YEARS) / shares


def payout_ratio(flows: dict, dividends: list[dict], years: int = 3) -> float | None:
    """(buybacks + common dividends) / net income over the last `years` fiscal years, as filed; clipped to 0..1."""
    ni = {e["end"]: e["val"] for e in ie.annuals(flows["net_income"])}
    bb = {e["end"]: e["val"] for e in ie.annuals(flows["buybacks"])}
    dv = {e["end"]: e["val"] for e in ie.annuals(dividends)}
    ends = sorted(ni)[-years:]
    total_ni = sum(ni[e] for e in ends)
    if not ends or total_ni <= 0:
        return None
    return max(0.0, min(1.0, sum(bb.get(e, 0) + dv.get(e, 0) for e in ends) / total_ni))


def scenarios(rev0, shares, cagr5, margins, pes, override: dict | None, payout: float | None = None) -> dict:
    """Defaults from the company's recent record: growth = 5-year revenue CAGR (halved / as is / × 1.5); margin =
    last 5 fiscal years' min / median / max; exit P/E = last 10 fiscal years' 25th / 50th / 75th percentile."""
    base_g = cagr5 if cagr5 is not None else 0.0
    m5, p10 = margins[-5:], pes[-10:]
    default = {
        "bear": {"growth": base_g / 2, "margin": quantile(m5, 0), "exit_pe": quantile(p10, 0.25)},
        "base": {"growth": base_g, "margin": quantile(m5, 0.5), "exit_pe": quantile(p10, 0.5)},
        "bull": {"growth": base_g * 1.5 if base_g > 0 else base_g + 0.03, "margin": quantile(m5, 1),
                 "exit_pe": quantile(p10, 0.75)},
    }
    for v in default.values():
        v["payout"] = payout or 0.0
    spec = {k: {**v, **(override or {}).get(k, {})} for k, v in default.items()}
    out = {"inputs": spec, "source": "自定义（见笔记理由）" if override else
           "默认：公司近年记录（增速 = 5 年收入 CAGR ×0.5 / ×1 / ×1.5；净利率 = 近 5 年最低 / 中位 / 最高；"
           "退出 P/E = 近 10 年 25 / 50 / 75 分位，GAAP 口径）"}
    for k, v in spec.items():
        if None in (v["growth"], v["margin"], v["exit_pe"]) or not shares or not rev0:
            out[k] = None
            continue
        out[k] = {f"r{int(r * 100)}": scenario_value(rev0, v["growth"], v["margin"], v["exit_pe"], r, shares, v["payout"])
                  for r in RATES}
    b = spec["base"]
    if None not in (b["growth"], b["margin"], b["exit_pe"]) and shares and rev0:
        ms = sorted({round(x, 4) for x in (spec["bear"]["margin"], b["margin"], spec["bull"]["margin"]) if x})
        ps = sorted({round(x, 1) for x in (spec["bear"]["exit_pe"], b["exit_pe"], spec["bull"]["exit_pe"]) if x})
        out["grid"] = {"growth": b["growth"], "r": 0.09, "margins": ms, "exit_pes": ps,
                       "values": [[scenario_value(rev0, b["growth"], m, p, 0.09, shares, b["payout"]) for p in ps] for m in ms]}
    return out


# --- 5. timing ----------------------------------------------------------------------------------------------------

def timing(closes: pd.Series, spy: pd.Series, price: float) -> dict:
    c = closes.copy()
    if price and (c.empty or abs(c.iloc[-1] - price) > 1e-9):
        c = pd.concat([c, pd.Series([price], index=[c.index[-1] + pd.Timedelta(days=1)])])
    lr = np.log(c).diff()
    sigma = float(lr.iloc[-64:-1].std())
    out = {"sigma_daily": sigma, "moves": {}}
    for n in (1, 2, 5):
        if len(c) > n:
            m = float(c.iloc[-1] / c.iloc[-1 - n] - 1)
            out["moves"][n] = {"ret": m, "sigmas": math.log(1 + m) / (sigma * math.sqrt(n)) if sigma else None}
    y = c.iloc[-253:]
    out["high_52w"], out["low_52w"] = float(y.max()), float(y.min())
    out["from_high"], out["from_low"] = float(c.iloc[-1] / y.max() - 1), float(c.iloc[-1] / y.min() - 1)
    out["ret_1y"] = float(c.iloc[-1] / y.iloc[0] - 1)
    for n in (50, 200):
        if len(c) >= n:
            out[f"vs_ma{n}"] = float(c.iloc[-1] / c.iloc[-n:].mean() - 1)
    # own history: past moves at least as large over the same span, what happened next (20 sessions, vs SPY)
    n_span = 2 if abs(out["moves"].get(2, {}).get("sigmas") or 0) >= abs(out["moves"].get(5, {}).get("sigmas") or 0) else 5
    m_now = out["moves"].get(n_span, {}).get("ret")
    base = {"span": n_span, "threshold": m_now}
    hist = closes.iloc[:-1]
    s = spy.reindex(hist.index).ffill()
    if m_now is not None and len(hist) > 300:
        span_ret = hist / hist.shift(n_span) - 1
        same = span_ret >= m_now if m_now > 0 else span_ret <= m_now
        nxt = hist.shift(-20) / hist - 1 - (s.shift(-20) / s - 1)
        events, last = [], None
        for ts in span_ret.index[same.fillna(False)]:
            i = hist.index.get_loc(ts)
            if last is not None and i - last < 20:              # one event per 20 sessions (no overlap)
                continue
            if not math.isnan(nxt.iloc[i]):
                events.append((str(ts.date()), float(nxt.iloc[i])))
                last = i
        vals = [v for _, v in events]
        base.update({"n": len(vals), "median_next20_vs_spy": statistics.median(vals) if vals else None,
                     "share_beat_spy": sum(v > 0 for v in vals) / len(vals) if vals else None,
                     "events": events[-8:], "since": str(hist.index[0].date())})
    out["after_similar_moves"] = base
    return out


def knowledge(keys) -> list[dict]:
    try:
        import yaml
        rows = yaml.safe_load(KNOWLEDGE.read_text(encoding="utf-8"))
    except Exception:
        return []
    out = []
    for r in rows or []:
        if r.get("key") in keys:
            ev = (r.get("evidence") or [{}])[0]
            out.append({"key": r["key"], "status": r.get("status"), "claim": r.get("claim"),
                        "evidence": ev.get("summary")})
    return out


# --- report -------------------------------------------------------------------------------------------------------

def render(p: dict) -> str:
    h, t, s, e = p["history"], p["timing"], p["scenarios"], p["expectations"]
    L = [f"# 估值与时点包 {p['ticker']}（{p['made']}，价格 {p['price']}，{p['price_source']}）", "",
         "数字全部由 scout/jobs/valuation.py 计算；同行由分析师指定，理由写在笔记里。", ""]
    L += ["## 1. 历史区间（自身）", f"口径：{h['basis']}；{len(h['points'])} 个财年末点。",
          f"- 现在 P/E(TTM, GAAP) {num(h['pe_now'])}，在自身历年 P/E 中的分位 {pct(h['pe_pctile'], 0)}；"
          f"历年区间（最低 / 中位 / 最高）{' / '.join(num(x) for x in h['pe_range']) if h['pe_range'] else 'n/a'}",
          f"- 现在 P/S {num(h['ps_now'], 2)}，分位 {pct(h['ps_pctile'], 0)}；历年区间 "
          f"{' / '.join(num(x, 2) for x in h['ps_range']) if h['ps_range'] else 'n/a'}",
          "| 财年末 | 收盘 | P/E | P/S | 净利率 |", "|---|---|---|---|---|"]
    L += [f"| {x['fiscal_end']} | {x['price']} | {num(x['pe'])} | {num(x['ps'], 2)} | {pct(x['net_margin'])} |"
          for x in h["points"]]
    L += ["", "## 2. 同行（Yahoo 快照）", "| 代码 | " + " | ".join(PEER_FIELDS.values()) + " |",
          "|---" * (len(PEER_FIELDS) + 1) + "|"]
    for r in [p["self_snapshot"]] + p["peers"]:
        if r.get("error"):
            L.append(f"| {r['ticker']} | 未取得：{r['error']} |")
            continue
        L.append(f"| {r['ticker']} | " + " | ".join(
            pct(r[k]) if k in ("profitMargins", "operatingMargins", "revenueGrowth", "returnOnEquity") else num(r[k], 2)
            for k in PEER_FIELDS) + " |")
    L.append("| 同行中位 | " + " | ".join(
        pct(v) if k in ("profitMargins", "operatingMargins", "revenueGrowth", "returnOnEquity") else num(v, 2)
        for k, v in p["peer_median"].items()) + " |")
    L += ["", "## 3. 市场预期（Yahoo 快照，不是时点数据）",
          f"- 目标价均值 {e.get('targetMeanPrice')}（低 {e.get('targetLowPrice')} / 高 {e.get('targetHighPrice')}，"
          f"{e.get('numberOfAnalystOpinions')} 家），评级 {e.get('recommendationKey')}；远期 EPS {e.get('forwardEps')}，"
          f"TTM EPS {e.get('trailingEps')}"]
    for k in ("earnings_estimate", "eps_revisions", "eps_trend"):
        v = e.get(k)
        L.append(f"- {k}：" + (json.dumps(v, ensure_ascii=False, default=str)[:600] if v else "未取得"))
    c = p["comps"]
    L += ["", "## 3b. 按下一财年一致预期的倍数估值（交叉核对）",
          f"- 下一财年 EPS 一致预期 {num(c['next_fy_eps'], 2)}；现价 / 下一财年 EPS = {num(c['price_on_next_fy'])} 倍",
          f"- × 自身历年 P/E 中位 → {num(c['at_own_median_pe'])}；× 同行远期 P/E 中位 → {num(c['at_peer_forward_pe'])}",
          f"- 口径差：一致预期 EPS ÷ GAAP TTM EPS（{num(c['gaap_ttm_eps'], 2)}）= {num(c['adjusted_gap'], 2)} 倍"
          + ("。⚠️ 差距大：一致预期多半是调整后（non-GAAP）口径，历史 P/E 是 GAAP 口径，两者不能直接相乘比较；"
             "要么在笔记里解释调整项（股权激励、重组、摊销等）是否真实可持续，要么只用同口径" if (c['adjusted_gap'] or 0) > 1.5 else "")]
    L += ["", f"## 4. 情景（{s['source']}；期间 {YEARS} 年返还给股东的现金 + {YEARS} 年后按退出 P/E 的价值，都折现到今天；"
              "不是目标价）", s.get("payout_source", ""),
          "| 情景 | 5 年收入年增 | 净利率 | 退出 P/E | 返还比例 | 价值 r 8% | r 9% | r 10% | 相对现价（r 9%） |",
          "|---|---|---|---|---|---|---|---|---|"]
    for k, name in (("bear", "悲观"), ("base", "基准"), ("bull", "乐观")):
        i, v = s["inputs"][k], s.get(k)
        if not v:
            L.append(f"| {name} | 输入不全 |")
            continue
        L.append(f"| {name} | {pct(i['growth'])} | {pct(i['margin'])} | {num(i['exit_pe'])} | {pct(i.get('payout'), 0)} | {num(v['r8'])} | "
                 f"{num(v['r9'])} | {num(v['r10'])} | {pct(v['r9'] / p['price'] - 1)} |")
    if s.get("grid"):
        g = s["grid"]
        L += ["", f"敏感性（基准增速 {pct(g['growth'])}，r 9%）：净利率 × 退出 P/E",
              "| 净利率 \\ P/E | " + " | ".join(num(x) for x in g["exit_pes"]) + " |",
              "|---" * (len(g["exit_pes"]) + 1) + "|"]
        L += [f"| {pct(m)} | " + " | ".join(num(v) for v in row) + " |" for m, row in zip(g["margins"], g["values"])]
    a = t["after_similar_moves"]
    L += ["", "## 5. 时点", f"- 日 σ（63 日）{pct(t['sigma_daily'], 2)}；"
          + "；".join(f"{n} 日 {pct(m['ret'])}（{num(m['sigmas'])}σ）" for n, m in t["moves"].items()),
          f"- 52 周收盘高 {num(t['high_52w'], 2)}（距 {pct(t['from_high'])}），低 {num(t['low_52w'], 2)}（距 {pct(t['from_low'])}）；"
          f"1 年 {pct(t['ret_1y'])}；相对 50 日均线 {pct(t.get('vs_ma50'))}，200 日 {pct(t.get('vs_ma200'))}",
          f"- 自身历史上 {a['span']} 日涨跌达到 {pct(a['threshold'])} 之后（{a.get('since')} 起，事件间隔 ≥ 20 日）："
          f"n = {a.get('n')}，之后 20 日相对 SPY 中位 {pct(a.get('median_next20_vs_spy'))}，跑赢比例 "
          f"{pct(a.get('share_beat_spy'), 0)}；最近几次 {a.get('events')}。描述性，样本小，不是预测。"]
    if abs(t["moves"].get(2, {}).get("sigmas") or 0) >= 2 or abs(t["moves"].get(5, {}).get("sigmas") or 0) >= 2:
        L.append("- 这次是 ≥ 2σ 的急动。Scout 对追涨类规则的检验（知识库种子条目；现行状态以 get_knowledge 为准）：")
        L += [f"  - {k['key']}（{k['status']}）：{k['claim']} 证据：{k['evidence']}" for k in p["knowledge"]]
        L.append("  - 另查 get_knowledge：财报反应漂移 rank_ear_drift（2026-10-28 门槛检验结论）。")
    L += ["", "## 6. 长期", f"- 收入 5 年 CAGR {pct(p['long']['rev_cagr5'])}，10 年 {pct(p['long']['rev_cagr10'])}；"
          f"净利润 5 年 {pct(p['long']['ni_cagr5'])}，10 年 {pct(p['long']['ni_cagr10'])}；净利率历年 最低 / 中位 / 最高 "
          + " / ".join(pct(x) for x in p['long']['margin_range']),
          f"- 近一年 {pct(t['ret_1y'])}，距 52 周高 {pct(t['from_high'])}"
          + ("：涨跌幅 ≥ 30%，判断前先解释这段走势的原因" if abs(t['ret_1y']) >= 0.3 or t['from_high'] <= -0.3 else "")]
    return "\n".join(L) + "\n"


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument("ticker")
    ap.add_argument("--peers", required=True, help="3–5 comparable tickers, comma separated (reason in the note)")
    ap.add_argument("--run", default="", help="analyst run id: the pack is logged for analyst_check")
    ap.add_argument("--price", type=float, help="price to value at (default: latest Yahoo price)")
    ap.add_argument("--scenario", help='override, e.g. {"base": {"growth": 0.08, "margin": 0.05, "exit_pe": 18}}')
    ap.add_argument("--cik", type=int)
    a = ap.parse_args(argv)
    import yfinance as yf
    t = a.ticker.upper()
    peers = [x.strip().upper() for x in a.peers.split(",") if x.strip()]
    if not 2 <= len(peers) <= 6:
        ap.error("name 2–6 peers")
    hist = yf.download([t, "SPY"], period="max", interval="1d", progress=False, auto_adjust=False)["Close"]
    closes, spy = hist[t].dropna(), hist["SPY"].dropna()
    closes.index, spy.index = closes.index.tz_localize(None), spy.index.tz_localize(None)
    intraday = yf.download(t, period="1d", interval="5m", progress=False, auto_adjust=False)["Close"].dropna()
    if a.price:
        price, src = a.price, "分析师给定"
    elif len(intraday):
        price, src = float(np.ravel(intraday.values)[-1]), f"Yahoo 5 分钟线 {intraday.index[-1]}"
    else:
        price, src = float(closes.iloc[-1]), f"Yahoo 收盘 {closes.index[-1].date()}"
    if not intraday.empty and closes.index[-1].date() == pd.Timestamp(intraday.index[-1]).date():
        closes = closes.iloc[:-1]                     # today's partial bar: the live price stands for today
    splits = yf.Ticker(t).splits
    facts = ie.fetch(a.cik or ie.cik_for(t))
    flows = {k: ie.entries(facts, v, "shares" if k == "diluted_shares" else "USD")[1] for k, v in ie.FLOW.items()}
    ttm_rev, ttm_ni = ie.ttm(flows["revenue"])[0], ie.ttm(flows["net_income"])[0]
    cover = facts["facts"].get("dei", {}).get("EntityCommonStockSharesOutstanding", {}).get("units", {}).get("shares", [])
    shares_now = max(cover, key=lambda e: e["end"])["val"] if cover else None
    history = own_history(facts, closes, splits, price, ttm_ni, ttm_rev, shares_now)
    peer_rows = [snapshot(yf, x) for x in peers]
    med = {k: statistics.median([r[k] for r in peer_rows if r.get(k) is not None])
           if [r[k] for r in peer_rows if r.get(k) is not None] else None for k in PEER_FIELDS}
    ann_rev, ann_ni = ie.annuals(flows["revenue"]), ie.annuals(flows["net_income"])
    long = {"rev_cagr5": ie.cagr(ann_rev, 5), "rev_cagr10": ie.cagr(ann_rev, 10), "ni_cagr5": ie.cagr(ann_ni, 5),
            "ni_cagr10": ie.cagr(ann_ni, 10),
            "margin_range": [quantile(history["margins"], q) for q in (0, 0.5, 1)] if history["margins"] else [None] * 3}
    pes = [x["pe"] for x in history["points"] if x["pe"]]
    payout = payout_ratio(flows, ie.entries(facts, DIVIDENDS)[1])
    sc = scenarios(ttm_rev, shares_now, long["rev_cagr5"], history["margins"], pes,
                   json.loads(a.scenario) if a.scenario else None, payout)
    sc["payout_source"] = (f"期间返还比例 {payout:.0%}（近 3 个财年回购 + 普通股分红 ÷ 净利润，SEC XBRL；"
                           "可在 --scenario 里按情景改 payout）" if payout is not None else "期间返还比例：数据缺失，按 0 计")
    exp = expectations(yf, t)
    fwd = next((r.get("avg") for r in (exp.get("earnings_estimate") or []) if isinstance(r, dict)
                and r.get("period") == "+1y"), None) if isinstance(exp.get("earnings_estimate"), list) else None
    gaap_eps = ttm_ni / shares_now if ttm_ni and shares_now else None
    own_pe = history["pe_range"][1] if history["pe_range"] else None
    comps = {"next_fy_eps": fwd, "gaap_ttm_eps": gaap_eps,
             "adjusted_gap": fwd / gaap_eps if fwd and gaap_eps and gaap_eps > 0 else None,
             "at_own_median_pe": fwd * own_pe if fwd and own_pe else None,
             "at_peer_forward_pe": fwd * med["forwardPE"] if fwd and med.get("forwardPE") else None,
             "price_on_next_fy": price / fwd if fwd else None}
    made = datetime.now().astimezone()
    pack = {"ticker": t, "made": made.isoformat(timespec="seconds"), "price": round(price, 2), "price_source": src,
            "peers": peer_rows, "peer_median": med, "self_snapshot": snapshot(yf, t), "history": history,
            "expectations": exp, "comps": comps, "scenarios": sc, "timing": timing(closes, spy, price),
            "long": long, "knowledge": knowledge(MOVE_ENTRIES)}
    stamp = made.strftime("%Y-%m-%d_%H%M%S")
    out = JOURNAL / "data" / f"valuation_{t}_{stamp}"
    out.parent.mkdir(parents=True, exist_ok=True)
    md = render(pack)
    out.with_suffix(".json").write_text(json.dumps(pack, ensure_ascii=False, default=str, indent=1), encoding="utf-8")
    out.with_suffix(".md").write_text(md, encoding="utf-8")
    if a.run:
        from scout.jobs import analyst_record as rec
        rec.log_event(a.run, "valuation", ticker=t, path=str(out.with_suffix(".md")), peers=peers,
                      sha256=hashlib.sha256(md.encode("utf-8")).hexdigest()[:16])
    print(out.with_suffix(".md"))
    return 0


if __name__ == "__main__":
    sys.exit(main())

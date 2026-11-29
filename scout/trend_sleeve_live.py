"""The trend sleeve, live (knowledge entry `trend_sleeve_v1`, backtested 2026-11-08; shown at the user's request
2026-11-29): after each close, the long-only targets of the Carver-style trend system on the 12 asset-class ETFs of
`cross_asset.ASSETS`, as fractions of the sleeve's money (the backtest: 80 % core rule + 20 % this sleeve).

Same functions as the backtest (`carver_trend`: six EWMAC speeds, the speed limit, the diversification multipliers,
12 % volatility target, the 10 % buffer); only the data differ: Yahoo's adjusted closes from 2005 instead of
Sharadar's closeadj, and the 3-month Treasury yield (FRED DGS3MO) for cash instead of French's T-bill. Each value
uses data up to its own close. Targets usually add up to more than 100 % (a 12 % volatility target puts large positions
in low-volatility assets: in the 2003–2026 backtest the long-only total had a median of 140 %, a 90th percentile of
243 %, paying financing); the page says so and shows a scaled-to-100 % column marked as untested. Stored as brief `trend_sleeve`; 研究 → 我的规则. Scout sends
no orders.
"""
from __future__ import annotations

import logging
from datetime import date

import pandas as pd

from scout import carver_trend as ct
from scout import cross_asset as ca
from scout import db

logger = logging.getLogger("scout.trend_sleeve_live")

START = date(2005, 1, 1)
NAMES = {"SPY": "美国大盘", "IWM": "美国小盘", "EFA": "发达市场（美国以外）", "EEM": "新兴市场", "VNQ": "美国房地产信托",
         "TLT": "长期美债", "IEF": "中期美债", "LQD": "投资级公司债", "TIP": "通胀保值债", "GLD": "黄金", "DBC": "大宗商品",
         "UUP": "美元"}
GROUP_ZH = {"equity": "股票", "bonds": "债券", "commodities": "商品", "dollar": "美元"}


async def cash_rate(index: pd.DatetimeIndex) -> pd.Series:
    """Daily cash return from the 3-month Treasury yield (percent a year), carried forward; 0 before it exists."""
    rows = await db.fetch_all("SELECT date, value FROM scout.macro_series WHERE series = 'DGS3MO' ORDER BY date")
    y = pd.Series({pd.Timestamp(r["date"]): r["value"] for r in rows}, dtype=float)
    daily = (1 + y / 100) ** (1 / 252) - 1
    return daily.reindex(daily.index.union(index)).ffill().reindex(index).fillna(0.0)


def targets(px: pd.DataFrame, rf: pd.Series) -> pd.DataFrame:
    """Per asset at the last close: the combined forecast (long only, 0–20), the target and the buffer."""
    # one placeholder session after the last close, so the last close falls inside the current month's decision
    nxt = px.index[-1] + pd.offsets.BDay(1)
    ext = pd.concat([px, px.iloc[[-1]].set_axis([nxt])])
    rf_ext = rf.reindex(ext.index).ffill().fillna(0.0)
    vol = ct.mixed_vol(ext)
    fc = ct.forecasts(ext, vol)
    elig = fc[ct.RULES[-1]].notna().sum(axis=1)
    first = int((elig.to_numpy() >= ct.MIN_ASSETS).argmax())
    rows = [i for i in ca.month_end_rows(ext.index) if i >= first]
    assets = list(ext.columns)
    f = ct.combined(fc, rows, ct.allowed(fc, vol, rows, ct.COST), ext.index, assets).clip(lower=0.0)
    tgt, buf = ct.positions(f, ext, rf_ext, vol, rows)
    i = len(ext) - 2
    return pd.DataFrame({"forecast": f.iloc[i], "target": tgt.iloc[i], "band": buf.iloc[i], "vol": vol.iloc[i]})


async def compute(asof: date) -> dict | None:
    from scout.data.yahoo import YahooProvider

    bars = await YahooProvider().daily_bars(list(ca.ASSETS), START, asof)
    if "SPY" not in bars:
        return None
    px = pd.DataFrame({a: b["close"] for a, b in bars.items()}).sort_index()
    px.index = pd.to_datetime(px.index)
    px = px[px["SPY"].notna() & (px.index <= pd.Timestamp(asof))][[a for a in ca.ASSETS if a in px.columns]]
    if len(px) < ct.DAYS * 2:
        return None
    t = targets(px, await cash_rate(px.index))
    group = {a: g for g, members in ct.GROUPS.items() for a in members}
    rows = [{"代码": a, "名称": NAMES.get(a, a), "类别": GROUP_ZH[group[a]], "趋势强度": round(float(r.forecast), 1) if pd.notna(r.forecast) else None,
             "目标": round(float(r.target), 4), "不调仓区间": [round(max(0.0, float(r.target - r.band)), 4), round(float(r.target + r.band), 4)],
             "年化波动": round(float(r.vol), 3) if pd.notna(r.vol) else None}
            for a, r in t.iterrows()]
    total = sum(r["目标"] for r in rows)
    return {"asof": str(px.index[-1].date()), "rows": rows, "total": round(total, 4), "cash": round(max(0.0, 1 - total), 4),
            "missing": [a for a in ca.ASSETS if a not in px.columns]}


async def store(asof: date) -> dict:
    rec = await compute(asof)
    if rec is None:
        return {"skipped": "no data"}
    text = "趋势仓位目标：" + "、".join(f"{r['代码']} {r['目标'] * 100:.0f}%" for r in rec["rows"] if r["目标"] >= 0.005) \
        + f"；合计 {rec['total'] * 100:.0f}%"
    await db.execute("INSERT INTO scout.briefs (kind, asof, content, payload) VALUES ('trend_sleeve', :d, :c, CAST(:p AS JSONB))",
                     {"d": date.fromisoformat(rec["asof"]), "c": text, "p": db.jsonb(rec)})
    return {"total": rec["total"], "invested": sum(r["目标"] >= 0.005 for r in rec["rows"])}


async def latest() -> dict | None:
    row = await db.fetch_one("SELECT payload FROM scout.briefs WHERE kind = 'trend_sleeve' ORDER BY id DESC LIMIT 1")
    return row["payload"] if row else None

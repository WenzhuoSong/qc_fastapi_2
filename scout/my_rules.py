"""研究 → 我的规则 (user's request 2026-11-29: the market filter, the 20 % trailing stop and the trend sleeve in one
place, with what of Scout's research can be used). Read-only: today's market filter and the close SPY must hold at
this month's end, each open trade's trailing stop and distance, the trend sleeve's latest targets
(`trend_sleeve_live`), and the strategies in four tiers (review of 2026-11-29) with each one's knowledge-base status
read live, so a later gate run or rejection shows here.
"""
from __future__ import annotations

from datetime import date

from scout import db

# (tier, title, knowledge keys, what it is, how to use it); statuses come from the knowledge base. The filter and
# the trailing stop are the user's decisions of 2026-10-31 on the exit_redeploy / exit_vs_hold replays (lower
# drawdowns, not higher returns; both entries are 'rejected' on their own pass criteria), so they carry no key.
DECIDED = {"可以直接参考": "你 2026-10-31 的决定（依据卖出方式回放：降回撤，不提高收益）",
           "只当背景": "多数没检验；风险预警回测通过，但不比大盘过滤好，叠加反而更差"}
TIERS = (
    ("可以直接参考", "大盘过滤（SPY 月末收盘对 10 个月均线）", (),
     "2001–2026 年最大回撤约 −55% 降到 −27%，年化约少 2 个百分点；降的是回撤，不提高收益", "核心仓的进出：避险时不新买、核心仓卖出转现金"),
    ("可以直接参考", "20% 回落止损", (),
     "收益不比一直持有高，但回撤和最差的交易小得多", "卫星仓和个股的卖出：收盘低于买入以来最高收盘的 80%，下一个交易日开盘全部卖出"),
    ("可以直接参考", "趋势仓位（12 只资产类别 ETF 的趋势跟踪，占 20%）", ("trend_sleeve_v1",),
     "80% 核心 + 20% 只做多趋势：回撤 −24.2% → −17.5%，风险调整收益 0.67 → 0.73；后半段改进很小", "ETF 部分：按下面的目标配置"),
    ("可以直接参考", "B0 集中动量（你的真实资金）", ("b0_edge_real_but_overfit", "b0_tsmom_second_engine"),
     "优势在统计上真实但参数过度拟合；预期年化 20–25%，回撤按 40–50% 准备", "按 B0 自己的规则；Scout 的 B0 排名只作对照"),
    ("小仓位、当作实验", "突破回踩（收盘突破 55 日高点，10 天内回踩再买）", ("breakout_retest_selection",),
     "相对同日随机股 +0.83%（t 5.0），但相对直接持有 SPY 只多 +0.29%（t 1.85）；前向验证样本还少", "个股部分的信号来源，每笔风险小"),
    ("小仓位、当作实验", "低波动选股（过去一年波动最低的 10%）", ("low_volatility_near_miss",),
     "风险调整收益 0.77 对 0.49、回撤 −35% 对 −50%，t 2.98 差一点过线；回撤不如 SPY + 大盘过滤", "待独立验证，暂不用"),
    ("只当背景", "每日候选、59 个打法、观点台、行业前景、板块热度与趋势、风险预警", (),
     "没检验或检验不支持当买卖依据；观点的看多看空命中率约 44%", "帮助理解，不触发买卖"),
    ("不要用", "机会卡规则（跳空、回调、放量、追突破、板块龙头、超跌）", ("power_gap_no_edge", "pullback_in_uptrend_decay", "volume_shock_no_edge",
                                                         "trend_breakout_no_edge", "sector_rotation_no_edge", "zscore_oversold_no_edge"),
     "检验否定，实盘记分板也差", "不用"),
    ("不要用", "大盘股因子排名、指标与形态、板块轮动与预测、每周涨跌模型", ("rank_residual_momentum", "rank_macd_cross", "chart_pattern_hs",
                                                         "sector_rrg_quadrants_no_edge", "sector_forecast_v1", "weekly_direction_v1"),
     "扣成本后不比同日随机选股好；多数在学术数据里发表后也变弱", "不用"),
)


async def statuses(keys: set[str]) -> dict[str, str]:
    rows = await db.fetch_all("SELECT DISTINCT ON (key) key, status FROM scout.knowledge WHERE key = ANY(:k) ORDER BY key, version DESC",
                              {"k": sorted(keys)})
    return {r["key"]: r["status"] for r in rows}


async def overview(today: date) -> dict:
    from scout import levels, market_filter, portfolio, trend_sleeve_live
    from scout.learned import STATUS_ZH

    mf = await market_filter.current()
    bar = await market_filter.bar_for(today)
    last = await db.fetch_one("SELECT date, close FROM scout.bars_daily WHERE ticker = 'SPY' ORDER BY date DESC LIMIT 1")
    stops = []
    for t in await portfolio.trades(open_only=True):
        m = portfolio.metrics(t)
        core = levels.is_core(t["ticker"])
        stops.append({"ticker": t["ticker"], "core": core, "price": m.get("price"), "stop": None if core else t.get("stop"),
                      "to_stop": None if core else m.get("to_stop"), "hit": (t.get("plan") or {}).get("stop_hit"),
                      "basis": (t.get("plan") or {}).get("stop_now_basis")})
    st = await statuses({k for _, _, keys, _, _ in TIERS for k in keys})
    tiers = [{"tier": tier, "title": title, "status": "、".join(dict.fromkeys(STATUS_ZH.get(st.get(k), "未登记") for k in keys)) if keys else DECIDED[tier],
              "evidence": ev, "use": use} for tier, title, keys, ev, use in TIERS]
    return {"filter": mf, "bar": bar, "spy": last, "stops": stops, "sleeve": await trend_sleeve_live.latest(), "tiers": tiers}

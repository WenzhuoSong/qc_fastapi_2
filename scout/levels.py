"""Price map for any stock: the levels a professional desk would hand you.

Computed once per data date (after the close) and stored, so the levels do
not move during the session; the live price only changes the *status* (in a
buy zone, extended, not reached, below the pivot). Modelled on how research
platforms present levels:

- key levels: supports / resistances 1–3 (major swing pivots), moving
  averages, the 52-week high; the options-implied ±1σ range to expiry and the
  analysts' target range as reality checks;
- a pivot (where the preferred view is wrong) with a preferred and an
  alternative scenario (Trading Central style);
- buy points with a buy zone from the point up to min(0.5 ATR, 5 %) above it,
  beyond which the stock is extended and not chased (O'Neil); a protective
  stop at least one ATR from the zone (its percentage shown next to fixed-%
  rules); target 1 at the first resistance (or 2R), target 2 at the next
  resistance (or 3R); a time stop. These judge a buy point; once bought, the
  holding is managed by the 20 % trailing stop (`holding_plan`, `manage`).

Rule opportunities keep their own plan (fixed on the signal day, scored by
the replay). These levels are references, not replayed rules; the page says so.
"""
from __future__ import annotations

from datetime import date, datetime, timezone

from scout import position_risk

MAP_VERSION = 3              # bump when the rules change: stored maps of an older version are recomputed
ZONE_ATR = 0.5
MAX_ZONE_PCT = 0.05          # O'Neil: more than ~5 % above the buy point is extended
STOP_BUFFER_ATR = 0.25       # a stop sits a little below the level it protects
MIN_STOP_ATR = 1.0           # closer than one ATR is inside normal daily noise
MAX_STOP_ATR = 3.5
MAX_STOP_PCT = 0.10          # a structure more than 10 % away is too far to risk on (O'Neil caps losses at 7–8 %)
FALLBACK_STOP_ATR = 2.0
MAX_PULLBACK_ATR = 4.0       # a level further below is not a pullback buy point
MAX_BREAKOUT_PCT = 0.15      # a resistance further above is not a near-term buy point
MIN_RR = 1.0                 # less reward to target 1 than risk to the stop is flagged
TIME_STOP = {"回调买点": 10, "突破买点": 20, "反转确认": 20}
# The user's holdings exit from 2026-10-31 (their decision on the Sharadar recheck of `exit_vs_hold`, 1999–2026,
# 345,565 buys): sell everything at the next open after a close below 80 % of the highest close since the buy
# (buy day included, so the stop only rises); no partial sells, no target, no holding cap. The only policy that
# met all three conditions of the pre-registered study: Sharpe above holding in both halves (0.32 / 0.64 vs
# 0.27 / 0.60), max drawdown −45 % vs −57 %, worst 5 % of trades −25 % vs −39 %; about 0.2 % per trade behind
# holding (t −1.4). The study held at most 60 sessions per buy; without a cap the stop keeps trailing.
TRAIL_POLICY = "trail20"
TRAIL_KEEP = 0.80
TRAIL_BASIS = "买入以来最高收盘回落 20%"
# Core (the user's correction of 2026-11-04: a recorded broad-market ETF is the core, not the satellite): the core
# rule is SPY with the market filter (Faber's 10-month rule, `exit_redeploy.market_off`, the best risk-adjusted
# holding of every study since 2026-10-28): held while the filter is on, sold to cash at the next open when it turns
# off; no trailing stop, outside the satellite cap. QQQ and sector ETFs are tilts, so they stay satellite.
CORE_POLICY = "core_filter"
CORE_TICKERS = frozenset({"SPY", "VOO", "IVV", "SPLG", "VTI", "ITOT", "SCHB", "SCHX"})
CORE_BASIS = "核心仓：大盘过滤避险时下一个交易日开盘卖出转现金，不设回落止损"
# The plan before 2026-10-31 (exit study `chandelier_all_t1`): initial stop until target 1, then the
# chandelier stop, at most HOLD_SESSIONS sessions. `plan_exit` still replays it for gate specs with `exit: plan`.
CHANDELIER_ATR = 3.0
HOLD_SESSIONS = 60           # that plan's holding cap (exit_study.MAX_HOLD), counting the buy day


def trend_of(f: dict) -> str:
    close, s50, s200 = f.get("close"), f.get("sma50"), f.get("sma200")
    if not (close and s50 and s200):
        return "unknown"
    if close > s50 > s200:
        return "up"
    if close < s200 and s50 < s200:
        return "down"
    return "mixed"


def key_levels(f: dict, s: dict) -> tuple[list[dict], list[dict]]:
    """(resistances, supports) nearest first: swing levels plus moving averages and the 52-week high."""
    close = f["close"]
    pts = [{"price": r["price"], "label": f"阻力 {i + 1}", "kind": "swing"} for i, r in enumerate(s.get("resistances") or [])]
    pts += [{"price": r["price"], "label": f"支撑 {i + 1}", "kind": "swing"} for i, r in enumerate(s.get("supports") or [])]
    for key, label in (("sma20", "20 日线"), ("sma50", "50 日线"), ("sma200", "200 日线")):
        if f.get(key):
            pts.append({"price": f[key], "label": label, "kind": "ma"})
    if f.get("dist_52w_high") is not None:
        pts.append({"price": close / (1 + f["dist_52w_high"]), "label": "52 周高点", "kind": "high"})
    above = sorted((p for p in pts if p["price"] > close), key=lambda p: p["price"])
    below = sorted((p for p in pts if p["price"] < close), key=lambda p: -p["price"])
    return above, below


def structural(levels: list[dict]) -> list[dict]:
    """Levels whose break says the trade idea failed: swing lows / highs and the 50 / 200-day lines
    (the 20-day line is crossed too often; it counts only when it is the buy point itself)."""
    return [p for p in levels if p["kind"] == "swing" or p["label"] in ("50 日线", "200 日线")]


def stop_for(mid: float, anchors: list[dict], atr: float, fallback: tuple[float, str]) -> tuple[float, str]:
    """Structure first: just under the nearest level whose break invalidates the entry (`anchors`,
    nearest first). Closer than one ATR is inside daily noise, so the stop is widened to one ATR
    (or to just under a level inside that band). Further than min(3.5 ATR, 10 %) the structure is
    too far to risk on, and `fallback` is used."""
    max_d = max(MIN_STOP_ATR * atr, min(MAX_STOP_ATR * atr, MAX_STOP_PCT * mid))
    if not anchors:
        return fallback
    first = anchors[0]
    under = first["price"] - STOP_BUFFER_ATR * atr
    if mid - under >= MIN_STOP_ATR * atr:
        if mid - under <= max_d:
            return under, f"{first['label']} 下方"
        return fallback[0], f"{fallback[1]}；最近的结构位 {first['label']} {first['price']:.2f} 太远"
    widened = mid - MIN_STOP_ATR * atr
    for p in anchors[1:]:                    # a level inside the widened band: just under it instead
        u = p["price"] - STOP_BUFFER_ATR * atr
        if p["price"] >= widened >= u and mid - u <= max_d:
            return u, f"{p['label']} 下方"
    return widened, f"{first['label']} 下方（加宽到 1 个 ATR）"


def targets_for(mid: float, risk: float, over: list[dict]) -> tuple[float, str, float, str]:
    """Target 1: the first level above within 2R, else 2R; target 2: the next level within 4R, else 3R."""
    if over and over[0]["price"] < mid + 2 * risk:
        t1, t1_basis = over[0]["price"], over[0]["label"]
    else:
        t1, t1_basis = mid + 2 * risk, "2R"
    nxt = [p for p in over if p["price"] > t1 * 1.005]
    if nxt and nxt[0]["price"] < mid + 4 * risk:
        t2, t2_basis = nxt[0]["price"], nxt[0]["label"]
    else:
        t2, t2_basis = max(mid + 3 * risk, t1), "3R"
    return t1, t1_basis, t2, t2_basis


def entry(name: str, buy_point: float, f: dict, above: list[dict], anchors: list[dict], note: str,
          breakout: bool = False) -> dict:
    atr = f["atr14"]
    hi = buy_point + min(ZONE_ATR * atr, MAX_ZONE_PCT * buy_point)
    mid = (buy_point + hi) / 2
    fallback = ((buy_point - MIN_STOP_ATR * atr, "突破位下方 1 个 ATR（突破失败即离场）") if breakout
                else (mid - FALLBACK_STOP_ATR * atr, f"{FALLBACK_STOP_ATR:g} 个 ATR（附近没有合适的结构位）"))
    stop, basis = stop_for(mid, anchors, atr, fallback)
    risk = mid - stop
    t1, t1_basis, t2, t2_basis = targets_for(mid, risk, [p for p in above if p["price"] > hi])
    rr = round((t1 - mid) / risk, 1)
    return {"name": name, "buy_point": round(buy_point, 2), "zone_lo": round(buy_point, 2), "zone_hi": round(hi, 2),
            "stop": round(stop, 2), "stop_basis": basis, "stop_pct": round(stop / mid - 1, 4),
            "target1": round(t1, 2), "target1_basis": t1_basis, "target2": round(t2, 2), "target2_basis": t2_basis,
            "rr": rr, "time_stop_days": TIME_STOP.get(name, 15), "note": note,
            "warning": f"到目标 1 的空间小于止损距离（R:R {rr:.1f}），性价比低" if rr < MIN_RR else None}


def price_map(f: dict, s: dict, options: dict | None = None, estimates: dict | None = None) -> dict:
    """Levels, pivot and scenarios, entries, and reality checks from one data date."""
    atr, close = f.get("atr14"), f.get("close")
    if not atr or not close:
        return {}
    trend = trend_of(f)
    above, below = key_levels(f, s)
    out: dict = {"close": round(close, 2), "atr": round(atr, 2), "trend": trend, "vol": f.get("vol_63"),
                 "vol_pct": f.get("vol_63_pct"), "move_range": position_risk.move_range(close, f.get("vol_63")),
                 "resistances": [{**p, "price": round(p["price"], 2)} for p in above[:5]],
                 "supports": [{**p, "price": round(p["price"], 2)} for p in below[:5]], "entries": []}
    swing_above = [p for p in above if p["kind"] == "swing"]
    r1 = swing_above[0] if swing_above else None
    # The pivot is the first level whose break changes the picture: a swing low or the 50 / 200-day line
    # (the 20-day line is crossed too often to mean much).
    pivots = structural(below)
    s1 = pivots[0] if pivots else None

    if trend == "down":
        # the nearer of the first swing resistance and the 50-day line: where a downtrend is first in question
        piv = min((p for p in above if p["kind"] == "swing" or p["label"] == "50 日线"), key=lambda p: p["price"], default=None)
        if piv:
            out["pivot"] = {"price": round(piv["price"], 2), "label": piv["label"], "side": "above"}
            out["preferred"] = f"偏空：价格在 {piv['label']} {piv['price']:.2f} 之下，趋势向下" + (
                f"，下方先看 {below[0]['label']} {below[0]['price']:.2f}" if below else "") + "。"
            nxt = [p for p in above if p["price"] > piv["price"] * 1.005]
            out["alternative"] = f"放量收盘站上 {piv['price']:.2f}，结构转强，转为看多" + (
                f"，上方看 {nxt[0]['label']} {nxt[0]['price']:.2f}" if nxt else "") + "。"
    elif s1:
        out["pivot"] = {"price": round(s1["price"], 2), "label": s1["label"], "side": "below"}
        bias = "偏多" if trend == "up" else "震荡（均线方向不一致）"
        up_next = above[0] if above else None
        out["preferred"] = (f"{bias}：守住 {s1['label']} {s1['price']:.2f} 之上，" +
                            (f"上方先看 {up_next['label']} {up_next['price']:.2f}" if up_next else "上方没有明显阻力") + "。")
        lower = [p for p in pivots if p["price"] < s1["price"] * 0.995]
        out["alternative"] = f"收盘跌破 {s1['price']:.2f}，判断失效，转为偏弱" + (
            f"，下方看 {lower[0]['label']} {lower[0]['price']:.2f}" if lower else "") + "。"

    if trend != "down":
        near = [p for p in below if close - p["price"] <= MAX_PULLBACK_ATR * atr and p["kind"] in ("swing", "ma")]
        if near:
            bp = near[0]
            # the buy point is the support: the stop goes under it
            out["entries"].append(entry("回调买点", bp["price"], f, above, [bp] + structural(below[below.index(bp) + 1:]),
                                        f"回落到 {bp['label']} 附近并企稳（缩量回调、收盘守住）再考虑；有效跌破止损说明支撑失效。"))
    if r1 and r1["price"] / close - 1 <= MAX_BREAKOUT_PCT:
        name = "突破买点" if trend != "down" else "反转确认"
        note = ("放量（量比 ≥ 1.5 倍）收盘站上阻力才算有效突破；冲高回落、缩量站上都不算。" if trend != "down"
                else "下降趋势中只在放量收复阻力、结构转强后才考虑做多。")
        # under the base the breakout came out of (its last swing low / 50-day line), else the failed-breakout level
        out["entries"].append(entry(name, r1["price"], f, [p for p in above if p["price"] > r1["price"]], structural(below), note,
                                    breakout=True))
    if trend == "down" and not out["entries"]:
        out["note"] = "下降趋势中，近处没有可确认的反转位置，不给做多的买点。"

    front = ((options or {}).get("expiries") or {}).get("front") or {}
    if (options or {}).get("quality") == "ok" and front.get("straddle_move"):
        m = front["straddle_move"]
        out["expected_move"] = {"move": m, "expiry": front.get("expiry"), "low": round(close * (1 - m), 2),
                                "high": round(close * (1 + m), 2)}
    pt = (estimates or {}).get("price_targets") or {}
    if pt.get("mean"):
        out["analyst_targets"] = {k: pt.get(k) for k in ("low", "median", "mean", "high")}
    return out


def status(pm: dict, price: float) -> dict:
    """Live state against the stored map: per entry, and against the pivot. Levels never move here."""
    out: dict = {"entries": []}
    for e in pm.get("entries") or []:
        lo, hi = e["zone_lo"], e["zone_hi"]
        if lo <= price <= hi:
            st, text = "in_zone", "现价在买入区间内" + ("（仍需放量收盘确认）" if e["name"] != "回调买点" else "（看是否企稳）")
        elif e["name"] == "回调买点":
            if price > hi:
                st, text = "waiting", f"等回调：距买点 {(lo / price - 1) * 100:+.1f}%"
            elif price > e["stop"]:
                st, text = "below", f"跌到买点下方 {(1 - price / lo) * 100:.1f}%，等收盘重新站回 {lo:.2f}"
            else:
                st, text = "failed", f"已跌破止损 {e['stop']:.2f}，这个回调买点失效"
        elif price < lo:
            st, text = "waiting", f"未突破：距买点 {(lo / price - 1) * 100:+.1f}%"
        else:
            st, text = "extended", f"已脱离买入区间（高于上沿 {(price / hi - 1) * 100:.1f}%），不追；回到 {hi:.2f} 以下再看"
        out["entries"].append({"name": e["name"], "state": st, "text": text})
    piv = pm.get("pivot")
    if piv:
        broken = price < piv["price"] if piv["side"] == "below" else price > piv["price"]
        out["pivot_broken"] = broken
        if broken:
            out["pivot_text"] = ("现价已跌破多空分界，若收盘确认，按备选情景处理" if piv["side"] == "below"
                                 else "现价已站上多空分界，若收盘确认，反转情景开始生效")
    return out


def locked_plan(pm: dict, fill: float, opened_on: date) -> dict | None:
    """The plan a recorded buy starts from: the entry whose zone holds the fill, else stop and
    targets computed the same way from the fill itself (a buy outside any zone still gets a plan)."""
    e = next((x for x in pm.get("entries") or [] if x["zone_lo"] <= fill <= x["zone_hi"]), None)
    if e:
        name, stop, basis, t1, b1, t2, b2 = (e["name"], e["stop"], e["stop_basis"], e["target1"], e["target1_basis"],
                                             e["target2"], e["target2_basis"])
    else:
        atr = pm.get("atr")
        if not atr:
            return None
        pts = (pm.get("resistances") or []) + (pm.get("supports") or [])
        above = sorted((p for p in pts if p["price"] > fill), key=lambda p: p["price"])
        below = sorted((p for p in pts if p["price"] < fill), key=lambda p: -p["price"])
        stop, basis = stop_for(fill, structural(below), atr,
                               (fill - FALLBACK_STOP_ATR * atr, f"{FALLBACK_STOP_ATR:g} 个 ATR（附近没有合适的结构位）"))
        t1, b1, t2, b2 = targets_for(fill, fill - stop, above)
        name = "按成交价"
    return {"from": name, "stop": round(stop, 2), "stop_basis": basis, "target1": round(t1, 2), "target1_basis": b1,
            "target2": round(t2, 2), "target2_basis": b2, "time_stop_days": TIME_STOP.get(name, 15),
            "opened_on": opened_on.isoformat(), "map_asof": pm.get("asof"), "risk_pct": round(stop / fill - 1, 4),
            "in_zone": e is not None, "history": []}


def trail_stop(top_close: float) -> float:
    return round(TRAIL_KEEP * top_close, 2)


def holding_plan(pm: dict, fill: float, opened_on: date, market: dict | None = None) -> dict:
    """The plan of a recorded buy: the 20 % trailing stop from the fill; the price map's levels at the
    buy (`locked_plan`) are kept as references only; `market`: the market filter at the buy."""
    ref = locked_plan(pm, fill, opened_on) if pm else None
    plan = {"policy": TRAIL_POLICY, "stop": trail_stop(fill), "stop_basis": "成交价回落 20%（第一个收盘后按最高收盘计）",
            "opened_on": opened_on.isoformat(), "map_asof": (pm or {}).get("asof"), "risk_pct": round(TRAIL_KEEP - 1, 4),
            "history": []}
    if ref:
        plan["ref"] = {k: ref[k] for k in ("from", "stop", "stop_basis", "target1", "target1_basis", "target2",
                                           "target2_basis", "in_zone")}
    if market:
        plan["market_off_at_buy"] = bool(market["off"])
    return plan


def adopt_trail(plan: dict, fill: float, asof: date) -> dict:
    """An open trade under the earlier plan moves to the trailing stop (the user's decision of 2026-10-31);
    the earlier plan's levels and flags are kept under 'previous'."""
    prev = {k: v for k, v in plan.items() if k != "history"}
    new = {"policy": TRAIL_POLICY, "stop": trail_stop(fill), "stop_basis": "成交价回落 20%",
           "opened_on": plan.get("opened_on"), "map_asof": plan.get("map_asof"), "risk_pct": round(TRAIL_KEEP - 1, 4),
           "previous": prev, "history": list(plan.get("history") or [])}
    if "target1" in prev:
        new["ref"] = {k: prev.get(k) for k in ("from", "stop", "stop_basis", "target1", "target1_basis", "target2",
                                               "target2_basis", "in_zone")}
    new["history"].append({"date": asof.isoformat(), "text": "持仓计划改为回落 20% 卖出（2026-10-31 你的决定）："
                           "不再用初始止损、目标 1 和吊灯止损，也没有 60 日上限"})
    return new


def is_core(ticker: str) -> bool:
    return ticker.upper() in CORE_TICKERS


def core_plan(opened_on: date, market: dict | None = None, previous: dict | None = None) -> dict:
    plan = {"policy": CORE_POLICY, "stop": None, "stop_basis": CORE_BASIS, "opened_on": opened_on.isoformat(), "history": []}
    if market:
        plan["market_off_at_buy"] = bool(market["off"])
    if previous:
        plan["previous"] = {k: v for k, v in previous.items() if k != "history"}
        plan["history"] = list(previous.get("history") or [])
    return plan


def manage_core(plan: dict, market: dict | None, asof: date) -> list[str]:
    """The core's only exit: the market filter turning off (sell at the next open, to cash), recorded once per episode
    as plan['filter_off']; cleared when it turns on again (the rule buys back)."""
    msgs: list[str] = []
    if not market:
        return msgs
    if market["off"] and not plan.get("filter_off"):
        plan["filter_off"] = str(market.get("since") or market.get("month_end") or asof)
        msgs.append("大盘过滤转为避险（SPY 月末收盘低于 10 个月均值）：核心仓按规则下一个交易日开盘卖出、转现金，"
                    "过滤恢复后再买回")
    elif not market["off"] and plan.get("filter_off"):
        plan["filter_off_previous"] = plan.pop("filter_off")
        msgs.append("大盘过滤恢复正常：核心仓规则可以重新持有")
    for m in msgs:
        plan.setdefault("history", []).append({"date": asof.isoformat(), "text": m})
    return msgs


def core_step(plan: dict) -> str:
    if plan.get("filter_off"):
        return f"⚠️ 大盘过滤 {plan['filter_off']} 转为避险：核心仓按规则下一个交易日开盘卖出、转现金"
    return "核心仓：持有，大盘过滤避险时才卖出（不设回落止损，不占卫星仓额度）"


def manage(plan: dict, dates: list[date], closes: list[float], asof: date) -> tuple[float, str, list[str]]:
    """Today's stop for an open trade: 80 % of the highest close since the buy (`closes` start on the
    buy day; before the first close, 80 % of the fill). The first close below the stop in force is the
    sell signal (sell at the next open, as in the replay), recorded once as plan['stop_hit'] with its
    date; every session since the buy is checked, so a missed day is still caught.
    Changes are appended to plan['history']; returns (stop, stop basis, messages)."""
    msgs: list[str] = []
    stop, basis = plan["stop"], plan["stop_basis"]
    top = None
    for d, c in zip(dates, closes):
        if c is None:
            continue
        top = c if top is None else max(top, c)
        if c < trail_stop(top) and not plan.get("stop_hit"):
            plan["stop_hit"] = d.isoformat()
            msgs.append(f"{d:%m-%d} 收盘 {c:.2f} 低于回落止损 {trail_stop(top):.2f}（买入以来最高收盘 {top:.2f} 的 80%）："
                        "按计划下一个交易日开盘卖出全部，卖出后记录（/sell 或「我的交易」）")
    if top is not None:
        stop, basis = trail_stop(top), f"{TRAIL_BASIS}（最高收盘 {top:.2f}）"
    if plan.get("stop_now") is not None and stop >= plan["stop_now"] * 1.05:     # smaller daily moves are not pushed
        msgs.append(f"止损由 {plan['stop_now']:.2f} 上移到 {stop:.2f}（{basis}）")
    plan["stop_now"], plan["stop_now_basis"] = stop, basis
    for m in msgs:
        plan.setdefault("history", []).append({"date": asof.isoformat(), "text": m})
    return stop, basis, msgs


def exit_plan(plan: dict, remaining: float, stop: float | None) -> list[dict]:
    """The exit stages with their reasoning: one stage, the trailing stop for the whole position;
    'due' once a close went below it (shares already sold leave fewer shares on the same rule)."""
    out = []
    if plan.get("stop_hit") and remaining > 0:
        out.append({"stage": "回落止损触发", "price": None, "fraction": "全部", "sell_now": remaining, "suggest": remaining,
                    "state": "due",
                    "why": f"{plan['stop_hit']} 收盘低于买入以来最高收盘的 80%，按计划下一个交易日开盘卖出全部"
                           "（坚持计划：不因为反弹或希望而拖延）"})
    out.append({"stage": "全部仓位", "price": stop, "fraction": "全部", "sell_now": 0.0, "suggest": remaining,
                "state": "pending",
                "why": "收盘低于买入以来最高收盘的 80% 时，下一个交易日开盘卖出全部；止损只升不降，不分批、不设目标、"
                       "不设持有期限（1999–2026 年回放里唯一同时降低回撤和最差交易、两段夏普都高于一直持有的卖法）"})
    return out


def due_advice(st: dict, price: float | None, stop: float | None) -> str:
    """What to do at a reached exit stage: how many shares, when."""
    return (f"{st['stage']}：建议卖出余下 {st['sell_now']:g} 股" + (f"（现价 {price:.2f}）" if price else "")
            + "，在下一个交易日开盘（或尽快）卖出")


# ── stored per data date ──

async def get_map(ticker: str, refresh: bool = False, before: date | None = None) -> dict | None:
    """The price map for the latest data date (or the last one before `before`: what was known
    when a buy was made); computed and stored on first use."""
    from scout import db, research_data, structure

    feat = await db.fetch_one("SELECT date, payload FROM scout.features_daily WHERE ticker = :t AND date < :b "
                              "ORDER BY date DESC LIMIT 1", {"t": ticker, "b": before or date(9999, 1, 1)})
    if not feat:
        return None
    if not refresh:
        row = await db.fetch_one("SELECT payload FROM scout.price_levels WHERE ticker = :t AND asof = :d AND version = :v",
                                 {"t": ticker, "d": feat["date"], "v": MAP_VERSION})
        # a map made from a mid-session bar is stale once the day's final close is stored
        if row and row["payload"].get("close") == round((feat["payload"] or {}).get("close") or 0, 2):
            return row["payload"]
    bars = await db.fetch_all(
        "SELECT * FROM (SELECT date, open, high, low, close, volume FROM scout.bars_daily WHERE ticker = :t AND date <= :d "
        "ORDER BY date DESC LIMIT 260) x ORDER BY date", {"t": ticker, "d": feat["date"]})
    opt = await research_data.latest(ticker, "options", feat["date"])
    est = await research_data.latest(ticker, "estimates", feat["date"])
    pm = price_map(feat["payload"] or {}, structure.compute(bars), (opt or {}).get("payload"), (est or {}).get("payload"))
    if not pm:
        return None
    pm.update(version=MAP_VERSION, asof=str(feat["date"]), computed_at=datetime.now(timezone.utc).isoformat(timespec="minutes"))
    from scout.config import get_scout_settings

    if get_scout_settings().scout_db_read_only:     # prod_read inspection: compute, never store
        return pm
    await db.execute(
        "INSERT INTO scout.price_levels (ticker, asof, version, payload) VALUES (:t, :d, :v, CAST(:p AS JSONB)) "
        "ON CONFLICT (ticker, asof, version) DO UPDATE SET payload = EXCLUDED.payload, created_at = now()",
        {"t": ticker, "d": feat["date"], "v": MAP_VERSION, "p": db.jsonb(pm)})
    return pm

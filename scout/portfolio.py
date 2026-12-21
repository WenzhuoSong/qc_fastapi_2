"""The user's side: account settings, position sizing, trade journal, concentration.

Scout never trades. The journal is what the user says they did (ticker, date,
fill, shares), so the scoreboard of the rules and the user's own results can be
compared. Stops and targets are the system's: set from the price map at the buy
and advanced after each close (`manage_trade`). Sizing is fixed-fractional: risk
a set share of the account between entry and stop.
"""
from __future__ import annotations

import logging
import math
from collections import Counter
from datetime import date

from scout import db, position_risk

logger = logging.getLogger("scout.portfolio")

DEFAULTS = {"account_size": None, "risk_pct": 0.01, "max_position_pct": 0.20, "vol_budget_pct": position_risk.VOL_BUDGET,
            "satellite_max_pct": 0.25}
# Core / satellite (the user's decision, 2026-10-31): the journal's open trades are the satellite (single stocks);
# the rest of the account is the core, held outside Scout. The satellite's market value is capped at
# satellite_max_pct of the account: no proven edge yet (the only rule in forward test reports around 2027-04),
# so its size is a loss budget, not a return target.
SECTOR_CROWDED = 3       # this many open ideas/trades in one sector is one bet, not several
INDUSTRY_CROWDED = 2
COOLDOWN_SESSIONS = 10   # a buy this soon after a losing exit in the same sub-industry is flagged (the user's rule, 2026-11-01)


# ── Settings ──

async def get_settings() -> dict:
    """Saved settings over the defaults, plus 'satellite_used': the open trades' market value now."""
    rows = await db.fetch_all("SELECT key, value FROM scout.user_settings WHERE key = ANY(:k)", {"k": list(DEFAULTS)})
    held = await trades(open_only=True)
    quantities = Counter()
    for t in held:
        quantities[t["ticker"]] += metrics(t)["remaining"]
    return {**DEFAULTS, **{r["key"]: r["value"] for r in rows}, "satellite_used": satellite_value(held),
            "core_used": core_value(held), "held_qty": dict(quantities)}


def satellite_value(open_rows: list[dict]) -> float:
    """Market value of the remaining shares of open trades (last close, else the fill); core ETFs excluded."""
    from scout import levels

    return position_value([t for t in open_rows if not levels.is_core(t["ticker"])])


def core_value(open_rows: list[dict]) -> float:
    from scout import levels

    return position_value([t for t in open_rows if levels.is_core(t["ticker"])])


def position_value(open_rows: list[dict]) -> float:
    total = 0.0
    for t in open_rows:
        m = metrics(t)
        total += (m.get("price") or t["entry_price"]) * m["remaining"]
    return total


def satellite(settings: dict) -> dict | None:
    """The satellite against its cap: used, cap and room in dollars, share of the account."""
    account, cap = settings.get("account_size"), settings.get("satellite_max_pct")
    if not account or not cap or settings.get("satellite_used") is None:
        return None
    used = settings["satellite_used"]
    return {"used": used, "pct": used / account, "cap_pct": cap, "cap": account * cap, "room": max(0.0, account * cap - used),
            "over": used > account * cap}


async def save_settings(values: dict) -> None:
    rows = [{"k": k, "v": db.jsonb(v)} for k, v in values.items() if k in DEFAULTS]
    await db.execute_many(
        "INSERT INTO scout.user_settings (key, value, updated_at) VALUES (:k, CAST(:v AS JSONB), now()) "
        "ON CONFLICT (key) DO UPDATE SET value = EXCLUDED.value, updated_at = now()", rows)


# ── Sizing ──

def core_room(settings):
    account = settings.get("account_size")
    if not account or "core_used" not in settings or settings.get("satellite_max_pct") is None:
        return None
    return max(0, account - max(account * settings["satellite_max_pct"], settings["satellite_used"]) - settings["core_used"])


def size(entry: float, stop: float, settings: dict, vol: float | None = None, *, ticker=None) -> dict | None:
    """Shares so that a stop-out loses risk_pct of the account, capped by max_position_pct, given
    the stock's 63-day volatility by vol_budget_pct: the position's typical monthly move (1σ) costs at
    most that share of the account (Magee's composite leverage; the risk study's 1 / past-volatility weights),
    and by the satellite's room left under satellite_max_pct (when settings carry 'satellite_used')."""
    from scout import levels
    if ticker and levels.is_core(ticker):
        return None
    existing = settings.get("held_qty", {}).get(ticker, 0)
    risk_per_share = entry - stop
    account = settings.get("account_size")
    if risk_per_share <= 0 or entry <= 0:
        return None
    if not account:
        return {"configured": False, "shares_per_1k": math.floor(1000 / risk_per_share), "risk_per_share": risk_per_share,
                "vol": vol}
    budget = account * settings["risk_pct"]
    shares = math.floor(budget / risk_per_share)
    limits = {"position": max(0, math.floor(account * settings["max_position_pct"] / entry - existing))}
    vcap = position_risk.vol_cap_shares(entry, vol, account, settings.get("vol_budget_pct") or position_risk.VOL_BUDGET)
    if vcap is not None:
        limits["vol"] = max(0, math.floor(vcap - existing))
    sat = satellite({**settings, "account_size": account})
    if sat:
        room = min(sat["room"], max(0, account - settings.get("core_used", 0) - sat["used"]))
        limits["satellite"] = math.floor(room / entry)
    limit = min(limits, key=limits.get)
    capped = limit if shares > limits[limit] else None
    shares = min(shares, limits[limit])
    out = {"configured": True, "shares": shares, "notional": shares * entry, "pct_of_account": shares * entry / account,
           "risk_usd": shares * risk_per_share, "risk_pct": settings["risk_pct"], "capped": capped,
           "risk_per_share": risk_per_share, "vol": vol, "satellite_room": sat["room"] if sat else None}
    if vol:
        out["month_move_usd"] = shares * entry * position_risk.monthly_sigma(vol)
    return out


def holding_stop(entry: float) -> float:
    """The stop a buy at `entry` starts with under the holdings plan (20 % below), used for sizing."""
    from scout import levels

    return levels.trail_stop(entry)


def opp_vol(o: dict) -> float | None:
    """The 63-day volatility on an opportunity's signal day (cards from before it was stored: none)."""
    return ((o.get("evidence") or {}).get("price") or {}).get("vol_63")


def size_text(sz: dict | None) -> str | None:
    if not sz:
        return None
    if not sz["configured"]:
        return (f"每承担 $1,000 风险约 {sz['shares_per_1k']} 股（按回落 20% 止损，每股风险 {sz['risk_per_share']:.2f}；"
                "在「我的交易」设置账户后按比例计算）")
    text = (f"按单笔风险 {sz['risk_pct'] * 100:.1f}%（回落 20% 止损）：约 {sz['shares']} 股，${sz['notional']:,.0f}"
            f"（占账户 {sz['pct_of_account'] * 100:.0f}%），止损亏损约 ${sz['risk_usd']:,.0f}")
    if sz.get("month_move_usd"):
        text += f"，一个月的正常波动（1σ）约 ±${sz['month_move_usd']:,.0f}"
    if sz["capped"] == "satellite" and not sz["shares"]:
        return f"卫星仓已到上限（剩余额度 ${sz['satellite_room']:,.0f}），按计划不新买入个股"
    if sz["capped"] == "satellite":
        text += f"；已按卫星仓剩余额度 ${sz['satellite_room']:,.0f} 截断"
    elif sz["capped"] == "vol":
        text += f"；已按波动上限截断（年化波动 {sz['vol'] * 100:.0f}%，波动越大仓位越小）"
    elif sz["capped"]:
        text += "；已按单只仓位上限截断"
    return text


# ── Journal ──

def merge_lot(held: dict, t: dict) -> dict:
    """A core ETF bought again joins the open position (user's request 2026-11-07): shares added, entry = the
    weighted average cost, first buy date kept; every buy stays listed in plan['lots']."""
    plan = dict(held.get("plan") or {})
    lots = list(plan.get("lots") or [{"date": held["opened_on"].isoformat(), "price": held["entry_price"],
                                      "shares": held["shares"], "note": held.get("note")}])
    lots.append({"date": t["opened_on"].isoformat(), "price": t["entry_price"], "shares": t["shares"], "note": t.get("note") or None})
    shares = held["shares"] + t["shares"]
    entry = (held["entry_price"] * held["shares"] + t["entry_price"] * t["shares"]) / shares
    plan["lots"] = lots
    plan.setdefault("history", []).append({"date": t["opened_on"].isoformat(), "text":
                                           f"加仓 {t['shares']:g} 股 @ {t['entry_price']:.2f}，合并后 {shares:g} 股，平均成本 {entry:.2f}"})
    note = "；".join(x for x in (held.get("note"), f"{t['opened_on']:%m-%d} 加仓：{t['note']}" if t.get("note") else None) if x)
    return {"shares": shares, "entry_price": entry, "plan": plan, "note": note or None}


async def add_trade(t: dict) -> int:
    """Record a buy; a core ETF already held (with no partial sells, whose P&L the average cost would change)
    is added to that position instead of opening a second one."""
    from scout import levels

    ticker = t["ticker"].upper().strip()
    if levels.is_core(ticker):
        held = await db.fetch_one(
            "SELECT * FROM scout.trades t WHERE ticker = :t AND closed_on IS NULL "
            "AND NOT EXISTS (SELECT 1 FROM scout.trade_sells s WHERE s.trade_id = t.id) ORDER BY opened_on, id LIMIT 1",
            {"t": ticker})
        if held:
            m = merge_lot(held, {**t, "ticker": ticker})
            await db.execute("UPDATE scout.trades SET shares = :n, entry_price = :p, note = :note, plan = CAST(:plan AS JSONB), "
                             "updated_at = now() WHERE id = :id",
                             {"n": m["shares"], "p": m["entry_price"], "note": m["note"], "plan": db.jsonb(m["plan"]), "id": held["id"]})
            return held["id"]
    row = await db.execute_returning(
        "INSERT INTO scout.trades (ticker, opportunity_id, opened_on, entry_price, shares, stop, target, note, plan) "
        "VALUES (:ticker, :opp, :opened, :entry, :shares, :stop, :target, :note, CAST(:plan AS JSONB)) RETURNING id",
        {"ticker": t["ticker"].upper().strip(), "opp": t.get("opportunity_id") or None, "opened": t["opened_on"],
         "entry": t["entry_price"], "shares": t["shares"], "stop": t.get("stop"), "target": t.get("target"),
         "note": t.get("note") or None, "plan": db.jsonb(t["plan"]) if t.get("plan") else None})
    return row["id"]


async def manage_trade(t: dict) -> list[str]:
    """Set an open trade's stop from its plan (the 20 % trailing stop, created at the first run;
    a trade under the earlier plan is moved to it), as the system manages it; returns what changed today."""
    from scout import levels, market_filter

    plan = t.get("plan") or {}
    bars = await db.fetch_all("SELECT date, close FROM scout.bars_daily WHERE ticker = :t AND date >= :d ORDER BY date",
                              {"t": t["ticker"], "d": t["opened_on"]})
    asof = bars[-1]["date"] if bars else t["opened_on"]
    msgs: list[str] = []
    if levels.is_core(t["ticker"]):
        return await manage_core_trade(t, plan, asof)
    if plan.get("policy") != levels.TRAIL_POLICY:
        if "target1" in plan:                 # a trade from before 2026-10-31
            plan = levels.adopt_trail(plan, t["entry_price"], asof)
            msgs.append("持仓计划已改为回落 20% 卖出（不再用目标 1、吊灯止损和 60 日上限）")
        else:                                 # a new trade (a sell note alone does not make a plan)
            pm = await levels.get_map(t["ticker"], before=t["opened_on"]) or {}
            market = await market_filter.current(date.fromordinal(t["opened_on"].toordinal() - 1))
            plan = {**levels.holding_plan(pm, t["entry_price"], t["opened_on"], market), "history": plan.get("history", []),
                    **({"thesis": plan["thesis"]} if plan.get("thesis") else {})}
            if plan.get("market_off_at_buy"):
                msgs.append("买入时大盘过滤处于避险（SPY 月末收盘低于 10 个月均值），按计划这段时间不新买入；"
                            "这笔仍按回落 20% 管理")
            loss = await recent_loss_same_industry(t)
            if loss:
                plan["after_loss_same_industry"] = loss
                msgs.append(f"买入前 {loss['sessions']} 个交易日刚在同一细分行业（{loss['industry']}）亏损卖出 {loss['ticker']}"
                            f"（{loss['pnl_pct']:+.1%}）：冷却期 {COOLDOWN_SESSIONS} 个交易日内不再买同一细分行业，"
                            "先确认这不是想把亏的赚回来")
    stop, _, changed = levels.manage(plan, [b["date"] for b in bars], [b["close"] for b in bars], asof)
    msgs += changed
    th = plan.get("thesis") or {}
    if th.get("falsify_price") and bars and not th.get("broken_on"):     # the user's own invalidation, not a sell signal
        c, lvl = bars[-1]["close"], th["falsify_price"]
        if (c < lvl) if th.get("falsify_below", True) else (c > lvl):
            th["broken_on"] = asof.isoformat()
            msgs.append(f"你写的证伪条件触发：收盘 {c:.2f} {'跌破' if th.get('falsify_below', True) else '涨破'} {lvl:.2f}"
                        f"（{th.get('falsification') or ''}）。这不是卖出信号，持仓仍按回落 20% 管理；请重新审视买入理由")
    # ch. 43 of Edwards & Magee, stick to your guns: an outstanding sell signal is repeated on its 2nd and 5th session
    due = position_risk.adherence({**t, "plan": plan}, [], asof).get("signal")
    if due and due["sessions"] in (2, 5):
        msgs.append(due["text"])
    for m in msgs:
        if m not in changed:
            plan.setdefault("history", []).append({"date": asof.isoformat(), "text": m})
    await db.execute("UPDATE scout.trades SET stop = :s, target = NULL, plan = CAST(:p AS JSONB), updated_at = now() WHERE id = :id",
                     {"s": stop, "p": db.jsonb(plan), "id": t["id"]})
    return msgs


async def manage_core_trade(t: dict, plan: dict, asof: date) -> list[str]:
    """A core ETF: moved to the core plan on its first run (a trailing-stop plan is kept under 'previous'), then
    only the market filter decides."""
    from scout import levels, market_filter

    msgs: list[str] = []
    if plan.get("policy") != levels.CORE_POLICY:
        at_buy = await market_filter.current(date.fromordinal(t["opened_on"].toordinal() - 1))
        plan = levels.core_plan(t["opened_on"], at_buy, previous=plan if plan.get("policy") else None)
        msgs.append(f"{t['ticker']} 归入核心仓：不设回落 20% 止损、不占卫星仓额度，按大盘过滤管理（避险时卖出转现金）")
        plan["history"].append({"date": asof.isoformat(), "text": msgs[-1]})
    msgs += levels.manage_core(plan, await market_filter.current(asof), asof)
    await db.execute("UPDATE scout.trades SET stop = NULL, target = NULL, plan = CAST(:p AS JSONB), updated_at = now() WHERE id = :id",
                     {"p": db.jsonb(plan), "id": t["id"]})
    return msgs


async def recent_loss_same_industry(t: dict) -> dict | None:
    """A trade in the same sub-industry closed at a loss within COOLDOWN_SESSIONS sessions before this buy."""
    from scout.intraday import sessions_since

    ind = await db.fetch_one("SELECT industry FROM scout.instruments WHERE ticker = :t", {"t": t["ticker"]})
    if not ind or not ind["industry"]:
        return None
    rows = await db.fetch_all(
        "SELECT x.ticker, x.closed_on, x.entry_price, x.exit_price FROM scout.trades x JOIN scout.instruments i USING (ticker) "
        "WHERE i.industry = :ind AND x.id <> :id AND x.closed_on IS NOT NULL AND x.closed_on <= :d "
        "AND x.exit_price < x.entry_price ORDER BY x.closed_on DESC",
        {"ind": ind["industry"], "id": t.get("id") or 0, "d": t["opened_on"]})
    for r in rows:
        n = sessions_since(r["closed_on"], t["opened_on"])
        if n <= COOLDOWN_SESSIONS:
            return {"ticker": r["ticker"], "closed_on": str(r["closed_on"]), "sessions": n, "industry": ind["industry"],
                    "pnl_pct": r["exit_price"] / r["entry_price"] - 1}
    return None


async def manage_open_trades() -> list[dict]:
    """After the close: every open trade's system stop / target; [{ticker, messages}] for the push."""
    out = []
    for t in await db.fetch_all("SELECT * FROM scout.trades WHERE closed_on IS NULL ORDER BY id"):
        try:
            msgs = await manage_trade(t)
        except Exception:
            logger.exception("managing trade %s failed", t["id"])
            continue
        if msgs:
            out.append({"ticker": t["ticker"], "messages": msgs})
    return out


async def sells(trade_id: int) -> list[dict]:
    return await db.fetch_all("SELECT * FROM scout.trade_sells WHERE trade_id = :id ORDER BY sold_on, id", {"id": trade_id})


async def _note(trade_id: int, text: str, on: date) -> None:
    await db.execute("UPDATE scout.trades SET plan = jsonb_set(coalesce(plan, '{}'::jsonb), '{history}', "
                     "coalesce(plan->'history', '[]'::jsonb) || CAST(:h AS JSONB)) WHERE id = :id",
                     {"h": db.jsonb([{"date": on.isoformat(), "text": text}]), "id": trade_id})


async def _settle(trade_id: int) -> dict:
    """Close the trade when nothing remains (exit = average sell), reopen it otherwise; then manage it."""
    t = await db.fetch_one("SELECT * FROM scout.trades WHERE id = :id", {"id": trade_id})
    rows = await sells(trade_id)
    n = sum(r["shares"] for r in rows)
    if rows and n >= t["shares"] - 1e-9:
        avg = sum(r["shares"] * r["price"] for r in rows) / n
        await db.execute("UPDATE scout.trades SET exit_price = :p, closed_on = :d, updated_at = now() WHERE id = :id",
                         {"p": avg, "d": max(r["sold_on"] for r in rows), "id": trade_id})
    else:
        await db.execute("UPDATE scout.trades SET exit_price = NULL, closed_on = NULL, updated_at = now() WHERE id = :id",
                         {"id": trade_id})
        await manage_trade(await db.fetch_one("SELECT * FROM scout.trades WHERE id = :id", {"id": trade_id}))
    return {"remaining": t["shares"] - n, "closed": bool(rows) and n >= t["shares"] - 1e-9}


async def add_sell(trade_id: int, sold_on: date, price: float, shares: float | None, note: str = "") -> dict:
    """Record a sell (all remaining shares when `shares` is None). Raises ValueError on bad input."""
    t = await db.fetch_one("SELECT * FROM scout.trades WHERE id = :id", {"id": trade_id})
    if not t or t["closed_on"]:
        raise ValueError("这笔持仓不存在或已平仓")
    remaining = t["shares"] - sum(r["shares"] for r in await sells(trade_id))
    shares = remaining if shares is None else shares
    if price <= 0 or shares <= 0 or shares > remaining + 1e-9:
        raise ValueError(f"卖出股数须在 0 到剩余 {remaining:g} 股之间，价格须为正数")
    if sold_on < t["opened_on"]:
        raise ValueError("卖出日期早于买入日期")
    await db.execute("INSERT INTO scout.trade_sells (trade_id, sold_on, price, shares, note) VALUES (:t, :d, :p, :n, :note)",
                     {"t": trade_id, "d": sold_on, "p": price, "n": shares, "note": note or None})
    left = remaining - shares
    await _note(trade_id, f"卖出 {shares:g} 股 @ {price:.2f}（{price / t['entry_price'] - 1:+.1%}），剩余 {left:g} 股", sold_on)
    return {**await _settle(trade_id), "ticker": t["ticker"], "shares": shares, "price": price}


async def delete_sell(sell_id: int) -> None:
    row = await db.execute_returning("DELETE FROM scout.trade_sells WHERE id = :id RETURNING trade_id, sold_on, shares, price", {"id": sell_id})
    if row:
        await _note(row["trade_id"], f"撤销卖出记录 {row['shares']:g} 股 @ {row['price']:.2f}", row["sold_on"])
        await _settle(row["trade_id"])


async def delete_trade(trade_id: int) -> None:
    await db.execute("DELETE FROM scout.trades WHERE id = :id", {"id": trade_id})


async def trades(open_only: bool | None = None) -> list[dict]:
    where = "" if open_only is None else ("WHERE t.closed_on IS NULL" if open_only else "WHERE t.closed_on IS NOT NULL")
    return await db.fetch_all(
        f"""SELECT t.*, i.name, i.sector, i.industry, b.close AS last_close, b.date AS last_date,
                   coalesce(sl.sold, 0) AS sold_shares, coalesce(sl.value, 0) AS sold_value
            FROM scout.trades t
            LEFT JOIN scout.instruments i USING (ticker)
            LEFT JOIN LATERAL (SELECT close, date FROM scout.bars_daily WHERE ticker = t.ticker ORDER BY date DESC LIMIT 1) b ON true
            LEFT JOIN LATERAL (SELECT sum(shares) AS sold, sum(shares * price) AS value FROM scout.trade_sells
                               WHERE trade_id = t.id) sl ON true
            {where} ORDER BY coalesce(t.closed_on, t.opened_on) DESC, t.id DESC""")


def sold(t: dict) -> tuple[float, float]:
    """(shares sold, proceeds); a trade closed before partial sells existed counts as one sell at its exit."""
    n, v = t.get("sold_shares") or 0.0, t.get("sold_value") or 0.0
    if t.get("closed_on") and not n and t.get("exit_price"):
        return t["shares"], t["shares"] * t["exit_price"]
    return n, v


def metrics(t: dict) -> dict:
    """P&L of one trade: realized on the shares sold plus, while open, the rest at the last close."""
    n_sold, proceeds = sold(t)
    remaining = max(0.0, t["shares"] - n_sold)
    price = t.get("exit_price") if t.get("closed_on") else t.get("last_close")
    out: dict = {"price": price, "remaining": remaining, "sold": n_sold}
    realized = proceeds - n_sold * t["entry_price"]
    if price is None and remaining:
        return out
    pnl = realized + ((price - t["entry_price"]) * remaining if remaining else 0.0)
    out.update(pnl=pnl, realized=realized, pnl_pct=pnl / (t["entry_price"] * t["shares"]))
    # R is measured against the initial stop; the stop the system has raised since only sets the open risk
    pl = t.get("plan") or {}
    first = (pl.get("previous") or {}).get("stop") or pl.get("stop") or t.get("stop")
    if first and t["entry_price"] > first and pl.get("policy") != "core_filter":
        out["r"] = pnl / ((t["entry_price"] - first) * t["shares"])
    if t.get("stop") and price and not t.get("closed_on"):
        out["open_risk"] = max(0.0, (price - t["stop"]) * remaining)
        out["to_stop"] = t["stop"] / price - 1
    return out


def journal_summary(closed: list[dict]) -> dict:
    ms = [metrics(t) for t in closed]
    pnl = [m["pnl"] for m in ms if "pnl" in m]
    rs = [m["r"] for m in ms if "r" in m]
    if not pnl:
        return {"n": 0}
    return {"n": len(pnl), "win_rate": sum(p > 0 for p in pnl) / len(pnl), "total_pnl": sum(pnl),
            "avg_r": sum(rs) / len(rs) if rs else None}


# ── Concentration ──

def concentration(items: list[dict]) -> list[str]:
    """items: {ticker, sector, industry, source}; warnings when one sector or industry dominates."""
    out = []
    for field, limit, label in (("sector", SECTOR_CROWDED, "板块"), ("industry", INDUSTRY_CROWDED, "细分行业")):
        counts = Counter(i.get(field) for i in items if i.get(field))
        for name, n in counts.most_common():
            if n >= limit:
                names = "、".join(sorted({i["ticker"] for i in items if i.get(field) == name}))
                out.append(f"{label}「{name}」同时有 {n} 个（{names}），走势高度相关，实际上接近一笔仓位")
    return out


# ── Holdings risk (Edwards & Magee ch. 31, 38, 41–43) ──

def stress(rows, account):
    """Static shocks to observed long exposure. No assumption of fills at stop prices."""
    from scout import levels

    exposure = Counter()
    missing = []
    for t in rows:
        m = metrics(t)
        if not m.get("price"):
            missing.append(t["ticker"])
            continue
        exposure["核心" if levels.is_core(t["ticker"]) else "卫星"] += m["price"] * m["remaining"]
    loss = exposure["核心"] * .10 + exposure["卫星"] * .20
    return {"假设": "核心跌10%、卫星跌20%，同时发生，未假设止损成交，非最大损失或预测",
            "范围": "仅 Scout 有收盘价的余仓，未含外部 B0 或挂单", "缺价": missing,
            "模拟亏损美元": round(loss, 2), "占账户": loss / account if account and not missing else None}


async def holdings_risk(open_rows: list[dict], account: float | None) -> dict:
    """The open positions' volatility with correlations (last 63 sessions), risk tiers and
    outstanding sell signals."""
    today = date.today()
    values, returns, tiers = {}, {}, {}
    for t in open_rows:
        m = metrics(t)
        if m.get("price") and m["remaining"]:
            values[t["ticker"]] = values.get(t["ticker"], 0.0) + m["price"] * m["remaining"]
    closes = {}
    for tk in values:
        rows = await db.fetch_all("SELECT date, close FROM scout.bars_daily WHERE ticker = :t ORDER BY date DESC LIMIT 64",
                                  {"t": tk})
        closes[tk] = {r["date"]: r["close"] for r in rows}
        feat = await db.fetch_one("SELECT payload FROM scout.features_daily WHERE ticker = :t ORDER BY date DESC LIMIT 1",
                                  {"t": tk})
        tiers[tk] = position_risk.tier(((feat or {}).get("payload") or {}).get("vol_63_pct"))
    common = sorted(set.intersection(*(set(c) for c in closes.values()))) if closes else []
    for tk, c in closes.items():             # returns on the dates every holding traded
        px = [c[d] for d in common]
        returns[tk] = [y / x - 1 for x, y in zip(px, px[1:])]
    out = {"vol": position_risk.portfolio_vol(values, returns, account), "invested": sum(values.values()),
           "tiers": tiers, "signals": []}
    out["stress"] = stress(open_rows, account)
    for t in open_rows:
        sig = position_risk.adherence(t, [], today).get("signal")
        if sig:
            out["signals"].append({"ticker": t["ticker"], **sig})
    return out


async def journal_adherence(closed: list[dict]) -> tuple[dict[int, dict], dict]:
    """Per closed trade: sells against the plan (on plan / early / late), and the counts."""
    per = {t["id"]: position_risk.adherence(t, await sells(t["id"]), date.today()) for t in closed}
    return per, position_risk.adherence_summary(list(per.values()))

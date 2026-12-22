"""Rebuild actionable reminders from current data, independently of research and prior deliveries."""
import math
from datetime import date, datetime
from zoneinfo import ZoneInfo

from sqlalchemy import text

from scout import db, levels, portfolio, position_risk
from scout.market_calendar import MARKET_OPEN, MARKET_TZ, next_us_equity_trading_day


def deadline(trigger, now):
    due = datetime.combine(next_us_equity_trading_day(trigger), MARKET_OPEN, MARKET_TZ)
    phase = "开盘已过，先查成交，勿重复下单" if now > due else "核对挂单"
    return f"{due:%Y-%m-%d %H:%M} 美东（新加坡 {due.astimezone(ZoneInfo('Asia/Singapore')):%m-%d %H:%M}），{phase}"


# Verified 2026-12-22. NYSE Arca (SPY) and NYSE: opening-auction orders cannot be cancelled from 09:29 and are refused
# from 09:29:55 (nyse.com/trade/auctions); Nasdaq through IBKR: no cancel after 09:25, in before 09:28
# (interactivebrokers.com loo.php). 09:25 is before every one of them. What the user's broker accepts is its own matter.
HOW = "要按计划的开盘价成交，用开盘市价单（MOO），美东 09:25 前挂好（之后可能不能改撤），以券商页面为准"


def restore_size(settings, price):
    """The core room under the user's own split (portfolio.core_room) in whole shares at a reference price."""
    if not settings or not price or price <= 0:
        return None
    room = portfolio.core_room(settings)
    if room is None:
        return None
    return {"room": room, "shares": math.floor(room / price), "price": price}


def actions(held, mf, now=None, settings=None):
    """One row per unsatisfied exit. No inference of broker fills from message status."""
    now = (now or datetime.now(MARKET_TZ)).astimezone(MARKET_TZ)
    rows = []
    core = False
    recently_restored = False
    for t in held:
        rem = portfolio.metrics(t)["remaining"]
        if rem <= 0:
            continue
        pl = t.get("plan") or {}
        tk = t["ticker"]
        conditional = False
        if levels.is_core(tk):
            core = True
            if mf and not mf["off"]:
                if mf.get("since"):
                    flip = date.fromisoformat(str(mf["since"]))
                    recently_restored = now.date() <= next_us_equity_trading_day(flip)
                continue
            trigger = (mf or {}).get("since") or pl.get("filter_off") or (mf or {}).get("month_end")
            if not trigger:
                continue
            d = date.fromisoformat(str(trigger))
            conditional = not mf or not mf.get("since")
            reason = "核心仓避险转现金"
        else:
            a = position_risk.adherence(t, [], now.date())
            pending = a.get("pending") or a.get("signal")
            if not pending:
                continue
            d = pending.get("date") or date.fromisoformat(pl["stop_hit"])
            reason = pending.get("why", "止损触发")
        prefix = "⚠️ 待执行（有条件，先核实过滤及生效日）" if conditional else "⚠️ 待执行"
        rows.append({"key": f"sell:{t['id']}:{d}", "id": t["id"],
                     "text": f"{prefix}：{tk} {d} {reason}，卖出记录余仓 {rem:g} 股转现金。计划开盘 {deadline(d, now)}。{HOW}",
                     "buttons": [(f"核对 {tk} 成交", f"sd:{t['id']}")]})
    if not mf:
        rows.append({"key": "filter:unknown", "text": "⚠️ 待执行（有条件）：核验 SPY 数据与原订单，过滤未知，暂停新买", "buttons": []})
    elif recently_restored:
        rows.append({"key": f"reconcile:{mf['since']}", "text": "⚠️ 待执行（有条件）：过滤刚恢复，已有核心仓，核对部分成交和挂单，勿重复买入", "buttons": []})
    elif not core and not mf["off"] and mf.get("since"):
        d = date.fromisoformat(str(mf["since"]))
        if str(d) != str(mf.get("month_end")):          # an old recovery is a question about the record, not a signal
            rows.append({"key": f"restore:{d}", "text": f"⚠️ 待执行（有条件）：核对核心仓，不是新的买回信号。Scout 无核心持仓，但过滤恢复是 {d} 的旧信号，"
                         f"最近的月末判定（{mf.get('month_end')}）没有新的恢复。先核对券商持仓和 Scout 记录；"
                         "确认是当时没做完的买回，再按券商净值和可用现金重算股数", "buttons": []})
            return rows
        sz = restore_size(settings, mf.get("close"))
        qty = (f"按你设置的账户规模和卫星上限，核心缺口约 ${sz['room']:,.0f}，按 {mf['month_end']} 收盘 {sz['price']:.2f} "
               f"约 {sz['shares']} 股（估算；以券商净值、可用现金和当时价格重算）" if sz else "股数待核：缺账户规模或收盘价")
        rows.append({"key": f"restore:{d}", "text": f"⚠️ 待执行（有条件）：{d} 过滤恢复，Scout 无核心持仓。核实券商仍空仓、挂单和现金后按计划核对 SPY 买回，{deadline(d, now)}。{qty}。{HOW}",
                     "buttons": []})
    return rows


async def deliver(key, body, kind="core_action"):
    """Serialize a bounded send per key. Rollback on failure/crash, so the next pass can retry."""
    import asyncio
    from scout import telegram

    async with db.session() as session:
        async with session.begin():
            claimed = await session.execute(text(
                "INSERT INTO scout.alerts (key, kind) VALUES (:k,:kind) ON CONFLICT DO NOTHING RETURNING key"),
                {"k": key, "kind": kind})
            if not claimed.first():
                return "duplicate"
            mid = await asyncio.wait_for(telegram.send(body), timeout=25)
            if not mid:
                raise RuntimeError("Telegram 未确认接收，保留重试")
            await session.execute(text("UPDATE scout.alerts SET payload=CAST(:p AS JSONB) WHERE key=:k"),
                                  {"p": db.jsonb({"message_id": mid}), "k": key})
    return "sent"


async def watchdog(day, phase):
    """Independent of the expensive daily pack. Re-evaluate every pass, deduplicate by action/day/phase."""
    from scout import market_filter, telegram

    held = await portfolio.trades(open_only=True)
    mf = await market_filter.current()
    rows = actions(held, mf, settings=await portfolio.get_settings())
    result = {}
    for row in rows:
        key = f"due:{day}:{phase}:{row['key']}"
        try:
            result[key] = await deliver(key, telegram.esc(row["text"]))
        except Exception as exc:
            result[key] = f"failed: {type(exc).__name__}"
    return result

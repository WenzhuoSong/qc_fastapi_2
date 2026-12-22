"""Contract tests for monthly execution, analyst routing and research guardrails. No external IO."""
import json
import tempfile
import unittest
from datetime import date, datetime, timedelta
from pathlib import Path
from unittest.mock import AsyncMock, patch

import pandas as pd

from scout import agent, execution, levels, market_filter as mf, portfolio, position_risk, telegram, todo
from scout.jobs import analyst_check as ac, analyst_tasks as tasks, valuation, implied_screen as screen
from scout.market_calendar import MARKET_TZ, next_us_equity_trading_day

END = date(2026, 12, 31)
NOW = datetime(2026, 12, 31, 16, 5, tzinfo=MARKET_TZ)
OFF = {"off": True, "since": END, "month_end": END}
ON = {**OFF, "off": False}
SPY = dict(ticker="SPY", id=1, entry_price=100, last_close=100, shares=10, plan={"policy": "core_filter"})
DATES = [mf.prior_end(date(2026, i, 1)) for i in range(2, 13)] + [END]


class Monthly(unittest.TestCase):
    def test_missing_actual_end_never_imputed(self):
        self.assertFalse(mf._month_end([date(2026, 11, 27), date(2026, 12, 1)], 0))
        dates = DATES[:-2] + [END]
        self.assertIsNone(mf.summary(dates, [100] * len(dates)))
        self.assertIsNone(mf.month_end_bar(dates, [100] * len(dates), END))
        self.assertIsNone(mf.summary(DATES, [100] * 11 + [float("nan")]))

    def test_threshold_and_cross(self):
        self.assertEqual(mf.month_end_bar(DATES, [100] * 11 + [1], END), 100)
        self.assertFalse(mf.summary(DATES, [100] * 12)["off"])
        s = mf.summary(DATES, [100] * 11 + [99])
        self.assertTrue(s["changed_today"] and s["off"])
        self.assertEqual(s["since"], END)
        self.assertFalse(mf.summary(DATES + [date(2027, 1, 4)], [100] * 11 + [99, 105])["changed_today"])

    def test_early_close_and_holiday(self):
        before = datetime(2026, 12, 24, 12, 59, tzinfo=MARKET_TZ)
        self.assertEqual(mf.completed(before), date(2026, 12, 23))
        self.assertEqual(mf.completed(before + timedelta(minutes=1)), before.date())
        self.assertEqual(next_us_equity_trading_day(END), date(2027, 1, 4))
        self.assertEqual(next_us_equity_trading_day(date(2027, 12, 30)), date(2027, 12, 31))

    def test_pending_before_late_and_partial(self):
        t = {**SPY, "plan": dict(SPY["plan"]), "sold_shares": 4}
        levels.manage_core(t["plan"], OFF, date(2027, 1, 5))
        a = position_risk.adherence(t, [], END)
        self.assertIsNone(a["signal"])
        self.assertEqual(a["pending"]["date"], END)
        due = execution.actions([t], OFF, NOW)[0]["text"]
        self.assertIn("余仓 6 股", due)
        self.assertIn("01-04 22:30", due)
        self.assertIn("开盘已过", execution.actions([t], OFF, NOW + timedelta(days=4))[0]["text"])
        self.assertFalse(execution.actions([{**t, "sold_shares": 10}], OFF, NOW))
        self.assertTrue(position_risk.adherence(t, [], date(2027, 1, 5))["signal"])
        self.assertIn("有条件", execution.actions([t], None, NOW)[0]["text"])

    def test_restore_only_after_flip(self):
        self.assertIn("买回", execution.actions([], ON, NOW)[0]["text"])
        self.assertFalse(execution.actions([], {"off": False}, NOW))
        cash = {**portfolio.DEFAULTS, "account_size": 10000, "satellite_max_pct": .25, "satellite_used": 0, "core_used": 0}
        self.assertIn("约 75 股", execution.actions([], {**ON, "close": 100.0}, NOW, cash)[0]["text"])
        old = execution.actions([], {**ON, "since": date(2026, 4, 30), "close": 100.0}, NOW, cash)
        self.assertEqual([x["key"] for x in old], ["restore:2026-04-30"])
        self.assertIn("不是新的买回信号", old[0]["text"])
        self.assertNotRegex(old[0]["text"], r"\d 股|\$")
        self.assertIn("勿重复买入", execution.actions([SPY], ON, NOW)[0]["text"])
        self.assertFalse(execution.actions([SPY], ON, NOW + timedelta(days=6)))
        self.assertFalse(execution.actions([{**SPY, "ticker": "QQQ", "plan": {}}], OFF, NOW))

    def test_aggregate_cap_and_stress(self):
        s = {**portfolio.DEFAULTS, "account_size": 10000, "held_qty": {"ABC": 19.5},
             "satellite_used": 1950, "core_used": 7000}
        self.assertEqual(portfolio.size(100, 80, s, ticker="ABC")["shares"], 0)
        self.assertIsNone(portfolio.size(100, 80, s, ticker="SPY"))
        self.assertEqual(portfolio.core_room(s), 500)
        stress = portfolio.stress([SPY, {**SPY, "ticker": "ABC", "sold_shares": 5}], 10000)
        self.assertEqual(stress["模拟亏损美元"], 200)
        self.assertIsNone(portfolio.stress([{**SPY, "last_close": None}], 10000)["占账户"])


class Delivery(unittest.IsolatedAsyncioTestCase):
    async def test_entry_watch_deduplicated_board_last_day_and_stale_quotes(self):
        now = datetime(2026, 12, 31, 10, 0, tzinfo=MARKET_TZ)
        row = dict(flags=None, stage="candidate", verdict="前向验证中", label="测试", asof=date(2026, 12, 30),
                   entry_lo=98, entry_hi=102, ticker="ABC", window=1)
        board = {"asof": row["asof"], "rows": [row, {**row, "ticker": "XYZ"}, {**row, "stage": "triggered"},
                                               {**row, "verdict": "否定"}, {**row, "asof": date(2026, 12, 29)}]}
        q = dict(last=100, stale=False, time_et="12-31 09:55")
        with patch("scout.signal_board.load", return_value=board), patch.object(mf, "current", return_value=OFF), \
             patch.object(portfolio, "get_settings", return_value={}), patch("scout.data.yahoo.latest_quotes",
                   return_value={"ABC": q, "XYZ": {**q, "time_et": "12-31 09:15"}}):
            result = await agent._entry_watch(now)
            self.assertEqual(result["暂停新买原因"], "大盘避险")
            self.assertEqual([x["位置"] for x in result["待核信号"]], ["区内待复核", "待核报价"])
            self.assertEqual(result["待核信号"][0]["剩余交易日"], 1)
            self.assertIn("仍须核对", result["待核信号"][0]["事件标记"])      # no flag is not a clean bill
            del row["flags"]
            self.assertEqual((await agent._entry_watch(now))["待核信号"][0]["事件标记"], "未核实")
            board["asof"] = date(2026, 12, 29)
            self.assertIn("待确认", await agent._entry_watch(now))

    async def test_live_requires_completed_close_and_unknown_blocks(self):
        with patch.object(mf, "completed", return_value=END), patch("scout.db.fetch_all", return_value=[
                {"date": d, "close": 100} for d in DATES[:-1]]):
            self.assertIsNone(await mf.current())
            self.assertIn("未知", await todo.blocked())
            with patch("scout.db.fetch_one", return_value={"date": END, "close": 100}):
                for tk in ("SPY", "ABC"):
                    result = await agent.check_trade_idea(tk, "buy")
                    self.assertIn("不给仓位", str(result))

    async def test_core_uses_target_and_no_stop(self):
        settings = {**portfolio.DEFAULTS, "account_size": 10000, "core_used": 7000, "satellite_used": 1000}
        with patch("scout.db.fetch_one", return_value={"date": END, "close": 100}), patch.object(
                portfolio, "get_settings", return_value=settings), patch.object(mf, "current", return_value=ON):
            result = await agent.check_trade_idea("SPY", "buy")
            self.assertIn("买入 $500", str(result))
            self.assertIn("不设回落", str(result))

    async def test_failed_chunk_not_success(self):
        with patch.object(telegram, "_chunks", return_value=["a", "b"]), patch.object(
                telegram, "_api", side_effect=[{"ok": True, "result": {"message_id": 2}}, {"ok": False}]):
            self.assertIsNone(await telegram.send("mock", chat_id="test"))

    async def test_all_due_survive_done(self):
        held = [{**SPY, "id": n} for n in range(8)]
        with patch.object(portfolio, "trades", return_value=held), patch.object(portfolio, "get_settings", return_value={}), \
             patch.object(mf, "current", return_value=OFF), patch("scout.behavior.lines_for", return_value=[]), \
             patch("scout.db.fetch_all", return_value=[]), patch.object(todo, "_states", return_value={
                 f"sell:{n}:{END}": {"status": "done"} for n in range(8)}):
            self.assertEqual(len(await todo.items(END)), 8)
            msg, kb = await todo.sell_draft(1)
            self.assertIn("实际成交", msg)
            self.assertIsNone(kb)

    async def test_screen_no_future_or_missing(self):
        dates = [END - timedelta(days=91 * i) for i in reversed(range(24))]
        data = [dict(ticker="ABC", metric=k, period_end=d, period_start=d - timedelta(days=90) if k != "equity" else None,
                     value=x * 1.01 ** i) for i, d in enumerate(dates)
                for k, x in (("net_income", 5), ("revenue", 100), ("operating_cash_flow", 6), ("equity", 100))]
        snap = dict(ticker="ABC", asof=END - timedelta(days=2), payload=dict(sharesOutstanding=5, marketCap=500))
        for bad in (False, True):
            if bad:
                data[-2]["value"] = -100
            db_rows = [[dict(ticker="ABC")], data, [dict(ticker="ABC", date=END, close=100)],
                       [dict(ticker="ABC", sector="Tech")], [snap]]
            with patch.object(mf, "completed", return_value=END), patch("scout.db.fetch_all", side_effect=db_rows), \
                 patch.object(Path, "mkdir"), patch.object(Path, "write_text") as write:
                await screen.main(.09)
                out = json.loads(write.call_args.args[0])
                if bad:
                    self.assertEqual(out["excluded"]["ABC"], "weak_cash_conversion")
                else:
                    self.assertEqual(out["rows"][0]["ownership_age_days"], 2)
                    self.assertEqual(len(out["rows"][0]["roe_fade_grid"]), 6)


class Analyst(unittest.TestCase):
    def test_split_and_conflict(self):
        split = pd.Series([2.], index=pd.to_datetime(["2026-12-01"]))
        cover = [dict(end="2026-11-01", filed="2026-11-02", val=100)]
        snap = dict(sharesOutstanding=200, marketCap=2000, regularMarketPrice=10)
        self.assertEqual(valuation.verify_shares(cover, split, str(END), snap)[0], 200)
        for data in (cover + [{**cover[0], "val": 90}], [], [{**cover[0], "end": "2025-01-01"}]):
            self.assertIsNone(valuation.verify_shares(data, split, str(END), snap)[0])
        self.assertIsNone(valuation.verify_shares(cover, split, str(END), {})[0])

    def test_negative_growth_loss_and_no_cagr(self):
        def scenario(g, m=.1):
            return valuation.scenarios(100, 2, g, [m], [12], None)
        self.assertIsNone(scenario(None)["base"])
        self.assertIsNone(scenario(.1, -.1)["base"])
        out = scenario(-.1)
        self.assertLess(out["bear"]["r9"], out["base"]["r9"])

    def test_core_check_and_routing(self):
        note = Path("2026-12-31-SPY.md")
        body = """判定：符合计划
交易类型：核心卖出
检查表：
✅ 大盘过滤 避险
✅ 月末收盘 12-31
✅ 核心目标 转现金
✅ 执行时点 01-04 09:30
❔ 券商持仓
❔ 未成交订单
❔ 成交状态
仓位与止损：不设回落止损，剩余股数：10 股
机会本身：规则依据 月末过滤"""
        self.assertTrue(all(i.ok for i in ac.check_g(body, "") + ac.check_quality("G", note, body, "")))
        self.assertFalse(all(i.ok for i in ac.check_g(body.replace("✅ 大盘过滤", "❔ 大盘过滤"), "")))
        self.assertFalse(all(i.ok for i in ac.check_quality("G", Path("2026-12-31-DE.md"), body, "")))
        self.assertIn("第一行", ac.gate("摘要\n⚠️ 待执行：核对"))

    def test_premarket_deadline(self):
        with tempfile.TemporaryDirectory() as tmp, patch.object(tasks, "JOURNAL", Path(tmp)):
            for hhmm, ok in (("09:29", True), ("09:30", False)):
                (Path(tmp) / f"{END}-preopen.md").write_text(f"## {hhmm}（纽约）A 盘前")
                self.assertEqual(tasks.day_status(END, set())["A 盘前"], ok)

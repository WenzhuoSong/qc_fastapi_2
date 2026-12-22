"""plan_claude_analyst_v1 acceptance: P0.1 (due items, resumed runs), P0.2 (SPY and stops), P1.1 quotes, P2 exposure."""
import io
import json
import tempfile
import unittest
import zipfile
from datetime import date, datetime, timedelta
from pathlib import Path
from unittest import mock

from scout import execution
from scout.jobs import (analyst_due as due, analyst_parts as parts, analyst_quotes as quotes, analyst_source as source, analyst_record as rec, analyst_risk as risk,
                        analyst_runs as runs, analyst_spy as spy, analyst_tasks as tasks)

NY = rec.NY


def ny(*a):
    return datetime(*a, tzinfo=NY)


def holding(tid=15, ticker="DE", core=False, remaining=10.0, **kw):
    return {"id": tid, "ticker": ticker, "core": core, "opened_on": "2026-12-07", "entry": 100.0, "remaining": remaining,
            "last_close": 90.0, "stop": 80.0, "stop_hit": None, "sector": "Industrials", **kw}


def snap(holdings=(), rows=(), off=False, **mf):
    return {"made": "2026-12-22T09:00:00-05:00", "session": "2026-12-21", "holdings": list(holdings), "due": list(rows),
            "settings": {"account_size": 10000.0, "satellite_max_pct": 0.25, "satellite_used": 0.0},
            "filter": {"off": off, "month_end": "2026-11-30", "since": "2026-04-30", "close": 100.0, "mean": 99.0, **mf},
            "bar_next_month_end": 100.0}


def sale(tid=15, ticker="DE", remaining=10.0, trigger="2026-12-21"):
    return {"key": f"sell:{tid}:{trigger}", "text": f"⚠️ 待执行：{ticker} 卖出 {remaining:g} 股", "trade_id": str(tid),
            "ticker": ticker, "trigger": trigger, "remaining": remaining}


class Journal(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.j = Path(self.tmp.name)
        for m in (rec, tasks):
            p = mock.patch.object(m, "JOURNAL", self.j)
            p.start()
            self.addCleanup(p.stop)
        self.at(ny(2026, 12, 22, 9, 5))

    def at(self, t):
        if hasattr(self, "clock"):
            self.clock.stop()
        self.clock = mock.patch.object(rec, "now", return_value=t)
        self.clock.start()
        self.addCleanup(lambda c=self.clock: c.stop() if c is self.clock else None)


class DueTests(Journal):
    KEY = "sell:15:2026-12-21"

    def test_repeating_the_check_adds_nothing_and_the_item_survives_the_day(self):
        s = snap([holding()], [sale()])
        due.merge(s)
        n = len(due.events())
        due.merge(s)
        self.at(ny(2026, 12, 23, 9, 5))
        self.assertEqual(len(due.merge(s)), 1)
        self.assertEqual(len(due.events()), n)
        self.assertIn("成交状态未知", due.lines(due.open_items())[0])

    def test_working_order_partial_fill_cancel_and_new_order(self):
        due.merge(snap([holding()], [sale()]))
        due.add_note(self.KEY, 0, 10, "用户 09:10 说已挂单")
        self.assertIn("不要重复下单", due.lines(due.open_items())[0])
        due.add_note(self.KEY, 4, 6, "用户：成交 4 股")
        self.assertEqual(due.uncovered(due.open_items()[0])["left"], 0)
        due.add_note(self.KEY, 4, 0, "用户：余单撤了")
        self.assertIn("还有 6 股没有挂单", due.lines(due.open_items())[0])
        due.merge(snap([holding(remaining=6.0)], [sale(remaining=6.0)]))         # Scout now has the four shares
        self.assertEqual(due.uncovered(due.open_items()[0]), {"left": 6.0, "working": 0, "unrecorded": 0.0})
        due.add_note(self.KEY, 4, 6, "用户：重新挂 6 股")
        self.assertEqual(due.uncovered(due.open_items()[0])["left"], 0)
        with self.assertRaises(SystemExit):
            due.add_note(self.KEY, 4, 8, "超过余仓")
        with self.assertRaises(SystemExit):
            due.add_note(self.KEY, 3, 0, "累计成交变小")

    def test_reported_fill_stays_open_until_scout_shows_it(self):
        due.merge(snap([holding()], [sale()]))
        due.add_note(self.KEY, 10, 0, "用户：全部成交")
        self.assertIn("请补录", due.lines(due.open_items())[0])
        self.assertEqual(due.merge(snap()), [])
        self.assertIn("没有余仓", due.ledger()[self.KEY]["closed"])

    def test_item_that_disappears_while_still_held_is_not_dropped(self):
        due.merge(snap([holding()], [sale()]))
        left = due.merge(snap([holding()]))
        self.assertEqual(len(left), 1)
        self.assertIn("仍需核对", due.lines(left)[0])

    def test_core_sale_closes_when_the_filter_recovers(self):
        core = holding(13, "SPY", True)
        due.merge(snap([core], [sale(13, "SPY")], off=True))
        self.assertEqual(due.merge(snap([core], off=False)), [])

    def test_unreachable_scout_is_unknown_never_nothing_due(self):
        import contextlib
        due.merge(snap([holding()], [sale()]))
        out = io.StringIO()
        with contextlib.redirect_stdout(out):
            self.assertEqual(due.show_last(), 2)
        self.assertTrue(out.getvalue().startswith("⚠️ 待执行（有条件）：执行状态未知"))
        self.assertIn("DE", out.getvalue())

    def test_a_damaged_log_is_an_error(self):
        due.log_path().write_text("{broken\n")
        with self.assertRaises(SystemExit):
            due.open_items()


class RunTests(Journal):
    T = ny(2026, 12, 22, 9, 5)

    def test_second_slot_is_busy_then_done(self):
        a = runs.start("A", self.T)
        self.assertEqual(a["action"], "run")
        self.assertEqual(runs.start("A", self.T + timedelta(minutes=5))["action"], "busy")
        note = self.j / "2026-12-22-preopen.md"
        note.write_text("x")
        with self.assertRaises(SystemExit):                      # due items were never checked
            runs.mark("A", a["token"], "done", note, at=self.T)
        runs.mark("A", a["token"], "due", at=self.T)
        with mock.patch.object(runs, "blocking_failures", return_value=["来源"]), self.assertRaises(SystemExit):
            runs.mark("A", a["token"], "done", note, at=self.T)
        with mock.patch.object(runs, "blocking_failures", return_value=[]):
            runs.mark("A", a["token"], "done", note, at=self.T)
        again = runs.start("A", self.T + timedelta(minutes=10))
        self.assertEqual(again["action"], "done")
        self.assertIn("只复查待办", again["say"])
        self.assertEqual(runs.outcome("A", "2026-12-22"), "按时")

    def test_half_written_note_is_resumed(self):
        a = runs.start("A", self.T)
        runs.mark("A", a["token"], "due", at=self.T)
        runs.mark("A", a["token"], "note", at=self.T)
        b = runs.start("A", ny(2026, 12, 22, 10, 30))
        self.assertEqual((b["action"], b["stage"], b["late"]), ("resume", "note", True))
        self.assertNotEqual(a["token"], b["token"])

    def test_note_without_a_log_entry_does_not_count_as_done(self):
        (self.j / "2026-12-22-preopen.md").write_text("half")
        self.assertEqual(runs.start("A", self.T)["action"], "resume")

    def test_slept_through_the_open_holiday_and_outside(self):
        self.assertEqual(runs.start("A", ny(2026, 12, 22, 11, 0))["action"], "catch-up")
        self.assertEqual(runs.start("A", ny(2026, 12, 25, 9, 5))["action"], "holiday")
        self.assertEqual(runs.start("A", ny(2026, 12, 23, 8, 5))["action"], "outside")
        self.assertEqual(runs.start("A", ny(2026, 12, 24, 12, 45))["action"], "outside")        # 13:00 close
        self.assertEqual(len(runs.events()), 1)

    def test_failed_run_can_be_repeated_at_once(self):
        a = runs.start("C", ny(2026, 12, 22, 18, 10))
        runs.mark("C", a["token"], "failed", why="取数超时", at=ny(2026, 12, 22, 18, 12))
        self.assertEqual(runs.outcome("C", "2026-12-22"), "失败")
        self.assertEqual(runs.start("C", ny(2026, 12, 22, 18, 13))["action"], "resume")

    def test_paused_and_weekly_tasks_are_not_missed(self):
        self.assertFalse(tasks.owed("B 盘中", date(2026, 12, 22)))
        self.assertTrue(tasks.owed("B 盘中", date(2026, 12, 18)))
        self.assertEqual([d for d in (21, 22, 23, 24) if tasks.owed("E 机会", date(2026, 12, d))], [24])   # 12-25 closed
        self.assertEqual(tasks.label("A 盘前", date(2026, 12, 22), False), ("❌", True))


def months(values, last_day=None, until=date(2026, 12, 31)):
    """A series holding only month-end sessions, ending at `until`, plus an optional later day."""
    end, out = until, {}
    for v in reversed(values):
        out[end] = float(v)
        end = spy.previous_month_end(end)
    return {**out, **(last_day or {})}


class FilterTests(unittest.TestCase):
    END = date(2026, 12, 31)

    def test_equal_is_on_and_only_strictly_below_is_off(self):
        self.assertFalse(spy.evaluate(months([100] * 10), self.END)["off"])
        self.assertTrue(spy.evaluate(months([100] * 9 + [99]), self.END)["off"])
        self.assertFalse(spy.evaluate(months([100] * 9 + [100 - 1e-10]), self.END)["off"])

    def test_turning_off_staying_off_and_recovering_at_the_line(self):
        r = spy.evaluate(months([100] * 10 + [99]), self.END)
        self.assertEqual((r["off"], r["was_off"], r["changed"], r["act_on"]), (True, False, True, "2027-01-04"))
        r = spy.evaluate(months([100] * 9 + [99, 98]), self.END)
        self.assertEqual((r["off"], r["changed"]), (True, False))
        r = spy.evaluate(months([100, 101] + [100] * 8 + [99, 100.5]), self.END)
        self.assertEqual((r["off"], r["was_off"], r["changed"]), (False, True, True))

    def test_mid_month_is_a_warning_and_never_changes_the_state(self):
        s = months([100] * 10, {date(2026, 12, 21): 90.0}, until=date(2026, 11, 30))
        r = spy.evaluate(s, date(2026, 12, 21))
        self.assertEqual((r["off"], r["decided_on"], r["next"]["line"], r["next"]["sessions_left"]), (False, "2026-11-30", 100, 7))
        self.assertTrue(r["next"]["below_now"])

    def test_missing_month_is_unknown(self):
        s = months([100] * 10)
        del s[date(2026, 8, 31)]
        self.assertFalse(spy.evaluate(s, self.END)["known"])

    def test_dividends_scale_the_past(self):
        d = [date(2026, 12, 17), date(2026, 12, 18), date(2026, 12, 21)]
        tr = spy.total_return(dict(zip(d, [100.0, 98.0, 99.0])), {d[1]: 2.0})
        self.assertEqual([round(tr[x], 6) for x in d], [98.0, 98.0, 99.0])

    def test_a_distribution_not_recorded_yet_blocks_the_final_reading(self):
        paid = {date(2026, 3, 20): 1.8, date(2026, 6, 18): 1.9, date(2026, 9, 18): 1.9}
        self.assertIn("2026-12-18", spy.dividend_gap(paid, date(2026, 12, 31)))
        self.assertIsNone(spy.dividend_gap(paid, date(2026, 12, 17)))
        self.assertIsNone(spy.dividend_gap({**paid, date(2026, 12, 18): 2.3}, date(2026, 12, 31)))

    def test_same_rule_as_scout_on_random_series(self):
        import random
        from scout import market_filter
        rnd, d, px, days = random.Random(7), date(2020, 1, 2), 100.0, []
        while d < date(2026, 12, 31):
            days.append((d, px))
            px *= 1 + rnd.gauss(0, 0.012)
            d = spy.next_us_equity_trading_day(d)
        series = dict(days)
        scout = {s["date"]: s for s in market_filter.states([x for x, _ in days], [c for _, c in days])}
        checked = 0
        for x, _ in days:
            if spy.is_month_end(x) and scout[x]["mean"]:
                r = spy.evaluate(series, x)
                self.assertEqual((r["off"], round(r["mean"], 8)), (scout[x]["off"], round(scout[x]["mean"], 8)))
                checked += 1
        self.assertGreater(checked, 60)

    def test_comparison_reports_conflicts(self):
        m = spy.evaluate(months([100] * 9 + [98]), self.END)
        same = {"off": True, "month_end": "2026-12-31"}
        self.assertEqual(spy.compare(m, m, {"filter": same}, self.END)["verdict"], "一致")
        self.assertEqual(spy.compare(m, m, {"filter": {**same, "off": False}}, self.END)["verdict"], "不一致")
        self.assertEqual(spy.compare(m, None, {"filter": same}, self.END)["verdict"], "待核")
        self.assertEqual(spy.compare(m, m, {"filter": None}, self.END)["verdict"], "待核")
        near = spy.evaluate(months([100] * 9 + [99.99]), self.END)
        self.assertEqual(spy.compare(near, near, {"filter": same}, self.END)["verdict"], "待核")

    def test_early_close_and_year_end(self):
        self.assertEqual(spy.completed(ny(2026, 12, 24, 13, 5)), date(2026, 12, 24))
        self.assertEqual(spy.completed(ny(2026, 12, 24, 12, 55)), date(2026, 12, 23))
        self.assertEqual(spy.completed(ny(2027, 1, 1, 12, 0)), date(2026, 12, 31))


class StopTests(unittest.TestCase):
    D = [date(2026, 12, 7), date(2026, 12, 8), date(2026, 12, 9), date(2026, 12, 10)]

    def test_close_equal_to_the_stop_is_not_a_sale_below_is_and_stays_one(self):
        h = holding(stop=80.0)
        self.assertIsNone(spy.satellite(h, dict(zip(self.D, [100, 90, 80, 95])), {})["raw"]["hit"])
        r = spy.satellite({**h, "stop_hit": "2026-12-09"}, dict(zip(self.D, [100, 90, 79.99, 95])), {})
        self.assertEqual((r["raw"]["hit"], r["verdict"]), ("2026-12-09", "一致"))
        self.assertEqual(spy.satellite(h, dict(zip(self.D, [100, 90, 79.99, 95])), {})["verdict"], "待核")

    def test_a_dividend_that_changes_the_answer_is_flagged(self):
        r = spy.satellite(holding(stop=78.4), dict(zip(self.D, [100, 98, 79.5, 85])), {self.D[1]: 2.0})
        self.assertEqual((r["raw"]["hit"], r["adjusted"]["hit"], r["verdict"]), ("2026-12-09", None, "待核"))


class QuantityTests(Journal):
    ON = {"known": True, "off": False}

    def q(self, s=None, mine=None, **kw):
        return spy.restore(mine or self.ON, s or snap(), **{"net_value": 10000.0, "cash": 10000.0, "working": 0, "price": 100.0, **kw})

    def test_restore_is_bounded_by_the_gap_the_cash_and_working_orders(self):
        self.assertEqual((self.q()["shares"], self.q()["limit"]), (75, "目标缺口"))
        self.assertEqual((self.q(cash=5050)["shares"], self.q(cash=5050)["limit"]), (50, "现金"))
        self.assertEqual(self.q(working=30, cash_net_of_orders=True, cash=7000)["shares"], 45)
        self.assertEqual(self.q(working=30, cash_net_of_orders=False, cash=7500)["shares"], 45)

    def test_restore_refuses_unknown_inputs(self):
        for kw in ({"cash": None}, {"net_value": None}, {"working": None}, {"working": 5}, {"price": None}, {"cash": float("nan")},
                   {"mine": {"known": False}}, {"mine": {"known": True, "off": True}}, {"s": snap(off=True)}):
            with self.subTest(kw=kw):
                self.assertIsNone(self.q(**kw)["shares"])

    def test_drift_never_triggers_a_purchase_but_a_part_filled_restore_continues(self):
        core = [holding(13, "SPY", True, 20.0)]
        self.assertIn("漂移", self.q(snap(core))["why"])
        self.assertEqual(self.q(snap(core, since="2026-12-21"))["shares"], 55)

    def test_sell_deducts_working_orders_and_needs_a_due_item(self):
        s = snap([holding()], [sale()])
        self.assertEqual(spy.sell(s, "DE", 4)["shares"], 6)
        self.assertEqual(spy.sell(s, "DE", 12)["shares"], 0)
        self.assertIsNone(spy.sell(snap([holding()]), "DE", 0)["shares"])

    def test_scouts_reminder_carries_the_order_type_and_an_estimate(self):
        mf = {"off": False, "since": "2026-12-31", "month_end": "2026-12-31", "close": 730.0}
        s = {"account_size": 15000.0, "satellite_max_pct": 0.25, "satellite_used": 2500.0, "core_used": 0.0}
        row = execution.actions([], mf, ny(2026, 12, 31, 17, 0), settings=s)[0]["text"]
        for part in ("约 15 股", "估算", "MOO", "09:25", "01-04 09:30", "新加坡 01-04 22:30"):
            self.assertIn(part, row)
        self.assertIn("股数待核", execution.actions([], mf, ny(2026, 12, 31, 17, 0))[0]["text"])


class QuoteTests(unittest.TestCase):
    CL = {spy.previous_us_equity_trading_day(date(2026, 12, 22) - timedelta(days=i)): 100.0 + i % 3 for i in range(120)}

    def r(self, sym="DE", last=110.0, at=ny(2026, 12, 22, 9, 6), when=None, closes=None):
        c = closes or self.CL
        return quotes.row(sym, last, when or at - timedelta(minutes=4), c, c, "USD", at)

    def test_pre_market_move_is_from_the_last_close(self):
        r = self.r()
        self.assertEqual((r["时段"], r["上次收盘日"]), ("盘前", "2026-12-21"))
        self.assertAlmostEqual(r["涨跌"], 110 / self.CL[date(2026, 12, 21)] - 1)
        self.assertIn("几个σ", r)

    def test_missing_close_stale_future_and_invalid_quotes(self):
        c = {k: v for k, v in self.CL.items() if k != date(2026, 12, 21)}
        self.assertNotIn("涨跌", self.r(closes=c))
        noon = ny(2026, 12, 22, 12, 0)
        self.assertIn("过时", self.r(at=noon, when=noon - timedelta(minutes=45)))
        self.assertNotIn("最新", self.r(when=ny(2026, 12, 22, 9, 30)))
        self.assertNotIn("最新", self.r(last=float("nan")))

    def test_futures_in_the_roll_window_give_no_move(self):
        r = self.r("ES=F")
        self.assertNotIn("涨跌", r)
        self.assertIn("换月", r["缺"][0])


def xlsx(rows):
    b = io.BytesIO()
    with zipfile.ZipFile(b, "w") as z:
        z.writestr("xl/worksheets/sheet1.xml", '<worksheet xmlns="http://schemas.openxmlformats.org/spreadsheetml/2006/main"><sheetData>'
                   + "".join("<row>" + "".join(f'<c t="str"><v>{c}</v></c>' for c in r) + "</row>" for r in rows) + "</sheetData></worksheet>")
    return b.getvalue()


class ExposureTests(unittest.TestCase):
    HOLD = [["Holdings:", "As of 18-Dec-2026"], ["Name", "Ticker", "Identifier", "SEDOL", "Weight"], ["DEERE", "DE", "1", "2", "0.25"],
            ["CASH", "-", "", "", "0.1"]]

    def test_files_of_the_issuer(self):
        self.assertEqual(risk.parse_holdings(spy.sheet(xlsx(self.HOLD))), ("2026-12-18", {"DE": 0.0025}))
        self.assertEqual(spy.parse_nav([["Date", "NAV"], ["18-Dec-2026", "726.85"], ["x"]]), {date(2026, 12, 18): 726.85})

    def test_overlap_and_missing_b0(self):
        s = snap([holding(13, "SPY", True, 80.0, last_close=100.0), holding()])
        r = risk.exposure(s, {"DE": 0.0025}, None)
        self.assertEqual((r["个股"][0]["直接持有"], r["个股"][0]["SPY 内"], r["个股"][0]["B0"]), (900.0, 20.0, None))
        self.assertIn("未提供", r["B0 覆盖"])
        self.assertEqual(r["压力情景"][0]["损失"], 8000 * .1 + 900 * .2)
        b = risk.exposure(s, None, {"asof": "2026-12-21", "values": {"DE": 500.0, "NVDA": 1.0}})
        self.assertEqual((b["B0 与 Scout 重复的个股"], b["个股"][0]["SPY 内"], b["个股"][0]["已知合计"]), (["DE"], None, 1400.0))

    def test_a_missing_price_gives_no_total_case(self):
        r = risk.exposure(snap([holding(last_close=None)]), None, None)
        self.assertEqual((r["缺价"], r["压力情景"], r["卫星剩余额度"]), (["DE"], [], None))



class PartsTests(unittest.TestCase):
    """The 2026-12-21 DE error: a consolidated multiple of a manufacturer with a lender inside."""
    TODAY = date(2026, 12, 22)

    def spec(self):
        def f(vals, label):
            return {"values": vals, "quote": f"{label} for the consolidated statement line " + " ".join(f"{v:,}" for v in vals)}
        return {"ticker": "DE", "fiscal_end": "2026-11-01", "url": "https://www.sec.gov/x", "figures": {
            "equipment_net_income": f([400, 500, 600], "equipment income"), "finance_net_income": f([90], "finance income"),
            "finance_equity": f([1000, 800], "finance equity"), "equipment_debt": f([900], "equipment borrowings"),
            "equipment_cash": f([300], "equipment cash"), "due_from_finance": f([100], "receivables from finance"),
            "diluted_shares": f([100], "diluted average shares")}}

    def page(self, s):
        return " | ".join(v["quote"] for v in s["figures"].values())

    def test_works_backwards_from_the_market_value(self):
        s = self.spec()
        self.assertEqual(parts.validate(s, self.page(s), self.TODAY), [])
        r = parts.compute(s, 60.0)
        self.assertEqual(r["金融子公司 ROE"], 0.1)
        self.assertEqual(r["设备业务净负债（扣除金融子公司欠款）"], 500)
        one = next(x for x in r["隐含倍数"] if x["金融子公司市净率"] == 1.0)
        self.assertEqual((one["设备业务隐含股权价值"], one["÷ 最近一年利润"], one["÷ 3 年平均利润"]), (5000, 12.5, 10.0))

    def test_unsupported_figures_stop_the_run(self):
        s = self.spec()
        page = self.page(s)
        self.assertTrue(parts.validate(s, None, self.TODAY))
        self.assertTrue(parts.validate(s, page, date(2028, 1, 1)))                     # an old report
        s["figures"]["finance_equity"]["values"] = [1100, 800]
        self.assertIn("不在引文里", parts.validate(s, page, self.TODAY)[0])
        s = self.spec()
        s["figures"]["equipment_net_income"]["values"] = [400]                         # one year of a cyclical
        self.assertTrue(parts.validate(s, page, self.TODAY))
        s = self.spec()
        self.assertIn("找不到", parts.validate(s, page.replace("equipment borrowings", "x").replace("900", "9"), self.TODAY)[0])
        s["figures"]["equipment_debt"].update(values=[900], parts=[[500, 300]])
        self.assertIn("加总", " ".join(parts.validate(s, page, self.TODAY)))


class SourceMatchTests(unittest.TestCase):
    def test_computed_numbers_accept_inputs_as_displayed_but_not_wrong_or_short_ones(self):
        from scout.jobs.analyst_cite import calculate
        pool = (731.48, 733.3077054881294, 0.2513)
        self.assertAlmostEqual(calculate("731.48/733.31-1", pool), -0.0024955, 6)
        for bad in ("731.48/733.41-1", "731.48/733-1", "731.48*0.25"):
            with self.subTest(bad), self.assertRaises(ValueError):
                calculate(bad, pool)

    def test_numbers_scattered_over_a_long_page_do_not_verify_a_quote(self):
        page = ("Revenue attributable to equipment operations increased during fiscal 2026 to 4,137 million dollars. "
                + "Filler sentence about nothing. " * 400 + "Unrelated figure 5,290 here.")
        wrong = "Revenue attributable to equipment operations: increased during fiscal 2026 to 5,290 million dollars"
        right = wrong.replace("5,290", "4,137")
        self.assertEqual(source.status_of(wrong, page)[0], "mismatch")
        self.assertEqual(source.status_of(right, page)[0], "verified")


if __name__ == "__main__":
    unittest.main()

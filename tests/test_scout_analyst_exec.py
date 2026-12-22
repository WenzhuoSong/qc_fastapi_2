"""plan_claude_analyst_v1 acceptance: P0.1 (due items, resumed runs), P0.2 (SPY and stops), P1.1 quotes, P2 exposure."""
import io
import json
import os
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
            "last_close": 90.0, "last_date": "2026-12-21", "stop": 80.0, "stop_hit": None, "sector": "Industrials", **kw}


def snap(holdings=(), rows=(), off=False, **mf):
    return {"made": "2026-12-22T09:00:00-05:00", "session": "2026-12-21", "holdings": list(holdings), "due": list(rows),
            "settings": {"account_size": 10000.0, "satellite_max_pct": 0.25, "satellite_used": 0.0},
            "filter": {"off": off, "month_end": mf.get("since", "2026-11-30"), "since": "2026-04-30", "close": 100.0, "mean": 99.0, **mf},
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
        due.set_check(self.KEY, None)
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
        self.assertIn("Scout 不再列出", due.lines(left)[0])

    def test_a_partial_restore_stays_open_until_the_target(self):
        key = "restore:2026-12-21"
        row = {"key": key, "text": "恢复", "remaining": None}
        due.merge(snap(rows=[row], since="2026-12-21"))
        due.add_note(key, 1, 0, "用户：成交 1 股")
        with self.assertRaises(SystemExit):
            due.add_note(key, 1, 0, "Scout 还没有核心仓", settled=True)
        part = snap([holding(13, "SPY", True, 1.0, last_close=100.0)], since="2026-12-21")
        for _ in range(2):
            self.assertEqual([x["key"] for x in due.merge(part)], [key])
        same_day = {**part, "due": [{"key": "reconcile:2026-12-21", "text": "核对", "remaining": None}]}
        self.assertEqual([x["key"] for x in due.merge(same_day)], [key])                         # one item, not two
        full = snap([holding(13, "SPY", True, 75.0, last_close=100.0)], since="2026-12-21")
        due.add_note(key, 70, 5, "用户：还挂 5 股")
        self.assertEqual(len(due.merge(full)), 1)
        due.add_note(key, 75, 0, "用户：全部成交")
        self.assertIn("还没按券商净值核定", due.merge(full)[0]["review"])     # Scout's setting never closes it
        due.set_target(key, 90.0, 12000.0, 100.0)
        self.assertIn("还没到核定的目标", due.merge(full)[0]["review"])
        due.set_target(key, 75.0, 10000.0, 100.0)
        due.add_note(key, 70, 0, "用户：上次记错", correct=True)
        self.assertIn("相差 5 股", due.merge(full)[0]["review"])      # the two records must agree
        due.add_note(key, 75, 0, "用户：全部成交")
        self.assertEqual(due.merge(full), [])
        gone = due.merge(snap(rows=[row], since="2026-12-21"))[0]              # the record disappears afterwards
        self.assertIn("记录是否缺失", gone["block"])
        self.assertIsNone(gone["order"])

    def test_a_settled_check_does_not_come_back_on_the_same_facts(self):
        s = snap([holding(13, "SPY", True)], [{"key": "reconcile:2026-12-21", "text": "核对", "remaining": None}])
        due.merge(s)
        due.add_note("reconcile:2026-12-21", 0, 0, "用户：已核对", settled=True)
        n = len(due.events())
        self.assertEqual(due.merge(s), [])
        self.assertEqual(len(due.events()), n)

    CORE = "sell:13:2026-12-21"

    def core_sale(self, remaining=15.0, **kw):
        return snap([holding(13, "SPY", True, remaining)], [{**sale(13, "SPY", remaining), **kw}], off=True, since="2026-12-21")

    def test_core_sale_after_the_filter_recovers(self):
        """The signal is over, an order placed on it may not be."""
        due.merge(self.core_sale())
        on = snap([holding(13, "SPY", True, 15.0)])
        self.assertIn("没有券商记录", due.loose(due.merge(on)[0]))
        due.add_note(self.CORE, 0, 5, "用户：还挂 5 股")
        line = due.lines(due.merge(on))[0]
        self.assertIn("信号已结束", line)
        self.assertIn("5 股卖单挂着", line)
        due.add_note(self.CORE, 3, 0, "用户：成交 3，其余撤单")
        self.assertIn("两边先对齐", due.lines(due.merge(on))[0])
        self.assertEqual(due.merge(snap([holding(13, "SPY", True, 12.0)])), [])

    def test_a_working_sale_survives_the_position(self):
        due.merge(snap([holding()], [sale()]))
        due.add_note(self.KEY, 4, 6, "用户：成交 4，挂 6")
        self.assertIn("6 股卖单挂着", due.loose(due.merge(snap())[0]))
        due.add_note(self.KEY, 10, 0, "用户：全部成交")
        self.assertEqual(due.merge(snap()), [])

    def test_a_restore_keeps_its_orders_when_the_filter_turns_off(self):
        key, row = "restore:2026-12-21", {"key": "restore:2026-12-21", "text": "恢复", "remaining": None}
        off = snap(off=True, since="2027-01-29")
        due.merge(snap(rows=[row], since="2026-12-21"))
        due.add_note(key, 0, 20, "用户：挂 20")
        item = due.merge(off)[0]
        self.assertIn("20 股买单挂着", due.loose(item))
        self.assertIsNone(spy.restore({"known": True, "off": False}, snap(since="2026-12-21"), net_value=1e4, cash=1e4, working=20,
                                      price=100.0, verdict="一致", item=item)["shares"])
        due.add_note(key, 20, 0, "用户：成交 20")                   # bought, not in Scout: nobody would sell it
        self.assertIn("两边先对齐", due.loose(due.merge(off)[0]))
        self.assertEqual(due.merge(snap([holding(13, "SPY", True, 20.0)], off=True, since="2027-01-29")), [])

    def test_the_partial_restore_reminder_describes_the_present(self):
        key = "restore:2026-12-21"
        due.merge(snap(rows=[{"key": key, "text": "Scout 无核心持仓，约 75 股", "remaining": None}], since="2026-12-21"))
        due.add_note(key, 75, 0, "用户：成交 75")
        due.set_target(key, 90.0, 12000.0, 100.0)
        due.set_check(key, None)
        line = due.lines(due.merge(snap([holding(13, "SPY", True, 75.0)], since="2026-12-21")))[0]
        self.assertNotIn("无核心持仓", line)
        self.assertIn("核心 75 股，核定目标 90 股", line)

    def test_a_wrong_count_can_be_corrected_with_a_reason(self):
        due.merge(snap([holding()], [sale()]))
        due.add_note(self.KEY, 5, 0, "用户：成交 5")
        with self.assertRaises(SystemExit):
            due.add_note(self.KEY, 4, 0, "用户：成交 4")
        due.add_note(self.KEY, 4, 0, "用户：上次说错，是 4", correct=True)
        self.assertEqual(due.uncovered(due.open_items()[0])["left"], 6)

    def test_unreachable_scout_is_unknown_never_nothing_due(self):
        import contextlib
        due.merge(snap([holding()], [sale()]))
        out = io.StringIO()
        with contextlib.redirect_stdout(out):
            self.assertEqual(due.show_last(), 2)
        first, last = out.getvalue().strip().splitlines()
        self.assertTrue(first.startswith("⚠️ 待执行（有条件）：DE 卖出（触发日 2026-12-21"), first)
        self.assertIn("最后读到是 12-22 09:05", first)
        self.assertIn("执行状态未知", last)

    def test_a_failed_read_takes_the_count_back_until_scout_is_read(self):
        """Sixth audit 2026-12-22: Scout unreachable, and the line below still said 4 more shares; `sell` agreed from the old file."""
        import contextlib
        s = snap([holding()], [sale()])
        due.merge(s)
        due.set_check(self.KEY, None)
        due.add_note(self.KEY, 4, 2, "用户：成交 4，挂 2")
        text, count = lambda: due.lines(due.open_items())[0], "还有 4 股没有挂单"
        sold = lambda: spy.sell(s, "DE", due.open_items())["shares"]
        self.assertEqual((count in text(), sold()), (True, 4))
        with contextlib.redirect_stdout(io.StringIO()):
            self.assertEqual(due.main(["last", "--view"]), 0)                   # looking at the record is not a failure
            self.assertEqual(sold(), 4)
            with mock.patch.object(due, "snapshot", mock.AsyncMock(side_effect=OSError("postgres://user:secret@host"))):
                self.assertEqual(due.main([]), 2)
        self.assertNotIn("secret", due.read_path().read_text())
        for step in (lambda: None, lambda: due.set_check(self.KEY, None), lambda: due.add_note(self.KEY, 4, 2, "用户：还是这样")):
            step()                                                              # fresh prices or a broker note do not bring Scout back
            self.assertTrue(text().startswith("⚠️ 待执行（有条件）：DE 卖出（触发日 2026-12-21"))
            self.assertNotIn(count, text())
            self.assertIsNone(sold())
        self.assertIsNone(spy.sell(snap(), "DE", [])["shares"])
        self.assertIn("没读到", spy.sell(snap(), "DE", [])["why"])               # an old snapshot cannot say "no sale needed" either
        due.merge(s)
        self.assertEqual((count in text(), sold()), (True, 4))
        self.at(ny(2026, 12, 23, 9, 5))
        self.assertIn("今天还没读过 Scout", text())

    def test_a_new_process_still_knows_the_read_failed(self):
        import contextlib
        s = snap([holding(13, "SPY", True)], [sale(13, "SPY")], off=True, since="2026-12-21")
        due.merge(s)
        due.save(s)
        due.add_note("sell:13:2026-12-21", 4, 2, "用户：成交 4，挂 2")
        m = {"known": True, "decided_on": "2026-12-21", "off": True, "was_off": False}
        r = {"compare": {"verdict": "一致", "why": []}, "mine": m, "nav": m, "satellites": []}
        with mock.patch.object(spy, "check", return_value=r), mock.patch.object(spy, "completed", return_value=date(2026, 12, 21)), \
                mock.patch.object(spy, "render", return_value=[]):
            for fail, code, shares in ((None, 0, 4.0), ("OSError", 2, None), (None, 0, 4.0)):
                due.mark_read(fail)
                out = io.StringIO()
                with contextlib.redirect_stdout(out):
                    self.assertEqual(spy.main(["sell", "SPY"]), code)
                self.assertEqual(json.loads(out.getvalue())["shares"], shares)
                with contextlib.redirect_stdout(io.StringIO()):
                    self.assertEqual(spy.main(["check"]), code)
                    self.assertEqual(spy.main(["restore", "--net-value", "10000", "--cash", "10000", "--working", "0"]), 2)

    def test_nothing_working_is_asked_again_after_the_open(self):
        """Sixth audit 2026-12-22: 0 / 0 noted at 09:05 still gave ten shares at 14:05."""
        s = snap([holding()], [sale()])
        due.merge(s)
        due.set_check(self.KEY, None)
        due.add_note(self.KEY, 0, 0, "用户：没有挂单")
        self.assertEqual(spy.sell(s, "DE", due.open_items())["shares"], 10)
        self.at(ny(2026, 12, 22, 14, 5))
        self.assertIsNone(spy.sell(s, "DE", due.open_items())["shares"])
        due.merge(s)
        self.assertIsNone(spy.sell(s, "DE", due.open_items())["shares"])
        self.assertIn("历史记录", due.lines(due.open_items())[0])
        due.add_note(self.KEY, 0, 0, "用户 14:05：仍然没有")
        self.assertEqual(spy.sell(s, "DE", due.open_items())["shares"], 10)

    def test_an_old_look_written_down_late_is_still_old(self):
        """Seventh audit 2026-12-22: 09:05's "nothing working", typed in again at 10:05, gave ten shares."""
        s = snap([holding()], [sale()])
        due.merge(s)
        due.set_check(self.KEY, None)
        count = lambda: spy.sell(s, "DE", due.open_items())["shares"]
        due.add_note(self.KEY, 0, 0, "用户：没有挂单")
        self.assertEqual(count(), 10)
        self.at(ny(2026, 12, 22, 10, 5))
        due.merge(s)
        for evidence in ("用户说 09:05 纽约零挂单", "用户 22:05 看的，零挂单"):        # 22:05 in Singapore is 09:05 in New York
            for observed in (None, "now"):
                with self.assertRaises(SystemExit):
                    due.add_note(self.KEY, 0, 0, evidence, observed=observed)
        for observed in ("2026-12-22T09:05-05:00", "2026-12-22T22:05+08:00", "2026-12-22T09:29:59-05:00"):
            for correct in (False, True):
                due.add_note(self.KEY, 0, 0, "用户说 09:05 纽约零挂单", observed=observed, correct=correct)
                self.assertIsNone(count(), observed)
        self.assertIn("补录", due.lines(due.open_items())[0])
        for bad in ("2026-12-22T09:00-05:00", "2026-12-22T22:40", "2026-12-22T10:30-05:00", "刚才"):     # before the last one, no zone, future, no time
            with self.assertRaises(SystemExit):
                due.add_note(self.KEY, 0, 0, "用户说的", observed=bad)
        due.add_note(self.KEY, 0, 0, "用户 23:04 看的，零挂单", observed="2026-12-22T23:04+08:00")
        self.assertEqual(count(), 10)
        due.add_note(self.KEY, 0, 0, "用户 23:05：刚看过", observed="now")
        self.assertEqual(count(), 10)
        with self.assertRaises(SystemExit):
            due.main(["note", "--key", self.KEY, "--filled", "0", "--working", "0", "--evidence", "用户说的"])

    def test_a_read_that_never_finished_is_a_failed_read(self):
        """Seventh audit 2026-12-22: the database check timed out before analyst_due ran, and `sell` still said ten."""
        import contextlib
        from scout.jobs import prod_read
        s = snap([holding()], [sale()])
        due.merge(s)
        due.set_check(self.KEY, None)
        due.add_note(self.KEY, 0, 0, "用户：没有挂单")
        count = lambda: spy.sell(s, "DE", due.open_items())["shares"]
        with mock.patch.object(prod_read, "lock_down"), mock.patch.dict(os.environ), contextlib.redirect_stdout(io.StringIO()):
            with mock.patch.object(prod_read, "check", mock.AsyncMock(side_effect=TimeoutError)):
                with self.assertRaises(TimeoutError):
                    prod_read.main(["scout/jobs/analyst.py", "daily"])               # another script says nothing about this read
                self.assertEqual(count(), 10)
                with self.assertRaises(TimeoutError):
                    prod_read.main(["scout/jobs/analyst_due.py"])
            self.assertIsNone(count())
            with mock.patch.object(prod_read, "check", mock.AsyncMock()), mock.patch.object(prod_read.runpy, "run_path", side_effect=KeyboardInterrupt):
                with self.assertRaises(KeyboardInterrupt):
                    prod_read.main(["scout/jobs/analyst_due.py"])
            self.assertIsNone(count())
            with mock.patch.object(prod_read, "check", mock.AsyncMock()), mock.patch.object(due, "snapshot", mock.AsyncMock(return_value=s)), \
                    mock.patch.object(prod_read.runpy, "run_path", side_effect=lambda *a, **k: due.main([])):
                prod_read.main(["scout/jobs/analyst_due.py"])
            self.assertEqual(count(), 10)

    def test_a_late_read_does_not_cover_a_newer_failure(self):
        import contextlib
        s = snap([holding()], [sale()])
        due.merge(s)

        async def slow():
            due.begin_read()                                                    # a newer attempt starts, and fails
            return s
        files = lambda: sorted((self.j / "data").glob("due_*.json"))
        with contextlib.redirect_stdout(io.StringIO()):
            with mock.patch.object(due, "snapshot", slow):
                self.assertEqual(due.main([]), 2)
            self.assertIn("没读到", due.unread())
            self.assertEqual(files(), [])                                      # nor does its snapshot become the latest one
            old, new = due.begin_read(), due.begin_read()
            self.assertFalse(due.mark_read(attempt=old))
            self.assertTrue(due.mark_read(attempt=new))
            self.assertFalse(due.mark_read("late failure", old))
            self.assertIsNone(due.unread())
        self.at(ny(2026, 12, 22, 10, 6))
        self.assertIn("超过 60 分钟", due.unread())

    def test_contradicting_working_shares_hold_until_the_broker_is_seen(self):
        """Seventh audit 2026-12-22: `--working 10` against a ledger of 0 was refused once; without the flag it was ten again."""
        import contextlib
        (self.j / "data").mkdir()
        sell, buy = "sell:15:2026-12-21", "restore:2026-12-21"
        s = snap([holding()], [sale(), {"key": buy, "text": "恢复", "remaining": None}], since="2026-12-21")
        due.merge(s)
        m = {"known": True, "decided_on": "2026-12-21", "off": False, "was_off": True, "next": {"latest": 100.0}}
        r = {"compare": {"verdict": "一致", "why": []}, "mine": m, "nav": m, "satellites": []}
        good = {"ticker": "DE", "verdict": "一致", "why": [], "raw": {"hit": "2026-12-21"}}
        sold, bought = ["sell", "DE"], ["restore", "--net-value", "10000", "--cash", "10000", "--cash-net-of-orders", "yes"]

        def run(args):
            out = io.StringIO()
            with mock.patch.object(due, "latest", return_value=("x", s)), mock.patch.object(spy, "completed", return_value=date(2026, 12, 21)), \
                    mock.patch.object(spy, "check", return_value=r), mock.patch.object(spy, "recheck", return_value=good), \
                    mock.patch.object(spy, "render", return_value=[]), contextlib.redirect_stdout(out):
                spy.main(args)
            return json.loads(out.getvalue().splitlines()[0])["shares"]

        for key, args, wrong, plain, want, other, still in ((sell, sold, "10", sold, 10, [*bought, "--working", "0"], 75),
                                                             (buy, bought, "30", [*bought, "--working", "0"], 75, sold, 10)):
            self.at(ny(2026, 12, 22, 9, 5))
            due.log_path().unlink()
            due.merge(s)
            due.add_note(sell, 0, 0, "用户：没有挂单")
            due.add_note(buy, 0, 0, "用户：没有挂单")
            self.assertEqual((run(plain), run(other)), (want, still))
            self.assertIsNone(run([*args, "--working", "nan"]))                 # not a statement about orders
            self.assertEqual(run(plain), want)
            self.at(ny(2026, 12, 22, 9, 6))
            self.assertIsNone(run([*args, "--working", wrong]))
            for step in (lambda: None, lambda: due.merge(s), lambda: due.set_check(key, None),
                         lambda: due.add_note(key, 0, 0, "用户：早些时候看的", observed="2026-12-22T09:05:30-05:00")):
                step()
                self.assertIsNone(run(plain), key)
                self.assertNotIn("没有挂单（", due.lines([x for x in due.open_items() if x["key"] == key])[0])
            self.assertEqual(run(other), still)                                 # the other position is not touched
            due.add_note(key, 0, 0, "用户：刚看过，确实没有", observed="now")
            self.assertEqual(run(plain), want)

    def test_an_ended_signal_with_a_contradiction_stays_open(self):
        s = snap([holding()], [sale()])
        due.merge(s)
        due.add_note(self.KEY, 10, 0, "用户：全部成交")
        due.dispute(True, "de", 5)
        self.assertEqual(len(due.merge(snap())), 1)
        due.add_note(self.KEY, 10, 0, "用户：没有别的挂单", observed="now")
        self.assertEqual(due.open_items(), [])

    def test_a_confirmed_difference_covers_only_itself(self):
        """Sixth audit 2026-12-22: five shares confirmed as not recorded yet; Scout caught up, then fell to 10, and it still counted."""
        key = "restore:2026-12-21"
        t = {"net_value": 12000.0, "cash": 1e5, "working": 0, "price": 100.0, "verdict": "一致"}

        def run(*path, said=75):
            for f in (due.log_path(), due.read_path()):
                f.unlink(missing_ok=True)
            due.merge(snap(rows=[{"key": key, "text": "恢复", "remaining": None}], since="2026-12-21"))
            due.set_target(key, 90.0, 12000.0, 100.0)
            due.set_check(key, None)
            out = []
            for i, n in enumerate((said, *path)):
                s = snap([holding(13, "SPY", True, float(n))] if n else [], [] if n else [{"key": key, "text": "恢复", "remaining": None}], since="2026-12-21")
                due.merge(s)
                if not i:
                    due.add_note(key, 80, 0, "用户：成交 80，Scout 还没补录", scout_behind=True)
                items = due.open_items()
                q = spy.restore({"known": True, "off": False}, s, item=items[0], items=items, **t)["shares"]
                self.assertEqual(q is None, "暂不给新增买回数量" in due.lines(items)[0])
                out.append(q)
            return out

        self.assertEqual(run(75, 78, 80, 10), [10, 10, 10, 10, None])
        self.assertEqual(run(70), [10, None])                                   # wider
        self.assertEqual(run(85), [10, None])                                   # reversed
        self.assertEqual(run(80, 75), [10, 10, None])                           # made up, then the same five again
        self.assertEqual(run(0), [10, None])                                    # Scout's core gone
        self.assertEqual(run(0, 80, said=0), [10, 10, 10])
        with self.assertRaises(SystemExit):
            due.add_note(key, 80, 0, "没有差额", scout_behind=True)

    def test_an_order_beyond_the_target_is_history_after_the_open(self):
        key = "restore:2026-12-21"
        due.merge(snap(rows=[{"key": key, "text": "恢复", "remaining": None}], since="2026-12-21"))
        due.set_target(key, 90.0, 12000.0, 100.0)
        due.add_note(key, 80, 15, "用户：成交 80，挂 15")
        due.merge(snap([holding(13, "SPY", True, 80.0)], since="2026-12-21"))
        self.assertIn("核心仓为 95 股", due.lines(due.open_items())[0])
        self.at(ny(2026, 12, 22, 10, 0))
        line = due.lines(due.open_items())[0]
        for part in ("历史记录", "多 5 股", "全部成交后的核心仓：待核"):
            self.assertIn(part, line)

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

    def test_a_crash_before_the_open_never_silences_the_due_check(self):
        a = runs.start("A", self.T)
        b = runs.start("A", ny(2026, 12, 22, 9, 22))
        self.assertEqual(b["action"], "busy")
        self.assertIn("核对待办", b["say"])
        c = runs.start("A", ny(2026, 12, 22, 9, 26))
        self.assertEqual(c["action"], "resume")
        with self.assertRaises(SystemExit):                      # the first run was taken over
            runs.mark("A", a["token"], "due", at=ny(2026, 12, 22, 9, 27))

    def test_a_live_run_keeps_its_place_and_late_is_not_open(self):
        a = runs.start("A", self.T)
        runs.mark("A", a["token"], "beat", at=ny(2026, 12, 22, 9, 20))
        self.assertEqual(runs.start("A", ny(2026, 12, 22, 9, 35))["action"], "busy")
        d = ny(2026, 12, 23, 9, 22)
        self.assertIn("还没开盘", runs.start("A", d)["say"])

    def test_done_is_bound_to_the_session_the_token_and_the_checks(self):
        a = runs.start("A", self.T)
        runs.mark("A", a["token"], "due", at=self.T)
        wrong, note = self.j / "2025-01-03-preopen.md", self.j / "2026-12-22-preopen.md"
        for x in (wrong, note):
            x.write_text("unrelated")
        names = runs.blocking_failures("A", note)
        with self.assertRaises(SystemExit):
            runs.mark("A", a["token"], "done", wrong, undone="；".join(f"{n}：x" for n in names), at=self.T)
        with self.assertRaises(SystemExit):                      # data time, memory and sources are never excused
            runs.mark("A", a["token"], "done", note, undone="；".join(f"{n}：x" for n in names), at=self.T)
        with mock.patch.object(runs, "blocking_failures", return_value=[]):
            runs.mark("A", a["token"], "done", note, at=ny(2026, 12, 22, 11, 5))
        self.assertEqual(runs.outcome("A", "2026-12-22"), "开盘后完成")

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

    def test_the_week_ends_with_the_friday_that_has_just_closed(self):
        def days(at):
            return [x.split("|")[1].strip() for x in tasks.report(at.date(), 5, at)[0].splitlines() if x.startswith("| 20")]
        fri = ny(2027, 1, 8, 21, 0)                                      # Saturday 10:00 in Singapore
        self.assertEqual(days(fri)[-1], "2027-01-08")
        self.assertEqual(days(ny(2027, 1, 8, 15, 0))[-1], "2027-01-07")   # still trading
        self.assertEqual(days(ny(2027, 1, 1, 21, 0))[-1], "2026-12-31")   # a Friday holiday
        self.assertIn("2027-01-08 E 机会", tasks.report(fri.date(), 5, fri)[1])
        early = ny(2027, 1, 8, 18, 5)                                    # C itself is running: C, W and E are not due yet
        missed = [m for m in tasks.report(early.date(), 5, early)[1] if m.startswith("2027-01-08")]
        self.assertEqual(missed, ["2027-01-08 A 盘前"])

    def test_slots_follow_singapore_through_holidays_and_daylight_saving(self):
        """Fourth audit 2026-12-22: with Friday closed, Saturday's scan was called missed on Friday morning."""
        sg = lambda *a: datetime(*a, tzinfo=tasks.SGT)
        thu, summer = date(2026, 12, 24), date(2027, 7, 9)                 # early close before a holiday; daylight time
        for task, d, before, after in (("E 机会", thu, sg(2026, 12, 26, 9, 30), sg(2026, 12, 26, 10, 1)),
                                       ("C 盘后", thu, sg(2026, 12, 25, 8, 0), sg(2026, 12, 25, 9, 1)),
                                       ("E 机会", summer, sg(2027, 7, 10, 9, 30), sg(2027, 7, 10, 10, 1)),
                                       ("C 盘后", summer, sg(2027, 7, 10, 8, 0), sg(2027, 7, 10, 9, 1)),
                                       ("A 盘前", summer, sg(2027, 7, 9, 21, 29), sg(2027, 7, 9, 21, 31))):
            with self.subTest(task=task, d=d):
                self.assertEqual((tasks.pending(task, d, before), tasks.pending(task, d, after)), (True, False))
        at = sg(2026, 12, 25, 10, 30).astimezone(NY)
        text, missed = tasks.report(at.date(), 5, at)
        self.assertNotIn("2026-12-24 E 机会", missed)
        self.assertIn("待跑", text)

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


    def test_the_first_trigger_day_must_agree(self):
        h = holding(stop=80.0, stop_hit="2026-12-08")
        r = spy.satellite(h, dict(zip(self.D, [100, 90, 79.99, 95])), {})
        self.assertEqual(r["verdict"], "待核")
        self.assertIn("首次触发日不同", r["why"][0])
        gap = {d: c for d, c in zip(self.D, [100, 90, 79.99, 95]) if d != self.D[1]}
        self.assertIn("缺 2026-12-08", spy.satellite({**h, "stop_hit": "2026-12-09"}, gap, {})["why"][0])


class SnapshotTests(Journal, unittest.IsolatedAsyncioTestCase):
    """Third audit 2026-12-22: a sale recorded between the two reads made 10 held + 4 sold = 14."""

    async def read(self, reads):
        from scout import db, market_filter, portfolio
        t = dict(id=1, shares=10, ticker="SPY", entry_price=100, last_close=95, opened_on=date(2026, 10, 2), plan={"filter_off": "2026-11-30"})
        held = [[{**t, "sold_shares": a}] for a, _ in reads]
        sells = [[dict(sold_on=date(2026, 12, 1), shares=b)] if b else [] for _, b in reads]
        mf = dict(month_end="2026-11-30", since="2026-11-30", off=True, close=100)
        am = mock.AsyncMock
        with mock.patch.object(portfolio, "trades", am(side_effect=held)), mock.patch.object(db, "fetch_all", am(side_effect=sells)), \
                mock.patch.object(portfolio, "get_settings", am(return_value={"account_size": 10000})), \
                mock.patch.object(market_filter, "current", am(return_value=mf)), mock.patch.object(market_filter, "bar_for", am(return_value=100)):
            return json.loads(json.dumps(await due.snapshot(), default=str))

    async def test_reads_that_straddle_a_sale(self):
        at, key = ny(2026, 12, 22, 9, 6), "sell:1:2026-11-30"
        due.merge(await self.read([(0, 4), (4, 4)]))                          # read again: one moment
        due.add_note(key, 4, 2, "用户：成交 4，挂 2")
        self.assertEqual((due.open_items()[0]["origin"], due.uncovered(due.open_items()[0])["left"]), (10, 4))
        due.log_path().unlink()
        s = await self.read([(0, 4)] * 3)                                     # never agrees: the reminder, no number
        due.merge(s)
        due.add_note(key, 4, 2, "用户：成交 4，挂 2")
        self.assertIsNone(due.open_items()[0].get("origin"))
        self.assertIn("余仓待核", due.lines(due.open_items())[0])
        self.assertIsNone(spy.sell(s, "SPY", due.open_items(), at=at)["shares"])
        s = await self.read([(4, 4)])                                         # and nothing wrong stayed in the ledger
        due.merge(s)
        due.set_check(key, None)
        self.assertEqual(spy.sell(s, "SPY", due.open_items(), at=at)["shares"], 4)


class SellGateTests(Journal):
    """The number needs the trigger, not only the reminder."""

    def cli(self, s, **patches):
        import contextlib
        (self.j / "data").mkdir(exist_ok=True)
        out = io.StringIO()
        with mock.patch.object(due, "latest", return_value=("x", s)), mock.patch.object(spy, "completed", return_value=date(2026, 12, 21)), \
                mock.patch.multiple(spy, **patches), contextlib.redirect_stdout(out):
            code = spy.main(["sell", s["due"][0]["ticker"]])
        return code, json.loads(out.getvalue().splitlines()[0])

    def ready(self, s):
        due.merge(s)
        due.add_note(s["due"][0]["key"], 0, 0, "用户：无成交无挂单")
        return s

    def test_core_needs_a_known_filter_and_an_agreeing_recomputation(self):
        no = mock.Mock(side_effect=AssertionError("not reached"))
        s = self.ready(snap([holding(13, "SPY", True, 15.0)], [sale(13, "SPY", 15.0)], off=True, since="2026-12-21"))
        code, q = self.cli({**s, "filter": None}, check=no)
        self.assertEqual((code, q["shares"], q["Scout 记录持有"]), (2, None, 15))
        agree = mock.Mock(return_value={"compare": {"verdict": "一致", "why": []}, "mine": {}, "nav": {}, "satellites": []})
        self.assertIsNone(self.cli({**s, "filter": {**s["filter"], "since": "2026-11-30"}}, check=agree)[1]["shares"])
        for verdict, want in (("待核", None), ("不一致", None), ("一致", 15)):
            m = {"known": True, "decided_on": "2026-12-21", "off": True, "was_off": False}
            r = mock.Mock(return_value={"compare": {"verdict": verdict, "why": ["x"]}, "mine": m, "nav": m, "satellites": []})
            self.assertEqual(self.cli(s, check=r)[1]["shares"], want)
            line = due.lines(due.open_items())[0]                         # the reminder says what the calculator says
            self.assertEqual("还有 15 股没有挂单" in line, want == 15)
            self.assertEqual("暂不给新增卖出数量" in line, want is None)
        r = mock.Mock(return_value={"compare": {"verdict": "一致", "why": []}, "mine": {**m, "was_off": True}, "nav": m, "satellites": []})
        self.assertIsNone(self.cli(s, check=r)[1]["shares"])              # risk off both months: nothing turned

    def test_the_latest_recomputation_reaches_the_reminder(self):
        """Fifth audit 2026-12-22: `sell` agreed, then `check` lost its source, and the reminder went on saying 4 more shares."""
        import contextlib
        s = self.ready(snap([holding(13, "SPY", True)], [sale(13, "SPY")], off=True, since="2026-12-21"))
        due.add_note("sell:13:2026-12-21", 4, 2, "用户：成交 4，挂 2")
        m = {"known": True, "decided_on": "2026-12-21", "off": True, "was_off": False, "close": 90.0, "mean": 100.0}
        r = lambda verdict: mock.Mock(return_value={"compare": {"verdict": verdict, "why": ["发行方净值没有取到"]}, "mine": m, "nav": m, "satellites": []})
        self.assertEqual(self.cli(s, check=r("一致"))[1]["shares"], 4)
        for verdict, shown in (("待核", False), ("一致", True), ("不一致", False)):
            out = io.StringIO()
            with mock.patch.object(due, "latest", return_value=("x", s)), mock.patch.object(spy, "completed", return_value=date(2026, 12, 21)), \
                    mock.patch.object(spy, "check", r(verdict)), mock.patch.object(spy, "render", return_value=[]), contextlib.redirect_stdout(out):
                spy.main(["check"])
            for text in (due.lines(due.open_items())[0], out.getvalue()):
                self.assertEqual("还有 4 股没有挂单" in text, shown, verdict)
        self.assertEqual(self.cli(s, check=r("一致"))[1]["shares"], 4)
        self.at(ny(2026, 12, 23, 9, 5))                                      # an agreement is that day's
        due.merge(s)
        due.add_note("sell:13:2026-12-21", 4, 2, "用户：还是这样")
        self.assertIn("今天还没独立复算", due.lines(due.open_items())[0])

    def test_a_verified_conflict_withdraws_the_count(self):
        """Sixth audit 2026-12-22: 75 read on its page against Yahoo's 70 stopped `check` before it wrote anything down."""
        import contextlib
        end = date(2026, 12, 21)
        closes = {end - timedelta(days=i): 100.0 for i in range(410) if spy.is_us_equity_trading_day(end - timedelta(days=i))}
        closes[end] = 70.0
        divs = {date(2025, 12, 19): 1.0, date(2026, 3, 20): 1.0, date(2026, 6, 19): 1.0, date(2026, 9, 18): 1.0, date(2026, 12, 18): 1.0}
        s = self.ready(snap([holding(13, "SPY", True), holding()], [sale(13, "SPY"), sale()], off=True, since="2026-12-21"))
        due.add_note(sale()["key"], 0, 0, "用户：没有挂单")
        (self.j / "data").mkdir()
        text = lambda key: next(x for x in due.lines(due.open_items()) if x.find("DE 卖出" if ":15:" in key else "SPY 卖出") > 0)
        typed = lambda p: ["--close", str(p), "--source", "https://example.org/spy", "--quote", f"SPY closed at {p:.2f} USD on Dec 21, 2026."]
        for nav_there in (False, True):
            for cmd in (["check"], ["sell", "SPY"], ["restore"]):
                with self.subTest(cmd=cmd, nav=nav_there):
                    due.set_check("sell:13:2026-12-21", None)
                    due.set_check(sale()["key"], None)
                    self.assertIn("还有 10 股没有挂单", text(":13:"))
                    with mock.patch.object(due, "latest", return_value=("x", s)), mock.patch.object(spy, "completed", return_value=end), \
                            mock.patch.object(spy, "yahoo", side_effect=lambda t, *a: (closes, divs) if t == "SPY" else ({}, {})), \
                            mock.patch.object(spy, "download"), mock.patch.object(spy, "sheet"), \
                            mock.patch.object(spy, "parse_nav", return_value={d: v for d, v in closes.items() if nav_there or d < end}), \
                            mock.patch.object(source, "fetch", mock.AsyncMock(return_value="SPY closed at 75.00 USD on Dec 21, 2026.")), \
                            contextlib.redirect_stdout(io.StringIO()):
                        self.assertEqual(spy.main([*cmd, *typed(75.0)]), 2)
                    self.assertIn("查证的收盘 75.0", text(":13:"))
                    self.assertNotIn("没有挂单", text(":13:"))
                    if cmd[0] == "sell":
                        self.assertIn("还有 10 股没有挂单", text(":15:"))      # SPY's conflict is not the stock's

    def test_no_prices_at_all_is_an_answer_not_a_crash(self):
        s = {**snap([holding(13, "SPY", True), holding()], off=True, since="2026-12-21")}
        with mock.patch.object(spy, "yahoo", side_effect=TimeoutError), mock.patch.object(spy, "download", side_effect=TimeoutError), \
                mock.patch.object(spy, "completed", return_value=date(2026, 12, 21)):
            r = spy.check(s)
        self.assertEqual(r["compare"]["verdict"], "待核")
        self.assertIn("error", r["satellites"][0])

    def test_the_first_line_alone_carries_one_count_or_none(self):
        s = snap([holding(13, "SPY", True)], off=True, since="2026-12-21")
        text = execution.actions([dict(id=13, ticker="SPY", shares=10, entry_price=1, last_close=1, plan={})], s["filter"], now=ny(2026, 12, 22, 9, 5))[0]["text"]
        s["due"] = [{**sale(13, "SPY"), "text": text}]
        due.merge(s)
        key, first = "sell:13:2026-12-21", lambda: due.lines(due.open_items())[0]
        for step in (lambda: None, lambda: due.add_note(key, 4, 2, "用户：成交 4，挂 2")):
            step()
            head = first().split("。")[0]
            self.assertTrue(head.startswith("⚠️ 待执行（有条件）") and "暂不给新增卖出数量" in head, head)
            self.assertNotRegex(head, r"\d 股")
            for part in ("2026-12-22 09:30 美东", "MOO", "不是下单数量"):    # the deadline survives
                self.assertIn(part, first())
        due.set_check(key, None)
        self.assertTrue(first().startswith("⚠️ 待执行：SPY 卖出，还有 4 股没有挂单"))
        self.assertNotIn("余仓", first())

    def test_a_stock_stop_does_not_wait_for_spy(self):
        no = mock.Mock(side_effect=AssertionError("not reached"))
        s = self.ready({**snap([holding(stop_hit="2026-12-21")], [sale()]), "filter": None})
        for hit, verdict, want in (("2026-12-21", "一致", 10), ("2026-12-18", "待核", None), (None, "一致", None)):
            r = mock.Mock(return_value={"verdict": verdict, "why": ["x"], "raw": {"hit": hit}})
            self.assertEqual(self.cli(s, check=no, recheck=r)[1]["shares"], want)


class SecondCloseTests(unittest.TestCase):
    PAGE = "State Street SPDR S&P 500 ETF (SPY) NYSEARCA: SPY · USD 731.48 +4.09 (0.56%) At close: Dec 21, 2026, 4:00 PM EST 731.09 -0.39 After-hours"

    def test_read_from_the_page_with_its_own_day(self):
        self.assertEqual(spy.page_close(self.PAGE, date(2026, 12, 21)), 731.48)
        self.assertIsNone(spy.page_close(self.PAGE, date(2026, 12, 22)))
        self.assertIsNone(spy.page_close(self.PAGE.replace("SPY", "VOO"), date(2026, 12, 21)))
        self.assertIsNone(spy.page_close(None, date(2026, 12, 21)))

    def test_a_typed_price_is_checked_on_its_page(self):
        d, q = date(2026, 12, 21), "NYSEARCA: SPY · USD 731.48 +4.09 (0.56%) At close: Dec 21, 2026"
        self.assertTrue(spy.quoted_close(self.PAGE, q, 731.48, d))
        self.assertFalse(spy.quoted_close(self.PAGE, q, 731.09, d))
        self.assertFalse(spy.quoted_close(self.PAGE, q.replace("731.48", "999.00"), 999.0, d))
        self.assertFalse(spy.quoted_close(self.PAGE, q, 731.48, date(2026, 12, 18)))
        for url in ("httpINVALID", "https://finance.yahoo.com/quote/SPY", None):
            with self.assertRaises(SystemExit):
                spy.second_close(d, 731.48, url, q)

    def test_the_quote_itself_carries_ticker_day_field_and_price(self):
        """Fourth audit 2026-12-22: QQQ's close passed because SPY stood elsewhere, and SPY's high passed as its close."""
        d = date(2026, 11, 30)
        good = "SPY regular session close on Nov 30, 2026 was 110.00 USD."
        self.assertTrue(spy.quoted_close(good, good, 110, d))
        for q in ("QQQ regular session close on Nov 30, 2026 was 110.00 USD.", "SPY intraday high Nov 30, 2026 was 110.00 USD.",
                  "SPY after-hours close Nov 30, 2026 was 110.00 USD.", "SPY previous close on Nov 30, 2026 was 110.00 USD.",
                  "SPY Nov 30, 2026 110.00 USD", "SPY close Nov 27, 2026, seen Nov 30, 2026: 110.00", "SPY close Nov 30, 2026 109.00, then 110.00",
                  "SPY fell and QQQ close on Nov 30, 2026 was 110.00 USD.", "regular close on Nov 30, 2026 was 110.00 USD."):
            with self.subTest(q=q):
                self.assertFalse(spy.quoted_close("Watchlist SPY. " + q, q, 110, d))
        self.assertIsNone(spy.page_close(self.PAGE.replace("At close", "After-hours"), date(2026, 12, 21)))

    def test_only_a_close_that_happened_counts(self):
        """Fifth audit 2026-12-22: an adjusted, an expected and a denied close passed."""
        d = date(2026, 11, 30)
        for q in ("SPY closed at 110.00 USD on Nov 30, 2026.", "SPY closing price on Nov 30, 2026 was $110.00", "SPY close on 2026-11-30 was 110.00 USD"):
            self.assertTrue(spy.quoted_close("News. " + q + " Volume was light.", q, 110, d), q)
        for q in ("SPY adjusted close on Nov 30, 2026 was 110.00 USD.", "SPY expected closing price on Nov 30, 2026 was 110.00 USD.",
                  "SPY did not close at 110.00 USD on Nov 30, 2026.", "SPY close forecast on Nov 30, 2026 was 110.00 USD.",
                  "SPY closed near 110.00 USD on Nov 30, 2026."):
            self.assertFalse(spy.quoted_close(q, q, 110, d), q)
        q = "SPY closed at 110.00 USD on Nov 30, 2026"                       # the words left out of the quote count too
        for page in (f"It is not true that {q}.", f"Expected: {q}.", f"{q} (estimated).", f"如果 {q}"):
            self.assertFalse(spy.quoted_close(page, q, 110, d), page)

    TABLE = ("SPY Stock Price History Historical Data DateOpenHighLowCloseAdj. CloseChangeVolumeDec 21, 2026731.34733.45728.35731.48731.480.56%49,968,944"
             "Dec 18, 2026716.97728.45714.69727.39727.391.48%101,760,998Dec 14, 2026707.55711.64697.33697.43695.16-1.11%51,787,555")

    def test_the_history_table_gives_its_close_column(self):
        self.assertEqual([spy.table_close(self.TABLE, date(2026, 12, d)) for d in (21, 18, 14, 17)], [731.48, 727.39, 697.43, None])
        self.assertIsNone(spy.table_close(self.TABLE.replace("SPY", "VOO"), date(2026, 12, 14)))
        row = "Dec 14, 2026707.55711.64697.33697.43695.16"
        self.assertTrue(spy.quoted_close(self.TABLE, row, 697.43, date(2026, 12, 14)))
        for wrong in (711.64, 695.16):                                       # the high, the adjusted close
            self.assertFalse(spy.quoted_close(self.TABLE, row, wrong, date(2026, 12, 14)))
        qqq = self.TABLE.replace("SPY", "QQQ")
        old = self.TABLE.replace("Dec 21, 2026731.34733.45728.35731.48731.480.56%49,968,944", "")
        d, row = date(2026, 12, 21), "Dec 21, 2026731.34733.45728.35731.48731.48"
        for sym in ("QQQ", "F", "V", "Ford Motor", "BRK.B"):                    # seventh audit: one-letter symbols passed
            self.assertIsNone(spy.table_close(self.TABLE.replace("Historical Data", sym + " Historical Data"), d), sym)
            self.assertIsNone(spy.page_close(self.PAGE.replace("· USD", f"· {sym} USD"), d), sym)
        torn = self.PAGE.replace("731.48", "730.00") + " " + self.TABLE         # header 730.00, table 731.48
        for q, x in (("NYSEARCA: SPY · USD 730.00 +4.09 (0.56%) At close: Dec 21, 2026", 730.0), (row, 731.48)):
            self.assertFalse(spy.quoted_close(torn, q, x, d))
            with mock.patch.object(source, "fetch", mock.AsyncMock(return_value=torn)):
                self.assertIn("不同的收盘价", spy.second_close(d, x, "https://example.org/spy", q)["clash"])
        for page in (old + " End of table " + qqq, old + qqq, "SPY Price History unavailable. Invesco " + qqq, qqq + " SPY", qqq):
            self.assertIsNone(spy.table_close(page, d), page)                # sixth audit: QQQ's row under SPY's title
            self.assertFalse(spy.quoted_close(page, row, 731.48, d), page)
        both = self.TABLE + " End of table " + qqq.replace("731.34733.45", "731.00733.00")
        self.assertTrue(spy.quoted_close(both, row, 731.48, d))
        self.assertFalse(spy.quoted_close(both, row.replace("731.34733.45", "731.00733.00"), 731.48, d))    # the other table's words
        self.assertIsNone(spy.page_close("NYSEARCA: SPY · Watchlist QQQ 70.00 +1.00 (1.45%) At close: Dec 21, 2026", d))
        self.assertFalse(spy.quoted_close("2x short SPY closed at 70.00 on Dec 21, 2026.", "SPY closed at 70.00 on Dec 21, 2026.", 70, d))
        for page, want in ((self.PAGE + self.TABLE, 731.48), (self.PAGE.replace("731.48", "730.00") + self.TABLE, None), (self.TABLE, 731.48)):
            with mock.patch.object(source, "fetch", mock.AsyncMock(return_value=page)):
                got = spy.second_close(date(2026, 12, 21), None, None, None)
            self.assertEqual(got and got["price"], want)
            self.assertEqual(bool(got.get("clash")), want is None)

    def check(self, nav_days, **kw):
        end = date(2026, 11, 30)
        prices = {end - timedelta(days=i): 100.0 for i in range(410) if spy.is_us_equity_trading_day(end - timedelta(days=i))}
        prices[end] = 110.0
        divs = {date(2025, 12, 19): 1.0, date(2026, 3, 20): 1.0, date(2026, 6, 19): 1.0, date(2026, 9, 18): 1.0}
        with mock.patch.object(spy, "yahoo", return_value=(prices, divs)), mock.patch.object(spy, "download"), mock.patch.object(spy, "sheet"), \
                mock.patch.object(spy, "completed", return_value=end), mock.patch.object(spy, "parse_nav", return_value={d: v for d, v in prices.items() if nav_days or d < end}), \
                mock.patch.object(spy, "second_close", **kw) as second:
            return spy.check({**snap(since="2026-04-30", month_end="2026-11-30"), "bar_next_month_end": None}), second

    def test_only_a_missing_nav_day_asks_for_it(self):
        r, second = self.check(True, return_value={"price": 999.0})
        second.assert_not_called()
        self.assertEqual((r["compare"]["verdict"], r["confirmed_close"]), ("一致", None))
        for got, verdict in (({"price": 110.0, "source": "u", "day": "2026-11-30"}, "一致"), (None, "待核"), ({"price": 110.0, "clash": "同一页面两个收盘价", "source": "u", "day": "x"}, "待核"), ({"price": 109.0, "source": "u", "day": "x"}, "待核")):
            self.assertEqual(self.check(False, return_value=got)[0]["compare"]["verdict"], verdict)


class QuantityTests(Journal):
    ON = {"known": True, "off": False}
    AT = ny(2026, 12, 22, 9, 6)
    KEY = "restore:2026-12-21"

    def item(self, filled=0, working=0, at=None, **kw):
        return {"key": self.KEY, "check": {"ok": True, "why": None, "ts": "2026-12-22T09:05:00-05:00"},
                "order": {"filled": filled, "working": working, "ts": (at or ny(2026, 12, 22, 9, 5)).isoformat(), "evidence": "x", "behind": 0}, **kw}

    def q(self, s=None, mine=None, item=None, **kw):
        w = kw.get("working", 0)
        return spy.restore(mine or self.ON, s or snap(since="2026-12-21"),
                           item=item or self.item(working=w if isinstance(w, int) else 0),
                           **{"net_value": 10000.0, "cash": 10000.0, "working": 0, "price": 100.0, "verdict": "一致", "at": self.AT, **kw})

    def test_restore_is_bounded_by_the_gap_the_cash_and_working_orders(self):
        self.assertEqual((self.q()["shares"], self.q()["limit"]), (75, "目标缺口"))
        self.assertEqual((self.q(cash=5050)["shares"], self.q(cash=5050)["limit"]), (50, "现金"))
        self.assertEqual(self.q(working=30, cash_net_of_orders=True, cash=7000)["shares"], 45)
        self.assertEqual(self.q(working=30, cash_net_of_orders=False, cash=7500)["shares"], 45)

    def test_restore_refuses_unknown_inputs(self):
        off = snap(off=True, since="2026-12-21")
        for kw in ({"cash": None}, {"net_value": None}, {"working": None}, {"working": 5}, {"price": None}, {"cash": float("nan")},
                   {"mine": {"known": False}}, {"mine": {"known": True, "off": True}}, {"s": off}, {"verdict": "待核"},
                   {"verdict": "不一致"}, {"item": {"key": self.KEY, "order": None}}, {"item": self.item(working=3)},
                   {"item": self.item(at=ny(2026, 12, 21, 20, 0))}, {"s": snap(since="2026-04-30")}):
            with self.subTest(kw=kw):
                self.assertIsNone(self.q(**kw)["shares"])

    def test_no_recovery_event_means_no_quantity(self):
        r = spy.restore(self.ON, snap(), net_value=10000.0, cash=10000.0, working=0, price=100.0, verdict="一致", item=None, at=self.AT)
        self.assertIsNone(r["shares"])
        self.assertIn("没有未结的过滤恢复", r["why"])

    def test_restore_counts_a_fill_once_before_and_after_scout_records_it(self):
        core = [holding(13, "SPY", True, 20.0)]
        self.assertEqual(self.q(item=self.item(20))["shares"], 55)
        self.assertEqual(self.q(snap(core, since="2026-12-21"), item=self.item(20))["shares"], 55)
        self.assertIsNone(self.q(snap(core, since="2026-12-21"), item=self.item(5))["shares"])

    def test_pending_recheck_prints_no_quantity(self):
        import contextlib
        s = snap(since="2026-12-21")
        s["due"] = [{"key": self.KEY, "text": "恢复", "remaining": None}]
        due.merge(s)
        due.add_note(self.KEY, 0, 0, "用户：空仓无挂单")
        r = {"mine": {**self.ON, "next": {"latest": 100.0}}, "compare": {"verdict": "待核", "why": ["分红缺失"]}, "satellites": []}
        out = io.StringIO()
        with mock.patch.object(due, "latest", return_value=("x", s)), mock.patch.object(spy, "completed", return_value=date(2026, 12, 21)), \
                mock.patch.object(spy, "check", return_value=r), mock.patch.object(spy, "render", return_value=[]), contextlib.redirect_stdout(out):
            (self.j / "data").mkdir()
            self.assertEqual(spy.main(["restore", "--net-value", "10000", "--cash", "10000", "--working", "0"]), 2)
        self.assertIn('"shares": null', out.getvalue())
        self.assertNotIn("75", out.getvalue())

    def test_sell_and_the_due_ledger_give_the_same_number(self):
        """Audit 2026-12-22: 10 due, 4 filled, 2 working and Scout not yet updated gave 4 in one tool and 8 in the other."""
        key, s = "sell:15:2026-12-21", snap([holding()], [sale()])
        due.merge(s)
        self.assertIsNone(spy.sell(s, "DE", due.open_items(), at=self.AT)["shares"])              # broker state unknown
        due.add_note(key, 4, 2, "用户：成交 4，挂 2")
        self.assertIn("还没独立复算", spy.sell(s, "DE", due.open_items(), at=self.AT)["why"])
        due.set_check(key, None)
        for _ in range(2):
            items = due.open_items()
            self.assertEqual((due.uncovered(items[0])["left"], spy.sell(s, "DE", items, at=self.AT)["shares"]), (4, 4))
            s = snap([holding(remaining=6.0)], [sale(remaining=6.0)])                            # then Scout records it
            due.merge(s)
        for bad in (-1, float("nan"), 5):
            self.assertIsNone(spy.sell(s, "DE", due.open_items(), bad, at=self.AT)["shares"])
        self.assertIsNone(spy.sell(s, "DE", due.open_items(), at=ny(2026, 12, 22, 9, 31))["shares"])   # the open came since
        self.assertIsNone(spy.sell(snap([holding()]), "DE", [], at=self.AT)["shares"])

    def test_the_order_of_updates_does_not_change_the_sale(self):
        """Second audit 2026-12-22: Scout recorded 4 of 10 before the first broker note, and the tool said 0 instead of 4."""
        key, six = "sell:15:2026-12-21", snap([holding(remaining=6.0)], [sale(remaining=6.0)])
        seen_late = snap([holding(remaining=6.0)], [{**sale(remaining=6.0), "recorded": 4.0}])
        for first, then in ((snap([holding()], [sale()]), six), (seen_late, seen_late)):
            with self.subTest(late=first is seen_late):
                due.log_path().unlink(missing_ok=True)
                due.merge(first)
                due.merge(then)
                due.add_note(key, 4, 2, "用户：累计成交 4，挂 2")
                due.set_check(key, None)
                self.assertEqual(due.uncovered(due.open_items()[0])["left"], 4)
                self.assertEqual(spy.sell(then, "DE", due.open_items(), at=self.AT)["shares"], 4)
                with self.assertRaises(SystemExit):
                    due.add_note(key, 5, 6, "11 股，多于触发时的 10 股")

    def test_the_reminder_goes_stale_with_the_calculator(self):
        s = snap([holding()], [sale()])
        due.merge(s)
        due.add_note("sell:15:2026-12-21", 0, 10, "用户：开盘前全部挂单")
        self.assertIn("不要重复下单", due.lines(due.open_items())[0])
        self.at(ny(2026, 12, 22, 10, 0))
        self.assertIn("订单状态待重新确认", due.lines(due.open_items())[0])
        self.assertNotIn("余量都已挂单", due.lines(due.open_items())[0])
        self.assertIsNone(spy.sell(s, "DE", due.open_items(), at=ny(2026, 12, 22, 10, 0))["shares"])

    def test_a_confirmed_close_fills_only_the_one_missing_nav_day(self):
        d1, d2, d3 = date(2026, 12, 29), date(2026, 12, 30), date(2026, 12, 31)
        closes = {d1: 730.0, d2: 731.0, d3: 732.0}
        self.assertEqual(spy.with_close({d1: 730.1, d2: 731.1}, closes, d3, 732.0)[d3], 732.0)
        self.assertEqual(spy.with_close({d1: 1.0, d3: 732.2}, closes, d3, 732.0)[d3], 732.2)      # the NAV itself wins
        for navs, price in (({d1: 730.1, d2: 731.1}, 733.0), ({d1: 730.1}, 732.0), ({d2: 731.1}, float("nan"))):
            with self.assertRaises(SystemExit):
                spy.with_close(navs, closes, d3, price)

    def test_an_old_recovery_is_a_question_not_a_signal(self):
        key, s = "restore:2026-04-30", snap()
        s["due"] = execution.actions([], s["filter"], now=self.AT, settings=s["settings"])
        s["due"] = [{"key": x["key"], "text": x["text"], "remaining": None} for x in s["due"]]
        self.assertEqual([x["key"] for x in due.merge(s)], [key])
        due.add_note(key, 0, 0, "用户：空仓无挂单")
        due.merge(s)
        self.assertIsNone(self.q(s, item=due.open_items()[0])["shares"])
        line = due.lines(due.open_items())[0]
        self.assertIn("不是新的买回信号", line)
        self.assertNotIn("约 75 股", line)
        due.confirm(key, "用户：4 月恢复后一直没买回")
        due.set_check(key, None)
        due.merge(s)
        self.assertEqual(self.q(s, item=due.open_items()[0])["shares"], 75)

    def test_an_unfinished_restore_goes_on_after_the_next_month_end(self):
        row = {"key": self.KEY, "text": "恢复", "remaining": None}
        due.merge(snap(rows=[row], since="2026-12-21"))
        later = snap(rows=[row], since="2026-12-21")
        later["filter"]["month_end"] = "2027-01-29"
        self.assertIsNone(due.merge(later)[0]["block"])

    def test_a_zero_account_is_a_figure_not_read(self):
        self.assertIsNone(self.q(net_value=0, cash=0)["shares"])
        self.assertEqual(self.q(cash=0)["shares"], 0)                          # no cash is possible

    def test_too_many_shares_on_order_is_said(self):
        item = self.item(75, 20, target={"shares": 90.0, "net_value": 12000.0, "price": 100.0}, core=75, review="x", first_seen="x")
        r = self.q(snap([holding(13, "SPY", True, 75.0)], since="2026-12-21"), item=item, net_value=12000.0, working=20, cash_net_of_orders=True)
        self.assertEqual((r["shares"], r["after_working"], r["over_target"]), (0, 95, 5))
        line = due.lines([item])[0]
        self.assertIn("多 5 股", line)
        self.assertNotRegex(line, "还差多少|MOO")
        self.assertIn("核心仓为 95 股", line)

    def test_whole_shares_are_one_limit_from_the_first_order_to_the_last(self):
        """Fifth audit 2026-12-22: 81.8 allowed 81 at first, and 82 filled closed the item without a word."""
        for want, cap in ((81.01, 81), (81.5, 81), (81.99, 81), (82.0, 82)):
            t = {"shares": want, "net_value": 12000.0, "price": 100.0}
            self.assertEqual(self.q(net_value=want * 100 / 0.75, cash=1e5)["shares"], cap)
            for held, open_, over in ((cap - 1, True, 0), (cap, False, 0), (cap + 1, True, 1)):
                item = self.item(held, target=t, core=held)
                s = snap([holding(13, "SPY", True, float(held))], since="2026-12-21")
                self.assertEqual(not due.restore_complete(item, s), open_, (want, held))
                q = self.q(s, item=item, cash=1e5, net_value=12000.0)
                self.assertEqual((q["shares"], q["over_target"], q["whole_shares"]), (max(0, cap - held), over, cap))
            q = self.q(snap([holding(13, "SPY", True, cap - 1.0)], since="2026-12-21"), item=self.item(cap - 1, 2, target=t), net_value=12000.0, working=2, cash_net_of_orders=True)
            self.assertEqual((q["shares"], q["over_target"]), (0, 1))

    def test_a_difference_needs_its_reason(self):
        """Fifth audit 2026-12-22: 80 at the broker and 75 in Scout; the reminder said reconcile, the calculator said 10."""
        t = {"shares": 90.0, "net_value": 12000.0, "price": 100.0}
        for broker, scout, said, want in ((80, 75, True, 10), (80, 75, False, None), (75, 80, True, None), (75, 80, False, None), (80, 80, False, 10)):
            item = self.item(broker, target=t, core=scout)
            item["order"]["behind"] = scout if said else None
            s = snap([holding(13, "SPY", True, float(scout))], since="2026-12-21")
            with self.subTest(broker=broker, scout=scout, said=said):
                self.assertEqual(self.q(s, item=item, net_value=12000.0, cash=1e5)["shares"], want)
                self.assertEqual("暂不给新增买回数量" in due.lines([{**item, "first_seen": "x"}])[0], want is None)

    def test_the_target_is_fixed_once_buying_starts(self):
        item = self.item(75, target={"shares": 75.0, "net_value": 10000.0, "price": 100.0})
        r = self.q(item=item, net_value=12000.0)
        self.assertIsNone(r["shares"])
        self.assertIn("--retarget", r["why"])
        self.assertEqual(self.q(item=item, net_value=12000.0, retarget=True)["shares"], 15)
        self.assertEqual(self.q(item=item, price=80.0)["shares"], 0)           # a lower price does not buy the drift
        before = {**item, "order": {**item["order"], "filled": 0}}
        r = self.q(item=before, net_value=12000.0)
        self.assertEqual((r["shares"], r["target_shares"]), (90, 90))          # nothing bought yet: recomputed
        self.assertIn("以净值为准", r["why"])

    def test_all_filled_but_not_recorded_leaves_nothing_to_sell(self):
        s = snap([holding()], [sale()])
        due.merge(s)
        due.add_note("sell:15:2026-12-21", 10, 0, "用户：全部成交")
        self.assertEqual(spy.sell(s, "DE", due.open_items(), at=self.AT)["shares"], 0)

    def test_scout_record_that_contradicts_the_note_gives_no_number(self):
        due.merge(snap([holding()], [sale()]))
        due.add_note("sell:15:2026-12-21", 1, 0, "用户：成交 1")
        s = snap([holding(remaining=5.0)], [sale(remaining=5.0)])
        due.merge(s)
        self.assertIsNone(due.uncovered(due.open_items()[0])["left"])
        self.assertIsNone(spy.sell(s, "DE", due.open_items(), at=self.AT)["shares"])
        self.assertIn("对不上", due.lines(due.open_items())[0])

    def test_scouts_reminder_carries_the_order_type_and_an_estimate(self):
        mf = {"off": False, "since": "2026-12-31", "month_end": "2026-12-31", "close": 730.0}
        s = {"account_size": 15000.0, "satellite_max_pct": 0.25, "satellite_used": 2500.0, "core_used": 0.0}
        row = execution.actions([], mf, ny(2026, 12, 31, 17, 0), settings=s)[0]["text"]
        for part in ("约 15 股", "估算", "MOO", "09:25", "01-04 09:30", "新加坡 01-04 22:30"):
            self.assertIn(part, row)
        self.assertIn("股数待核", execution.actions([], mf, ny(2026, 12, 31, 17, 0))[0]["text"])


class SwitchTests(unittest.TestCase):
    """Fourth audit 2026-12-22: normal before and after, Scout said a recovery had happened, and the tool gave 81 shares."""
    DAY = "2026-12-31"

    def m(self, was, off, day=DAY):
        return {"known": True, "decided_on": day, "close": 110.0, "mean": 100.0, "off": off, "was_off": was, "changed": None if was is None else was != off}

    def test_only_off_to_on_is_a_recovery(self):
        for was, off, back, turn in ((False, False, False, False), (False, True, False, True), (True, True, False, False),
                                     (True, False, True, False), (None, False, False, False)):
            m = self.m(was, off)
            with self.subTest(was=was, off=off):
                self.assertEqual(spy.event({"mine": m, "nav": m}, self.DAY, False) is None, back)
                self.assertEqual(spy.event({"mine": m, "nav": m}, self.DAY, True) is None, turn)
        yes, no = self.m(True, False), self.m(False, False)
        self.assertIsNotNone(spy.event({"mine": yes, "nav": no}, self.DAY, False))          # both series must show it
        self.assertIsNotNone(spy.event({"mine": yes, "nav": None}, self.DAY, False))

    def test_scouts_switch_day_is_compared(self):
        end = date(2026, 12, 31)
        f = lambda since, off=False: {"filter": {"off": off, "month_end": self.DAY, "since": since}}
        same, back = self.m(False, False), self.m(True, False)
        self.assertEqual(spy.compare(same, same, f(self.DAY), end)["verdict"], "待核")
        self.assertEqual(spy.compare(back, back, f("2026-04-30"), end)["verdict"], "待核")
        self.assertEqual(spy.compare(same, same, f("2026-04-30"), end)["verdict"], "一致")
        self.assertEqual(spy.compare(back, back, f(self.DAY), end)["verdict"], "一致")

    DIVS = {date(2025, 12, 19): 1.0, date(2026, 3, 20): 1.0, date(2026, 6, 19): 1.0, date(2026, 9, 18): 1.0}

    def older(self, before, divs, nav=lambda d, v: v):
        end, later = date(2026, 11, 30), {"mine": self.m(False, False), "nav": self.m(False, False)}
        closes = {end - timedelta(days=i): 100.0 for i in range(410) if spy.is_us_equity_trading_day(end - timedelta(days=i))}
        closes[end], closes[spy.previous_month_end(end)] = 110.0, before
        with mock.patch.object(spy, "yahoo", return_value=(closes, divs)), mock.patch.object(spy, "download"), \
                mock.patch.object(spy, "sheet"), mock.patch.object(spy, "parse_nav", return_value={d: nav(d, v) for d, v in closes.items()}):
            return spy.event(later, "2026-11-30", False)

    def test_an_older_recovery_is_judged_on_its_own_month_end(self):
        self.assertIsNone(self.older(90.0, self.DIVS))
        self.assertIn("不是恢复", self.older(100.0, self.DIVS))

    def test_an_older_month_needs_the_same_complete_data(self):
        """Fifth audit 2026-12-22: without its distributions October read risk off, and a recovery appeared that never was."""
        self.assertIn("不是恢复", self.older(99.5, self.DIVS))
        for divs in ({}, {k: v for k, v in self.DIVS.items() if k.month != 6}):
            self.assertIn("分红", self.older(99.5, divs))
            self.assertIn("分红", self.older(90.0, divs))
        self.assertIn("相差超过 1%", self.older(90.0, self.DIVS, lambda d, v: v * (1.02 if d == date(2026, 7, 31) else 1)))
        line = spy.evaluate(spy.total_return({**months([100.0] * 12, until=date(2026, 11, 30))}, {}), date(2026, 11, 30))
        self.assertTrue(line["was_near"])
        self.assertIn("0.05%", spy.switched({**self.m(True, False), "was_near": True}, False))


SEEDS, SEED_FROM = int(os.environ.get("SEEDS", 60)), int(os.environ.get("SEED_FROM", 0))


class StateTests(Journal):
    """The reminder, the calculator and the ledger on every state, instead of one test per audit finding."""

    def one_voice(self, s, at=None):
        """Whatever the state: a count in the reminder is the calculator's count, and nothing else reads like an order."""
        items = due.open_items()
        for it, line in zip(sorted(items, key=lambda x: (not x["key"].startswith("sell:"), x["first_seen"])), due.lines(items)):
            d = due.decide(it, items)
            if d["kind"] not in ("ok", "unchecked", "orders"):
                self.assertTrue(line.startswith("⚠️ 待执行（有条件）"), line)
                self.assertNotRegex(line, r"股转现金|没有挂单|余仓 \d")
            if d["left"]:
                self.assertIn(f"还有 {d['left']:g} 股没有挂单", line)
            else:
                self.assertNotIn("股没有挂单", line)
        q = spy.sell(s, "SPY", items)
        mine = [due.decide(x, items) for x in items if x["key"] in {d["key"] for d in s["due"] if d["key"].startswith("sell:")}]
        if s["filter"] and mine:
            self.assertEqual(q["shares"], None if any(d["kind"] != "ok" for d in mine) else sum(d["left"] for d in mine))
        elif mine:
            self.assertIsNone(q["shares"])
        return q

    def test_every_combination_of_one_core_sale(self):
        import itertools
        key, buy = "sell:13:2026-12-21", "restore:2026-11-30"
        n = given = 0
        for off, mixed, note, check, other in itertools.product((True, None), (False, True), (None, (0, 0), (0, 10), (4, 2), (10, 0), "stale"),
                                                                (None, "ok", "bad"), (None, (0, 20), (10, 0))):
            due.log_path().unlink(missing_ok=True)
            self.at(ny(2026, 12, 21, 9, 0))
            if other:
                due.merge(snap(rows=[{"key": buy, "text": "恢复", "remaining": None}], since="2026-11-30"))
                due.add_note(buy, *other, "用户：买单")
            row = {**sale(13, "SPY"), "text": "⚠️ 待执行：SPY 2026-12-21 核心仓避险转现金，卖出记录余仓 10 股转现金。计划开盘 2026-12-22 09:30 美东。x",
                   **({"mixed": True, "remaining": None} if mixed else {})}
            s = snap([holding(13, "SPY", True)], [row], off=True, since="2026-12-21")
            if off is None:
                s["filter"] = None
            due.merge(s)
            if note == "stale":
                due.add_note(key, 0, 5, "用户：昨天挂 5")
            self.at(ny(2026, 12, 22, 9, 5))
            due.merge(s)
            if check:
                due.set_check(key, None if check == "ok" else "切换没有发生")
            if note and note != "stale":
                due.add_note(key, *note, "用户：今天")
            with self.subTest(off=off, mixed=mixed, note=note, check=check, other=other):
                q = self.one_voice(s)
                clean = off and not mixed and note and note != "stale" and (check == "ok" or not check and sum(note) == 10 or not check and False)
                clean = clean and (not other or other == (10, 0))               # those ten are the ten Scout shows
                self.assertEqual(q["shares"], 10 - sum(note) if clean else None)
                given += bool(clean)
                n += 1
        self.assertEqual(n, 216)
        self.assertGreater(given, 8)

    def test_cancelling_the_old_buy_frees_the_sale_at_once(self):
        buy, key = "restore:2026-11-30", "sell:13:2026-12-21"
        due.merge(snap(rows=[{"key": buy, "text": "恢复", "remaining": None}], since="2026-11-30"))
        due.add_note(buy, 10, 20, "用户：成交 10，挂 20")
        s = snap([holding(13, "SPY", True)], [sale(13, "SPY")], off=True, since="2026-12-21")
        due.merge(s)
        due.add_note(key, 0, 0, "用户：没有卖单")
        due.set_check(key, None)
        self.assertIsNone(self.one_voice(s)["shares"])
        self.assertIn("核心仓为 30 股", " ".join(due.lines(due.open_items())))
        due.add_note(buy, 10, 0, "用户：买单撤了")
        self.assertEqual([x["key"] for x in due.open_items()], [key])           # not "20 working" and "0 working" in one line
        self.assertEqual(self.one_voice(s)["shares"], 10)

    def test_an_order_placed_after_the_last_note_is_not_forgotten(self):
        """Found by the random histories: 0 / 0 noted, an order placed, the signal ends, and the item closed on the old note."""
        due.merge(snap([holding(13, "SPY", True)], [sale(13, "SPY")], off=True, since="2026-12-21"))
        due.add_note("sell:13:2026-12-21", 0, 0, "用户：还没挂")
        self.at(ny(2027, 2, 1, 9, 5))
        on = snap([holding(13, "SPY", True)], since="2027-01-29")
        self.assertIn("再看一次", due.lines(due.merge(on))[0])
        due.add_note("sell:13:2026-12-21", 0, 0, "用户：没有挂单")
        self.assertEqual(due.open_items(), [])

    def test_a_second_signal_on_the_same_shares_waits_for_the_first(self):
        """Found by the random histories: 34 shares still on sale from the first signal, and the second asked for all 75."""
        old, new = "sell:13:2026-12-21", "sell:13:2027-02-26"
        due.merge(snap([holding(13, "SPY", True, 75.0)], [sale(13, "SPY", 75.0)], off=True, since="2026-12-21"))
        due.add_note(old, 3, 34, "用户：成交 3，挂 34")
        due.merge(snap([holding(13, "SPY", True, 75.0)], since="2027-01-29"))
        s = snap([holding(13, "SPY", True, 75.0)], [sale(13, "SPY", 75.0, "2027-02-26")], off=True, since="2027-02-26")
        self.at(ny(2027, 3, 1, 9, 5))
        due.merge(s)
        due.set_check(new, None)
        due.add_note(new, 0, 0, "用户：新的还没挂")
        self.assertIsNone(self.one_voice(s)["shares"])
        due.add_note(old, 3, 0, "用户：旧单撤了")
        s = snap([holding(13, "SPY", True, 72.0)], [sale(13, "SPY", 72.0, "2027-02-26")], off=True, since="2027-02-26")
        self.assertEqual([x["key"] for x in due.merge(s)], [new])
        self.assertEqual(self.one_voice(s)["shares"], 72)

    def test_a_difference_beyond_the_target_stays_open(self):
        key = "restore:2026-12-21"
        for broker, scout, still in ((90, 95, True), (95, 95, True), (90, 90, False), (95, 90, True)):
            due.log_path().unlink(missing_ok=True)
            due.merge(snap(rows=[{"key": key, "text": "恢复", "remaining": None}], since="2026-12-21"))
            due.set_target(key, 90.0, 12000.0, 100.0)
            due.add_note(key, broker, 0, "用户：成交")
            items = due.merge(snap([holding(13, "SPY", True, float(scout))], since="2026-12-21"))
            self.assertEqual(bool(items), still, (broker, scout))
            if still:
                self.assertIn("5 股", due.lines(items)[0])
        due.add_note(key, 95, 0, "用户：多出的 5 股是另外买的", settled=True)
        self.assertEqual(due.open_items(), [])

    def test_random_histories_never_oversell_overbuy_or_forget_an_order(self):
        """Broker, Scout and ledger drift apart at random while the filter turns; signals come from execution.actions."""
        import random
        numbers = questions = 0
        for seed in range(SEED_FROM, SEED_FROM + SEEDS):
            rnd = random.Random(seed)
            price = rnd.choice((100.0, 110.0, 97.3, 731.48 / 7))
            cap = int(7500 / price)
            due.log_path().unlink(missing_ok=True)
            day = date(2026, 1, 30)
            since, off, trades, tid = str(day), True, [dict(id=1, ticker="SPY", shares=75.0, sold_shares=0.0, entry_price=100, last_close=100, plan={})], 1
            pos, filled, working, booked, sold = 75.0, {}, {}, {}, []
            self.at(datetime.combine(spy.next_us_equity_trading_day(day), datetime.min.time().replace(hour=9, minute=5), NY))

            def scan(mixed=False):
                f = {"off": off, "since": since, "month_end": since, "close": 100.0}
                held = [t for t in trades if t["shares"] - t["sold_shares"] > 0]
                rows = []
                for a in execution.actions(held, f, now=rec.ny_now(), settings={"account_size": 10000}):
                    sell = a["key"].startswith("sell:")
                    t = next((t for t in held if sell and str(t["id"]) == a["key"].split(":")[1]), None)
                    rows.append({"key": a["key"], "text": a["text"], "ticker": "SPY", "trade_id": str(t["id"]) if t else None, "trigger": since,
                                 "remaining": t["shares"] - t["sold_shares"] if t and not mixed else None,
                                 "recorded": sum(n for d, i, n in sold if i == t["id"] and d > since) if t and not mixed else None, "mixed": bool(t and mixed)})
                s = {"session": since, "due": rows, "filter": f, "settings": {"satellite_max_pct": 0.25, "satellite_used": 0.0, "account_size": 10000},
                     "holdings": [{"id": t["id"], "ticker": "SPY", "core": True, "remaining": t["shares"] - t["sold_shares"]} for t in held]}
                due.merge(s)
                return s

            def tell():                                                     # the user reads the broker's page aloud
                for it in due.open_items():
                    k = it["key"]
                    if it.get("block"):                                     # and answers the question about the record
                        due.confirm(k, "用户：是没做完的买回")
                    if k.startswith(("sell:", "restore:")):
                        due.add_note(k, filled.get(k, 0.0), working.get(k, 0.0), "用户：券商页面",
                                     scout_behind=k.startswith("restore:") and filled.get(k, 0.0) > (it.get("core") or 0) + due.SAME)
                        if k in {x["key"] for x in due.open_items()}:
                            due.set_check(k, None)

            def ask(s):
                nonlocal numbers
                items = due.open_items()
                self.one_voice(s)
                out = {}
                for d in s["due"]:
                    it = next((x for x in items if x["key"] == d["key"]), None)
                    if d["key"].startswith("sell:") and it:
                        left = due.decide(it, items)["left"]
                        if left:
                            self.assertLessEqual(left + sum(working.values()), pos + 1e-9, (seed, "oversold", left, working, filled, booked, [(t["id"], t["shares"], t["sold_shares"]) for t in trades], due.lines(items)))
                            out[d["key"]] = left
                it = next((x for x in items if x["key"].startswith("restore:") and not x.get("ended")), None)
                if it and not off:
                    w = working.get(it["key"], 0.0)
                    q = spy.restore({"known": True, "off": False}, s, net_value=10000.0, cash=10000.0, working=w, price=price, verdict="一致",
                                    item=it, items=items, cash_net_of_orders=True)
                    if q["shares"] is not None:
                        due.set_target(it["key"], q["target_shares"], q["net_value"], q["price"])
                    if q["shares"]:
                        self.assertLessEqual(pos + sum(working.values()) + q["shares"], cap + 1e-9, (seed, "overbought"))
                        out[it["key"]] = float(q["shares"])
                numbers += len(out)
                return out

            def fill(k, n):
                nonlocal pos
                working[k] -= n
                filled[k] = filled.get(k, 0.0) + n
                pos += -n if k.startswith("sell:") else n

            def book(k):                                                    # Scout is told about the fills so far
                nonlocal tid
                n = filled.get(k, 0.0) - booked.get(k, 0.0)
                if n <= 0:
                    return
                booked[k] = filled[k]
                if k.startswith("sell:"):
                    sold.append((str(rec.ny_now().date()), int(k.split(":")[1]), n))
                    next(t for t in trades if str(t["id"]) == k.split(":")[1])["sold_shares"] += n
                else:
                    tid += 1
                    trades.append(dict(id=tid, ticker="SPY", shares=n, sold_shares=0.0, entry_price=100, last_close=100, plan={}))

            for _ in range(40):
                move = rnd.choice(("scan", "scan", "mixed", "order", "order", "fill", "fill", "cancel", "book", "book", "flip", "lost", "later", "say", "late"))
                live = [k for k, n in working.items() if n > 0]
                if move == "flip" and rnd.random() < 0.5:
                    day = spy.next_us_equity_trading_day(day)
                    while not spy.is_month_end(day):
                        day = spy.next_us_equity_trading_day(day)
                    since, off = str(day), not off
                    self.at(datetime.combine(spy.next_us_equity_trading_day(day), datetime.min.time().replace(hour=9, minute=5), NY))
                elif move == "order":
                    s = scan()
                    tell()
                    s = scan()
                    for k, n in ask(s).items():
                        working[k] = working.get(k, 0.0) + rnd.choice((n, max(1.0, n // 2)))
                elif move == "fill" and live:
                    k = rnd.choice(live)
                    fill(k, rnd.choice((working[k], min(working[k], 1.0))))
                elif move == "cancel" and live:
                    working[rnd.choice(live)] = 0.0
                elif move == "book" and filled:
                    book(rnd.choice(sorted(filled)))
                elif move == "later":
                    self.at(rec.ny_now().replace(hour=14))
                s = scan(mixed=move == "mixed")
                if move == "lost":
                    due.mark_read("OSError")
                    self.assertEqual(ask(s), {}, seed)
                self.one_voice(s)
                if move == "say":                                           # a working count the ledger does not have
                    due.dispute(True, "SPY", sum(n for k, n in working.items() if k.startswith("sell:")) + 1)
                    due.dispute(False, "SPY", 1000.0)
                    self.assertEqual(ask(s), {}, seed)
                if move == "late" and rec.ny_now().hour == 14:              # this morning's look, typed in this afternoon
                    for it in due.open_items():
                        if it["key"].startswith(("sell:", "restore:")) and (not it["order"] or it["order"]["ts"] < f"{rec.ny_now():%Y-%m-%d}T09:06"):
                            due.add_note(it["key"], filled.get(it["key"], 0.0), working.get(it["key"], 0.0), "用户：早上看的",
                                         observed=rec.ny_now().replace(hour=9, minute=6).isoformat())
                            self.assertFalse([x for x in due.open_items() if x["key"] == it["key"] and due.decide(x, due.open_items())["left"]], seed)
                if move == "later":                                         # nothing said before the open counts after it
                    noted = [x for x in due.open_items() if x.get("order") and "T14" not in x["order"]["ts"]]
                    self.assertFalse([x for x in noted if due.decide(x, due.open_items())["left"]], seed)
                for k, n in working.items():
                    if n > 0:
                        self.assertIn(k, [x["key"] for x in due.open_items()], (seed, "an order on the books was forgotten"))
            asked = False
            for turn in range(12):                                          # then the user follows the tool to the end
                for k in list(working):
                    fill(k, working[k])
                for k in list(filled):
                    book(k)
                s = scan()
                tell()
                s = scan()
                for k, n in ask(s).items():
                    working[k] = working.get(k, 0.0) + n
                for it in due.open_items():                                 # shares from an earlier buy recorded months late
                    if turn > 6 and it["key"].startswith("restore:") and it.get("review") and "两边先对齐" in due.restore_gap(it):
                        due.add_note(it["key"], filled.get(it["key"], 0.0), 0, "用户：是上一次买的", settled=True)
                        asked = True
            questions += asked
            left = [x["key"] for x in due.open_items()]
            self.assertTrue(all(k.startswith("reconcile:") for k in left), (seed, off, pos, filled, booked, due.lines(due.open_items())))
            if f"reconcile:{since}" not in due.ledger() and not asked:                    # recovered with part of the core kept: a question, no size
                self.assertEqual(pos, 0 if off else cap, seed)
        self.assertGreater(numbers, SEEDS * 2)                                # not vacuous
        self.assertLessEqual(questions, SEEDS // 20)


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

    def test_a_typed_quote_must_be_possible(self):
        at = ny(2026, 12, 22, 9, 5)
        r = quotes.manual("SPY=731.20@09:01", at)
        self.assertEqual((r["时段"], r["报价时间纽约"]), ("盘前", "2026-12-22T09:01-05:00"))
        self.assertNotIn("过时", r)
        self.assertIn("过时", quotes.manual("SPY=731.20@07:30", at))
        for bad in ("SPY=0@09:01", "SPY=731@29:99", "SPY=731@09:30", "SPY=731"):
            with self.assertRaises(SystemExit):
                quotes.manual(bad, at)

    def test_last_nights_print_is_not_a_pre_market_quote(self):
        self.assertIn("没有当前报价", self.r(when=ny(2026, 12, 21, 19, 55))["过时"])
        self.assertNotIn("过时", self.r())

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

    def test_b0_enters_the_stress_and_a_stale_file_does_not(self):
        s = snap([holding(13, "SPY", True, 1.0, last_close=100.0), holding(remaining=1.0, last_close=100.0)])
        b0 = {"asof": "2026-12-21", "values": {"DE": 500.0, "SPY": 5000.0, "XYZ": 4000.0}}
        r = risk.exposure(s, {"DE": 0.01, "XYZ": 0.05}, b0)
        both = next(c for c in r["压力情景"] if c["范围"] == "Scout + B0")
        self.assertAlmostEqual(both["损失"], 30 + 500 + 900)
        self.assertIsNone(both["占账户"])
        xyz = next(n for n in r["个股"] if n["代码"] == "XYZ")
        self.assertAlmostEqual(xyz["已知合计"], 4000 + 5100 * .05)
        now, old = risk.exposure(s, None, None), risk.exposure(s, None, None, "没读到")      # seventh audit: room to buy from an old snapshot
        self.assertIsNotNone(now["卫星剩余额度"])
        self.assertIsNone(old["卫星剩余额度"])
        self.assertIn("只作历史查看", old["持仓状态"])
        self.assertEqual(old["压力情景"], now["压力情景"])
        morning, during = "2026-12-22T08:00:00+08:00", "2026-12-22T15:55:00-05:00"
        for f, same in (({"asof": "2025-01-01"}, False), ({"asof": "2026-12-17"}, False), ({"asof": "2026-12-22"}, False), ({"asof": "2026-12-21"}, True),
                        ({"asof": morning}, False), ({"asof": during}, False),         # sixth audit: when it was made is not what it is valued at
                        ({"asof": morning, "session": "2026-12-21"}, True), ({"asof": during, "session": "2026-12-21", "basis": "close"}, True),
                        ({"asof": during, "session": "2026-12-22"}, False), ({"asof": morning, "session": "2026-12-21", "basis": "intraday"}, False),
                        ({"asof": "2026-12-21T09:00:00-05:00", "session": "2026-12-21"}, False), ({"asof": "2026-12-18", "session": "2026-12-21"}, False)):
            r = risk.exposure(s, None, {**b0, **f})
            self.assertEqual({c["范围"] for c in r["压力情景"]}, {"只含 Scout", "Scout + B0"} if same else {"只含 Scout"}, f)
            self.assertEqual("没有计入" in r["B0 覆盖"], not same)
        self.assertEqual(risk.valuation_day("2026-12-20"), ("2026-12-18", None))     # a Sunday stands for Friday's close
        for bad in ("2026-12-22T08:00:00", "昨天"):
            with self.assertRaises(SystemExit):
                risk.valuation_day(bad)

    def test_an_old_price_is_a_missing_price(self):
        r = risk.exposure(snap([holding(last_date="2026-10-01"), holding(13, "SPY", True, 1.0)]), None, None)
        self.assertEqual((r["价格过期"], r["压力情景"], r["卫星"]), ({"DE": "2026-10-01"}, [], 0))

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
            "diluted_shares": f([100], "diluted average shares"),
            "shares_outstanding": f([100000000], "cover page shares outstanding")}}

    def page(self, s):
        return "Year ended November 1, 2026 (in millions) | " + " | ".join(v["quote"] for v in s["figures"].values())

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
        s["figures"]["finance_net_income"] = {"values": [90], "quote": "finance loss for the consolidated statement line (90)"}
        self.assertIn("正负号", " ".join(parts.validate(s, page + s["figures"]["finance_net_income"]["quote"], self.TODAY)))
        words = "equipment net income for the consolidated statement line "
        for shown, typed, error in (("-500 400 300", 500, "正负号"), ("−500 400 300", 500, "正负号"), ("$(500) $400 $300", 500, "正负号"),
                                    ("- 500 400 300", 500, "分不清"), ("-500 400 300", -500, None), ("($500) 400 300", -500, None)):
            s = self.spec()
            s["figures"]["equipment_net_income"] = {"values": [typed, 400, 300], "quote": words + shown}
            got = " ".join(parts.validate(s, self.page(s), self.TODAY))
            self.assertIn(error, got) if error else self.assertEqual(got, "")
        s = self.spec()                                                                # the minus left out of the quote
        s["figures"]["equipment_net_income"] = {"values": [500, 400, 300], "quote": words + "500 400 300"}
        self.assertIn("找不到", " ".join(parts.validate(s, self.page(s).replace("line 500 400", "line -500 400"), self.TODAY)))
        s = self.spec()
        s["figures"]["equipment_net_income"]["values"] = [600, 500, 400]
        self.assertIn("年份顺序", " ".join(parts.validate(s, page, self.TODAY)))
        self.assertIn("单位", " ".join(parts.validate(self.spec(), page.replace("in millions", ""), self.TODAY)))
        s = self.spec()
        s["figures"]["equipment_net_income"]["values"] = [400]                         # one year of a cyclical
        self.assertTrue(parts.validate(s, page, self.TODAY))
        s = self.spec()
        self.assertIn("找不到", parts.validate(s, page.replace("equipment borrowings", "x").replace("900", "9"), self.TODAY)[0])
        s["figures"]["equipment_debt"].update(values=[900], parts=[[500, 300]])
        self.assertIn("加总", " ".join(parts.validate(s, page, self.TODAY)))


class ScreenBranchTests(unittest.IsolatedAsyncioTestCase):
    """SMCI (low base) and ULTA (periods) as their own forced cases: the live rows left earlier through other checks."""

    async def screen(self, change):
        from scout import market_filter as mf
        from scout.jobs import implied_screen
        end = date(2026, 12, 21)
        dates = [end - timedelta(days=91 * i) for i in reversed(range(24))]
        data = [dict(ticker="ABC", metric=k, period_end=d, period_start=d - timedelta(days=90) if k != "equity" else None,
                     value=x * 1.01 ** i) for i, d in enumerate(dates)
                for k, x in (("net_income", 5), ("revenue", 100), ("operating_cash_flow", 30), ("equity", 100))]
        change(data, dates)
        rows = [[dict(ticker="ABC")], data, [dict(ticker="ABC", date=end, close=100)], [dict(ticker="ABC", sector="Tech")],
                [dict(ticker="ABC", asof=end, payload=dict(sharesOutstanding=5, marketCap=500))]]
        with mock.patch.object(mf, "completed", return_value=end), mock.patch("scout.db.fetch_all", side_effect=rows), \
                mock.patch.object(Path, "mkdir"), mock.patch.object(Path, "write_text") as write, mock.patch("builtins.print"):
            await implied_screen.main(.09)
        return json.loads(write.call_args.args[0])["excluded"].get("ABC")

    async def test_low_base_with_good_cash_conversion_is_still_excluded(self):
        def spike(data, dates):
            for r in data:
                if r["metric"] == "net_income" and r["period_end"] in dates[-4:]:
                    r["value"] *= 2
        self.assertEqual(await self.screen(spike), "profit_spike_or_nonpositive_prior_profit")
        self.assertIsNone(await self.screen(lambda data, dates: None))

    async def test_cash_flow_over_other_days_than_the_profit_is_excluded(self):
        """Seventh audit 2026-12-22: 100-day cash flows on 91-day quarters counted 400 days a year and passed."""
        def cash(days, last=24):
            def change(data, dates):
                for r in data:
                    if r["metric"] == "operating_cash_flow" and r["period_end"] in dates[-last:]:
                        r["period_start"] -= timedelta(days=days)
            return change

        def long_quarter(data, dates):                                          # a 14-week quarter, the same for every figure
            for r in data:
                if r["period_start"] and r["period_end"] == dates[0]:
                    r["period_start"] -= timedelta(days=7)
        reason = "cash_flow_periods_do_not_match_income"
        for change, want in ((cash(9), reason), (cash(9, 1), reason), (cash(-9), reason), (cash(1), None), (cash(-2), None), (long_quarter, None)):
            self.assertEqual(await self.screen(change), want)

    async def test_revenue_and_profit_from_different_quarters_are_excluded(self):
        def shift(data, dates):
            data[:] = [r for r in data if not (r["metric"] == "revenue" and r["period_end"] == dates[-1])]
        self.assertEqual(await self.screen(shift), "latest_quarters_misaligned")

    def test_valuation_periods(self):
        from scout.jobs.valuation import periods_match
        self.assertTrue(periods_match("2026-10-31", "2026-10-31", "2026-12-21"))
        for bad in (("2026-10-31", "2026-07-31"), (None, "2026-10-31"), ("2026-01-31", "2026-01-31")):
            self.assertFalse(periods_match(*bad, "2026-12-21"))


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

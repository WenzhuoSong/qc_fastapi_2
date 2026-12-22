import unittest
from datetime import date, timedelta

import numpy as np
import pandas as pd

from scout import market_filter as mf
from scout import market_filter


def sessions(start: str, n: int) -> list[date]:
    return [d.date() for d in pd.bdate_range(start, periods=n)]


class MarketFilterTests(unittest.TestCase):
    def test_same_rule_as_the_redeploy_study(self):
        from scout.exit_redeploy import market_off

        rng = np.random.default_rng(1)
        d = [x for x in sessions("2018-01-02", 960) if mf.is_us_equity_trading_day(x)][:900]
        c = list(100 * np.exp(np.cumsum(rng.normal(0, 0.012, len(d)))))
        ours = [s["off"] for s in mf.states(d, c)]
        theirs = market_off(np.array(c), d)
        self.assertEqual(ours[:-1], list(theirs[:-1]))          # the study only knows a month end from the next row

    def test_off_below_the_ten_month_mean_and_the_flip_date(self):
        d = sessions("2025-01-01", 300)
        c = [100.0 + i * 0.1 for i in range(250)] + [100.0] * 50   # a long rise, then a drop
        s = mf.summary(d, c)
        self.assertTrue(s["off"])
        self.assertLess(s["gap"], 0)
        self.assertLessEqual(s["since"], s["month_end"])       # turned off at a month end and stayed off
        i = d.index(s["since"])
        self.assertFalse(mf.states(d, c)[i - 1]["off"])
        self.assertIn("避险，按计划不新买入", mf.text(s))
        self.assertIsNone(mf.summary(d[:100], c[:100]))        # fewer than ten month ends

    def test_changed_today_only_on_the_flip_session(self):
        d = sessions("2025-01-01", 300)
        c = [100.0 + i * 0.1 for i in range(250)] + [100.0] * 50
        flip = mf.summary(d, c)["since"]
        i = d.index(flip)
        self.assertTrue(mf.summary(d[:i + 1], c[:i + 1])["changed_today"])
        self.assertFalse(mf.summary(d[:i + 2], c[:i + 2])["changed_today"])


if __name__ == "__main__":
    unittest.main()


class MonthEndWatchTests(unittest.TestCase):
    def series(self, last_close, end=date(2026, 12, 21)):
        from scout.market_calendar import is_us_equity_trading_day
        days, d = [], date(2025, 12, 1)
        while d <= end:
            if is_us_equity_trading_day(d):
                days.append(d)
            d += timedelta(days=1)
        closes = [700.0 + (i % 2) * 7 for i in range(len(days))]     # about 1 % daily moves around 703.5
        closes[-1] = last_close
        return days, closes

    def test_warns_near_the_bar_in_the_last_sessions(self):
        days, closes = self.series(700.0, end=date(2026, 12, 23))
        w = market_filter.month_end_watch(days, closes, date(2026, 12, 23))
        self.assertIsNotNone(w)
        self.assertEqual(w["month_end"], date(2026, 12, 31))
        self.assertEqual(w["left"], 5)                                # 24 (half day), 28, 29, 30, 31; 25 is a holiday
        self.assertEqual(w["act_on"], date(2027, 1, 4))
        self.assertTrue(w["below"])
        self.assertIn("01-04 开盘核心 SPY 卖出", market_filter.watch_text({**w, "state": {"off": False}}))
        self.assertIn("买回", market_filter.watch_text({**w, "state": {"off": True}}))
        self.assertIn("未知", market_filter.watch_text({**w, "state": None}))
        self.assertIsNone(market_filter.month_end_watch(days, [700.] * len(days), days[-1]))

    def test_silent_too_early_on_the_month_end_and_far_away(self):
        days, closes = self.series(700.0, end=date(2026, 12, 14))
        self.assertIsNone(market_filter.month_end_watch(days, closes, date(2026, 12, 14)))      # 12 sessions left
        days, closes = self.series(700.0)
        self.assertEqual(market_filter.month_end_watch(days, closes, date(2026, 12, 21))["left"], 7)
        days, closes = self.series(700.0, end=date(2026, 12, 31))
        self.assertIsNone(market_filter.month_end_watch(days, closes, date(2026, 12, 31)))      # the close decides
        days, closes = self.series(900.0, end=date(2026, 12, 23))
        self.assertIsNone(market_filter.month_end_watch(days, closes, date(2026, 12, 23)))      # far above the bar

    def test_month_end_session_live_gap(self):
        self.assertTrue(market_filter.is_month_end(date(2026, 12, 31)))
        self.assertFalse(market_filter.is_month_end(date(2026, 12, 30)))
        text = market_filter.day_text(731.0, 733.31, date(2026, 12, 31), {"off": False})
        self.assertIn("-0.32%", text)
        self.assertIn("恢复正常", market_filter.day_text(733.31, 733.31, date(2026, 12, 31), {"off": True}))
        self.assertIn("状态未知", market_filter.day_text(733.31, 733.31, date(2026, 12, 31), None))
        self.assertIsNone(market_filter.day_text(733.31, 733.31, date(2026, 12, 30), {"off": True}))
        self.assertIn("01-04 开盘核心 SPY 卖出", text)
        self.assertIsNone(market_filter.day_text(760.0, 733.31, date(2026, 12, 31), {"off": False}))

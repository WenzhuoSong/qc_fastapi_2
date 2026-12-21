import unittest
from datetime import date
from unittest.mock import AsyncMock, patch

from scout import theses

CARD = {"id": 3, "ticker": "ULTA", "written_on": date(2026, 12, 21), "bear": 457.0, "base": 701.0, "bull": 1073.0,
        "also_high": False, "kpi_failed": False, "deadline": date(2027, 12, 31)}
TODAY = date(2027, 1, 15)


class ExitTests(unittest.TestCase):
    def test_between_bear_and_base_fires_nothing(self):
        self.assertEqual(theses.exits(CARD, 626.0, TODAY, None, None), [])

    def test_base_reached_asks_for_a_revaluation_then_a_sell(self):
        first = theses.exits(CARD, 705.0, TODAY, date(2027, 1, 14), 1)
        self.assertEqual([e["exit"] for e in first], [3])
        self.assertIn("重新估值", first[0]["text"])
        self.assertIn("按方案卖出", theses.exits(CARD, 705.0, TODAY, date(2027, 1, 12), 2)[0]["text"])

    def test_beyond_bull_sells_only_when_history_and_peers_agree(self):
        self.assertEqual(theses.exits(CARD, 1100.0, TODAY, None, None)[0]["exit"], 3)
        self.assertEqual(theses.exits(dict(CARD, also_high=True), 1100.0, TODAY, None, None)[0]["exit"], 2)

    def test_missed_business_tests_and_a_passed_deadline(self):
        out = theses.exits(dict(CARD, kpi_failed=True, deadline=date(2027, 1, 1)), 600.0, TODAY, None, None)
        self.assertEqual([e["exit"] for e in out], [4, 4])

    def test_first_close_at_base_counts_only_the_current_run(self):
        closes = [(date(2027, 1, 4), 702.0), (date(2027, 1, 5), 690.0), (date(2027, 1, 6), 705.0), (date(2027, 1, 7), 710.0)]
        self.assertEqual(theses.first_at_or_above(closes, 701.0, date(2027, 1, 1)), date(2027, 1, 6))
        self.assertIsNone(theses.first_at_or_above(closes[:2], 701.0, date(2027, 1, 1)))
        self.assertIsNone(theses.first_at_or_above(closes, 701.0, date(2027, 2, 1)))

    def test_distance_line(self):
        line = theses.distance_line(CARD, "ULTA", 626.09, 529.95, date(2027, 3, 5))
        self.assertIn("止损 529.95（-15.4%）", line)
        self.assertIn("基准 701.00（+12.0%）", line)
        self.assertIn("财报 03-05", line)
        self.assertIn("缺论点卡", theses.distance_line(None, "DE", 622.73, 520.0, None))


class RowTests(unittest.IsolatedAsyncioTestCase):
    async def test_core_is_skipped_and_a_fired_exit_has_a_button(self):
        held = [{"ticker": "SPY", "stop": None}, {"ticker": "ULTA", "stop": 529.95}]

        async def fetch_all(sql, params=None):
            if "stock_theses" in sql:
                return [dict(CARD, also_high=True)]
            return [{"date": TODAY, "close": 1100.0}]

        with patch("scout.db.fetch_all", side_effect=fetch_all), \
             patch("scout.db.fetch_one", AsyncMock(return_value=None)), \
             patch("scout.portfolio.metrics", return_value={"remaining": 2}):
            fired, info = await theses.rows(held, TODAY)
        self.assertEqual([x["key"] for x in fired], ["exit2:ULTA:3"])
        self.assertEqual(fired[0]["buttons"][0][1], "td2:exit2:ULTA:3")
        self.assertEqual(len(info), 1)
        self.assertTrue(info[0]["text"].startswith("ULTA 1100.00"))


class ParseTests(unittest.TestCase):
    def test_values_must_rise_and_fields_are_required(self):
        from scout.jobs import theses as job

        ok = job.parse('{"ticker": "ulta", "thesis": "x", "bear": 457, "base": 701, "bull": 1073}')
        self.assertEqual(ok["ticker"], "ULTA")
        with self.assertRaises(SystemExit):
            job.parse('{"ticker": "DE", "thesis": "x", "bear": 400, "base": 323, "bull": 532}')
        with self.assertRaises(SystemExit):
            job.parse('{"ticker": "DE", "base": 323, "bull": 532}')


if __name__ == "__main__":
    unittest.main()

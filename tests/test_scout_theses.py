import json
import tempfile
import unittest
from datetime import date, timedelta
from unittest.mock import AsyncMock, patch

from scout import theses

W = date(2027, 1, 4)
CARD = {"id": 3, "ticker": "XYZ", "written_on": W, "bear": 80.0, "base": 120.0, "bull": 150.0,
        "also_high": False, "kpi_failed": False, "deadline": date(2027, 12, 31), "backfilled": False}


def series(*closes):
    return [(W + timedelta(days=i), c) for i, c in enumerate(closes)]


class ExitTests(unittest.TestCase):
    def test_de_case_never_says_take_profit_at_a_loss(self):
        """2026-12-21: DE bought at 662, bull 532, close 622.73, card backfilled → no sell, no 止盈."""
        de = dict(CARD, ticker="DE", bear=202.0, base=323.0, bull=532.0, backfilled=True, written_on=date(2026, 12, 21))
        out = theses.exits(de, 622.73, 662.0, date(2026, 12, 22), [(date(2026, 12, 21), 622.73)])
        self.assertEqual([e["exit"] for e in out], [0])
        self.assertIn("论点卡不一致", out[0]["text"])
        self.assertIn("浮亏 -5.9%", out[0]["text"])
        self.assertNotIn("止盈", out[0]["text"])
        self.assertNotIn("卖出", out[0]["text"])

    def test_only_an_upward_cross_after_the_card_counts(self):
        self.assertEqual(theses.exits(CARD, 110.0, 100.0, W, series(100, 110)), [])
        out = theses.exits(CARD, 125.0, 100.0, W, series(100, 118, 125))
        self.assertEqual(out[0]["exit"], 3)
        self.assertIn("复核", out[0]["text"])
        self.assertNotIn("按方案卖出", out[0]["text"])            # exits 2–4 not enabled

    def test_take_profit_wording_only_above_cost(self):
        above = theses.exits(CARD, 155.0, 100.0, W, series(140, 155))[0]["text"]
        below = theses.exits(CARD, 155.0, 160.0, W, series(140, 155))[0]["text"]
        self.assertIn("超过止盈", above)
        self.assertIn("高于乐观价值", below)
        self.assertNotIn("止盈", below)

    def test_backfilled_cards_never_fire_a_level(self):
        self.assertEqual(theses.exits(dict(CARD, backfilled=True), 155.0, 100.0, W, series(100, 155)), [])

    def test_retrospective_card_does_not_fire_on_deadline_or_kpi(self):
        card = dict(CARD, backfilled=True, kpi_failed=True, deadline=date(2026, 1, 1))
        self.assertEqual(theses.exits(card, 90, 100, W, series(90)), [])

    def test_enabled_exits_sell(self):
        with patch.object(theses, "ENFORCE", True):
            self.assertIn("按方案卖出", theses.exits(CARD, 125.0, 100.0, W, series(100, 125))[0]["text"])

    def test_missed_business_tests_and_a_passed_deadline(self):
        out = theses.exits(dict(CARD, kpi_failed=True, deadline=date(2027, 1, 1)), 90.0, 100.0, date(2027, 1, 15), series(90))
        self.assertEqual([e["exit"] for e in out], [4, 4])

    def test_distance_line_has_cost(self):
        line = theses.distance_line(CARD, "XYZ", 110.0, 90.0, date(2027, 3, 5), 100.0)
        self.assertIn("成本 100.00，浮盈 +10.0%", line)
        self.assertIn("止损 90.00（-18.2%）", line)
        self.assertIn("财报 03-05", line)
        self.assertIn("无论点卡", theses.distance_line(None, "DE", 622.73, 531.1, None, 662.0))


class RowTests(unittest.IsolatedAsyncioTestCase):
    async def test_core_is_skipped(self):
        held = [{"ticker": "SPY", "stop": None, "entry_price": 700.0}, {"ticker": "XYZ", "stop": 90.0, "entry_price": 100.0}]

        async def fetch_all(sql, params=None):
            if "stock_theses" in sql:
                return [CARD]
            return [{"date": W + timedelta(days=1), "close": 125.0}, {"date": W, "close": 100.0}]

        with patch("scout.db.fetch_all", side_effect=fetch_all), \
             patch("scout.db.fetch_one", AsyncMock(return_value=None)), \
             patch("scout.portfolio.metrics", return_value={"remaining": 2}):
            fired, info = await theses.rows(held, W + timedelta(days=1))
        self.assertEqual([x["key"] for x in fired], ["exit3:XYZ:3"])
        self.assertEqual(len(info), 1)
        self.assertIn("成本 100.00", info[0]["text"])


class PackTests(unittest.TestCase):
    def pack(self, drop=(), **kw):
        d = {"ticker": "XYZ", "structure": {"captive_finance": False},
             "scenarios": {"source": "默认", "bear": {"r9": 80.0}, "base": {"r9": 120.0}, "bull": {"r9": 150.0}}}
        d.update(kw)
        for k in drop:
            d.pop(k)
        f = tempfile.NamedTemporaryFile("w", suffix=".json", delete=False)
        json.dump(d, f)
        f.close()
        return f.name

    def test_values_come_from_the_pack(self):
        from scout.jobs import theses as job

        card = job.parse(json.dumps({"ticker": "xyz", "thesis": "x", "pack": self.pack()}))
        self.assertEqual((card["bear"], card["base"], card["bull"]), (80.0, 120.0, 150.0))
        self.assertIn("sha256:", card["source"])
        with self.assertRaises(SystemExit):        # typed value differing from the pack
            job.parse(json.dumps({"ticker": "XYZ", "thesis": "x", "pack": self.pack(), "bull": 532}))
        with self.assertRaises(SystemExit):        # captive finance
            job.parse(json.dumps({"ticker": "XYZ", "thesis": "x", "pack": self.pack(structure={"captive_finance": True})}))
        with self.assertRaises(SystemExit):        # pack without the structure check
            job.parse(json.dumps({"ticker": "XYZ", "thesis": "x", "pack": self.pack(drop=("structure",))}))
        with self.assertRaises(SystemExit):        # no pack
            job.parse(json.dumps({"ticker": "XYZ", "thesis": "x"}))


if __name__ == "__main__":
    unittest.main()

import unittest
from datetime import date
from unittest.mock import AsyncMock, patch

from scout import research_data
from scout import signal_flags as sf


class MergerFlagTests(unittest.TestCase):
    def test_merger_filing_until_completion(self):
        fil = [{"form": "DEFM14A", "filed": date(2026, 8, 1), "items": None}]
        self.assertEqual(sf.merger_flag(fil, [], date(2026, 12, 1))["kind"], "收购中")
        self.assertTrue(sf.merger_flag(fil, [], date(2026, 12, 1))["verified"])
        done = fil + [{"form": "8-K", "filed": date(2026, 11, 20), "items": "2.01,3.01,5.01"}]
        self.assertIsNone(sf.merger_flag(done, [], date(2026, 12, 1)))
        self.assertIsNone(sf.merger_flag(fil, [], date(2026, 7, 1)))          # filed after the signal

    def test_target_headline_unverified(self):
        news = [{"date": date(2026, 11, 23), "headline": "What Makes Bio-Techne (TECH) a Good Bet Following Its Buyout?"}]
        f = sf.merger_flag([], news, date(2026, 12, 1))
        self.assertFalse(f["verified"])
        self.assertIn("未核实", f["why"])

    def test_acquirer_headline_not_flagged(self):
        for h in ("Accenture to acquire stake in Volkswagen's software unit",
                  "J&J to Acquire Ollin Biosciences: A Look at Its Recent Buyouts",
                  "Viatris Subsidiary Commences Tender Offer To Acquire Pacira Biosciences For $36.50/Shr"):
            self.assertIsNone(sf.merger_flag([], [{"date": date(2026, 11, 23), "headline": h}], date(2026, 12, 1)), h)

    def test_rumor_labelled(self):
        news = [{"date": date(2026, 11, 17), "headline": "BILL Holdings Hits 52-Week High As TPG Eyes Buyout"}]
        self.assertEqual(sf.merger_flag([], news, date(2026, 11, 20))["kind"], "收购传闻")


    def test_bidder_side_tender_offer_not_flagged(self):
        gild = [{"form": "SC TO-T", "filed": date(2026, 3, 6), "items": None}]     # Gilead buying Arcellx
        self.assertIsNone(sf.merger_flag(gild, [], date(2026, 12, 22)))
        target = [{"form": "SC 14D9", "filed": date(2026, 3, 6), "items": None}]
        self.assertEqual(sf.merger_flag(target, [], date(2026, 3, 10))["kind"], "收购中")


class RefreshTests(unittest.IsolatedAsyncioTestCase):
    async def test_waiting_signals_outside_the_research_pool_are_read(self):
        store = AsyncMock(side_effect=[[{"form": "DEFM14A"}], None, RuntimeError("timeout"), []])
        ciks = {"AAA": "1", "BBB": "2", "CCC": "3", "SLAB": "4"}
        with patch.object(sf.db, "fetch_all", return_value=[{"ticker": t} for t in ("SLAB", "AAA", "BBB", "CCC", "NOCIK")]) as q, \
                patch.object(research_data, "_ensure_ciks", return_value=ciks), \
                patch.object(research_data, "_store_filings", store):
            out = await sf.refresh()
        self.assertIn("role = 'signal' AND state = 'pending'", q.call_args.args[0])
        self.assertEqual([c.args[0] for c in store.call_args_list], ["AAA", "BBB", "CCC", "SLAB"])   # failures do not stop the rest
        self.assertEqual(out, {"stocks": 5, "failed": ["BBB", "CCC", "NOCIK"]})


class IndexFlagTests(unittest.TestCase):
    def test_index_join_window(self):
        news = [{"date": date(2026, 11, 23), "headline": "SharkNinja Set to Join S&P 500; Others to Join S&P MidCap 400"}]
        self.assertEqual(sf.index_flag(news, date(2026, 12, 1))["kind"], "指数调整日")
        self.assertIsNone(sf.index_flag(news, date(2026, 12, 31)))           # beyond 21 days
        self.assertIsNone(sf.index_flag(news, date(2026, 11, 20)))           # before the news

    def test_plain_index_mention_not_flagged(self):
        news = [{"date": date(2026, 11, 30), "headline": "Stocks rise as the S&P 500 gains 0.6%"}]
        self.assertIsNone(sf.index_flag(news, date(2026, 12, 1)))

    def test_text(self):
        self.assertEqual(sf.text(None), "")
        self.assertIn("收购中", sf.text([{"kind": "收购中", "why": "SEC DEFM14A 2026-08-01"}]))


if __name__ == "__main__":
    unittest.main()

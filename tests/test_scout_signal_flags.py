import unittest
from datetime import date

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

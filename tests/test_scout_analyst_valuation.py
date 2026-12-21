import math
import unittest

import numpy as np
import pandas as pd

from scout.jobs import implied_expectations as ie
from scout.jobs import valuation as v


def fact(end, val, filed, start=None, form="10-K"):
    return {"start": start, "end": end, "val": val, "filed": filed, "form": form}


class ValuationHelperTests(unittest.TestCase):
    def test_percentile_and_quantile_ignore_bad_values(self):
        self.assertEqual(v.percentile(15, [10, 20, None, float("nan"), -5]), 0.5)
        self.assertIsNone(v.percentile(None, [1, 2]))
        self.assertEqual(v.quantile([3, 1, 2, None], 0.5), 2.0)

    def test_split_factor_counts_only_later_splits(self):
        splits = pd.Series([2.0, 3.0], index=pd.to_datetime(["2020-01-10", "2023-06-01"]))
        self.assertEqual(v.split_factor(splits, pd.Timestamp("2019-12-31")), 6.0)
        self.assertEqual(v.split_factor(splits, pd.Timestamp("2021-12-31")), 3.0)
        self.assertEqual(v.split_factor(pd.Series(dtype=float), pd.Timestamp("2021-12-31")), 1.0)

    def test_scenario_value_and_defaults_from_the_record(self):
        self.assertAlmostEqual(v.scenario_value(100, 0.0, 0.1, 10, 0.0, 10), 10.0)
        self.assertAlmostEqual(v.scenario_value(100, 0.0, 0.1, 10, 0.0, 10, payout=1.0), 15.0)   # + 5 years × 1
        out = v.scenarios(100.0, 10.0, 0.10, [0.05, 0.06, 0.07, 0.08, 0.09], [10, 12, 14, 16, 18], None)
        self.assertEqual(out["inputs"]["bear"]["growth"], 0.05)
        self.assertEqual(out["inputs"]["base"]["margin"], 0.07)
        self.assertEqual(out["inputs"]["bull"]["exit_pe"], 16.0)
        self.assertLess(out["bear"]["r9"], out["base"]["r9"])
        self.assertLess(out["base"]["r9"], out["bull"]["r9"])
        self.assertLess(out["base"]["r10"], out["base"]["r8"])
        over = v.scenarios(100.0, 10.0, 0.10, [0.07] * 5, [14] * 5, {"base": {"growth": 0.2}})
        self.assertEqual(over["inputs"]["base"]["growth"], 0.2)
        self.assertIn("自定义", over["source"])
        self.assertIsNone(v.scenarios(100.0, None, 0.1, [0.07], [14], None)["base"])

    def test_timing_moves_in_own_sigmas_and_similar_past_moves(self):
        idx = pd.bdate_range("2018-01-01", periods=800)
        rng = np.random.default_rng(1)
        c = pd.Series(100 * np.exp(np.cumsum(rng.normal(0, 0.01, 800))), index=idx)
        c.iloc[400] = c.iloc[399] * 1.2                       # one earlier jump
        c.iloc[401:] = c.iloc[401:] * 1.2
        spy = pd.Series(100.0, index=idx)
        price = float(c.iloc[-1] * 1.2)                        # today's jump
        t = v.timing(c, spy, price)
        self.assertAlmostEqual(t["moves"][1]["ret"], 0.2, places=6)
        self.assertGreater(t["moves"][1]["sigmas"], 10)
        self.assertGreaterEqual(t["high_52w"], price)
        a = t["after_similar_moves"]
        self.assertGreaterEqual(a["n"], 1)
        self.assertTrue(all(d < str(idx[-1].date()) for d, _ in a["events"]))


class OwnHistoryTests(unittest.TestCase):
    def test_near_duplicate_year_ends_and_bad_share_counts_are_dropped(self):
        def flows(vals):
            return {"units": {"USD": [fact(e, x, "2026-01-01", s) for e, s, x in vals]}}
        years = [("2014-10-31", "2013-11-01"), ("2015-10-31", "2014-11-01"), ("2015-11-01", "2014-11-02"),
                 ("2016-10-30", "2015-11-02"), ("2017-10-29", "2016-10-31")]
        sh = [10.0, 10.0, 10.0, 1e-3, 10.0]                     # 2016: a share count in the wrong unit
        facts = {"facts": {"us-gaap": {
            "NetIncomeLoss": flows([(e, s, 10.0) for e, s in years]),
            "Revenues": flows([(e, s, 100.0) for e, s in years]),
            "WeightedAverageNumberOfDilutedSharesOutstanding": {"units": {"shares": [
                fact(e, x, "2026-01-01", s) for (e, s), x in zip(years, sh)]}}}}}
        closes = pd.Series(10.0, index=pd.bdate_range("2014-01-01", "2018-01-01"))
        h = v.own_history(facts, closes, pd.Series(dtype=float), 10.0, 10.0, 100.0, 10.0)
        self.assertEqual([p["fiscal_end"] for p in h["points"]], ["2014-10-31", "2015-11-01", "2017-10-29"])
        self.assertAlmostEqual(h["pe_now"], 10.0)


class PayoutTests(unittest.TestCase):
    def test_buybacks_and_dividends_over_net_income_last_three_years(self):
        def rows(vals):
            return [fact(f"{y}-12-31", x, f"{y + 1}-02-01", f"{y}-01-01") for y, x in vals]
        flows = {"net_income": rows([(2021, 50), (2022, 100), (2023, 100), (2024, 100)]),
                 "buybacks": rows([(2022, 40), (2023, 40), (2024, 40)])}
        self.assertAlmostEqual(v.payout_ratio(flows, rows([(2023, 20), (2024, 20)])), (120 + 40) / 300)
        flows["buybacks"] = rows([(2022, 400), (2023, 400), (2024, 400)])
        self.assertEqual(v.payout_ratio(flows, []), 1.0)
        self.assertIsNone(v.payout_ratio({"net_income": rows([(2024, -5)]), "buybacks": []}, []))


class EntriesMergeTests(unittest.TestCase):
    def test_later_concept_fills_the_periods_the_first_stopped_reporting(self):
        facts = {"facts": {"us-gaap": {
            "Revenues": {"units": {"USD": [fact("2017-08-31", 1.0, "2017-10-20", "2016-09-01"),
                                           fact("2017-08-31", 1.1, "2018-10-20", "2016-09-01")]}},
            "RevenueFromContractWithCustomerExcludingAssessedTax": {"units": {"USD": [
                fact("2017-08-31", 9.9, "2019-10-20", "2016-09-01"),
                fact("2025-08-31", 5.0, "2025-10-20", "2024-09-01")]}},
        }}}
        name, rows = ie.entries(facts, ["Revenues", "RevenueFromContractWithCustomerExcludingAssessedTax"])
        self.assertEqual(name, "Revenues+RevenueFromContractWithCustomerExcludingAssessedTax")
        self.assertEqual([(r["end"], r["val"]) for r in rows], [("2017-08-31", 1.1), ("2025-08-31", 5.0)])
        self.assertEqual(ie.entries(facts, ["Missing"]), (None, []))


if __name__ == "__main__":
    unittest.main()


class StructureTests(unittest.TestCase):
    def facts(self, rec, assets):
        row = lambda v: {"val": v, "end": "2026-11-01", "form": "10-K", "filed": "2026-12-17"}
        return {"facts": {"us-gaap": {"NotesAndLoansReceivableNetNoncurrent": {"units": {"USD": [row(rec)]}},
                                      "Assets": {"units": {"USD": [row(assets)]}}}}}

    def test_large_receivables_flag_a_captive_lender(self):
        st = v.structure("XYZ", self.facts(40e9, 100e9))
        self.assertTrue(st["captive_finance"])
        self.assertAlmostEqual(st["receivables_share"], 0.4)

    def test_ordinary_company_and_known_list(self):
        self.assertFalse(v.structure("XYZ", self.facts(5e9, 100e9))["captive_finance"])
        self.assertTrue(v.structure("DE", {"facts": {}})["captive_finance"])

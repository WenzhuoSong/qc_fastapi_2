"""Fixes from the review of 2026-10-31: dollar volume, first-filed fundamentals, delisting, edge cases."""
import tempfile
import unittest
from pathlib import Path

import numpy as np
import pandas as pd

from scout import cost_model as cm
from scout import sharadar_research as sr


class FirstFiledTests(unittest.TestCase):
    def test_the_first_filing_is_kept_whatever_the_row_order(self):
        f = pd.DataFrame({"ticker": ["A", "A", "A"], "reportperiod": pd.to_datetime(["2020-12-31"] * 2 + ["2021-03-31"]),
                          "datekey": pd.to_datetime(["2021-04-20", "2021-02-15", "2021-05-01"]), "assets": [110.0, 100.0, 120.0]})
        got = sr.first_filed(f)
        self.assertEqual(got.loc[got["reportperiod"] == "2020-12-31", "assets"].item(), 100.0)   # filed 02-15, not the restatement
        self.assertEqual(len(got), 2)


class DollarVolumeTests(unittest.TestCase):
    def test_split_adjusted_volume_pairs_with_split_adjusted_close(self):
        d = pd.bdate_range("2020-08-03", periods=20)
        # a 4:1 split mid-month: unadjusted close drops from 400 to 100, adjusted close and volume are continuous
        unadj = np.r_[np.full(10, 400.0), np.full(10, 100.0)]
        s = pd.DataFrame({"ticker": "X", "date": d, "high": 101.0, "low": 99.0, "close": 100.0, "closeunadj": unadj,
                          "volume": 1_000_000.0})
        self.assertAlmostEqual(cm.month_table(s)["adv"].item(), 100_000_000.0)

    def test_nan_inputs_are_not_tradeable(self):
        self.assertFalse(cm.tradeable(5_000_000, float("nan")))
        self.assertFalse(cm.tradeable(float("nan"), 0.01))


class DelistingTests(unittest.TestCase):
    def prices(self, delisted: bool) -> sr.Prices:
        n = 10
        c = np.r_[np.full(6, 10.0), np.full(4, np.nan)][:, None]          # stops trading after day 5
        d = pd.bdate_range("2020-01-01", periods=n)
        return sr.Prices(d, ["X"], c, c, c, c, c, np.ones((n, 1)), np.array([-0.3]), np.array([delisted]))

    def test_haircut_only_when_the_stock_was_delisted(self):
        self.assertAlmostEqual(sr.holding_return(self.prices(True), 0, 1, 7), -0.3)
        self.assertAlmostEqual(sr.holding_return(self.prices(False), 0, 1, 7), 0.0)   # a halt to the end of the data


class OperatorTests(unittest.TestCase):
    def test_infinite_values_are_missing_not_top_ranked(self):
        from scout.ml import operators as op

        df = pd.DataFrame({"date": ["d"] * 4, "x": [1.0, 2.0, np.inf, 3.0]})
        out = op.cross_sectional(df, ["x"])
        self.assertEqual(out["x"].iloc[2], 0.0)
        self.assertEqual(out["x_na"].tolist(), [0, 0, 1, 0])
        self.assertEqual(out["x"].iloc[3], out["x"].max())


class PurgeTests(unittest.TestCase):
    def test_purge_deletes_derived_results_too(self):
        from scout.data import sharadar

        with tempfile.TemporaryDirectory() as tmp:
            exports = Path(tmp) / "exports"
            root = exports / "sharadar"
            outside = Path(tmp) / "outside.txt"
            outside.write_text("must remain")
            for p in (root, exports / "ml", exports / "research_runs", exports / "research_data",
                      exports / "b0" / "2026-10-28", exports / "b0" / "sharadar_replay"):
                p.mkdir(parents=True)
            gone = sharadar.purge(root)
            self.assertEqual({p.name for p in gone}, {"sharadar", "ml", "research_runs", "sharadar_replay"})
            self.assertTrue((exports / "research_data").exists())     # public academic data stays
            self.assertTrue((exports / "b0" / "2026-10-28").exists())  # exports from Scout's own database stay
            self.assertEqual(outside.read_text(), "must remain")

    def test_purge_rejects_arbitrary_root_without_deleting_siblings(self):
        from scout.data import sharadar

        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp) / "unrelated"
            root.mkdir()
            sibling = Path(tmp) / "keep.txt"
            sibling.write_text("safe")
            with self.assertRaises(ValueError):
                sharadar.purge(root)
            self.assertTrue(root.exists())
            self.assertEqual(sibling.read_text(), "safe")

    def test_purge_rejects_traversal_before_any_deletion(self):
        from scout.data import sharadar

        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp) / "exports" / "sharadar"
            root.mkdir(parents=True)
            with self.assertRaises(ValueError):
                sharadar.purge(root, also=("../outside",))
            self.assertTrue(root.exists())

    def test_purge_rejects_kept_symlink_escape(self):
        from scout.data import sharadar

        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp) / "exports" / "sharadar"
            root.mkdir(parents=True)
            outside = Path(tmp) / "outside"
            (outside / "sharadar_replay").mkdir(parents=True)
            (root.parent / "b0").symlink_to(outside, target_is_directory=True)
            with self.assertRaises(ValueError):
                sharadar.purge(root)
            self.assertTrue(root.exists())
            self.assertTrue((outside / "sharadar_replay").exists())


if __name__ == "__main__":
    unittest.main()

import unittest
from datetime import date

import pandas as pd

from scout import market_memory as mm


class AnchorTests(unittest.TestCase):
    def test_symbols_from_evidence_keys(self):
        self.assertEqual(mm.anchors_of(["move.SMH", "move.TNX", "global.N225", "global.000001SS", "contrib", "style.RSP_SPY", "move.SMH"]),
                         ["SMH", "^TNX", "^N225", "000001.SS"])


class SinceTests(unittest.TestCase):
    def test_from_the_close_before_the_start(self):
        s = pd.Series([100.0, 90.0, 81.0], index=[date(2026, 11, 4), date(2026, 11, 5), date(2026, 11, 6)])
        self.assertAlmostEqual(mm.since(s, date(2026, 11, 5), date(2026, 11, 6)), -0.19)
        self.assertAlmostEqual(mm.since(s, date(2026, 11, 5), date(2026, 11, 6), level=True), -19.0)
        self.assertIsNone(mm.since(s, date(2026, 11, 4), date(2026, 11, 6)))       # nothing before the start
        self.assertIsNone(mm.since(None, date(2026, 11, 5), date(2026, 11, 6)))

    def test_timestamp_index(self):
        s = pd.Series([100.0, 90.0, 81.0], index=pd.to_datetime(["2026-11-04", "2026-11-05", "2026-11-06"]))
        self.assertAlmostEqual(mm.since(s, date(2026, 11, 5), date(2026, 11, 6)), -0.19)


class QueryTests(unittest.TestCase):
    def test_themes_query_binds_a_date(self):
        from unittest import mock

        calls = []

        async def fetch_all(sql, params):
            calls.append(params)
            return []

        import asyncio
        with mock.patch.object(mm.db, "fetch_all", fetch_all):
            self.assertEqual(asyncio.run(mm.themes(date(2026, 11, 27), {})), [])
        self.assertEqual(calls[0], {"c": date(2026, 10, 13)})          # a date, not date − integer in SQL

    def test_timestamp_index(self):
        s = pd.Series([100.0, 90.0, 81.0], index=pd.to_datetime(["2026-11-04", "2026-11-05", "2026-11-06"]))
        self.assertAlmostEqual(mm.since(s, date(2026, 11, 5), date(2026, 11, 6)), -0.19)


class QueryTests(unittest.TestCase):
    def test_themes_query_binds_a_date(self):
        import asyncio
        from unittest import mock

        calls = []

        async def fetch_all(sql, params):
            calls.append(params)
            return []

        with mock.patch.object(mm.db, "fetch_all", fetch_all):
            self.assertEqual(asyncio.run(mm.themes(date(2026, 11, 27), {})), [])
        self.assertEqual(calls[0], {"c": date(2026, 10, 13)})          # a date, not date − integer in SQL


if __name__ == "__main__":
    unittest.main()

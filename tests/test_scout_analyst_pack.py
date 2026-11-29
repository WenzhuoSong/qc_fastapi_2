import inspect
import unittest

from scout import agent
from scout.jobs import analyst


class PackTests(unittest.TestCase):
    def test_every_part_is_a_read_tool_with_valid_arguments(self):
        for pack in analyst.PACKS:
            for name, kw in analyst.calls(pack, ["NVDA"]):
                self.assertIn(name, agent.HANDLERS, name)
                self.assertNotIn(name, analyst.EXCLUDED, name)
                params = inspect.signature(agent.HANDLERS[name]).parameters
                self.assertTrue(set(kw) <= set(params), (name, kw))

    def test_ticker_pack_names_the_stock(self):
        got = dict(analyst.calls("ticker", ["nvda"]))
        self.assertEqual(got["get_news"], {"days": 7, "ticker": "NVDA"})
        self.assertEqual(got["get_external_facts"], {"subject": "NVDA"})


if __name__ == "__main__":
    unittest.main()

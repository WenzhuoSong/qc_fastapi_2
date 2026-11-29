import unittest
from datetime import date

import pandas as pd

from scout import memory_cards as mc

ASOF = date(2026, 11, 30)


def subject(i, key, kind, title, aliases=(), status="active", last_seen=date(2026, 11, 27)):
    return {"id": i, "key": key, "kind": kind, "title": title, "aliases": list(aliases), "status": status, "last_seen": last_seen, "state": ""}


def item(i, imp=2, happened=date(2026, 11, 20), status="active", kind="event", **over):
    base = {"id": i, "kind": kind, "text": f"条目 {i}", "happened_on": happened, "importance": imp, "status": status, "ended_on": None,
            "check_on": None, "sources": [], "anchors": []}
    base.update(over)
    return base


def op(**over):
    base = dict(op="add", card="card.1", item=None, kind="event", text="SPY 当日 +1.6%，科技领涨", happened_on="2026-11-30", importance="中",
                check_on=None, title=None, subject_kind=None, aliases=[], evidence=["move.SPY"], reason="今天的新事件")
    base.update(over)
    return mc.Op(**base)


def ctx(**over):
    from scout.thesis import allowed_numbers

    base = {"asof": ASOF, "keys": {"move.SPY", "fact.7"}, "allowed": allowed_numbers({"m": "+1.6%"}),
            "all_cards": {"card.1", "card.2"}, "cards": {"card.1": {"mem.10"}}, "items": {"mem.10": "active", "mem.11": "resolved"}}
    base.update(over)
    return base


class PickTests(unittest.TestCase):
    def test_aliases_call_cards_up_whole_words(self):
        self.assertTrue(mc.named("AI", "AI spending worries"))
        self.assertFalse(mc.named("AI", "Investors said"))
        self.assertTrue(mc.named("关税", "新一轮关税公告"))
        self.assertTrue(mc.named("Fed", "the Fed held rates"))
        self.assertFalse(mc.named("Fed", "investors fed up"))          # short aliases match their case

    def test_market_named_holdings_then_recent_themes(self):
        subs = [subject(1, "market", "market", "大盘"), subject(2, "topic:trade", "topic", "关税与贸易", ["tariff", "关税"], status="dormant",
                                                                                    last_seen=date(2026, 8, 1)),
                subject(3, "stock:HUM", "stock", "HUM"), subject(4, "theme:旧主线", "theme", "旧主线", last_seen=date(2026, 9, 1)),
                subject(5, "theme:科技承压", "theme", "科技承压"), subject(6, "stock:NVDA", "stock", "NVDA")]
        got = [s["id"] for s in mc.pick(subs, "New tariff threat; NVDA -3%", {"HUM"}, ASOF, date(2026, 11, 7))]
        self.assertEqual(got, [1, 2, 6, 3, 5])          # an old, dormant topic comes back when today names it; a stale theme does not


class CardTests(unittest.TestCase):
    def test_active_items_by_importance_and_moves_since(self):
        s = subject(1, "market", "market", "大盘")
        items = [item(1, 1), item(2, 3, anchors=[{"symbol": "SPY", "close": 100.0, "level": False}]), item(3, 2, status="resolved",
                                                                                                         ended_on=date(2026, 11, 25))]
        series = {"SPY": pd.Series([100.0, 103.0], index=pd.to_datetime(["2026-11-20", "2026-11-27"]))}
        c = mc.card(s, items, ASOF, series)
        self.assertEqual([x["key"] for x in c["条目"]], ["mem.2", "mem.1"])
        self.assertEqual(c["条目"][0]["之后"], ["SPY +3.0%"])
        self.assertEqual(c["最近结束"][0]["key"], "mem.3")

    def test_watch_due(self):
        c = mc.card(subject(1, "market", "market", "大盘"), [item(1, kind="watch", check_on=date(2026, 11, 30))], ASOF, {})
        self.assertIn("今天或已到期", c["条目"][0]["到期"])

    def test_cap_drops_least_important_then_oldest(self):
        items = [item(i, imp=3) for i in range(1, 8)] + [item(8, imp=1, happened=date(2026, 11, 25)), item(9, imp=1, happened=date(2026, 11, 1)),
                                                         item(10, imp=2)]
        self.assertEqual([i["id"] for i in mc.over_cap(items)], [9, 8])


class OpTests(unittest.TestCase):
    def test_valid_add(self):
        ok, dropped = mc.check_ops([op()], ctx())
        self.assertEqual((len(ok), dropped), (1, []))

    def test_bad_edits_are_dropped_with_reasons(self):
        ops = [op(card="card.9"), op(evidence=["news.3"]), op(text="SPY 当日 +2.7%"), op(happened_on="2026-12-02"),
               op(op="resolve", item="mem.11"), op(op="resolve", item="mem.10", card="card.2"), op(text="科技股将继续上涨")]
        ok, dropped = mc.check_ops(ops, ctx())
        self.assertEqual(ok, [])
        for part in ("card.9", "news.3", "2.7", "2026-12-02", "mem.11", "不在 card.2", "预测"):
            self.assertTrue(any(part in d for d in dropped), part)

    def test_new_card_then_add_to_it(self):
        ops = [op(op="new_subject", card="new:中国刺激", title="中国刺激", subject_kind="topic", aliases=["stimulus"], text=None, kind=None,
                  happened_on=None, importance=None, evidence=[]),
               op(card="new:中国刺激", evidence=["fact.7"])]
        ok, dropped = mc.check_ops(ops, ctx())
        self.assertEqual((len(ok), dropped), (2, []))

    def test_anchor_closes_from_the_evidence(self):
        series = {"SMH": pd.Series([10.0, 11.0], index=pd.to_datetime(["2026-11-27", "2026-11-30"])),
                  "NVDA": pd.Series([5.0], index=pd.to_datetime(["2026-11-30"]))}
        got = mc.anchors_for(["move.SMH", "cnews.NVDA.1", "hold.total", "contrib"], date(2026, 11, 27), series)
        self.assertEqual(got, [{"symbol": "SMH", "close": 10.0, "level": False}])


if __name__ == "__main__":
    unittest.main()

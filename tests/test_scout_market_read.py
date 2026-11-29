import unittest
from datetime import date

import numpy as np
import pandas as pd

from scout import market_read as mr


def pack(**over):
    p = {"data_date": "2026-11-24",
         "moves": [{"key": "move.SPY", "名称": "标普 500（SPY）", "含义": "大盘", "当日": "-1.8%", "5 日": "-2.0%", "20 日": "-1.0%",
                    "日常波动倍数": "-2.4", "超出日常波动": True},
                   {"key": "move.TLT", "名称": "长期美债（TLT）", "含义": "", "当日": "+0.2%", "5 日": "+0.1%", "20 日": "-3.1%",
                    "日常波动倍数": "+0.3", "超出日常波动": False}],
         "breadth": {"key": "breadth", "上涨股票比例": "21%"},
         "contributions": {"key": "contrib", "最大 10 家合计贡献": "-1.10 个百分点", "最大 10 家占指数涨跌": "61%"},
         "sectors": {"key": "sectors", "领先": [], "落后": []}, "macro_data": [], "odds": [], "earnings": [], "news": [
             {"key": "news.1", "标题": "Stocks slide"}], "causes": [], "holdings": [], "filter": None, "yesterday": None,
         "sentiment": [{"key": "snt.pc", "名称": "个股期权看跌 / 看涨比（10 日平均）", "数值": "0.71（2026-11-24）",
                        "历史位置": "高于 2019 年以来 55% 的时间", "读数": "正常范围", "含义": ""}],
         "_strong": ["contrib", "move.SPY"]}
    p.update(over)
    return p


def read(**over):
    base = dict(headline="标普 500 当日 -1.8%，大型科技股拖累", what_happened="SPY 当日 -1.8%，约 -2.4 倍日常波动；上涨股票只有 21%。",
                drivers=[mr.Driver(title="大公司拖累", explanation="最大 10 家合计贡献 -1.10 个百分点，占 61%", evidence=["contrib"], strength="强", theme="大公司拖累")],
                media_vs_data="新闻说股市下滑，数据支持。", story_status="无前一天", story="没有昨天的解读。",
                for_you="持仓照计划持有。", would_change="若普通股票表现更差，就不只是大公司的问题。",
                mood="个股期权看跌 / 看涨比 0.71，正常范围。", history="这是新主线。", views=[], yesterday_check="无")
    base.update(over)
    return mr.Read(**base)


class MoveTests(unittest.TestCase):
    def test_day_in_its_own_sigmas(self):
        idx = pd.bdate_range("2026-01-01", periods=100).date
        rng = np.random.default_rng(1)
        s = pd.Series(100 * np.cumprod(1 + rng.normal(0, 0.01, 100)), index=idx)
        s.iloc[-1] = s.iloc[-2] * 0.95
        m = mr.sigma_move(s, idx[-1])
        self.assertAlmostEqual(m["day"], -0.05)
        self.assertLess(m["sigmas"], -3)
        self.assertTrue(mr.move_item("move.X", "X", "", m)["超出日常波动"])

    def test_yield_changes_are_levels(self):
        idx = pd.bdate_range("2026-01-01", periods=80).date
        s = pd.Series(np.linspace(4.0, 4.4, 80), index=idx)
        m = mr.sigma_move(s, idx[-1], level=True)
        self.assertAlmostEqual(m["d20"], 0.4 * 20 / 79, places=6)
        self.assertEqual(mr.move_item("move.TNX", "10 年", "", m, level=True)["最新"], "4.40")


class ContributionTests(unittest.TestCase):
    def test_weights_times_returns(self):
        caps = pd.Series({f"S{i}": 1.0 for i in range(120)} | {"BIG": 120.0})
        rets = pd.Series({f"S{i}": 0.0 for i in range(120)} | {"BIG": -0.02})
        c = mr.contributions(rets, caps, -0.01)
        self.assertEqual(c["估算合计"], "-1.00 个百分点")
        self.assertEqual(c["拖累最多"][0]["代码"], "BIG")
        self.assertEqual(c["拖累最多"][0]["占指数涨跌"], "100%")
        self.assertEqual(c["_strong"], ["BIG"])

    def test_too_few_members(self):
        self.assertIsNone(mr.contributions(pd.Series({"A": 0.01}), pd.Series({"A": 1.0}), 0.01))


class ValidationTests(unittest.TestCase):
    def test_clean_read_passes(self):
        self.assertEqual(mr.validate(read(), pack()), [])

    def test_strong_needs_strong_evidence(self):
        r = read(drivers=[mr.Driver(title="债市", explanation="TLT 当日 +0.2%", evidence=["move.TLT"], strength="强", theme="大公司拖累")])
        self.assertTrue(any("标为「强」" in x for x in mr.validate(r, pack())))

    def test_numbers_keys_forecasts_and_story(self):
        r = read(headline="标普 500 当日 -2.7%，将继续下跌",
                 drivers=[mr.Driver(title="x", explanation="y", evidence=["news.9"], strength="弱", theme="大公司拖累")], story_status="延续")
        issues = mr.validate(r, pack())
        for part in ("2.7", "news.9", "将继续", "无前一天"):
            self.assertTrue(any(part in x for x in issues), part)

    def test_every_driver_names_a_theme(self):
        r = read(drivers=[mr.Driver(title="大公司拖累", explanation="最大 10 家合计贡献 -1.10 个百分点", evidence=["contrib"], strength="强",
                                    theme=" ")])
        self.assertTrue(any("主线" in x for x in mr.validate(r, pack())))

    def test_field_names_stay_out_of_the_prose(self):
        r = read(history="memory 没有主线起始日期，move.SPY 当日 -1.8%")
        issues = mr.validate(r, pack())
        self.assertTrue(any("memory" in x and "move" in x for x in issues), issues)
        self.assertEqual(mr.validate(read(what_happened="SPY 当日 -1.8%，VIX 偏高"), pack()), [])

    def test_fallback_is_valid(self):
        p = pack()
        self.assertEqual(mr.validate(mr.fallback(p), p), [])


WEB = [{"key": "fact.7", "对象": "MACRO", "类型": "市场观点", "内容": "高盛认为后续仍可能出现大规模卖出", "媒体": "Investrade", "日期": "2026-11-24",
        "核实": "未核对（有报道称）"},
       {"key": "fact.8", "对象": "MACRO", "类型": "宏观", "内容": "AI 投资成本担忧拖累科技股", "原文": "AI costs weighed on tech", "媒体": "Reuters",
        "日期": "2026-11-24", "核实": "已核对"}]


def view(**over):
    base = dict(who="高盛", stance="看空", claim="后续仍可能出现大规模卖出", evidence=["fact.7"], check="部分一致", check_note="上涨股票只有 21%。")
    base.update(over)
    return mr.View(**base)


class ViewTests(unittest.TestCase):
    def test_views_cite_web_facts(self):
        self.assertEqual(mr.validate(read(views=[view()]), pack(web=WEB)), [])
        issues = mr.validate(read(views=[view(evidence=["news.1"])]), pack(web=WEB))
        self.assertTrue(any("fact." in x for x in issues), issues)

    def test_opinions_in_the_pack_need_views(self):
        self.assertTrue(any("views 不能为空" in x for x in mr.validate(read(), pack(web=WEB))))
        self.assertEqual(mr.validate(read(), pack(web=WEB[1:])), [])

    def test_yesterday_check(self):
        self.assertTrue(any("yesterday_check" in x for x in mr.validate(read(yesterday_check="出现了"), pack())))

    def test_source_comes_from_the_fact(self):
        r = read(views=[view()])
        self.assertEqual(mr.view_sources(r, pack(web=WEB)), ["Investrade 2026-11-24，未核对"])
        text = mr.render_text(r, date(2026, 11, 24), "llm", pack(web=WEB))
        self.assertIn("· 看空｜高盛（Investrade 2026-11-24，未核对）：后续仍可能出现大规模卖出 → 部分一致", text)


class SessionTests(unittest.TestCase):
    def test_half_day_after_thanksgiving(self):
        from unittest import mock

        async def load(a, b):
            return [{"title": "美联储议息", "category": "美联储", "time_et": "14:00", "importance": "高", "kind": "fomc"}]

        import asyncio
        with mock.patch("scout.event_calendar.load", load):
            s = asyncio.run(mr.session_context(date(2026, 11, 27)))
            self.assertTrue(any("半日市" in x for x in s["背景"]))
            self.assertTrue(any("休市（Thanksgiving Day）后" in x for x in s["背景"]))
            self.assertEqual(s["当天的重要日程"][0]["事件"], "美联储议息")
            self.assertTrue(any("休市（Thanksgiving Day）前" in x for x in asyncio.run(mr.session_context(date(2026, 11, 25)))["背景"]))
            self.assertTrue(any("月度期权到期" in x for x in asyncio.run(mr.session_context(date(2026, 11, 20)))["背景"]))
            self.assertTrue(any("月末" in x for x in asyncio.run(mr.session_context(date(2026, 11, 30)))["背景"]))

    def test_news_of_the_session_about_markets(self):
        from unittest import mock
        import asyncio

        async def macro(limit):
            return [{"headline": "Stocks rally as chipmakers rebound", "source": "Reuters", "published": "2026-11-27 18:00"},
                    {"headline": "At least eight found dead on migrant boat", "source": "Reuters", "published": "2026-11-27 17:00"},
                    {"headline": "Nasdaq drops on AI fears", "source": "Benzinga", "published": "2026-11-25 13:57"}]

        async def wraps(now, limit):
            return []

        with mock.patch("scout.sector_news.macro_headlines", macro), mock.patch("scout.sector_news.market_wraps", wraps):
            news = asyncio.run(mr.day_news(date(2026, 11, 27)))
        self.assertEqual([n["标题"] for n in news], ["Stocks rally as chipmakers rebound"])


class TextTests(unittest.TestCase):
    def test_short_lines_escape_and_cap_drivers(self):
        rec = {"read": read(drivers=[mr.Driver(title=f"<d{i}>", explanation="e", evidence=["contrib"], strength="中", theme="大公司拖累")
                                     for i in range(4)]).model_dump()}
        lines = mr.short_lines(rec)
        self.assertTrue(lines[0].startswith("<b>【市场解读】</b>"))
        self.assertEqual(sum(x.startswith("• ") for x in lines), 3)
        self.assertIn("&lt;d0&gt;", lines[1])
        self.assertEqual(mr.short_lines(None), [])

    def test_full_text_says_it_is_not_a_forecast(self):
        self.assertIn("不是预测", mr.render_text(read(), date(2026, 11, 24), "llm"))


if __name__ == "__main__":
    unittest.main()

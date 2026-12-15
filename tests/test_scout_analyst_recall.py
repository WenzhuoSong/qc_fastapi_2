import tempfile
import unittest
from datetime import datetime, timezone
from pathlib import Path
from unittest import mock

from scout.jobs import analyst_recall as ar

FALSIFIERS = """# 证伪条件记录

| 编号 | 写于 | 解释 | 证伪条件 | 检查期限 | 状态 | 结果（日期、证据） |
|---|---|---|---|---|---|---|
| F001 | 11-30 | GOOG 的涨幅来自 MS 名单 | 找不到原始报告 | 12-05 | 过期 | 12-05：到期 |
| F002 | 12-06 | 预期：S 12-04 的 +20% 不会持续 | 到 2027-01-05 跑赢 IGV | 2027-01-05 | 开着 | |
| F003 | 12-14 | 解释：ULTA 弱于 XRT 是个股原因 | 到 12-20 XRT 也跌 | 12-20 | | |
"""

WATCH = """# ULTA（Ulta Beauty）

## 现状
- 状态：持仓

## 长期摘要
- 10 月：两次看多，一次成立

## 开着的假设
**假设 H-ULTA-2｜经营**（2026-12-06 冻结）：客流带动的份额提升。

**什么结果会削弱它**：跑输 XRT 超过 10%

## 事件时间线（只追加）
- 2026-12-03 Q3 财报
- 2026-12-14 收盘 631.53

## 已关闭
**假设 H-ULTA-1**（2026-10-01 冻结）：旧的假设。结果：成立（10-30）
"""

THEME = """# 主题：零售（ULTA、XRT）

## 现状
- 成员：ULTA、XRT

## 开着的假设
**假设 H-theme-retail-1**：消费韧性。

## 事件时间线（只追加）
- 2026-12-06 建档

## 已关闭
（无）
"""

NOW = datetime(2026, 12, 15, 10, 31, 0, tzinfo=timezone.utc)


class AnalystRecallTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        j = Path(self.tmp.name)
        (j / "watch").mkdir()
        (j / "data").mkdir()
        (j / "falsifiers.md").write_text(FALSIFIERS, encoding="utf-8")
        (j / "watch" / "ULTA.md").write_text(WATCH, encoding="utf-8")
        (j / "watch" / "theme-retail.md").write_text(THEME, encoding="utf-8")
        (j / "shadow.csv").write_text("date,ticker,origin,depth,verdict,main_reason,note\n"
                                      "2026-12-06,ULTA,EDGAR,初筛,线索,客流,\n2026-12-06,S,EDGAR,深评,保留,回购,\n",
                                      encoding="utf-8")
        (j / "2026-10-02-ULTA.md").write_text("# ULTA\n判断：Ulta 的会员数据\n", encoding="utf-8")
        (j / "2026-12-10.md").write_text("市场\nS&P 500 跌 1%\n**明天验证什么**\n- 看 HYG\n", encoding="utf-8")
        (j / "2026-12-12.md").write_text("# 收盘\n**明天验证什么**\n- 看 F003\n**来源**\n", encoding="utf-8")
        (j / "2026-12-06-weekly.md").write_text("## 证伪记录\n- **从下周起**：新条目分类。\n## 下周日历（新加坡时间）\n"
                                                "- CPI\n## 配置\n", encoding="utf-8")
        self.patch = mock.patch.object(ar, "JOURNAL", j)
        self.patch.start()
        self.j = j

    def tearDown(self):
        self.patch.stop()
        self.tmp.cleanup()

    def test_falsifier_ids_open_states_and_cutoff(self):
        fs = ar.falsifiers()
        self.assertEqual([f["id"] for f in fs], ["F001", "F002", "F003"])
        self.assertEqual([f["id"] for f in fs if ar.is_open(f)], ["F002", "F003"])
        self.assertEqual([f["id"] for f in ar.falsifiers("2026-12-10")], ["F001", "F002"])

    def test_stock_pack_layers_open_ids_and_old_notes(self):
        text, path = ar.build(["ULTA"], {}, "2026-12-15", NOW)
        self.assertEqual(path.name, "recall_2026-12-15_103100_ULTA.md")
        self.assertIn("open_ids: H-ULTA-2, F003, H-theme-retail-1", text)     # the theme it belongs to
        self.assertLess(text.index("第一层"), text.index("第二层"))
        self.assertIn("两次看多", text.split("### 第二层")[1])                 # long-term summary
        self.assertIn("H-ULTA-1", text.split("#### 已关闭的假设")[1])
        self.assertIn("2026-10-02-ULTA.md", text)                              # a note from months ago is found
        self.assertIn("客流", text.split("#### 全部判断")[1])
        self.assertRegex(text, r"(?m)^sha256: [0-9a-f]{16}$")

    def test_theme_pack_carries_members_open_ids(self):
        text, _ = ar.build(["theme-retail"], {}, "2026-12-15", NOW)
        self.assertIn("open_ids: H-theme-retail-1, H-ULTA-2", text)
        self.assertEqual(ar.members("theme-retail"), ["ULTA", "XRT"])
        self.assertEqual(ar.themes_of("ULTA"), ["theme-retail"])

    def test_one_letter_ticker_skips_sp500(self):
        text, _ = ar.build(["S"], {}, "2026-12-15", NOW)
        self.assertIn("F002", text.split("open_ids:")[1].splitlines()[0])
        self.assertNotIn("S&P 500", text)

    def test_market_pack_reads_sections_by_heading(self):
        text, _ = ar.build(["market"], {}, "2026-12-15", NOW)
        self.assertIn("open_ids: F002, F003", text)
        self.assertIn("看 F003", text)                    # latest close note's 明天验证什么
        self.assertIn("CPI", text)                        # the calendar, not the "从下周起" line
        self.assertNotIn("新条目分类", text)

    def test_missing_heading_is_a_warning_not_a_stand_in(self):
        (self.j / "2026-12-06-weekly.md").write_text("- **从下周起**：新条目分类。\n", encoding="utf-8")
        text, _ = ar.build(["market"], {}, "2026-12-15", NOW)
        self.assertIn("⚠️ 没找到「下周日历」一节", text)

    def test_cutoff_hides_later_notes(self):
        text, _ = ar.build(["market"], {}, "2026-12-11", NOW)
        self.assertIn("看 HYG", text)
        self.assertNotIn("看 F003", text)
        self.assertNotIn("F003｜", text)

    def test_snapshots_are_never_overwritten(self):
        with mock.patch.object(ar, "datetime") as dt, mock.patch("sys.stdout"):
            dt.now.return_value = NOW
            self.assertEqual(ar.main(["ULTA"]), 0)
            self.assertEqual(ar.main(["ULTA"]), 0)
        files = sorted((self.j / "data").glob("recall_*ULTA.md"))
        self.assertEqual(len(files), 2)


if __name__ == "__main__":
    unittest.main()

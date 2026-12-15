import tempfile
import unittest
from datetime import datetime, timezone
from pathlib import Path
from unittest import mock

from scout.jobs import analyst_recall as ar
from scout.jobs import analyst_record as rec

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
        self.ps = [mock.patch.object(ar, "JOURNAL", j), mock.patch.object(rec, "JOURNAL", j)]
        for p in self.ps:
            p.start()
        self.j = j

    def tearDown(self):
        for p in self.ps:
            p.stop()
        self.tmp.cleanup()

    def test_falsifier_ids_open_states_and_cutoff(self):
        fs = ar.falsifiers()
        self.assertEqual([f["id"] for f in fs], ["F001", "F002", "F003"])
        self.assertEqual([f["id"] for f in fs if ar.is_open(f)], ["F002", "F003"])
        self.assertEqual([f["id"] for f in ar.falsifiers("2026-12-10")], ["F001", "F002"])

    def test_stock_pack_layers_open_ids_and_old_notes(self):
        text, path, run = ar.build(["ULTA"], {}, "2026-12-15", NOW)
        self.assertRegex(path.name, r"^recall_2026-12-15_103100-[0-9a-f]{4}_ULTA\.md$")
        self.assertIn(f"run_id: {run}", text)
        self.assertIn("open_ids: H-ULTA-2, F003, H-theme-retail-1", text)
        self.assertIn("open_ids_by_key: ULTA=H-ULTA-2 F003 H-theme-retail-1", text)
        self.assertEqual(ar.body_hash(text), text.split("sha256: ")[1][:16])     # the theme it belongs to
        self.assertLess(text.index("第一层"), text.index("第二层"))
        self.assertIn("两次看多", text.split("### 第二层")[1])                 # long-term summary
        self.assertIn("H-ULTA-1", text.split("#### 已关闭的假设")[1])
        self.assertIn("2026-10-02-ULTA.md", text)                              # a note from months ago is found
        self.assertIn("客流", text.split("#### 全部判断")[1])
        self.assertRegex(text, r"(?m)^sha256: [0-9a-f]{16}$")

    def test_theme_pack_carries_members_open_ids(self):
        text, _, _ = ar.build(["theme-retail"], {}, "2026-12-15", NOW)
        self.assertIn("open_ids: H-theme-retail-1, H-ULTA-2", text)
        self.assertEqual(ar.members("theme-retail"), ["ULTA", "XRT"])
        self.assertEqual(ar.themes_of("ULTA"), ["theme-retail"])

    def test_one_letter_ticker_skips_sp500(self):
        text, _, _ = ar.build(["S"], {}, "2026-12-15", NOW)
        self.assertIn("F002", text.split("open_ids:")[1].splitlines()[0])
        self.assertNotIn("S&P 500", text)

    def test_market_pack_reads_sections_by_heading(self):
        text, _, _ = ar.build(["market"], {}, "2026-12-15", NOW)
        self.assertIn("open_ids: F002, F003", text)
        self.assertIn("看 F003", text)                    # latest close note's 明天验证什么
        self.assertIn("CPI", text)                        # the calendar, not the "从下周起" line
        self.assertNotIn("新条目分类", text)

    def test_missing_heading_is_a_warning_not_a_stand_in(self):
        (self.j / "2026-12-06-weekly.md").write_text("- **从下周起**：新条目分类。\n", encoding="utf-8")
        text, _, _ = ar.build(["market"], {}, "2026-12-15", NOW)
        self.assertIn("⚠️ 没找到「下周日历」一节", text)

    def test_cutoff_hides_later_notes(self):
        text, _, _ = ar.build(["market"], {}, "2026-12-11", NOW)
        self.assertIn("看 HYG", text)
        self.assertNotIn("看 F003", text)
        self.assertNotIn("F003｜", text)
        self.assertIn("mode: replay", text)

    def test_replay_has_no_future_information(self):
        (self.j / "falsifiers.md").write_text(FALSIFIERS.replace(
            "| F002 | 12-06 | 预期：S 12-04 的 +20% 不会持续 | 到 2027-01-05 跑赢 IGV | 2027-01-05 | 开着 | |",
            "| F002 | 12-06 | 预期：S 12-04 的 +20% 不会持续 | 到 2027-01-05 跑赢 IGV | 2027-01-05 | 被证伪 | 12-09：财报后跑赢 IGV 12% |"),
            encoding="utf-8")
        (self.j / "2026-11-20.md").write_text("x\n", encoding="utf-8")     # the journal starts in 2026
        self.assertEqual([f["id"] for f in ar.falsifiers("2026-11-30", replay=True)], ["F001"])   # December rows are later
        f2 = {f["id"]: f for f in ar.falsifiers("2026-12-08", replay=True)}["F002"]
        self.assertEqual((ar.is_open(f2), f2["result"]), (True, ""))                       # the 12-09 verdict is later
        text, _, _ = ar.build(["ULTA"], {}, "2026-12-01", NOW)
        self.assertNotIn("H-ULTA-2", text.split("open_ids:")[1].splitlines()[0])            # frozen 12-06
        self.assertNotIn("两次看多", text)                                                  # summary: today's only
        self.assertNotIn("Q3 财报", text)                                                   # timeline 12-03
        with rec.locked():
            rec.log_event("20261215-000000-aaaa", "recall", keys=["market"], mode="live", path="", header={})
        rec.falsifier_update("20261215-000000-aaaa", "F003", "出现反证", "12-15：XRT 涨")
        f3 = {f["id"]: f for f in ar.falsifiers("2026-12-14", replay=True)}["F003"]
        self.assertEqual((ar.is_open(f3), f3["result"]), (True, ""))                       # logged on 12-15+ (today)

    def test_undated_sentences_take_the_date_before_them(self):
        (self.j / "falsifiers.md").write_text(FALSIFIERS + "| F009 | 12-09 | 解释：x | y | 12-10 | 出现反证 | "
                                              "12-09：前提成立；12-10：核心 0.2%；HYG 跌 2.05σ；原判断站不住 |\n", encoding="utf-8")
        f = {f["id"]: f for f in ar.falsifiers("2026-12-09", replay=True)}["F009"]
        self.assertEqual((f["state"], f["result"]), ("开着（截至 2026-12-09）", "12-09：前提成立"))
        (self.j / "falsifiers.md").write_text(FALSIFIERS + "| F009 | 12-09 | 解释：x | y | 12-10 | 开着 | 先写的一句；12-10：z |\n",
                                              encoding="utf-8")
        f = {f["id"]: f for f in ar.falsifiers("2026-12-12", replay=True)}["F009"]
        self.assertEqual(f["result"], "12-10：z")                  # text of unknown date is hidden

    def test_replay_uses_recorded_dates_and_themes_that_existed(self):
        with rec.locked():
            rec.log_event("20261215-000000-bbbb", "recall", keys=["market"], mode="live", path="", header={})
        from datetime import datetime as dt
        with mock.patch.object(rec, "now", return_value=dt.fromisoformat("2026-12-16T07:40:00+08:00")):
            fid = rec.falsifier_add("20261215-000000-bbbb", "12-09", "预期", "补录", direction="上行", threshold="5%",
                                    benchmark="SPY", deadline="2026-12-31")
        self.assertNotIn(fid, [f["id"] for f in ar.falsifiers("2026-12-10", replay=True)])   # recorded 12-15
        self.assertIn(fid, [f["id"] for f in ar.falsifiers("2026-12-15", replay=True)])
        (self.j / "watch" / "theme-retail.md").write_text(THEME.replace("# 主题：零售（ULTA、XRT）",
                                                          "# 主题：零售（ULTA、XRT）\n首次记录：2026-12-06 01:50 NY"),
                                                          encoding="utf-8")
        text, _, _ = ar.build(["ULTA", "theme-retail"], {}, "2026-12-01", NOW)
        self.assertNotIn("所属主题", text)
        self.assertNotIn("#### 成员", text)

    def test_backfilled_lines_hidden_everywhere_and_repeats_keep_the_first_date(self):
        from datetime import datetime as dt
        (self.j / "watch" / "COO.md").write_text("# COO\n首次记录：2026-12-01 01:00 NY\n\n## 现状\n\n## 事件时间线\n\n",
                                                encoding="utf-8")
        run = "20261209-200000-aaaa"
        with rec.locked():
            rec.log_event(run, "recall", keys=["ULTA"], mode="live", path="", header={})
        with mock.patch.object(rec, "now", return_value=dt.fromisoformat("2026-12-09T22:45:00+08:00")):
            rec.timeline(run, "ULTA", "早已知道的事件", "2026-12-09")
        late = "20261215-200000-bbbb"
        with rec.locked():
            rec.log_event(late, "recall", keys=["ULTA"], mode="live", path="", header={})
        with mock.patch.object(rec, "now", return_value=dt.fromisoformat("2026-12-16T07:40:00+08:00")):
            rec.timeline(late, "ULTA", "早已知道的事件", "2026-12-09")              # a repeat
            rec.timeline(late, "COO", "ULTA 后来才查明的关联", "2026-12-09")         # backfilled, names ULTA
        text, _, _ = ar.build(["ULTA"], {}, "2026-12-10", NOW)
        self.assertIn("早已知道的事件", text)
        self.assertNotIn("后来才查明", text)                                        # third layer too
        self.assertIn("后来才查明", ar.build(["ULTA"], {}, "2026-12-15", NOW)[0])

    def test_a_failed_log_leaves_no_line_so_the_retry_keeps_its_real_date(self):
        from datetime import datetime as dt
        run = "20261215-200000-cccc"
        with rec.locked():
            rec.log_event(run, "recall", keys=["ULTA"], mode="live", path="", header={})
        save = rec.log_event

        def crash(r, op, **kw):
            if op == "timeline":
                raise OSError("disk")
            return save(r, op, **kw)
        with mock.patch.object(rec, "now", return_value=dt.fromisoformat("2026-12-16T07:40:00+08:00")):
            with mock.patch.object(rec, "log_event", side_effect=crash), self.assertRaises(OSError):
                rec.timeline(run, "ULTA", "后来才确认的结果", "2026-12-09")
            self.assertNotIn("后来才确认", (self.j / "watch" / "ULTA.md").read_text(encoding="utf-8"))
            rec.timeline(run, "ULTA", "后来才确认的结果", "2026-12-09")
        self.assertNotIn("后来才确认", ar.build(["ULTA"], {}, "2026-12-10", NOW)[0])

    def test_closed_after_cutoff_counts_as_open(self):
        (self.j / "watch" / "ULTA.md").write_text(WATCH.replace(
            "旧的假设。结果：成立（10-30）", "旧的假设。\n\n**结果**：成立（2026-12-10）：x"), encoding="utf-8")
        hyps = {h: op for h, _, op in ar.hypotheses((self.j / "watch" / "ULTA.md").read_text(encoding="utf-8"), "2026-12-08")}
        self.assertEqual(hyps, {"H-ULTA-2": True, "H-ULTA-1": True})

    def test_snapshots_are_never_overwritten(self):
        with mock.patch.object(ar, "datetime") as dt, mock.patch("sys.stdout"):
            dt.now.return_value = NOW
            self.assertEqual(ar.main(["ULTA"]), 0)
            self.assertEqual(ar.main(["ULTA"]), 0)
        files = sorted((self.j / "data").glob("recall_*ULTA.md"))
        self.assertEqual(len(files), 2)
        self.assertEqual(len([e for e in rec.events() if e["op"] == "recall"]), 2)


if __name__ == "__main__":
    unittest.main()

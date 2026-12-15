import tempfile
import threading
from datetime import datetime
import unittest
from pathlib import Path
from unittest import mock

from scout.jobs import analyst_record as rec
from scout.jobs import analyst_recall as ar

FALSIFIERS = """# 证伪条件记录

| 编号 | 写于 | 解释 | 证伪条件 | 检查期限 | 状态 | 结果（日期、证据） |
|---|---|---|---|---|---|---|
| F001 | 11-30 | GOOG 的涨幅来自 MS 名单 | 找不到原始报告 | 12-05 | 过期 | 12-05：到期 |
| F002 | 12-06 | 解释：油价下跌是风险溢价下降 | HYG 跌 2σ | 12-15 | 开着 | |
"""


class AnalystRecordTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.j = Path(self.tmp.name)
        (self.j / "watch").mkdir()
        (self.j / "falsifiers.md").write_text(FALSIFIERS, encoding="utf-8")
        (self.j / "watch" / "INDEX.md").write_text("| 文件 | 名称 | 方向 | 状态 | 发现来源 | 计划状态 | 下次检查 |\n|---|---|---|---|---|---|---|\n",
                                                   encoding="utf-8")
        self.ps = [mock.patch.object(rec, "JOURNAL", self.j), mock.patch.object(ar, "JOURNAL", self.j),
                   mock.patch.object(rec, "now", return_value=datetime.fromisoformat("2026-12-16T20:00:00+08:00"))]
        for p in self.ps:
            p.start()
        with rec.locked():
            rec.log_event("20261216-073000-aaaa", "recall", keys=["CHWY"], mode="live", path="", header={})

    def tearDown(self):
        for p in self.ps:
            p.stop()
        self.tmp.cleanup()

    def test_falsifier_ids_are_allocated_in_order_and_parse_back(self):
        self.assertEqual(rec.falsifier_add("20261216-073000-aaaa", "12-16", "预期", "S 不会持续跑赢", direction="不跑赢", threshold="5 个百分点", benchmark="IGV", deadline="2027-01-05"), "F003")
        self.assertEqual(rec.falsifier_add("20261216-073000-aaaa", "12-16", "解释", "x", "y", "12-17"), "F004")
        fs = ar.falsifiers()
        self.assertEqual([f["id"] for f in fs], ["F001", "F002", "F003", "F004"])
        self.assertTrue(fs[2]["claim"].startswith("预期："))

    def test_concurrent_adds_never_share_an_id(self):
        out = []
        threads = [threading.Thread(target=lambda: out.append(rec.falsifier_add("20261216-073000-aaaa", "12-16", "解释", "x", "y", "12-17")))
                   for _ in range(8)]
        for t in threads:
            t.start()
        for t in threads:
            t.join()
        self.assertEqual(len(set(out)), 8)
        self.assertEqual(len(ar.falsifiers()), 10)

    def test_expectation_needs_a_threshold_and_states_follow_the_kind(self):
        with self.assertRaises(SystemExit):
            rec.falsifier_add("20261216-073000-aaaa", "12-16", "预期", "经营改善", direction="改善", threshold="看 Q4", benchmark="无", deadline="以后")
        with self.assertRaises(SystemExit):
            rec.falsifier_add("20261216-073000-aaaa", "12-16", "预期", "经营改善", direction="改善", threshold="5 %", benchmark="SPY", deadline="以后")
        with self.assertRaises(SystemExit):
            rec.falsifier_update("20261216-073000-aaaa", "F002", "成立", "12-16：没有反证")       # an explanation is never 成立
        rec.falsifier_update("20261216-073000-aaaa", "F002", "与观察一致", "12-15：HYG −0.1σ")
        f = [x for x in ar.falsifiers() if x["id"] == "F002"][0]
        self.assertEqual((f["state"], f["result"]), ("与观察一致", "12-15：HYG −0.1σ"))

    def test_watch_file_hypotheses_and_timeline(self):
        rec.watch_new("20261216-073000-aaaa", "CHWY", "Chewy", "个股", "看多", "活跃", "EDGAR 8-K 2.02", "计划未覆盖", "2026-12-20", "", "")
        self.assertIn("[CHWY](CHWY.md)", (self.j / "watch" / "INDEX.md").read_text(encoding="utf-8"))
        h1 = rec.hypothesis_add("20261216-073000-aaaa", "CHWY", "经营", "份额提升", "Q4 净销售 < 35.2 亿", "", "", "")
        h2 = rec.hypothesis_add("20261216-073000-aaaa", "CHWY", "价格", "未定价", "20 日跑输 XLY 10%", "20 个交易日", "XLY", "")
        self.assertEqual((h1, h2), ("H-CHWY-1", "H-CHWY-2"))
        with self.assertRaises(SystemExit):
            rec.hypothesis_add("20261216-073000-aaaa", "CHWY", "价格", "x", "y", "", "", "")        # price hypothesis needs window + benchmark
        rec.hypothesis_close("20261216-073000-aaaa", "H-CHWY-1", "削弱", "Q4 净销售 34.9 亿")
        text = (self.j / "watch" / "CHWY.md").read_text(encoding="utf-8")
        hyps = {h: op for h, _, op in ar.hypotheses(text)}
        self.assertEqual(hyps, {"H-CHWY-2": True, "H-CHWY-1": False})
        rec.timeline("20261216-073000-aaaa", "CHWY", "收盘 25.9 → 对 H-CHWY-2：无关", "2026-12-16")
        rec.timeline("20261216-073000-aaaa", "CHWY", "收盘 25.9 → 对 H-CHWY-2：无关", "2026-12-16")      # duplicate ignored
        text = (self.j / "watch" / "CHWY.md").read_text(encoding="utf-8")
        self.assertEqual(text.count("收盘 25.9"), 1)
        self.assertEqual(rec.hypothesis_add("20261216-073000-aaaa", "CHWY", "定价", "x", "y", "", "", ""), "H-CHWY-3")   # ids never reused

    def test_every_write_needs_a_run_and_is_logged(self):
        before = (self.j / "falsifiers.md").read_text(encoding="utf-8")
        for bad in (None, "", "20261216-000000-zzzz"):           # missing, empty, unregistered
            with self.assertRaises(SystemExit):
                rec.falsifier_add(bad, "12-16", "解释", "x", "y", "12-17")
            with self.assertRaises(SystemExit):
                rec.timeline(bad, "CHWY", "x", "2026-12-16")
        self.assertEqual((self.j / "falsifiers.md").read_text(encoding="utf-8"), before)   # nothing written
        with rec.locked():
            rec.log_event("20261216-010000-rrrr", "recall", keys=["CHWY"], mode="replay", path="", header={})
        with self.assertRaises(SystemExit):
            rec.falsifier_add("20261216-010000-rrrr", "12-16", "解释", "x", "y", "12-17")   # replays are read-only
        fid = rec.falsifier_add("20261216-073000-aaaa", "12-16", "解释", "x", "y", "12-17")
        ev = [e for e in rec.events("20261216-073000-aaaa") if e["op"] != "recall"]
        self.assertEqual([(e["op"], e["id"]) for e in ev], [("falsifier.add", fid)])
        with rec.locked():
            rec.log_event("20261216-073000-aaaa", "run.close")
        with self.assertRaises(SystemExit):                        # a closed run cannot write
            rec.falsifier_add("20261216-073000-aaaa", "12-16", "解释", "x", "y", "12-17")

    def test_expectations_are_dated_before_the_outcome(self):
        r = "20261216-073000-aaaa"
        with self.assertRaises(SystemExit):
            rec.falsifier_add(r, "12-16", "预期", "x", direction="上行", threshold="5%", benchmark="SPY", deadline="2026-12-01")
        late = rec.falsifier_add(r, "12-09", "预期", "x", direction="上行", threshold="5%", benchmark="SPY", deadline="2027-01-05")
        row = [f for f in ar.falsifiers() if f["id"] == late][0]
        self.assertIn("补录于 2026-12-16（不计命中率）", row["condition"])

    def test_first_update_keeps_the_older_history_for_replay(self):
        rec.falsifier_update("20261216-073000-aaaa", "F002", "出现反证", "12-16：HYG 跌 2.1σ")
        base = [e for e in rec.events() if e["op"] == "falsifier.baseline"]
        self.assertEqual([(e["id"], e["state"]) for e in base], [("F002", "开着")])

    def test_shadow_rows_get_theme_key_and_run(self):
        (self.j / "shadow.csv").write_text("date,judged_at,ticker,depth,verdict\n2026-12-08,,DIS,初筛,保留\n", encoding="utf-8")
        for t in ("SAIC", "BAH"):
            rec.shadow_add("20261216-073000-aaaa", {"ticker": t, "theme_key": "theme-govit", "depth": "初筛", "verdict": "保留"})
        import csv
        rows = list(csv.DictReader((self.j / "shadow.csv").open(encoding="utf-8")))
        self.assertEqual([r["ticker"] for r in rows], ["DIS", "SAIC", "BAH"])
        self.assertEqual(rows[0]["run_id"], "")
        self.assertEqual({r["theme_key"] for r in rows[1:]}, {"theme-govit"})
        with self.assertRaises(SystemExit):
            rec.shadow_add("20261216-073000-aaaa", {"ticker": "X", "depth": "初筛", "verdict": "保留", "nope": "1"})

    def test_shadow_retry_is_a_no_op_and_a_conflict_fails(self):
        (self.j / "shadow.csv").write_text("date,judged_at,ticker,depth,verdict\n", encoding="utf-8")
        r = "20261216-073000-aaaa"
        row = {"ticker": "BAH", "theme_key": "theme-govit", "depth": "成员", "verdict": "保留"}
        rec.shadow_add(r, row)
        rec.shadow_add(r, row)
        self.assertEqual((self.j / "shadow.csv").read_text(encoding="utf-8").count(",BAH,"), 1)
        with self.assertRaises(SystemExit):
            rec.shadow_add(r, {**row, "verdict": "支持"})

    def test_notes_carry_new_york_times(self):
        rec.watch_new("20261216-073000-aaaa", "CHWY", "Chewy", "个股", "看多", "活跃", "EDGAR", "无", "", "2026-12-20", "")
        rec.hypothesis_add("20261216-073000-aaaa", "CHWY", "经营", "x", "y")
        text = (self.j / "watch" / "CHWY.md").read_text(encoding="utf-8")
        self.assertIn("首次记录：2026-12-16 07:00 纽约", text)         # Singapore 20:00 = New York 07:00
        self.assertIn("（2026-12-16 07:00 纽约 冻结）", text)

    def test_index_row_and_stamp(self):
        rec.watch_new("20261216-073000-aaaa", "CHWY", "Chewy", "个股", "看多", "活跃", "EDGAR", "计划未覆盖", "", "2026-12-20", "")
        rec.index_set("20261216-073000-aaaa", "CHWY", status="观察", next="2027-01-05")
        idx = (self.j / "watch" / "INDEX.md").read_text(encoding="utf-8")
        self.assertIn("| 观察 | EDGAR | 计划未覆盖 | 2027-01-05 |", idx)
        with self.assertRaises(SystemExit):                       # no frozen list: no completion stamp
            rec.index_stamp("20261216-073000-aaaa", "2026-12-16 07:40")
        self.assertNotIn("最近一次更新", (self.j / "watch" / "INDEX.md").read_text(encoding="utf-8"))


if __name__ == "__main__":
    unittest.main()

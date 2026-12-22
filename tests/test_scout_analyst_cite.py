import json
import os
import tempfile
import unittest
from datetime import datetime
from pathlib import Path
from unittest import mock

from scout.jobs import analyst_cite as cite
from scout.jobs import analyst_record as rec
from scout.jobs import analyst_source as src
from scout.jobs import analyst_verify as ver

PAGE = ("Deere & Company today reported net income attributable to Deere of $1.065 billion for the fourth quarter "
        "ended November 2, 2025. Fiscal 2026 net income is forecast to be between $4.00 billion and $4.75 billion. " * 3)
QUOTE = "Fiscal 2026 net income is forecast to be between $4.00 billion and $4.75 billion."


class Env(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.j = Path(self.tmp.name)
        (self.j / "data").mkdir()
        self.cwd = os.getcwd()
        os.chdir(self.tmp.name)
        Path("journal").symlink_to(self.j)
        self.ps = [mock.patch.object(rec, "JOURNAL", self.j), mock.patch.object(src, "PATH", self.j / "sources.jsonl"),
                   mock.patch.object(ver, "VERIFY_DIR", self.j / "verify"),
                   mock.patch.object(rec, "require_run", return_value=None),
                   mock.patch.object(rec, "now", return_value=datetime(2026, 12, 22, 9, 0))]
        for p in self.ps:
            p.start()
        (self.j / "data" / "tool_holdings.json").write_text(json.dumps({"成本": "662.00", "最新收盘": "622.73",
                                                                        "系统止损": "531.10"}), encoding="utf-8")

    def tearDown(self):
        for p in self.ps:
            p.stop()
        os.chdir(self.cwd)
        self.tmp.cleanup()

    def source(self, page=PAGE, quote=QUOTE):
        return src.add("R1", "https://www.sec.gov/x.htm", quote, page=page, fetched=True)


class ClauseTests(Env):
    def test_untagged_decision_number_fails_and_noise_is_ignored(self):
        self.assertEqual(cite.check_clause("DE 收盘 622.73", {}), "数字没有出处标签")
        self.assertIsNone(cite.check_clause("2026-12-18 收盘后 22:00 查 8-K 2.02，F012、H-DE-1、Q3、FY27", {}))
        self.assertIsNone(cite.check_clause("20% 回落止损按收盘判断", {}))          # the user's rule constant

    def test_data_tag_must_contain_the_number(self):
        self.assertIsNone(cite.check_clause("DE 收盘 622.73，成本 662.00 [数据:tool_holdings.json]", {}))
        why = cite.check_clause("DE 乐观价值 532 [数据:tool_holdings.json]", {})
        self.assertIn("532", why)
        self.assertIn("不存在", cite.check_clause("DE 收盘 622.73 [数据:nope.json]", {}))

    def test_only_verified_sources_back_a_number(self):
        ok = self.source()
        bad = self.source(page=None)
        s = src.by_id()
        self.assertEqual((ok["status"], bad["status"]), ("verified", "unreachable"))
        self.assertIsNone(cite.check_clause(f"FY26 净利润指引 $4.00–4.75B [来源:{ok['id']}]", s))
        self.assertIn("unreachable", cite.check_clause(f"指引 4.75 [来源:{bad['id']}]", s))
        self.assertIn("未登记", cite.check_clause("指引 4.75 [来源:S99]", s))

    def test_computed_needs_valid_inputs_and_assumptions_cannot_act(self):
        self.assertIsNone(cite.check_clause("浮亏 -5.9% [推算:622.73/662-1 ← 数据:tool_holdings.json]", {}))
        self.assertIn("输入出处", cite.check_clause("浮亏 -5.9% [推算:622.73/662-1]", {}))
        self.assertIn("不能给出动作", cite.check_clause("乐观值 532 [假设:净利率 13.6%，默认:16.6%] → 按方案卖出", {}))
        self.assertIsNone(cite.check_clause("乐观值 532 [假设:净利率 13.6%，默认:16.6%] → 需复核，不是卖出", {}))

    def test_wrong_calculations_or_self_reference_are_not_evidence(self):
        (self.j / "note.md").write_text("目标 777.77")
        self.assertIsNotNone(cite.check_clause("目标 777.77 [数据:note.md]", {}))
        for value, expr in [("999.99", "随便"), ("+5.9%", "622.73/662-1"), ("777.77", "777.77+0"),
                            ("1.23", "662/0"), ("1.23", "662/622.73")]:
            self.assertIsNotNone(cite.check_clause(f"变动 {value} [推算:{expr} ← 数据:tool_holdings.json]", {}))

    def test_pending_must_say_what_was_searched(self):
        self.assertTrue(cite.check_block("财报日：待确认", {}))
        self.assertEqual(cite.check_block("财报日：待确认（已查 EDGAR 与 IR 页面，未公告）", {}), [])

    def test_mismatch_and_short_quotes(self):
        self.assertEqual(self.source(quote="Fiscal 2026 net income is forecast to be between $9 billion and $10 billion.")["status"],
                         "mismatch")
        with self.assertRaises(SystemExit):
            self.source(quote="net income")


NOTE = """## 10:00（纽约）F 持有复核
数据时间：休市（周二 12-22）；Scout 数据 12-18 收盘
**判断与观察期限**：出口状态：收盘 622.73，成本 662.00 [数据:tool_holdings.json]；止损 531.10 [数据:tool_holdings.json]，未触发。
**关键驱动**：x
"""


class CustomScenarioTests(Env):
    def test_a_hand_set_scenario_cannot_be_cited_as_data(self):
        """2026-12-21 DE: bull 532 came from a custom 13.6 % margin; citing the pack must not pass it."""
        pack = {"ticker": "DE", "scenarios": {"source": "自定义（见笔记理由）",
                "inputs": {"bull": {"margin": 0.136, "exit_pe": 22}}, "bull": {"r9": 532.2677}}}
        (self.j / "data" / "valuation_DE_x.json").write_text(json.dumps(pack), encoding="utf-8")
        (self.j / "data" / "valuation_DE_x.md").write_text("乐观 532 现价 622.73", encoding="utf-8")
        self.assertIn("532", cite.check_clause("乐观值 532 [数据:valuation_DE_x.md]", {}))
        self.assertIsNone(cite.check_clause("现价 622.73 [数据:valuation_DE_x.md]", {}))
        self.assertIsNone(cite.check_clause("乐观值 532 [假设:净利率 13.6%，默认:16.6%]，需复核", {}))
        pack["scenarios"]["source"] = "默认：公司近年记录"
        (self.j / "data" / "valuation_DE_x.json").write_text(json.dumps(pack), encoding="utf-8")
        cite.file_numbers.cache_clear()
        self.assertIsNone(cite.check_clause("乐观值 532 [数据:valuation_DE_x.md]", {}))


class VerifyTests(Env):
    def test_record_requires_every_claim_and_rechecks_sources(self):
        note = self.j / "2026-12-22-DE.md"
        note.write_text(NOTE, encoding="utf-8")
        claims = ver.claims("F", ver.section_of(note, None))
        self.assertEqual(len(claims), 2)
        with self.assertRaises(SystemExit):
            ver.record("R1", "F", note, None, [{"n": 1, "ok": True}], "verifier-1", fetched={})
        row = ver.record("R1", "F", note, None, [{"n": 1, "ok": True, "why": "tool_holdings.json 收盘及成本"}, {"n": 2, "ok": True, "why": "tool_holdings.json 止损"}], "verifier-1", fetched={})
        self.assertTrue(row["ok"])
        sec = ver.section_of(note, None)
        self.assertEqual(ver.status("R1", note, sec), (True, ""))
        note.write_text(NOTE.replace("未触发", "未触发，补一句"), encoding="utf-8")
        ok, why = ver.status("R1", note, ver.section_of(note, None))
        self.assertFalse(ok)
        self.assertIn("改过", why)

    def test_verification_requires_boolean_evidence_and_unchanged_file(self):
        note = self.j / "2026-12-22-DE.md"
        note.write_text(NOTE)
        answers = [{"n": n, "ok": True, "why": "tool_holdings.json 止损和成本"} for n in (1, 2)]
        for delta in ({"ok": "false"}, {"why": ""}, {"n": 2}):
            with self.assertRaises(SystemExit):
                ver.record("R1", "F", note, None, [{**answers[0], **delta}, answers[1]], "reader", fetched={})
        ver.record("R1", "F", note, None, answers, "reader", fetched={})
        next((self.j / "verify").glob("*.json")).write_text("{}")
        self.assertFalse(ver.status("R1", note, ver.section_of(note, None))[0])

    def test_a_failed_source_recheck_fails_the_record(self):
        note = self.j / "2026-12-22-DE.md"
        note.write_text(NOTE, encoding="utf-8")
        row = ver.record("R1", "F", note, None, [{"n": 1, "ok": True, "why": "tool_holdings.json 收盘及成本"}, {"n": 2, "ok": True, "why": "tool_holdings.json 止损"}], "v", fetched={"S1": "unreachable"})
        self.assertFalse(row["ok"])


if __name__ == "__main__":
    unittest.main()

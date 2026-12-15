import tempfile
import unittest
from pathlib import Path
from unittest import mock

from scout.jobs import analyst_check as ac

E_NOTE = """# 盘中 2026-12-09

## 10:31（纽约）问题：机会

数据时间：纽约 10:31 / 新加坡 23:31（Scout 数据 12-08 收盘）

记忆：journal/data/recall_2026-12-09_all.md；CHWY 第一次记录，NDAQ 12-08 已分析

**范围**
- Scout：信号看板、财报反应筛选。
- 外部：EDGAR 8-K ｜ 12-08 16:52 至 12-09 09:17 ｜ 新线索 1 条
- 外部：implied_screen ｜ 12-09 ｜ 新线索 1 条
- 每日候选（只当背景）：SAIC。

**候选表**
| 标的 | 发现来源 | 机会假设与依据 | 研究判断 | 计划状态 | 下一步核查 |
|---|---|---|---|---|---|
| CHWY 25.92 | EDGAR | 份额 | 偏正面：已定价｜保留 | 计划未覆盖 | 回购原文 |
| NDAQ 116.16 | Scout | 规则信号 | 状态没变｜线索 | 高于买入区 1.6% | 等回到区间 |

**逐个分析**
- CHWY
  - 市场：+26%。
  - 新闻：8-K。
  - 产业：Petco。
  - 商业模式：订阅。盈利质量：SBC。价格隐含：12.5%。
  - 判断：保留。
- NDAQ：状态没变。

**最值得先查的一项**
先查 CHWY：已做。市场看法：… 额外依据：有。什么结果会削弱它：Q4 < 35.2 亿。

来源：https://www.sec.gov/
"""

SHADOW = "date,judged_at,ticker,origin,scout_signal_at_discovery,rule,signal_date,zone,stop,target,depth,verdict\n" \
         "2026-12-09,,CHWY,EDGAR,无,,,,,,深评,保留\n2026-12-09,,NDAQ,Scout,有,,,,,,初筛,线索\n"


def write_recall(j: Path, keys: str, ids: str) -> None:
    (j / "data").mkdir(exist_ok=True)
    (j / "data" / "recall_2026-12-09_all.md").write_text(f"# 回忆包\nkeys: {keys}\nopen_ids: {ids}\n", encoding="utf-8")


MEMO = "记忆：journal/data/recall_2026-12-09_all.md；和 12-08 比没有新的变化\n"


class AnalystCheckTests(unittest.TestCase):
    def run_check(self, fmt: str, note: str, name: str, shadow: str = SHADOW, falsifiers: str = "",
                  keys: str = "CHWY, NDAQ, market", ids: str = "无") -> list:
        with tempfile.TemporaryDirectory() as d:
            j = Path(d)
            write_recall(j, keys, ids)
            (j / "shadow.csv").write_text(shadow, encoding="utf-8")
            (j / "falsifiers.md").write_text(falsifiers, encoding="utf-8")
            p = j / name
            p.write_text(note, encoding="utf-8")
            with mock.patch.object(ac, "JOURNAL", j):
                return ac.run(fmt, p, None, None)

    def failed(self, items) -> list[str]:
        return [i.name for i in items if not i.ok]

    def test_complete_e_note_passes(self):
        self.assertEqual(self.failed(self.run_check("E", E_NOTE, "2026-12-09-intraday.md")), [])

    def test_e_without_valuation_path_fails(self):
        note = E_NOTE.replace("- 外部：implied_screen ｜ 12-09 ｜ 新线索 1 条\n", "")
        self.assertIn("范围：价格隐含增速筛选作为一条路径", self.failed(self.run_check("E", note, "2026-12-09-intraday.md")))

    def test_deep_candidate_without_3a_fails(self):
        note = E_NOTE.replace("  - 商业模式：订阅。盈利质量：SBC。价格隐含：12.5%。\n", "")
        failed = self.failed(self.run_check("E", note, "2026-12-09-intraday.md"))
        self.assertTrue(any("§3a" in f for f in failed))

    def test_missing_industry_angle_and_shadow_row_fail(self):
        note = E_NOTE.replace("  - 产业：Petco。\n", "")
        shadow = SHADOW.splitlines()[0] + "\n" + SHADOW.splitlines()[2] + "\n"
        failed = self.failed(self.run_check("E", note, "2026-12-09-intraday.md", shadow=shadow))
        self.assertIn("CHWY：市场 / 新闻 / 产业 / 判断", failed)
        self.assertIn("CHWY：shadow.csv 有今天的记录", failed)

    def test_only_last_intraday_section_is_checked(self):
        note = E_NOTE + "\n## 11:00（纽约）问题：别的\n\n数据时间：纽约 11:00 / 新加坡 00:00\n"
        self.assertIn("段落「范围」", self.failed(self.run_check("E", note, "2026-12-09-intraday.md")))

    def test_empty_table_does_not_pass_first_check(self):
        note = E_NOTE.split("**候选表**")[0] + "**最值得先查的一项**\n先查：无\n"
        failed = self.failed(self.run_check("E", note, "2026-12-09-intraday.md"))
        self.assertTrue(any(f.startswith("先查：排第一的") for f in failed))

    def test_g_order_and_cross_mark_rule(self):
        g = ("数据时间：纽约 10:00 / 新加坡 23:00\n" + MEMO + "**判定**：计划未覆盖\n**检查表**\n"
             "- 信号 ✅\n- 大盘过滤 ✅\n- 卫星仓 ✅\n- 单只上限 ✅\n- 风险档位 ✅\n- 冷却期 ✅\n- 财报 ✅\n"
             "- 你的券商持仓 ✅\n- 美元可用现金 ❔待确认\n**仓位与止损**：本次买入无对应规则仓位\n"
             "**机会本身**：保留 — 理由；额外依据：无；窗口内事件：无\n来源：Scout\n")
        self.assertEqual(self.failed(self.run_check("G", g, "2026-12-09-CHWY.md")), [])
        bad = g.replace("- 冷却期 ✅\n", "").replace("- 财报 ✅\n", "- 财报 ✅\n- 冷却期 ✅\n").replace("- 大盘过滤 ✅", "- 大盘过滤 ❌")
        failed = self.failed(self.run_check("G", bad, "2026-12-09-CHWY.md"))
        self.assertIn("检查表：顺序", failed)
        self.assertIn("只有「不符合计划」才有 ❌", failed)

    def test_c_needs_todays_falsifier(self):
        c = "数据时间：纽约 16:30 / 新加坡 05:30\n" + MEMO + "\n".join(f"**{s}**：x" for s in ac.SECTIONS["C"]) + "\n来源：Scout\n"
        self.assertIn("falsifiers.md 有今天写的命题（带编号）", self.failed(self.run_check("C", c, "2026-12-09.md")))
        ok = self.run_check("C", c, "2026-12-09.md", falsifiers="| F001 | 12-09 | 解释 | 条件 | 12-10 | 开着 | |\n")
        self.assertEqual(self.failed(ok), [])

    def test_note_without_memory_line_fails(self):
        note = E_NOTE.replace("记忆：journal/data/recall_2026-12-09_all.md；CHWY 第一次记录，NDAQ 12-08 已分析\n", "")
        self.assertIn("记忆：引用回忆包", self.failed(self.run_check("E", note, "2026-12-09-intraday.md")))

    def test_open_ids_must_each_be_mentioned(self):
        failed = self.failed(self.run_check("E", E_NOTE, "2026-12-09-intraday.md", ids="H-NDAQ-1, F007"))
        self.assertIn("记忆：开着的假设 / 证伪项逐条写了", failed)
        note = E_NOTE.replace("- NDAQ：状态没变。", "- NDAQ：状态没变；H-NDAQ-1 无关，F007 进展：未到期。")
        self.assertEqual(self.failed(self.run_check("E", note, "2026-12-09-intraday.md", ids="H-NDAQ-1, F007")), [])

    def test_recall_must_cover_the_notes_stocks(self):
        failed = self.failed(self.run_check("E", E_NOTE, "2026-12-09-intraday.md", keys="CHWY"))
        self.assertIn("记忆：回忆包覆盖本笔记的对象", failed)
        g_keys = ac.note_keys("F", Path("2026-12-09-ULTA.md"), "")
        self.assertEqual(g_keys, ["ULTA"])
        self.assertEqual(ac.note_keys("G", Path("2026-12-09-CHWY-check.md"), ""), ["CHWY"])
        self.assertEqual(ac.note_keys("C", Path("2026-12-09.md"), ""), ["market"])

    def test_stale_or_missing_pack_fails(self):
        note = E_NOTE.replace("recall_2026-12-09_all", "recall_2026-11-01_all")
        failed = self.failed(self.run_check("E", note, "2026-12-09-intraday.md"))
        self.assertIn("记忆：回忆包存在", failed)
        self.assertIn("记忆：回忆包是这次生成的", failed)


class AnalystGateTests(unittest.TestCase):
    def transcript(self, d: Path, answer: str) -> Path:
        import json
        t = d / "t.jsonl"
        rows = [
            {"type": "user", "message": {"content": [{"type": "text", "text": "机会报告"}]}},
            {"type": "assistant", "message": {"content": [{"type": "tool_use", "name": "Bash"}]}},
            {"type": "user", "message": {"content": [{"type": "tool_result", "content": "ok"}]}},
            {"type": "assistant", "message": {"content": [{"type": "text", "text": answer}]}},
        ]
        t.write_text("\n".join(json.dumps(r, ensure_ascii=False) for r in rows), encoding="utf-8")
        return t

    def hook(self, answer: str, note: str | None = E_NOTE, session: str = "s1") -> tuple[int, str]:
        import io
        import json
        with tempfile.TemporaryDirectory() as d:
            j = Path(d)
            (j / "shadow.csv").write_text(SHADOW, encoding="utf-8")
            (j / "falsifiers.md").write_text("", encoding="utf-8")
            write_recall(j, "CHWY, NDAQ", "无")
            if note is not None:
                (j / "2026-12-09-intraday.md").write_text(note, encoding="utf-8")
            answer = answer.replace("NOTE", str(j / "2026-12-09-intraday.md"))
            stdin = json.dumps({"transcript_path": str(self.transcript(j, answer)), "session_id": session + d[-6:]})
            err = io.StringIO()
            with mock.patch.object(ac, "JOURNAL", j), mock.patch("sys.stderr", err):
                return ac.hook_main(stdin), err.getvalue()

    def test_non_analyst_answer_passes(self):
        self.assertEqual(self.hook("已提交。")[0], 0)

    def test_analyst_answer_without_gate_line_is_blocked(self):
        code, err = self.hook("数据时间：纽约 10:31 / 新加坡 23:31\n短版……")
        self.assertEqual(code, 2)
        self.assertIn("skill 核对", err)

    def test_passing_note_lets_answer_through(self):
        self.assertEqual(self.hook("数据时间：纽约 10:31 / 新加坡 23:31\n…\nskill 核对：E NOTE 37/37 通过")[0], 0)

    def test_failing_note_blocks_unless_each_failure_is_named(self):
        bad = E_NOTE.replace("  - 产业：Petco。\n", "")
        code, err = self.hook("数据时间：纽约 10:31 / 新加坡 23:31\nskill 核对：E NOTE", note=bad)
        self.assertEqual(code, 2)
        self.assertIn("CHWY：市场 / 新闻 / 产业 / 判断", err)
        ok = self.hook("数据时间：纽约 10:31 / 新加坡 23:31\n未做（产业：没有同行数据）\nskill 核对：E NOTE", note=bad)
        self.assertEqual(ok[0], 0)

    def test_broken_input_never_blocks(self):
        import io
        with mock.patch("sys.stderr", io.StringIO()):
            self.assertEqual(ac.hook_main("not json"), 0)


if __name__ == "__main__":
    unittest.main()

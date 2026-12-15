import io
import json
import tempfile
import unittest
from pathlib import Path
from unittest import mock

from scout.jobs import analyst_check as ac

DAY = "2026-12-09"
PACK = "recall_2026-12-09_103000_all.md"
MEMO = f"记忆：journal/data/{PACK}；CHWY 第一次记录，NDAQ 12-08 已分析，状态没变"
REVIEW = """**记忆复核**
| 编号 | 本次状态 | 新证据 | 对原判断的影响 |
|---|---|---|---|
| H-NDAQ-1 | 进展 | 收 116.16，高于买入区 1.6%（Scout 12-08） | 假设不变，等回到买入区 |
| F007 | 未到期 | 本次没有新证据：查了 EDGAR 12-08 起无新文件 | 保留至 12-12 |
"""

E_NOTE = f"""# 盘中 2026-12-09

## 10:31（纽约）问题：机会

数据时间：纽约 10:31 / 新加坡 23:31（Scout 数据 12-08 收盘）

{MEMO}

{REVIEW}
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

F_NOTE = f"""# ULTA

## 10:31（纽约）F 个股

数据时间：纽约 10:31 / 新加坡 23:31
记忆：journal/data/{PACK}；第 3 个收盘在 644 下方，相对 XRT −4.0%（阈值 −10%）

**记忆复核**
| 编号 | 本次状态 | 新证据 | 对原判断的影响 |
|---|---|---|---|
| H-ULTA-1 | 进展 | 12-14 收 631.53，相对 XRT −4.0% | 未到 −10% 阈值，假设保留 |

**判断与观察期限**：保留；观察至 2027-01-05。
**关键驱动**：商业模式：零售。盈利质量：OCF/NI 1.2。价格隐含：+4%/年。
**估值与市场预期**：价格隐含预期 +4%。
**最大反方证据**：客流放缓。
**什么会改变判断**：2027-03 财报同店 < 3%。
来源：EDGAR
"""

SHADOW = "date,judged_at,ticker,origin,scout_signal_at_discovery,rule,signal_date,zone,stop,target,depth,verdict\n" \
         "2026-12-09,,CHWY,EDGAR,无,,,,,,深评,保留\n2026-12-09,,NDAQ,Scout,有,,,,,,初筛,线索\n"
WATCH = "# {k}（X）\n\n## 现状\n- x\n\n## 开着的假设\n**假设 H-{k}-1**：x\n\n## 事件时间线（只追加）\n- {d} 复核\n\n## 已关闭\n（无）\n"


class Base(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.j = Path(self.tmp.name)
        (self.j / "data").mkdir()
        (self.j / "watch").mkdir()
        (self.j / "shadow.csv").write_text(SHADOW, encoding="utf-8")
        (self.j / "falsifiers.md").write_text("", encoding="utf-8")
        self.pack("CHWY, NDAQ, ULTA, market", "H-NDAQ-1, F007")
        self.p = mock.patch.object(ac, "JOURNAL", self.j)
        self.p.start()

    def tearDown(self):
        self.p.stop()
        self.tmp.cleanup()

    def pack(self, keys: str, ids: str, name: str = PACK, header: bool = True) -> None:
        head = f"keys: {keys}\nopen_ids: {ids}\n" if header else ""
        (self.j / "data" / name).write_text(f"# 回忆包\n{head}", encoding="utf-8")

    def watch(self, key: str, day: str = DAY) -> None:
        (self.j / "watch" / f"{key}.md").write_text(WATCH.format(k=key, d=day), encoding="utf-8")

    def run_check(self, fmt: str, note: str, name: str, start: str | None = None) -> list:
        p = self.j / name
        p.write_text(note, encoding="utf-8")
        return ac.run(fmt, p, start, None)

    def failed(self, items) -> list[str]:
        return [i.name for i in items if not i.ok]


class AnalystCheckTests(Base):
    def test_complete_e_note_passes(self):
        self.assertEqual(self.failed(self.run_check("E", E_NOTE, "2026-12-09-intraday.md")), [])

    def test_e_without_valuation_path_fails(self):
        note = E_NOTE.replace("- 外部：implied_screen ｜ 12-09 ｜ 新线索 1 条\n", "")
        self.assertIn("范围：价格隐含增速筛选作为一条路径", self.failed(self.run_check("E", note, "2026-12-09-intraday.md")))

    def test_deep_candidate_without_3a_fails(self):
        note = E_NOTE.replace("  - 商业模式：订阅。盈利质量：SBC。价格隐含：12.5%。\n", "")
        self.assertTrue(any("§3a" in f for f in self.failed(self.run_check("E", note, "2026-12-09-intraday.md"))))

    def test_missing_industry_angle_and_shadow_row_fail(self):
        note = E_NOTE.replace("  - 产业：Petco。\n", "")
        (self.j / "shadow.csv").write_text(SHADOW.splitlines()[0] + "\n" + SHADOW.splitlines()[2] + "\n", encoding="utf-8")
        failed = self.failed(self.run_check("E", note, "2026-12-09-intraday.md"))
        self.assertIn("CHWY：市场 / 新闻 / 产业 / 判断", failed)
        self.assertIn("CHWY：shadow.csv 有今天的记录", failed)

    def test_only_last_run_section_is_checked(self):
        note = E_NOTE + "\n## 11:00（纽约）问题：别的\n\n数据时间：纽约 11:00 / 新加坡 00:00\n"
        self.assertIn("段落「范围」", self.failed(self.run_check("E", note, "2026-12-09-intraday.md")))

    def test_empty_table_does_not_pass_first_check(self):
        note = E_NOTE.split("**候选表**")[0] + "**最值得先查的一项**\n先查：无\n"
        self.assertTrue(any(f.startswith("先查：排第一的") for f in self.failed(
            self.run_check("E", note, "2026-12-09-intraday.md"))))

    def test_theme_row_must_start_with_its_key(self):
        bad = E_NOTE.replace("| CHWY 25.92 |", "| 政府 IT 服务：SAIC、BAH |")
        self.assertIn("候选表：标的以代码或 theme- 开头", self.failed(self.run_check("E", bad, "2026-12-09-intraday.md")))
        self.assertEqual(ac.ticker_of("theme-govit（政府 IT 服务：SAIC、BAH）"), "theme-govit")
        self.assertEqual(ac.ticker_of("政府 IT 服务"), "")

    def test_g_order_cross_mark_and_lines(self):
        g = ("## 10:00（纽约）G 计划核对\n数据时间：纽约 10:00 / 新加坡 23:00\n" + MEMO + "\n" + REVIEW +
             "**判定**：计划未覆盖\n**检查表**\n"
             "- 信号 ✅\n- 大盘过滤 ✅\n- 卫星仓 ✅\n- 单只上限 ✅\n- 风险档位 ✅\n- 冷却期 ✅\n- 财报 ✅\n"
             "- 你的券商持仓 ✅\n- 美元可用现金 ❔待确认\n**仓位与止损**：本次买入无对应规则仓位\n"
             "**机会本身**：保留 — 理由；额外依据：无；窗口内事件：无\n来源：Scout\n")
        self.watch("CHWY")
        self.assertEqual(self.failed(self.run_check("G", g, "2026-12-09-CHWY.md")), [])
        bad = g.replace("- 冷却期 ✅\n", "").replace("- 财报 ✅\n", "- 财报 ✅\n- 冷却期 ✅\n").replace("- 大盘过滤 ✅", "- 大盘过滤 ❌")
        failed = self.failed(self.run_check("G", bad, "2026-12-09-CHWY.md"))
        self.assertIn("检查表：顺序", failed)
        self.assertIn("只有「不符合计划」才有 ❌", failed)
        crammed = g.split("**检查表**")[0] + ("**检查表**\n信号 大盘过滤 卫星仓 单只上限 风险档位 冷却期 财报 你的券商持仓 美元可用现金\n"
                                           "**仓位与止损**：待查\n**机会本身**：额外依据：无；窗口内事件：无\n来源：x\n")
        self.assertIn("检查表：九行齐全（每项单独一行）", self.failed(self.run_check("G", crammed, "2026-12-09-CHWY.md")))
        ok_verdict = g.replace("计划未覆盖", "符合计划").replace("本次买入无对应规则仓位", "待查")
        failed = self.failed(self.run_check("G", ok_verdict, "2026-12-09-CHWY.md"))
        self.assertIn("符合计划时没有待确认项", failed)
        self.assertIn("符合计划的仓位写了股数和止损", failed)

    def test_c_needs_todays_numbered_falsifier_cited(self):
        c = ("数据时间：纽约 16:30 / 新加坡 05:30\n" + MEMO + "\n" + REVIEW
             + "\n".join(f"**{s}**：x" for s in ac.SECTIONS["C"]) + "\n来源：Scout\n")
        self.assertIn("falsifiers.md 有今天写的命题（带编号）", self.failed(self.run_check("C", c, "2026-12-09.md")))
        (self.j / "falsifiers.md").write_text("| F008 | 12-09 | 解释：x | 条件 | 12-10 | 开着 | |\n"
                                              "| F009 | 12-09 盘中 | 解释：y | 条件 | 12-09 | 开着 | |\n", encoding="utf-8")
        self.assertIn("笔记引用了今天新写的证伪编号", self.failed(self.run_check("C", c, "2026-12-09.md")))
        ok = c.replace("**明天验证什么**：x", "**明天验证什么**：F008 …")
        self.assertEqual(self.failed(self.run_check("C", ok, "2026-12-09.md")), [])
        (self.j / "falsifiers.md").write_text("| F009 | 12-09 盘中 | 解释：y | 条件 | 12-09 | 开着 | |\n", encoding="utf-8")
        self.assertIn("falsifiers.md 有今天写的命题（带编号）",
                      self.failed(self.run_check("C", ok.replace("F008", "F009"), "2026-12-09.md")))

    def test_b_no_change_line_needs_an_earlier_full_section(self):
        line = "数据时间：纽约 11:00 / 新加坡 00:00\n规则状态与上次（纽约 10:00）相同"
        self.assertTrue(self.failed(self.run_check("B", "## 11:00（纽约）盘中\n" + line, "2026-12-09-intraday.md")))
        note = "## 10:00（纽约）盘中\n完整快照\n\n## 11:00（纽约）盘中\n" + line
        self.assertEqual(self.failed(self.run_check("B", note, "2026-12-09-intraday.md")), [])


class MemoryCheckTests(Base):
    def test_note_without_memory_line_fails(self):
        note = E_NOTE.replace(MEMO + "\n", "")
        self.assertIn("记忆：引用回忆包", self.failed(self.run_check("E", note, "2026-12-09-intraday.md")))

    def test_every_open_id_needs_a_review_row_with_state_and_evidence(self):
        no_table = E_NOTE.replace(REVIEW, "H-NDAQ-1 F007\n")
        self.assertIn("记忆复核：表格列（编号 / 本次状态 / 新证据 / 对原判断的影响）",
                      self.failed(self.run_check("E", no_table, "2026-12-09-intraday.md")))
        missing = E_NOTE.replace("| F007 | 未到期 | 本次没有新证据：查了 EDGAR 12-08 起无新文件 | 保留至 12-12 |\n", "")
        self.assertIn("记忆复核：开着的编号逐条复核", self.failed(self.run_check("E", missing, "2026-12-09-intraday.md")))
        bad_state = E_NOTE.replace("| F007 | 未到期 |", "| F007 | 还行 |")
        self.assertIn("记忆复核：状态合法", self.failed(self.run_check("E", bad_state, "2026-12-09-intraday.md")))
        empty = E_NOTE.replace("本次没有新证据：查了 EDGAR 12-08 起无新文件", "—")
        self.assertIn("记忆复核：每条有新证据和影响", self.failed(self.run_check("E", empty, "2026-12-09-intraday.md")))

    def test_pack_without_open_ids_line_fails(self):
        self.pack("CHWY, NDAQ", "", header=False)
        self.assertIn("记忆：回忆包格式（keys / open_ids）", self.failed(self.run_check("E", E_NOTE, "2026-12-09-intraday.md")))

    def test_recall_must_cover_the_notes_stocks(self):
        self.pack("CHWY", "H-NDAQ-1, F007")
        self.assertIn("记忆：回忆包覆盖本笔记的对象", self.failed(self.run_check("E", E_NOTE, "2026-12-09-intraday.md")))
        self.assertEqual(ac.note_keys("F", Path("2026-12-09-ULTA.md"), ""), ["ULTA"])
        self.assertEqual(ac.note_keys("F", Path("2026-12-09-BRK-B.md"), ""), ["BRK-B"])
        self.assertEqual(ac.note_keys("F", Path("2026-12-09-theme-govit.md"), ""), ["theme-govit"])
        self.assertEqual(ac.note_keys("G", Path("2026-12-09-CHWY-check.md"), ""), ["CHWY"])
        self.assertEqual(ac.note_keys("C", Path("2026-12-09.md"), ""), ["market"])

    def test_stale_or_missing_pack_fails(self):
        note = E_NOTE.replace(PACK, "recall_2026-11-01_090000_all.md")
        failed = self.failed(self.run_check("E", note, "2026-12-09-intraday.md"))
        self.assertIn("记忆：回忆包存在", failed)
        self.assertIn("记忆：回忆包是这次生成的", failed)

    def test_watch_file_must_get_todays_timeline_line(self):
        self.pack("ULTA", "H-ULTA-1")
        self.watch("ULTA", day="2026-12-08")
        self.assertIn("档案：本次对象的观察档案已追加时间线", self.failed(self.run_check("F", F_NOTE, "2026-12-09-ULTA.md")))
        self.watch("ULTA")
        self.assertEqual(self.failed(self.run_check("F", F_NOTE, "2026-12-09-ULTA.md")), [])

    def test_new_deep_lead_needs_a_watch_file(self):
        note = E_NOTE.replace("偏正面：已定价｜保留", "份额提升未定价｜值得深评")
        self.assertIn("档案：值得深评 / 支持的标的已建档", self.failed(self.run_check("E", note, "2026-12-09-intraday.md")))

    def test_same_day_follow_up_cannot_borrow_the_first_section(self):
        self.pack("ULTA", "H-ULTA-1")
        self.watch("ULTA")
        note = F_NOTE + "\n## 11:00（纽约）追问\n仅此一句。\n"
        self.assertTrue(self.failed(self.run_check("F", note, "2026-12-09-ULTA.md")))
        no_heading = F_NOTE.replace("## 10:31（纽约）F 个股\n", "")
        self.assertIn("本次分析有自己的标题（## HH:MM（纽约）…）",
                      self.failed(self.run_check("F", no_heading, "2026-12-09-ULTA.md")))

    def test_horizon_needs_a_date_not_just_the_word(self):
        self.pack("ULTA", "H-ULTA-1")
        self.watch("ULTA")
        note = F_NOTE.replace("保留；观察至 2027-01-05。", "保留；观察期待定。")
        self.assertIn("观察期限写了日期或时长", self.failed(self.run_check("F", note, "2026-12-09-ULTA.md")))


class AnalystGateTests(Base):
    def setUp(self):
        super().setUp()
        self.pack("ULTA", "H-ULTA-1")
        self.watch("ULTA")
        self.note = self.j / "2026-12-09-ULTA.md"
        self.note.write_text(F_NOTE, encoding="utf-8")
        self.n = len(ac.run("F", self.note, None, None))
        self.line = f"skill 核对：F {self.note} {self.n}/{self.n} 通过"
        self.t = "数据时间：纽约 10:31 / 新加坡 23:31\n短版……\n"

    def hook(self, answer: str | None, transcript_answer: str | None = None) -> tuple[int, str, str]:
        t = self.j / "t.jsonl"
        rows = [{"type": "user", "message": {"content": [{"type": "text", "text": "分析 ULTA"}]}}]
        if transcript_answer is not None:
            rows.append({"type": "assistant", "message": {"content": [{"type": "text", "text": transcript_answer}]}})
        t.write_text("\n".join(json.dumps(r, ensure_ascii=False) for r in rows), encoding="utf-8")
        data = {"transcript_path": str(t), "session_id": "s" + self.tmp.name[-6:]}
        if answer is not None:
            data["last_assistant_message"] = answer
        err, out = io.StringIO(), io.StringIO()
        with mock.patch("sys.stderr", err), mock.patch("sys.stdout", out), \
                mock.patch.object(ac.tempfile, "gettempdir", return_value=self.tmp.name):
            code = ac.hook_main(json.dumps(data))
        return code, err.getvalue(), out.getvalue()

    def test_non_analyst_answer_passes(self):
        self.assertEqual(self.hook("已提交。")[0], 0)

    def test_passing_note_with_true_count_passes(self):
        self.assertEqual(self.hook(self.t + self.line)[0], 0)

    def test_answer_without_gate_line_is_blocked(self):
        code, err, _ = self.hook(self.t)
        self.assertEqual(code, 2)
        self.assertIn("skill 核对", err)

    def test_last_assistant_message_is_used_not_the_transcript(self):
        self.assertEqual(self.hook(self.t, transcript_answer="已提交。")[0], 2)

    def test_wrong_count_is_blocked(self):
        self.assertIsNotNone(ac.gate(self.t + self.line.replace(f"{self.n}/{self.n}", "999/999")))

    def test_every_gate_line_is_checked(self):
        second = f"skill 核对：F {self.j}/2026-12-09-DE.md 1/1 通过"
        self.assertIn("笔记不存在", ac.gate(self.t + self.line + "\n" + second))

    def test_text_after_gate_line_is_blocked(self):
        self.assertIsNotNone(ac.gate(self.t + self.line + "\n另附新的判断。"))

    def test_failures_must_be_named_one_by_one(self):
        self.note.write_text(F_NOTE.replace("**最大反方证据**：客流放缓。\n", ""), encoding="utf-8")
        items = ac.run("F", self.note, None, None)
        line = f"skill 核对：F {self.note} {sum(i.ok for i in items)}/{len(items)} 通过"
        self.assertIsNotNone(ac.gate(self.t + line + "\n未做（无关事项：原因）"))
        self.assertIsNone(ac.gate(self.t + line + "\n未做（段落「最大反方证据」：今天没有找到可核实的反方材料）"))

    def test_sources_cannot_be_excused(self):
        self.note.write_text(F_NOTE.replace("来源：EDGAR\n", ""), encoding="utf-8")
        items = ac.run("F", self.note, None, None)
        line = f"skill 核对：F {self.note} {sum(i.ok for i in items)}/{len(items)} 通过"
        self.assertIsNotNone(ac.gate(self.t + line + "\n未做（来源：没时间）"))

    def test_cap_lets_the_answer_out_with_a_visible_warning(self):
        codes = [self.hook(self.t)[0] for _ in range(ac.MAX_BLOCKS)]
        self.assertEqual(codes, [2] * ac.MAX_BLOCKS)
        code, _, out = self.hook(self.t)
        self.assertEqual(code, 0)
        self.assertIn("没有通过核对", json.loads(out)["systemMessage"])

    def test_broken_input_never_blocks_but_says_so(self):
        out = io.StringIO()
        with mock.patch("sys.stdout", out):
            self.assertEqual(ac.hook_main("not json"), 0)
        self.assertIn("未经核对", out.getvalue())


if __name__ == "__main__":
    unittest.main()

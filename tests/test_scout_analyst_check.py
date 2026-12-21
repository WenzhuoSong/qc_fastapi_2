import contextlib
import hashlib
import io
import io
import json
from datetime import datetime
import tempfile
import unittest
from pathlib import Path
from unittest import mock

from scout.jobs import analyst_check as ac
from scout.jobs import analyst_recall as ar
from scout.jobs import analyst_record as rec

DAY = "2026-12-09"
RUN = "20261209-103000-abcd"
PACK = "recall_2026-12-09_103000-abcd_all.md"
MEMO = f"记忆：journal/data/{PACK}；run_id：{RUN}；CHWY 第一次记录，NDAQ 12-08 已分析，状态没变"
REVIEW = """**记忆复核**
| 编号 | 本次状态 | 新证据 | 对原判断的影响 |
|---|---|---|---|
| H-NDAQ-1 | 进展 | 收 116.16，高于买入区 1.6%（Scout 12-08） | 假设不变，等回到买入区 |
| F007 | 未到期 | 本次没有新证据：查了 EDGAR 12-08 起无新文件 | 保留至 12-12 |
"""

PRO = """**专业复核**
- 估值三角 ✅ 历史区间、同行、情景都看了
- 期限一致 ✅ 事件期限，证据也是事件期限
- 时点证据 ✅ 引用了估值包第 5 部分
- 最强反方 ✅ 写在最大反方证据
- 口径一致 ⚠️ 一致预期是调整后口径，已说明
"""


def vpack(t: str) -> str:
    return f"journal/data/valuation_{t}_test.md"


E_NOTE = f"""# 盘中 2026-12-09

## 10:31（纽约）问题：机会

数据时间：纽约 10:31 / 新加坡 23:31（Scout 数据 12-08 收盘）

{MEMO}

{REVIEW}
**范围**
- Scout：信号看板、财报反应筛选。
- 外部：EDGAR 8-K ｜ 12-08 16:52 至 12-09 09:17 ｜ 新线索 1 条
- 外部：implied_screen 前 30 名 ｜ 12-09 ｜ 新线索 1 条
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
估值：P/E 分位 40%（{vpack("CHWY")}）。
时点：两日 +26%（4σ）。
入场条件：已在 200 日均线上方，满足。

{PRO}
来源：https://www.sec.gov/
"""

F_NOTE = f"""# ULTA

## 10:31（纽约）F 个股

数据时间：纽约 10:31 / 新加坡 23:31
记忆：journal/data/{PACK}；run_id：{RUN}；第 3 个收盘在 644 下方，相对 XRT −4.0%（阈值 −10%）

**记忆复核**
| 编号 | 本次状态 | 新证据 | 对原判断的影响 |
|---|---|---|---|
| H-ULTA-1 | 进展 | 12-14 收 631.53，相对 XRT −4.0% | 未到 −10% 阈值，假设保留 |

**判断与观察期限**：保留；期限类型：事件；观察至 2027-01-05。
**关键驱动**：商业模式：零售。盈利质量：OCF/NI 1.2。价格隐含：+4%/年。
**估值与市场预期**：价格隐含预期 +4%；历史区间分位 60%；同行中位 18 倍；情景 500–750（{vpack("ULTA")}）。
**最大反方证据**：客流放缓。
**什么会改变判断**：2027-03 财报同店 < 3%。
{PRO}
来源：EDGAR
"""

SHADOW = "date,judged_at,ticker,origin,depth,verdict\n2026-12-08,,CHWY,EDGAR,初筛,线索\n"
FULL_B = """## 10:00（纽约）B 盘中
数据时间：纽约 10:00 / 新加坡 23:00
**自上次以来的变化**：无
**规则与订单状态**：ULTA 止损 529.95，距离 16%；无挂单。
**下一个关注点**：收盘。
"""
WATCH = "# {k}（X）\n\n## 现状\n- x\n\n## 开着的假设\n**假设 H-{k}-1**：x\n\n## 事件时间线（只追加）\n- {d} 复核\n\n## 已关闭\n（无）\n"


def register(run: str, keys=("ULTA", "COO", "DE", "DOCU"), mode: str = "live") -> None:
    with rec.locked():
        rec.log_event(run, "recall", keys=list(keys), mode=mode, path="", header={})


class Base(unittest.TestCase):
    CLOCK = "2026-12-09T23:30:00+08:00"

    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.j = Path(self.tmp.name)
        (self.j / "data").mkdir()
        (self.j / "watch").mkdir()
        (self.j / "shadow.csv").write_text(SHADOW, encoding="utf-8")
        (self.j / "falsifiers.md").write_text("| 编号 | 写于 | 解释 | 条件 | 期限 | 状态 | 结果 |\n|---|---|---|---|---|---|---|\n"
                                              "| F007 | 12-08 | 解释：x | y | 12-12 | 开着 | |\n", encoding="utf-8")
        self.ps = [mock.patch.object(ac, "JOURNAL", self.j), mock.patch.object(rec, "JOURNAL", self.j),
                   mock.patch.object(rec, "now", return_value=datetime.fromisoformat(self.CLOCK))]
        if not getattr(self, "CITATIONS", False):      # the citation layer has its own tests (CitationTests)
            self.ps.append(mock.patch.object(ac, "citation_items", return_value=[]))
        for p in self.ps:
            p.start()
        for r in ("20261209-090000-0000", "20261209-110000-ffff"):
            register(r)
        self.pack({"CHWY": "", "NDAQ": "H-NDAQ-1 F007", "ULTA": "", "market": "F007"})
        rec.shadow_add(RUN, {"ticker": "CHWY", "depth": "深评", "verdict": "保留"})
        rec.shadow_add(RUN, {"ticker": "NDAQ", "depth": "初筛", "verdict": "线索"})
        for t in ("CHWY", "ULTA"):
            self.valuate(t)

    def valuate(self, t: str, run: str = RUN) -> Path:
        path = self.j / "data" / f"valuation_{t}_test.md"
        body = f"# 估值与时点包 {t}\n"
        path.write_text(body, encoding="utf-8")
        rec.log_event(run, "valuation", ticker=t, path=f"journal/data/{path.name}", peers=["A", "B"],
                      sha256=hashlib.sha256(body.encode("utf-8")).hexdigest()[:16])
        return path

    def tearDown(self):
        for p in self.ps:
            p.stop()
        self.tmp.cleanup()

    def pack(self, by_key: dict, name: str = PACK, run: str = RUN, log: bool = True) -> Path:
        ids = list(dict.fromkeys(i for v in by_key.values() for i in v.split()))
        body = "## 正文\n" + " ".join(by_key) + "\n"
        head = (f"# 回忆包\nrun_id: {run}\nmode: live\nkeys: {', '.join(by_key)}\nopen_ids: {', '.join(ids) or '无'}\n"
                f"open_ids_by_key: {'; '.join(f'{k}={v or chr(26080)}' for k, v in by_key.items())}\n"
                f"generated_at: 2026-12-09T10:30:00\ncutoff: {DAY}\nsha256: {ac.pack_header('x').get('', '')}")
        text = head.rsplit("\nsha256:", 1)[0] + "\nsha256: PLACEHOLDER\n---\n" + body
        text = text.replace("PLACEHOLDER", ar.body_hash(text))
        path = self.j / "data" / name
        path.write_text(text, encoding="utf-8")
        if log:
            with rec.locked():
                rec.log_event(run, "recall", keys=list(by_key), path=f"journal/data/{name}", cutoff=DAY, mode="live",
                              sha256=ar.body_hash(text), open_ids=", ".join(ids) or "无", header=ar.header(text))
        return path

    def watch(self, key: str, day: str = DAY, run: str | None = RUN) -> None:
        path = self.j / "watch" / f"{key}.md"
        if not path.exists():
            path.write_text(WATCH.format(k=key, d="2026-12-01"), encoding="utf-8")
        if run:
            rec.timeline(run, key, "复核 → 对 H-%s-1：无关" % key, day)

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
        note = E_NOTE.replace("- 外部：implied_screen 前 30 名 ｜ 12-09 ｜ 新线索 1 条\n", "")
        self.assertIn("范围：价格隐含增速筛选作为一条路径", self.failed(self.run_check("E", note, "2026-12-09-intraday.md")))

    def test_deep_candidate_without_3a_fails(self):
        note = E_NOTE.replace("  - 商业模式：订阅。盈利质量：SBC。价格隐含：12.5%。\n", "")
        self.assertTrue(any("§3a" in f for f in self.failed(self.run_check("E", note, "2026-12-09-intraday.md"))))

    def test_missing_industry_angle_and_shadow_rows_of_another_run_fail(self):
        note = E_NOTE.replace("  - 产业：Petco。\n", "")
        rows = (self.j / "shadow.csv").read_text(encoding="utf-8").replace(RUN, "20261209-090000-0000")
        (self.j / "shadow.csv").write_text(rows, encoding="utf-8")
        failed = self.failed(self.run_check("E", note, "2026-12-09-intraday.md"))
        self.assertIn("CHWY：市场 / 新闻 / 产业 / 判断", failed)
        self.assertIn("CHWY：shadow.csv 有本次的记录", failed)

    def test_only_last_run_section_is_checked(self):
        note = E_NOTE + "\n## 11:00（纽约）问题：别的\n\n数据时间：纽约 11:00 / 新加坡 00:00\n"
        self.assertIn("段落「范围」", self.failed(self.run_check("E", note, "2026-12-09-intraday.md")))

    def test_empty_table_does_not_pass_first_check(self):
        note = E_NOTE.split("**候选表**")[0] + "**最值得先查的一项**\n先查：无\n"
        self.assertTrue(any(f.startswith("先查：排第一的") for f in self.failed(
            self.run_check("E", note, "2026-12-09-intraday.md"))))

    def test_theme_row_key_and_member_shadow_rows(self):
        bad = E_NOTE.replace("| CHWY 25.92 |", "| 政府 IT 服务：SAIC、BAH |")
        self.assertIn("候选表：标的以代码或 theme- 开头", self.failed(self.run_check("E", bad, "2026-12-09-intraday.md")))
        self.assertEqual(ac.ticker_of("theme-govit（政府 IT 服务：SAIC、BAH）"), "theme-govit")
        self.assertEqual(ac.ticker_of("政府 IT 服务"), "")
        theme = E_NOTE.replace("| CHWY 25.92 |", "| theme-govit（SAIC、BAH） |").replace("- CHWY\n", "- theme-govit\n") \
            .replace("先查 CHWY", "先查 theme-govit")
        self.pack({"theme-govit": "", "NDAQ": "H-NDAQ-1 F007"})
        self.assertIn("theme-govit：shadow.csv 有本次的记录", self.failed(self.run_check("E", theme, "2026-12-09-intraday.md")))
        for t in ("SAIC", "BAH"):                         # one row per member, same theme key: no extra theme row
            rec.shadow_add(RUN, {"ticker": t, "theme_key": "theme-govit", "depth": "初筛", "verdict": "保留"})
        self.assertNotIn("theme-govit：shadow.csv 有本次的记录",
                         self.failed(self.run_check("E", theme, "2026-12-09-intraday.md")))

    def test_negated_label_is_not_support(self):
        self.assertEqual(ac.verdict_label("现有证据不支持原判断｜保留"), "保留")
        self.assertEqual(ac.verdict_label("份额提升未定价｜值得深评"), "值得深评")
        note = E_NOTE.replace("偏正面：已定价｜保留", "现有证据不支持原判断｜保留")
        self.assertNotIn("档案：值得深评 / 支持的标的已建档", self.failed(self.run_check("E", note, "2026-12-09-intraday.md")))

    def g(self, verdict: str, size: str, cash: str = "❔待确认") -> str:
        return ("## 10:00（纽约）G 计划核对\n数据时间：纽约 10:00 / 新加坡 23:00\n" + MEMO + "\n" +
                f"**判定**：{verdict}\n**检查表**\n"
                "- 信号 ✅\n- 大盘过滤 ✅\n- 卫星仓 ✅\n- 单只上限 ✅\n- 风险档位 ✅\n- 冷却期 ✅\n- 财报 ✅\n"
                f"- 你的券商持仓 ✅\n- 美元可用现金 {cash}\n**仓位与止损**：{size}\n"
                "**机会本身**：保留 — 理由；额外依据：无；窗口内事件：无\n"
                f"估值：P/E 分位 40%（{vpack('CHWY')}）\n时点：两日 +26%\n" + PRO + "来源：Scout\n")

    def test_g_order_cross_mark_and_lines(self):
        self.watch("CHWY")
        g = self.g("计划未覆盖", "本次买入无对应规则仓位")
        self.assertEqual(self.failed(self.run_check("G", g, "2026-12-09-CHWY.md")), [])
        bad = g.replace("- 冷却期 ✅\n", "").replace("- 财报 ✅\n", "- 财报 ✅\n- 冷却期 ✅\n").replace("- 大盘过滤 ✅", "- 大盘过滤 ❌")
        failed = self.failed(self.run_check("G", bad, "2026-12-09-CHWY.md"))
        self.assertIn("检查表：顺序", failed)
        self.assertIn("只有「不符合计划」才有 ❌", failed)
        crammed = g.split("**检查表**")[0] + ("**检查表**\n信号 大盘过滤 卫星仓 单只上限 风险档位 冷却期 财报 你的券商持仓 美元可用现金\n"
                                           "**仓位与止损**：待查\n**机会本身**：额外依据：无；窗口内事件：无\n来源：x\n")
        self.assertIn("检查表：九行齐全（每项单独一行）", self.failed(self.run_check("G", crammed, "2026-12-09-CHWY.md")))

    def test_g_plan_fit_with_cash_pending_and_a_real_stop_price(self):
        self.watch("CHWY")
        ok = self.g("符合计划", "计划仓位上限 5 股（单只上限决定），止损 $23.10；实际可下单股数：待确认（需美元可用现金 ≥ $130）")
        self.assertEqual(self.failed(self.run_check("G", ok, "2026-12-09-CHWY.md")), [])
        no_stop = self.g("符合计划", "计划仓位上限 5 股。")
        self.assertIn("符合计划的止损写了价格", self.failed(self.run_check("G", no_stop, "2026-12-09-CHWY.md")))
        pending = ok.replace("- 冷却期 ✅", "- 冷却期 ❔待确认")
        self.assertIn("符合计划时计划参数没有待确认项", self.failed(self.run_check("G", pending, "2026-12-09-CHWY.md")))

    def test_c_needs_this_runs_falsifiers_all_cited(self):
        c = ("数据时间：纽约 16:30 / 新加坡 05:30\n" + MEMO + "\n" + REVIEW
             + "\n".join(f"**{s}**：x" for s in ac.SECTIONS["C"]) + "\n来源：Scout\n")
        self.assertIn("本次写了证伪命题（analyst_record falsifier add）", self.failed(self.run_check("C", c, "2026-12-09.md")))
        a = rec.falsifier_add(RUN, "12-09", "解释", "x", "条件", "12-10")
        b = rec.falsifier_add(RUN, "12-09", "预期", "y", direction="跑输", threshold="5 个百分点", benchmark="SPY",
                              deadline="2026-12-31")
        rec.falsifier_add("20261209-090000-0000", "12-09 盘中", "解释", "z", "条件", "12-09")   # another run
        half = c.replace("**明天验证什么**：x", f"**明天验证什么**：{a} …")
        self.assertIn("「明天验证什么」引用了本次写的每个证伪编号", self.failed(self.run_check("C", half, "2026-12-09.md")))
        ok = c.replace("**明天验证什么**：x", f"**明天验证什么**：{a}、{b} …")
        self.assertEqual(self.failed(self.run_check("C", ok, "2026-12-09.md")), [])

    def test_b_no_change_needs_an_earlier_full_b_snapshot(self):
        line = "## 11:00（纽约）B 盘中\n数据时间：纽约 11:00 / 新加坡 00:00\n规则状态与上次（纽约 10:00）相同"
        self.assertTrue(self.failed(self.run_check("B", line, "2026-12-09-intraday.md")))
        empty_d = "## 10:00（纽约）D 其他问题\n\n" + line
        self.assertTrue(self.failed(self.run_check("B", empty_d, "2026-12-09-intraday.md")))
        self.assertEqual(self.failed(self.run_check("B", FULL_B + "\n" + line, "2026-12-09-intraday.md")), [])
        pending = FULL_B.replace("无挂单。", "挂单状态待确认。")
        self.assertTrue(self.failed(self.run_check("B", pending + "\n" + line, "2026-12-09-intraday.md")))


class EntryConditionTests(Base):
    def test_e_lead_needs_an_entry_condition(self):
        note = E_NOTE.replace("入场条件：已在 200 日均线上方，满足。\n", "")
        self.assertIn("估值与时点两行", self.failed(self.run_check("E", note, "2026-12-09-intraday.md")))


class NonEventAngleTests(Base):
    def test_e_needs_a_top_down_valuation_or_industry_path(self):
        name = "范围：非事件角度（估值 / 行业）作为发现路径，写明看了前几名"
        self.assertNotIn(name, self.failed(self.run_check("E", E_NOTE, "2026-12-09-intraday.md")))
        only_check = E_NOTE.replace("implied_screen 前 30 名", "implied_screen（只核对事件股）")
        self.assertIn(name, self.failed(self.run_check("E", only_check, "2026-12-09-intraday.md")))


class QualityCheckTests(Base):
    def test_valuation_pack_must_come_from_this_run_cited_and_unaltered(self):
        self.watch("ULTA")
        self.assertEqual(self.failed(self.run_check("F", F_NOTE, "2026-12-09-ULTA.md")), [])
        name = "估值：ULTA 的估值包由本次 run 生成并被引用"
        uncited = F_NOTE.replace(f"（{vpack('ULTA')}）", "")
        self.assertIn(name, self.failed(self.run_check("F", uncited, "2026-12-09-ULTA.md")))
        (self.j / "data" / "valuation_ULTA_test.md").write_text("# 手改过\n", encoding="utf-8")
        self.assertIn(name, self.failed(self.run_check("F", F_NOTE, "2026-12-09-ULTA.md")))
        other = self.valuate("DE", run="20261209-090000-0000")             # another run's pack does not count
        note = F_NOTE.replace("# ULTA", "# DE").replace(vpack("ULTA"), f"journal/data/{other.name}")
        self.watch("DE")
        self.assertIn("估值：DE 的估值包由本次 run 生成并被引用",
                      self.failed(self.run_check("F", note, "2026-12-09-DE.md")))

    def test_f_needs_three_angles_horizon_type_and_the_review(self):
        self.watch("ULTA")
        for cut, item in (("同行中位 18 倍；", "估值三角：历史区间、同行、情景"),
                          ("期限类型：事件；", "期限类型（长期 / 事件）"),
                          ("- 最强反方 ✅ 写在最大反方证据\n", "专业复核：五项逐条标记")):
            self.assertIn(item, self.failed(self.run_check("F", F_NOTE.replace(cut, ""), "2026-12-09-ULTA.md")))
        unmarked = F_NOTE.replace("- 口径一致 ⚠️", "- 口径一致")
        self.assertIn("专业复核：五项逐条标记", self.failed(self.run_check("F", unmarked, "2026-12-09-ULTA.md")))

    def test_g_and_e_need_valuation_and_timing_lines(self):
        self.watch("CHWY")
        g = AnalystCheckTests.g(self, "计划未覆盖", "本次买入无对应规则仓位")
        self.assertEqual(self.failed(self.run_check("G", g, "2026-12-09-CHWY.md")), [])
        self.assertIn("估值与时点两行", self.failed(self.run_check("G", g.replace("时点：两日 +26%\n", ""),
                                                             "2026-12-09-CHWY.md")))
        self.assertIn("估值与时点两行", self.failed(self.run_check("E", E_NOTE.replace("时点：两日 +26%（4σ）。\n", ""),
                                                             "2026-12-09-intraday.md")))
        none = E_NOTE.split("**候选表**")[0] + "**候选表**：无（查了 EDGAR）\n**逐个分析**：无\n**最值得先查的一项**：无\n来源：x\n"
        self.assertNotIn("估值与时点两行", self.failed(self.run_check("E", none, "2026-12-09-intraday.md")))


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
        self.assertIn("记忆复核：状态合法（按证伪项类型）", self.failed(self.run_check("E", bad_state, "2026-12-09-intraday.md")))
        upheld = E_NOTE.replace("| F007 | 未到期 |", "| F007 | 成立 |")          # F007 is an explanation
        self.assertIn("记忆复核：状态合法（按证伪项类型）", self.failed(self.run_check("E", upheld, "2026-12-09-intraday.md")))
        empty = E_NOTE.replace("本次没有新证据：查了 EDGAR 12-08 起无新文件", "—")
        self.assertIn("记忆复核：每条有新证据和影响", self.failed(self.run_check("E", empty, "2026-12-09-intraday.md")))

    def test_altered_pack_fails(self):
        path = self.j / "data" / PACK
        path.write_text(path.read_text(encoding="utf-8") + "改过\n", encoding="utf-8")
        self.assertIn("记忆：回忆包未被改动且有记录", self.failed(self.run_check("E", E_NOTE, "2026-12-09-intraday.md")))
        self.pack({"CHWY": "", "NDAQ": "H-NDAQ-1 F007", "ULTA": "", "market": "F007"})
        text = path.read_text(encoding="utf-8").replace("open_ids: H-NDAQ-1, F007", "open_ids: 无") \
            .replace("NDAQ=H-NDAQ-1 F007", "NDAQ=无")
        path.write_text(text, encoding="utf-8")
        no_table = E_NOTE.replace(REVIEW, "")
        self.assertIn("记忆：回忆包未被改动且有记录", self.failed(self.run_check("E", no_table, "2026-12-09-intraday.md")))

    def test_pack_not_logged_or_without_run_id_in_note_fails(self):
        self.pack({"CHWY": "", "NDAQ": ""}, name="recall_2026-12-09_110000-ffff_x.md", run="20261209-110000-ffff", log=False)
        note = E_NOTE.replace(PACK, "recall_2026-12-09_110000-ffff_x.md").replace(RUN, "20261209-110000-ffff")
        self.assertIn("记忆：回忆包未被改动且有记录", self.failed(self.run_check("E", note, "2026-12-09-intraday.md")))
        self.assertIn("记忆：笔记写了本次 run_id",
                      self.failed(self.run_check("E", E_NOTE.replace(f"run_id：{RUN}；", ""), "2026-12-09-intraday.md")))

    def test_recall_must_cover_the_notes_stocks(self):
        self.pack({"CHWY": "H-NDAQ-1 F007"})
        self.assertIn("记忆：回忆包覆盖本笔记的对象", self.failed(self.run_check("E", E_NOTE, "2026-12-09-intraday.md")))
        self.assertEqual(ac.note_keys("F", Path("2026-12-09-ULTA.md"), ""), ["ULTA"])
        self.assertEqual(ac.note_keys("F", Path("2026-12-09-BRK-B.md"), ""), ["BRK-B"])
        self.assertEqual(ac.note_keys("F", Path("2026-12-09-theme-govit.md"), ""), ["theme-govit"])
        self.assertEqual(ac.note_keys("G", Path("2026-12-09-CHWY-check.md"), ""), ["CHWY"])
        self.assertEqual(ac.note_keys("C", Path("2026-12-09.md"), ""), ["market"])

    def test_stale_or_missing_pack_fails(self):
        note = E_NOTE.replace(PACK, "recall_2026-11-01_090000-0000_all.md")
        failed = self.failed(self.run_check("E", note, "2026-12-09-intraday.md"))
        self.assertIn("记忆：回忆包存在", failed)
        self.assertIn("记忆：回忆包是这次生成的", failed)

    def test_watch_timeline_must_come_from_this_run(self):
        self.watch("ULTA", run="20261209-090000-0000")         # updated earlier today by another run
        self.assertIn("档案：本次对象的观察档案由本次追加了时间线", self.failed(self.run_check("F", F_NOTE, "2026-12-09-ULTA.md")))
        rec.timeline(RUN, "ULTA", "第二次 → 对 H-ULTA-1：无关", DAY)
        self.assertEqual(self.failed(self.run_check("F", F_NOTE, "2026-12-09-ULTA.md")), [])

    def test_batch_pack_reviews_only_the_notes_own_ids(self):
        self.pack({"ULTA": "H-ULTA-1", "DE": "H-DE-1"})
        self.watch("ULTA")
        self.assertEqual(self.failed(self.run_check("F", F_NOTE, "2026-12-09-ULTA.md")), [])

    def test_a_pack_cannot_serve_two_sections(self):
        self.watch("ULTA")
        first = self.j / "2026-12-09-ULTA.md"
        first.write_text(F_NOTE, encoding="utf-8")
        second = F_NOTE + F_NOTE.split("# ULTA\n", 1)[1].replace("10:31", "14:00")
        self.assertIn("记忆：回忆包只属于这一次分析", self.failed(self.run_check("F", second, "2026-12-09-ULTA.md")))

    def test_new_deep_lead_needs_a_watch_file(self):
        note = E_NOTE.replace("偏正面：已定价｜保留", "份额提升未定价｜值得深评")
        self.assertIn("档案：值得深评 / 支持的标的已建档", self.failed(self.run_check("E", note, "2026-12-09-intraday.md")))

    def test_same_day_follow_up_cannot_borrow_the_first_section(self):
        self.watch("ULTA")
        note = F_NOTE + "\n## 11:00（纽约）追问\n仅此一句。\n"
        self.assertTrue(self.failed(self.run_check("F", note, "2026-12-09-ULTA.md")))
        no_heading = F_NOTE.replace("## 10:31（纽约）F 个股\n", "")
        self.assertIn("本次分析有自己的标题（## HH:MM（纽约）…）",
                      self.failed(self.run_check("F", no_heading, "2026-12-09-ULTA.md")))

    def test_horizon_needs_a_date_not_just_the_word(self):
        self.watch("ULTA")
        note = F_NOTE.replace("观察至 2027-01-05。", "观察期待定。")
        self.assertIn("观察期限写了日期或时长", self.failed(self.run_check("F", note, "2026-12-09-ULTA.md")))


class WatchUpdateTests(Base):
    INDEX = ("| 文件 | 名称 | 方向 | 状态 | 发现来源 | 计划状态 | 下次检查 |\n|---|---|---|---|---|---|---|\n"
             "| [ULTA](ULTA.md) | ULTA | 看多 | 持仓 | x | y | 2026-12-20 |\n"
             "| [COO](COO.md) | COO | 看多 | 活跃 | x | y | 2026-12-10（新加坡） |\n"
             "| [DOCU](DOCU.md) | DOCU | 看多 | 休眠 | x | y | 2026-12-09 |\n"
             "| [govit](govit.md) | 主题 | 看多 | 观察 | x | y | 每个交易日 |\n"
             "| [XBI](XBI.md) | XBI | 看多 | 观察 | x | y | 2027-01-09 |\n")

    CLOCK = "2026-12-10T07:40:00+08:00"                       # Singapore 12-10 07:40 = New York 12-09 18:40

    def setUp(self):
        super().setUp()
        self.idx = self.j / "watch" / "INDEX.md"
        self.idx.write_text(self.INDEX, encoding="utf-8")

    def start(self, run: str, keys) -> str:
        self.pack({k: "" for k in keys}, name=f"recall_2026-12-09_{run[9:15]}-{run[-4:]}_w.md", run=run)
        return run

    def test_due_list_is_frozen_and_checked(self):
        review = "2026-12-10"
        self.assertEqual(rec.due_keys(review), ["ULTA", "COO", "DOCU", "govit"])     # SG review date, 休眠 due
        short = self.start("20261209-200000-1111", ["ULTA", "COO"])
        with self.assertRaises(SystemExit):                     # recall missed DOCU and govit
            rec.index_plan(short, DAY, review)
        run = self.start("20261209-200500-2222", ["ULTA", "COO", "DOCU", "govit"])
        with self.assertRaises(SystemExit):                     # not the latest closed session
            rec.index_plan(run, "2026-12-08", review)
        rec.index_plan(run, DAY, review)
        with self.assertRaises(SystemExit):                     # one list per run
            rec.index_plan(run, DAY, review)
        for k in ("ULTA", "COO", "DOCU"):
            self.watch(k, run=run)
        self.watch("govit", day="2026-12-08", run=run)          # the wrong session does not count
        rec.index_set(run, "govit", next="2027-01-01")          # moving the date does not drop the duty
        self.assertIn("名单上的每个文件都有本次时间线（日期 = 冻结的交易日）", self.failed(ac.run("W", self.idx, None, review)))
        with self.assertRaises(SystemExit):                     # no stamp before the check passes
            rec.index_stamp(run)
        rec.timeline(run, "govit", "复核：查了 8-K 和价格，没有变化", DAY)
        self.assertEqual(self.failed(ac.run("W", self.idx, None, review)), [])
        n = len(ac.run("W", self.idx, None, review))
        answer = f"数据时间：纽约 18:40 / 新加坡 07:40\nskill 核对：W {self.idx} --run {run} {n}/{n} 通过"
        with mock.patch.object(ac, "datetime_today", return_value=review):
            self.assertIn("完成印记", ac.gate(answer))          # the stamp is part of finishing
            with self.assertRaises(SystemExit):                 # the stamp text cannot name another session
                rec.index_stamp(run, "（数据 2026-12-10 收盘）")
            rec.index_stamp(run)
            self.assertIn("（数据 2026-12-09 收盘）（run_id：", self.idx.read_text(encoding="utf-8"))
            self.assertIsNone(ac.gate(answer))
        (self.j / "data" / "recall_2026-12-09_200500-2222_w.md").unlink()
        self.assertIn("回忆包存在、未改动且覆盖名单", self.failed(ac.run("W", self.idx, None, review)))

    def test_retry_inherits_the_sessions_list_and_lines_outside_the_timeline_do_not_count(self):
        review = "2026-12-10"
        first = self.start("20261209-200000-aaaa", ["ULTA", "COO", "DOCU", "govit"])
        rec.index_plan(first, DAY, review)
        rec.index_set(first, "COO", next="2027-01-02")         # COO no longer due in the INDEX
        for k in ("ULTA", "DOCU", "govit"):
            self.watch(k, run=first)
        self.assertEqual(rec.due_keys(review), ["ULTA", "DOCU", "govit"])
        retry = self.start("20261209-201000-bbbb", ["ULTA", "DOCU", "govit"])
        with self.assertRaises(SystemExit):                     # the session still owes COO
            rec.index_plan(retry, DAY, review)
        retry = self.start("20261209-201500-cccc", ["ULTA", "COO", "DOCU", "govit"])
        self.assertIn("COO", rec.index_plan(retry, DAY, review))
        path = self.j / "watch" / "COO.md"
        path.write_text(WATCH.format(k="COO", d="2026-12-01"), encoding="utf-8")
        rec.timeline(retry, "COO", "复核：没有变化", DAY)
        text = path.read_text(encoding="utf-8")
        line = f"- {DAY} 复核：没有变化"
        path.write_text(text.replace(line + "\n", "").replace("## 现状\n", "## 现状\n" + line + "\n"), encoding="utf-8")
        self.assertIn("名单上的每个文件都有本次时间线（日期 = 冻结的交易日）",
                      self.failed(ac.run("W", self.idx, None, review, retry)))
        path.write_text(text, encoding="utf-8")
        self.assertEqual(self.failed(ac.run("W", self.idx, None, review, retry)), [])   # earlier run's lines count
        rec.index_stamp(retry)
        with self.assertRaises(SystemExit):                     # the session is complete
            rec.index_plan(self.start("20261209-202000-dddd", ["ULTA", "COO", "DOCU", "govit"]), DAY, review)

    def test_a_session_is_completed_once_and_never_by_an_older_or_smaller_list(self):
        review = "2026-12-10"
        a = self.start("20261209-200000-aaaa", ["ULTA", "COO", "DOCU", "govit"])
        b = self.start("20261209-200500-bbbb", ["ULTA", "COO", "DOCU", "govit"])
        rec.index_plan(a, DAY, review)
        rec.index_plan(b, DAY, review)
        for k in ("ULTA", "COO", "DOCU", "govit"):
            self.watch(k, run=a)
        rec.index_stamp(a)
        rec.index_stamp(a)                                      # same run again: no-op
        before = self.idx.read_bytes()
        with self.assertRaises(SystemExit):                     # the session is done; b is superseded
            rec.index_stamp(b)
        self.assertEqual(self.idx.read_bytes(), before)
        with mock.patch.object(rec, "now", return_value=datetime.fromisoformat("2026-12-11T07:40:00+08:00")):
            c = self.start("20261210-200000-cccc", ["ULTA", "COO", "DOCU", "govit"])
            rec.index_plan(c, "2026-12-10", "2026-12-11")
            for k in ("ULTA", "COO", "DOCU", "govit"):
                self.watch(k, day="2026-12-10", run=c)
            rec.index_stamp(c)
        old = self.start("20261209-201000-dddd", ["ULTA"])
        rec.log_event(old, "watch.plan", keys=["ULTA"], session="2026-12-08", review="2026-12-09", inherited=[])
        with self.assertRaises(SystemExit):                     # an older session never overwrites a newer stamp
            rec.index_stamp(old)

    def test_superseded_and_stamped_runs_write_nothing_and_a_failed_log_changes_nothing(self):
        review = "2026-12-10"
        a = self.start("20261209-200000-aaaa", ["ULTA", "COO", "DOCU", "govit"])
        b = self.start("20261209-200500-bbbb", ["ULTA", "COO", "DOCU", "govit"])
        rec.index_plan(a, DAY, review)
        rec.index_plan(b, DAY, review)
        for k in ("ULTA", "COO", "DOCU", "govit"):
            self.watch(k, run=a)
        save = rec.log_event

        def crash(run, op, **kw):
            if op == "index.stamp":
                raise OSError("disk")
            return save(run, op, **kw)
        before = self.idx.read_bytes()
        with mock.patch.object(rec, "log_event", side_effect=crash), self.assertRaises(OSError):
            rec.index_stamp(a)
        self.assertEqual(self.idx.read_bytes(), before)          # log failed first: INDEX untouched
        with mock.patch.object(rec, "write_atomic", side_effect=OSError("disk")), self.assertRaises(OSError):
            rec.index_stamp(a)                                   # logged, INDEX write failed
        self.assertNotIn(a, self.idx.read_text(encoding="utf-8"))
        rec.index_stamp(a)                                       # retry repairs the INDEX from the log
        self.assertIn(a, self.idx.read_text(encoding="utf-8"))
        for run in (a, b):
            with self.assertRaises(SystemExit):
                rec.index_set(run, "COO", next="2028-01-01")
            with self.assertRaises(SystemExit):
                rec.timeline(run, "COO", "过期任务写入", DAY)

    def test_answer_without_a_run_checks_and_closes_nothing(self):
        a = self.start("20261209-200000-aaaa", ["ULTA", "COO", "DOCU", "govit"])
        rec.index_plan(a, DAY, "2026-12-10")
        demo = "开发报告\n```\nskill 核对：W journal/watch/INDEX.md 5/5 通过\n```"
        with mock.patch.object(ac, "datetime_today", return_value="2026-12-10"), \
                mock.patch.object(ac.tempfile, "gettempdir", return_value=self.tmp.name):
            with contextlib.redirect_stdout(io.StringIO()), contextlib.redirect_stderr(io.StringIO()):
                codes = [ac.hook_main(json.dumps({"session_id": "dev", "last_assistant_message": demo}))
                         for _ in range(4)]
        self.assertEqual(codes[:3], [2, 2, 2])
        self.assertFalse(any(e["op"] == "run.close" for e in rec.events()))
        named = f"排查 run {a} 的日志\nskill 核对：W journal/watch/INDEX.md 5/5 通过"   # an id in the body is not a binding
        with mock.patch.object(ac, "datetime_today", return_value="2026-12-10"), \
                mock.patch.object(ac.tempfile, "gettempdir", return_value=self.tmp.name), \
                contextlib.redirect_stdout(io.StringIO()), contextlib.redirect_stderr(io.StringIO()):
            codes = [ac.hook_main(json.dumps({"session_id": "dev2", "last_assistant_message": named}))
                     for _ in range(4)]
        self.assertEqual(codes[:3], [2, 2, 2])
        self.assertFalse(any(e["op"] == "run.close" for e in rec.events()))
        stats = [json.loads(x) for x in (self.j / "hook_stats.jsonl").read_text(encoding="utf-8").splitlines()]
        self.assertEqual([r["outcome"] for r in stats[-4:]], ["reject", "reject", "reject", "warn"])

    def test_an_old_runs_retry_never_moves_the_stamp_back_and_state_repairs_from_the_log(self):
        review = "2026-12-10"
        a = self.start("20261209-200000-aaaa", ["ULTA", "COO", "DOCU", "govit"])
        rec.index_plan(a, DAY, review)
        for k in ("ULTA", "COO", "DOCU", "govit"):
            self.watch(k, run=a)
        self.assertEqual(rec.stamp_state(DAY), "run")
        rec.index_stamp(a)
        self.assertEqual(rec.stamp_state(DAY), "skip")
        with mock.patch.object(rec, "now", return_value=datetime.fromisoformat("2026-12-11T07:40:00+08:00")):
            c = self.start("20261210-200000-cccc", ["ULTA", "COO", "DOCU", "govit"])
            rec.index_plan(c, "2026-12-10", "2026-12-11")
            for k in ("ULTA", "COO", "DOCU", "govit"):
                self.watch(k, day="2026-12-10", run=c)
            with mock.patch.object(rec, "write_atomic", side_effect=OSError("disk")), self.assertRaises(OSError):
                rec.index_stamp(c)                               # logged, INDEX write cut off
            self.assertFalse(rec.stamp_shown())
            self.assertEqual(rec.stamp_state("2026-12-10"), "repaired")
            self.assertIn(c, self.idx.read_text(encoding="utf-8"))
            self.assertEqual(rec.stamp_state("2026-12-10"), "skip")
        before = self.idx.read_bytes()
        rec.index_stamp(a)                                       # old run's retry: the later stamp stays
        self.assertEqual(self.idx.read_bytes(), before)
        self.idx.write_text(self.INDEX + "\n最近一次更新：手写（数据 2026-12-11 收盘）\n", encoding="utf-8")
        self.assertEqual(rec.stamp_state("2026-12-11"), "run")   # an INDEX stamp without a log entry is not done

    def test_hook_refuses_while_the_index_lacks_the_logged_stamp_and_counts_a_failed_close_as_error(self):
        review = "2026-12-10"
        a = self.start("20261209-200000-aaaa", ["ULTA", "COO", "DOCU", "govit"])
        rec.index_plan(a, DAY, review)
        for k in ("ULTA", "COO", "DOCU", "govit"):
            self.watch(k, run=a)
        with mock.patch.object(rec, "write_atomic", side_effect=OSError("disk")), self.assertRaises(OSError):
            rec.index_stamp(a)
        n = len(ac.run("W", self.idx, None, review, a))
        answer = f"数据时间：纽约 18:40 / 新加坡 07:40\nskill 核对：W {self.idx} --run {a} {n}/{n} 通过"
        save = rec.log_event

        def crash(run, op, **kw):
            if op == "run.close":
                raise OSError("disk")
            return save(run, op, **kw)
        with mock.patch.object(ac, "datetime_today", return_value=review), \
                mock.patch.object(ac.tempfile, "gettempdir", return_value=self.tmp.name), \
                contextlib.redirect_stdout(io.StringIO()), contextlib.redirect_stderr(io.StringIO()):
            self.assertIn("INDEX 上没有", ac.gate(answer))
            self.assertEqual(ac.hook_main(json.dumps({"session_id": "h", "last_assistant_message": answer})), 2)
            rec.index_stamp(a)                                   # same run: repaired from the log
            self.assertIsNone(ac.gate(answer))
            with mock.patch.object(rec, "log_event", side_effect=crash):
                self.assertEqual(ac.hook_main(json.dumps({"session_id": "h", "last_assistant_message": answer})), 0)
        self.assertFalse(any(e["op"] == "run.close" for e in rec.events()))
        stats = [json.loads(x) for x in (self.j / "hook_stats.jsonl").read_text(encoding="utf-8").splitlines()]
        self.assertEqual([(r["attempt"], r["outcome"]) for r in stats], [(1, "reject"), (2, "error")])

    def test_answer_closes_only_the_run_it_names(self):
        review = "2026-12-10"
        a = self.start("20261209-200000-aaaa", ["ULTA", "COO", "DOCU", "govit"])
        rec.index_plan(a, DAY, review)
        for k in ("ULTA", "COO", "DOCU", "govit"):
            self.watch(k, run=a)
        rec.index_stamp(a)
        other = "20261209-205000-eeee"                          # another open run (e.g. an F answer)
        register(other)
        n = len(ac.run("W", self.idx, None, review, a))
        with mock.patch.object(ac, "datetime_today", return_value=review), \
                mock.patch.object(ac.tempfile, "gettempdir", return_value=self.tmp.name):
            code = ac.hook_main(json.dumps({"session_id": "w", "last_assistant_message":
                                            f"数据时间：纽约 18:40 / 新加坡 07:40\nskill 核对：W {self.idx} --run {a} {n}/{n} 通过"}))
        self.assertEqual(code, 0)
        closed = {e["run_id"] for e in rec.events() if e["op"] == "run.close"}
        self.assertEqual(closed, {a})


class StopAndMemberTests(Base):
    def test_stop_price_field(self):
        self.assertEqual(ac.stop_price("系统止损价：$80.00")[0], 80.0)
        self.assertEqual(ac.stop_price("止损 80 美元。持有后适用 20% 移动止损")[0], 80.0)
        for bad in ("系统止损价：5 股", "系统止损价：$0", "系统止损价：待确认。此前止损价：$80",
                    "系统止损价：$80.00（待确认）", "止损距离 12.5%", "止损待确认，需现金 ≥ $500",
                    "系统止损价：$80；止损价：$75"):
            self.assertIsNone(ac.stop_price(bad)[0], bad)

    def test_thousands_old_stops_pending_and_share_field(self):
        from decimal import Decimal
        self.assertEqual(ac.stop_price("系统止损价：$1,250.00")[0], Decimal("1250.00"))
        for bad in ("系统止损价：$1,250.00；系统止损价：$1,950.00", "上次止损价：$80", "系统止损价：$80，待确认"):
            self.assertIsNone(ac.stop_price(bad)[0], bad)
        self.assertEqual(ac.stop_price("上次止损价：$75；系统止损价：$80")[0], Decimal("80"))
        self.assertEqual(ac.plan_shares("计划仓位上限：1,200 股")[0], 1200)
        self.assertIsNone(ac.plan_shares("计划仓位上限：待确认\n实际可下单股数：3 股")[0])
        self.assertEqual(ac.plan_shares("计划仓位上限：5 股（单只上限决定）\n实际可下单股数：3 股")[0], 5)
        self.assertEqual(ac.plan_shares("计划仓位上限：2 股\n实际可下单股数：待确认（需可用现金 ≥ $500）")[0], 2)
        for bad in ("计划仓位上限：2 股\n实际可下单股数：5 股（现金待确认）", "计划仓位上限：2 股\n实际可下单股数：5"):
            self.assertIsNone(ac.plan_shares(bad)[0], bad)
        for bad in ("原计划仓位上限：5 股\n计划仓位上限：待确认", "计划仓位上限：5 股\n计划仓位上限：2 股",
                    "计划仓位上限：2 股\n实际可下单股数：5 股", "计划仓位上限：5 股，待确认"):
            self.assertIsNone(ac.plan_shares(bad)[0], bad)

    def test_members_are_tickers_not_words(self):
        self.assertEqual(ac.member_list("政府 IT 服务：SAIC 披露源、BAH 同业及信号"), ["SAIC", "BAH"])
        self.assertEqual(ac.member_list("BRK-B、BAH"), ["BRK-B", "BAH"])


class AnalystGateTests(Base):
    def setUp(self):
        super().setUp()
        self.pack({"ULTA": "H-ULTA-1"})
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

    def test_gate_line_must_stand_alone_and_answer_needs_data_time(self):
        self.assertIsNotNone(ac.gate(self.t + self.line + "；另外 DE 也看了"))
        self.assertIn("格式不对", ac.gate(self.t + self.line + "\nskill 核对：F 坏了"))
        self.assertIn("数据时间", ac.gate(self.line))

    def test_every_stock_of_the_run_needs_its_own_line(self):
        self.pack({"ULTA": "H-ULTA-1", "DE": "H-DE-1"})
        self.assertIn("DE", ac.gate(self.t + self.line))

    def test_empty_reason_or_memory_failure_is_not_excused(self):
        self.note.write_text(F_NOTE.replace("**最大反方证据**：客流放缓。\n", ""), encoding="utf-8")
        items = ac.run("F", self.note, None, None)
        line = f"skill 核对：F {self.note} {sum(i.ok for i in items)}/{len(items)} 通过"
        self.assertIsNotNone(ac.gate(self.t + line + "\n未做（段落「最大反方证据」：）"))
        self.pack({"DE": "H-DE-1"})
        self.note.write_text(F_NOTE, encoding="utf-8")
        items = ac.run("F", self.note, None, None)
        line = f"skill 核对：F {self.note} {sum(i.ok for i in items)}/{len(items)} 通过"
        self.assertIsNotNone(ac.gate(self.t + line + "\n未做（记忆：回忆包覆盖本笔记的对象：来不及）"))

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


class TwoTierTests(unittest.TestCase):
    def test_research_checks_warn_and_execution_checks_block(self):
        from scout.jobs import analyst_check as ac

        for name in ("估值三角：历史区间、同行、情景", "专业复核：五项逐条标记", "估值与时点两行", "ACN：研究判断有正式标签",
                     "期限类型（长期 / 事件）", "先查：关键核查已做（市场看法 / 额外依据 / 什么结果会削弱它）"):
            self.assertTrue(ac.RESEARCH.match(name), name)
        for name in ("数据时间", "交易类型匹配标的", "ACN：计划状态", "ACN：shadow.csv 有本次的记录", "来源", "检查表：每行有标记（✅ / ❌ / ⚠️ / ❔）"):
            self.assertFalse(ac.RESEARCH.match(name), name)
        self.assertFalse(ac.blocking(ac.Item("估值三角", False, warn=True)))
        self.assertTrue(ac.blocking(ac.Item("数据时间", False)))

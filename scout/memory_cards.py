"""Market memory cards (user's request 2026-11-29): a memory per subject — the market, a theme, a macro topic, a
sector, a stock — that holds what matters about it now and changes a little each day, instead of a fixed window of
recent days (an event stays as long as it still acts on the market, however long ago it happened).

Design (literature review 2026-11-29): items with an event time and a recorded time, ended rather than deleted
(Zep / Graphiti's temporal facts); a separate step after the read reconciles today's evidence with the cards through a
small set of edits (Mem0's add / update / noop, Letta's sleep-time memory editing); the card shown to the model is
rebuilt from the active items each day, never a free-text summary rewritten daily (that loses detail); no time decay —
importance changes only by an edit with a reason (FinMem decays by time, which is what the user did not want).

- `scout.memory_subjects`: key, kind, title, aliases (words / symbols that call the card up), 现状, active | dormant;
- `scout.memory_items`: event | view | watch, text, happened_on, recorded_on, importance 1–3, active | resolved |
  superseded | archived, the day's evidence keys with outlet labels, anchor closes (so "since then" is Python's);
- `scout.memory_edits`: every change with its reason and evidence (llm | python | migrate).

Which cards the read sees: the market, the holdings, active themes, and any card whose aliases today's evidence names
(news, reports, movers, unusual readings) — so an old card comes back the day its subject does. At most CARD_ITEMS
active items per card; beyond that the editor archives one (or Python archives the least important, oldest).
The editor's edits are validated in Python: keys exist, numbers come from today's evidence, dates are not in the
future, no forecasts or actions; invalid edits are dropped and recorded.
"""
from __future__ import annotations

import json
import logging
import re
from datetime import date, timedelta
from typing import Literal

import pandas as pd
from pydantic import BaseModel, Field

from scout import db
from scout.config import get_scout_settings

logger = logging.getLogger("scout.memory_cards")

CARD_ITEMS = 8
PACK_CARDS = 14
MAX_OPS = 16
TEXT_MAX = 180
THEME_DORMANT_SESSIONS = 15          # a theme no edit touched for this long stops being shown every day (its aliases still call it up)
IMPORTANCE = {1: "低", 2: "中", 3: "高"}
IMPORTANCE_OF = {v: k for k, v in IMPORTANCE.items()}
KIND_ZH = {"event": "事件", "view": "观点", "watch": "待验证"}
SUBJECT_ZH = {"market": "大盘", "theme": "主线", "topic": "宏观话题", "sector": "板块", "stock": "个股"}
TOPICS = (("fed", "美联储与利率", ["Fed", "FOMC", "Powell", "美联储", "降息", "加息", "利率", "rate cut", "rate hike", "yield", "收益率", "TNX", "TLT"]),
          ("inflation", "通胀", ["CPI", "PCE", "inflation", "通胀", "物价"]),
          ("growth", "就业与经济增长", ["payroll", "jobs", "unemployment", "非农", "就业", "失业", "GDP", "recession", "衰退", "经济数据"]),
          ("trade", "关税与贸易", ["tariff", "关税", "trade war", "贸易"]),
          ("ai", "AI 投资周期", ["AI", "人工智能", "capex", "资本开支", "data center", "数据中心", "NVDA", "SMH", "chip", "芯片", "半导体"]),
          ("china", "中国", ["China", "Chinese", "中国", "Beijing", "上证", "000001.SS", "HSI", "恒生", "CNY=X", "人民币", "yuan"]),
          ("energy", "原油与能源", ["oil", "crude", "OPEC", "原油", "USO", "XLE", "炼油"]),
          ("geopolitics", "地缘政治", ["Iran", "伊朗", "Israel", "以色列", "Ukraine", "乌克兰", "Russia", "俄罗斯", "停火", "ceasefire", "war", "战争"]),
          ("dollar", "美元与汇率", ["dollar", "美元", "UUP", "JPY=X", "日元", "yen", "汇率"]),
          ("credit", "信用与银行", ["credit", "信用", "bank", "银行", "LQD", "spread", "利差", "违约"]))


# ── reading ──

async def bootstrap(asof: date) -> None:
    """The market card, the seed topics and, once, the themes of `scout.market_themes` as theme cards."""
    first = await db.fetch_one("SELECT count(*) AS n FROM scout.memory_subjects")
    rows = [("market", "market", "大盘", [])] + [(f"topic:{k}", "topic", t, a) for k, t, a in TOPICS]
    for key, kind, title, aliases in rows:
        await db.execute("INSERT INTO scout.memory_subjects (key, kind, title, aliases, first_seen, last_seen) "
                         "VALUES (:k, :kind, :t, CAST(:a AS JSONB), :d, :d) ON CONFLICT (key) DO NOTHING",
                         {"k": key, "kind": kind, "t": title, "a": db.jsonb(aliases), "d": asof})
    if (first or {}).get("n"):
        return
    for th in await db.fetch_all("SELECT * FROM scout.market_themes ORDER BY id"):
        sid = await ensure_subject(f"theme:{th['title']}", "theme", th["title"], [], th["first_seen"])
        for e in th["entries"] or []:
            d = date.fromisoformat(e["date"])
            item = await db.execute_returning(
                "INSERT INTO scout.memory_items (subject_id, kind, text, happened_on, recorded_on, importance, anchors) "
                "VALUES (:s, 'event', :t, :d, :d, 2, CAST(:a AS JSONB)) RETURNING id",
                {"s": sid, "t": e["explanation"][:TEXT_MAX], "d": d, "a": db.jsonb([{"symbol": x} for x in th["anchors"] or []])})
            await log_edit(asof, sid, item["id"], "add", "从主线表迁移", [], {"strength": e.get("strength")}, "migrate")


async def ensure_subject(key: str, kind: str, title: str, aliases: list[str], asof: date) -> int:
    row = await db.execute_returning(
        "INSERT INTO scout.memory_subjects (key, kind, title, aliases, first_seen, last_seen) VALUES (:k, :kind, :t, CAST(:a AS JSONB), :d, :d) "
        "ON CONFLICT (key) DO UPDATE SET last_seen = GREATEST(scout.memory_subjects.last_seen, EXCLUDED.last_seen) RETURNING id",
        {"k": key[:80], "kind": kind, "t": title[:80], "a": db.jsonb(aliases), "d": asof})
    return row["id"]


async def log_edit(asof: date, subject_id: int | None, item_id: int | None, op: str, reason: str, evidence: list[str],
                   detail: dict | None = None, source: str = "llm") -> None:
    await db.execute("INSERT INTO scout.memory_edits (asof, subject_id, item_id, op, reason, evidence, detail, source) "
                     "VALUES (:d, :s, :i, :op, :r, CAST(:e AS JSONB), CAST(:x AS JSONB), :src)",
                     {"d": asof, "s": subject_id, "i": item_id, "op": op, "r": reason, "e": db.jsonb(evidence),
                      "x": db.jsonb(detail or {}), "src": source})


def evidence_text(pack: dict) -> str:
    """Today's words and symbols that can call a card up."""
    parts = []
    for n in (pack.get("news") or []) + (pack.get("company_news") or []):
        parts += [n.get("标题") or "", n.get("摘要") or "", n.get("代码") or ""]
    for f in pack.get("web") or []:
        parts += [f.get("内容") or "", f.get("对象") or ""]
    for m in pack.get("moves") or []:
        if m.get("超出日常波动"):
            parts += [m["key"], m["名称"]]
    c = pack.get("contributions") or {}
    parts += [x["代码"] for x in (c.get("拉动最多") or []) + (c.get("拖累最多") or [])]
    parts += [e.get("事件") or "" for e in pack.get("macro_data") or []]
    parts += [e.get("代码") or "" for e in pack.get("earnings") or []]
    return "\n".join(parts)


def named(alias: str, text: str) -> bool:
    """Whole-word for Latin aliases (AI must not match 'said'), substring for CJK."""
    if re.search(r"[一-鿿]", alias):
        return alias in text
    return re.search(rf"(?<![A-Za-z0-9]){re.escape(alias)}(?![A-Za-z0-9])", text, re.I if len(alias) > 3 else 0) is not None


def pick(subjects: list[dict], text: str, held: set[str], asof: date, dormant_after: date) -> list[dict]:
    """Cards for today's read, in order: the market, cards today's evidence names, the holdings, recent themes."""
    chosen: dict[int, dict] = {}
    for s in subjects:
        if s["kind"] == "market":
            chosen[s["id"]] = s
    for s in subjects:
        if any(named(a, text) for a in (s["aliases"] or []) + ([s["key"].split(":", 1)[1]] if s["kind"] in ("stock", "sector") else [])):
            chosen.setdefault(s["id"], s)
    for s in subjects:
        if s["kind"] == "stock" and s["key"].split(":", 1)[1] in held:
            chosen.setdefault(s["id"], s)
    for s in sorted(subjects, key=lambda x: x["last_seen"], reverse=True):
        if s["kind"] == "theme" and s["status"] == "active" and s["last_seen"] >= dormant_after:
            chosen.setdefault(s["id"], s)
    return list(chosen.values())[:PACK_CARDS]


def since(item: dict, series: dict[str, pd.Series], asof: date) -> list[str]:
    out = []
    for a in item.get("anchors") or []:
        s, base = series.get(a.get("symbol")), a.get("close")
        if s is None or base is None:
            continue
        s = s.dropna()
        s.index = [pd.Timestamp(x).date() for x in s.index]
        s = s[[d <= asof for d in s.index]]
        if not len(s):
            continue
        last = float(s.iloc[-1])
        out.append(f"{a['symbol']} {last - base:+.2f} 个百分点" if a.get("level") else f"{a['symbol']} {(last / base - 1) * 100:+.1f}%")
    return out


def card(subject: dict, items: list[dict], asof: date, series: dict[str, pd.Series]) -> dict:
    active = sorted((i for i in items if i["status"] == "active"), key=lambda i: (-i["importance"], -i["happened_on"].toordinal()))
    ended = sorted((i for i in items if i["status"] in ("resolved", "superseded")), key=lambda i: i["ended_on"] or i["happened_on"])[-2:]

    def row(i: dict) -> dict:
        r = {"key": f"mem.{i['id']}", "类型": KIND_ZH[i["kind"]], "日期": str(i["happened_on"]), "内容": i["text"],
             "重要度": IMPORTANCE[i["importance"]], "来源": [x.get("label") or x["key"] for x in i.get("sources") or []][:3]}
        moved = since(i, series, asof)
        if moved:
            r["之后"] = moved
        if i.get("check_on"):
            r["到期"] = str(i["check_on"]) + ("（今天或已到期）" if i["check_on"] <= asof else "")
        return r

    return {"key": f"card.{subject['id']}", "对象": subject["title"], "类型": SUBJECT_ZH[subject["kind"]], "现状": subject.get("state") or "",
            "条目": [row(i) for i in active],
            "最近结束": [{"key": f"mem.{i['id']}", "内容": i["text"], "日期": str(i["happened_on"]),
                       "结束": f"{i['ended_on']}（{'被取代' if i['status'] == 'superseded' else '已结束'}）"} for i in ended]}


async def load(asof: date) -> tuple[list[dict], dict[int, list[dict]]]:
    subjects = await db.fetch_all("SELECT * FROM scout.memory_subjects ORDER BY id")
    items = await db.fetch_all("SELECT * FROM scout.memory_items WHERE recorded_on <= :d ORDER BY id", {"d": asof})
    by: dict[int, list[dict]] = {}
    for i in items:
        by.setdefault(i["subject_id"], []).append(i)
    return subjects, by


def dormant_cutoff(asof: date) -> date:
    from scout.market_calendar import previous_us_equity_trading_day

    d = asof
    for _ in range(THEME_DORMANT_SESSIONS):
        d = previous_us_equity_trading_day(d)
    return d


async def cards_for(asof: date, pack: dict, series: dict[str, pd.Series]) -> list[dict]:
    """The cards today's read sees (before today's edits: the memory of the days before)."""
    await bootstrap(asof)
    subjects, items = await load(asof - timedelta(days=1))
    held = {h["代码"] for h in pack.get("holdings") or [] if h.get("代码")}
    chosen = pick(subjects, evidence_text(pack), held, asof, dormant_cutoff(asof))
    return [card(s, items.get(s["id"], []), asof, series) for s in chosen]


# ── editing ──

class Op(BaseModel):
    op: Literal["add", "raise", "lower", "resolve", "supersede", "archive", "state", "new_subject", "dormant"] = Field(
        description="add 新增条目；raise / lower 调高 / 调低重要度；resolve 这件事结束了（或待验证事项有了结果）；supersede 被新情况取代"
                    "（同时写新条目的 text）；archive 卡满时移出视图；state 改写这张卡的现状；new_subject 建一张新卡；dormant 这张卡暂时不用天天看")
    card: str = Field(description="卡的 key（card.N），或本次 new_subject 新建卡的 new:标题")
    item: str | None = Field(description="条目 key（mem.N）；raise / lower / resolve / supersede / archive 必填，其余为 null")
    kind: Literal["event", "view", "watch"] | None = Field(description="add / supersede：event 事件，view 具名机构或人的观点，watch 日后要核对的事项")
    text: str | None = Field(description="add / supersede：条目内容，一句，≤ 100 字，写清是什么、谁说的；state：现状，≤ 80 字；new_subject：null")
    happened_on: str | None = Field(description="add / supersede：这件事发生的日期 YYYY-MM-DD（不晚于今天）；其余 null")
    importance: Literal["高", "中", "低"] | None = Field(description="add / supersede / raise / lower：重要度")
    check_on: str | None = Field(description="watch：到期日 YYYY-MM-DD（如议息会议、数据公布日），没有固定日期就 null")
    title: str | None = Field(description="new_subject：卡的标题，≤ 12 字；其余 null")
    subject_kind: Literal["theme", "topic", "sector", "stock"] | None = Field(description="new_subject：主线 / 宏观话题 / 板块（ETF 代码作标题）/ 个股（代码作标题）")
    aliases: list[str] = Field(description="new_subject：以后哪些词或代码出现时要调出这张卡（3–8 个，中英文都可）；其余空列表")
    evidence: list[str] = Field(description="今天证据包里支持这次修改的 key；archive / dormant 可以为空")
    reason: str = Field(description="一句：为什么这样改")


class Edits(BaseModel):
    ops: list[Op] = Field(description="今天对记忆的修改，最多 16 条；没有要改的就空列表")


PROMPT = """你是 Scout 的市场记忆整理员。每天收盘、市场解读写完之后，你根据今天的证据，修改按对象整理的记忆卡。
记忆卡的用途：明天和以后写市场解读时，知道每个对象（大盘、主线、宏观话题、板块、个股）现在最关键的是哪几件事。

输入：today_read（今天的解读）、evidence（今天的证据包，含外部报道 web）、cards（今天调出的记忆卡，每张有现状、条目和最近结束的条目）、
all_cards（所有卡的标题和 key，没调出来的也可以修改）。

怎么整理：
1. 一件事留在卡上，是因为它还在影响市场，不是因为它新；也不要因为旧就移出。今天的证据说明一件旧事又起作用了，就 raise 并在理由里写明。
2. 今天的新事件、具名机构或人的新观点、日后要核对的事项（会议、数据公布、某个价位、某个预测的期限）用 add，挂到最相关的卡上；
   同一件事已经在卡上就不要重复新增。
3. 一件事结束了（政策落地、传闻被否认、待验证事项有了结果）用 resolve；被新情况取代用 supersede，并写新条目。
4. 待验证事项到期（标着「今天或已到期」）的，今天必须处理：resolve（写出结果）或说明为什么还要等。
5. 每张卡最多 8 条；超过时 archive 最不重要的一条。
6. 现状（state）：这张卡上的情况今天有变化时才改写，一两句。
7. 今天解读的每个推动因素已经有对应的主线卡；需要新的宏观话题、板块或个股卡时用 new_subject，再在同一次修改里用 new:标题 往卡上 add。
8. 很久没有动静、也没有待验证事项的主线卡可以 dormant；它的关键词再出现时会被重新调出。

硬性规则：
- 每次修改写理由，evidence 引用今天证据包里的 key；数字只能照抄证据包里的数值。
- 观点条目写清谁、什么时候说的；未核对的报道写「有报道称」。
- 只记事实和观点，不写预测、不给买卖建议。"""


def _date(s: str | None) -> date | None:
    try:
        return date.fromisoformat(s) if s else None
    except ValueError:
        return None


def check_ops(ops: list[Op], ctx: dict) -> tuple[list[Op], list[str]]:
    """Valid edits and the reasons the others were dropped. ctx: asof, keys (today's evidence keys), allowed
    (numbers), cards {card key: {item keys}}, all_cards (keys), items {item key: status}."""
    from scout.market_read import ACTIONS, FORECAST
    from scout.thesis import unsupported_numbers

    asof, ok, dropped, new = ctx["asof"], [], [], set()
    for o in ops[:MAX_OPS]:
        why = []
        if o.op == "new_subject":
            if not (o.title and o.title.strip()) or len(o.title.strip()) > 16 or not o.subject_kind:
                why.append("新卡要有 ≤ 16 字的标题和类型")
            else:
                new.add(f"new:{o.title.strip()}")
        elif o.card not in ctx["all_cards"] and o.card not in new:
            why.append(f"没有这张卡 {o.card}")
        if o.op in ("raise", "lower", "resolve", "supersede", "archive"):
            if not o.item or ctx["items"].get(o.item) != "active":
                why.append(f"没有这个在用的条目 {o.item}")
            elif o.item not in ctx["cards"].get(o.card, set()):
                why.append(f"条目 {o.item} 不在 {o.card} 上")
        if o.op in ("add", "supersede"):
            if not o.kind or not (o.text or "").strip() or len(o.text) > TEXT_MAX or not o.importance:
                why.append("新条目要有类型、≤ 180 字的内容和重要度")
            d = _date(o.happened_on)
            if not d or d > asof:
                why.append(f"发生日期 {o.happened_on} 不对（不能晚于 {asof}）")
            if o.kind == "watch" and o.check_on and (not _date(o.check_on) or _date(o.check_on) < asof):
                why.append(f"到期日 {o.check_on} 不对")
        if o.op in ("raise", "lower") and not o.importance:
            why.append("调整重要度要写新的重要度")
        if o.op == "state" and (not (o.text or "").strip() or len(o.text) > 120):
            why.append("现状要有，≤ 120 字")
        if o.op not in ("archive", "dormant", "new_subject"):
            unknown = [k for k in o.evidence if k not in ctx["keys"]]
            if not o.evidence or unknown:
                why.append("要引用今天证据包里的 key" + (f"（不存在：{'、'.join(unknown)}）" if unknown else ""))
        body = (o.text or "") + (o.reason or "")
        bad = unsupported_numbers(body, ctx["allowed"])
        if bad:
            why.append(f"数字不在证据包里：{'、'.join(bad[:5])}")
        if any(w in body for w in FORECAST + ACTIONS):
            why.append("出现了预测或操作用语")
        if why:
            dropped.append(f"{o.op} {o.card} {o.item or ''}：{'；'.join(why)}")
        else:
            ok.append(o)
    return ok, dropped


def anchors_for(evidence: list[str], day: date, series: dict[str, pd.Series]) -> list[dict]:
    """The symbols today's evidence keys name, with their close on `day` (yields as levels)."""
    from scout.market_memory import anchors_of

    syms = anchors_of(evidence) + [k.split(".")[1] for k in evidence if k.startswith(("cnews.", "hold.", "earn."))
                                   and k.split(".")[1] not in ("total",)]
    out = []
    for sym in dict.fromkeys(syms):
        s = series.get(sym)
        if s is None:
            continue
        s = s.dropna()
        s.index = [pd.Timestamp(x).date() for x in s.index]
        s = s[[d <= day for d in s.index]]
        if len(s):
            out.append({"symbol": sym, "close": float(s.iloc[-1]), "level": sym == "^TNX"})
    return out[:4]


def labels(evidence: list[str], pack: dict) -> list[dict]:
    facts = {x["key"]: x for x in pack.get("web") or []}
    out = []
    for k in evidence:
        f = facts.get(k)
        out.append({"key": k, "label": f"{f['媒体']} {f['日期']}".strip() + ("" if f["核实"] == "已核对" else "，未核对") if f else k})
    return out


async def apply(ops: list[Op], asof: date, pack: dict, series: dict[str, pd.Series], ids: dict[str, int]) -> dict:
    """Write the edits; `ids` maps card keys to subject ids (new subjects are added to it)."""
    done = {"added": 0, "ended": 0, "changed": 0, "new_cards": []}
    item_id = lambda k: int(k.split(".")[1])  # noqa: E731
    for o in ops:
        if o.op == "new_subject":
            title = o.title.strip()
            key = {"theme": f"theme:{title}", "topic": f"topic:{title}", "sector": f"sector:{title.upper()}", "stock": f"stock:{title.upper()}"}[o.subject_kind]
            sid = await ensure_subject(key, o.subject_kind, title, [a for a in o.aliases if a.strip()][:8], asof)
            ids[f"new:{title}"] = sid
            done["new_cards"].append(title)
            await log_edit(asof, sid, None, "new_subject", o.reason, o.evidence, {"aliases": o.aliases})
            continue
        sid = ids.get(o.card)
        if sid is None:
            continue
        await db.execute("UPDATE scout.memory_subjects SET last_seen = GREATEST(last_seen, :d), status = 'active', updated_at = now() WHERE id = :s",
                         {"d": asof, "s": sid})
        if o.op in ("add", "supersede"):
            d = _date(o.happened_on)
            row = await db.execute_returning(
                "INSERT INTO scout.memory_items (subject_id, kind, text, happened_on, recorded_on, importance, check_on, sources, anchors) "
                "VALUES (:s, :k, :t, :h, :r, :i, :c, CAST(:src AS JSONB), CAST(:a AS JSONB)) RETURNING id",
                {"s": sid, "k": o.kind, "t": o.text.strip(), "h": d, "r": asof, "i": IMPORTANCE_OF[o.importance],
                 "c": _date(o.check_on), "src": db.jsonb(labels(o.evidence, pack)), "a": db.jsonb(anchors_for(o.evidence, d, series))})
            done["added"] += 1
            await log_edit(asof, sid, row["id"], o.op, o.reason, o.evidence, {"text": o.text, "importance": o.importance})
            if o.op == "supersede":
                await db.execute("UPDATE scout.memory_items SET status = 'superseded', superseded_by = :n, ended_on = :d, updated_at = now() "
                                 "WHERE id = :i", {"n": row["id"], "d": asof, "i": item_id(o.item)})
                done["ended"] += 1
        elif o.op in ("resolve", "archive"):
            await db.execute("UPDATE scout.memory_items SET status = :st, ended_on = :d, updated_at = now() WHERE id = :i",
                             {"st": "resolved" if o.op == "resolve" else "archived", "d": asof, "i": item_id(o.item)})
            done["ended"] += 1
            await log_edit(asof, sid, item_id(o.item), o.op, o.reason, o.evidence)
        elif o.op in ("raise", "lower"):
            await db.execute("UPDATE scout.memory_items SET importance = :v, updated_at = now() WHERE id = :i",
                             {"v": IMPORTANCE_OF[o.importance], "i": item_id(o.item)})
            done["changed"] += 1
            await log_edit(asof, sid, item_id(o.item), o.op, o.reason, o.evidence, {"importance": o.importance})
        elif o.op == "state":
            await db.execute("UPDATE scout.memory_subjects SET state = :t, updated_at = now() WHERE id = :s", {"t": o.text.strip(), "s": sid})
            done["changed"] += 1
            await log_edit(asof, sid, None, "state", o.reason, o.evidence, {"text": o.text})
        elif o.op == "dormant":
            await db.execute("UPDATE scout.memory_subjects SET status = 'dormant', updated_at = now() WHERE id = :s", {"s": sid})
            done["changed"] += 1
            await log_edit(asof, sid, None, "dormant", o.reason, o.evidence)
    return done


def over_cap(items: list[dict]) -> list[dict]:
    """Active items beyond CARD_ITEMS: the least important, then the oldest."""
    active = sorted((i for i in items if i["status"] == "active"), key=lambda i: (i["importance"], i["happened_on"], i["id"]))
    return active[:max(0, len(active) - CARD_ITEMS)]


async def update(read: dict, pack: dict, series: dict[str, pd.Series], asof: date) -> dict:
    """After the read: a theme card for each driver, one editor call, validated edits, the cap."""
    from scout import responses
    from scout.market_read import keys
    from scout.thesis import allowed_numbers
    from scout.viewdesk import strict_schema

    if not get_scout_settings().openai_api_key:
        return {"skipped": "no model key"}
    await bootstrap(asof)
    if await db.fetch_one("SELECT 1 FROM scout.memory_edits WHERE asof = :d AND source = 'llm' LIMIT 1", {"d": asof}):
        return {"skipped": "这个交易日已经整理过（重跑不重复记）"}
    for d in read.get("drivers") or []:
        t = (d.get("theme") or "").strip()[:40]
        if t and not t.startswith("（"):
            await ensure_subject(f"theme:{t}", "theme", t, [], asof)
    subjects, items = await load(asof)
    by_key = {s["key"]: s for s in subjects}
    shown = {c["key"] for c in (pack.get("memory") or {}).get("cards") or []}
    theme_keys = ["theme:" + (d.get("theme") or "").strip()[:40] for d in read.get("drivers") or []]
    themes = {"card." + str(by_key[k]["id"]) for k in theme_keys if k in by_key}
    view_cards = [card(s, items.get(s["id"], []), asof, series) for s in subjects if f"card.{s['id']}" in shown | themes]
    evidence = {k: v for k, v in pack.items() if not k.startswith("_") and k != "memory"}
    msg = {"today_read": read, "evidence": evidence, "cards": view_cards,
           "all_cards": [{"key": f"card.{s['id']}", "标题": s["title"], "类型": SUBJECT_ZH[s["kind"]], "状态": s["status"]} for s in subjects]}
    data = await responses.create({
        "model": get_scout_settings().scout_agent_model, "reasoning": {"effort": "low"}, "instructions": PROMPT,
        "input": [{"role": "user", "content": json.dumps(msg, ensure_ascii=False, default=str)}],
        "text": {"format": {"type": "json_schema", "name": "memory_edits", "schema": strict_schema(Edits), "strict": True}}},
        timeout=240, purpose="memory_cards")
    ops = Edits.model_validate_json(responses.output_text(data)).ops
    ctx = {"asof": asof, "keys": keys(evidence), "allowed": allowed_numbers(evidence),
           "all_cards": {f"card.{s['id']}" for s in subjects},
           "cards": {c["key"]: {i["key"] for i in c["条目"]} for c in view_cards},
           "items": {f"mem.{i['id']}": i["status"] for its in items.values() for i in its}}
    ok, dropped = check_ops(ops, ctx)
    ids = {f"card.{s['id']}": s["id"] for s in subjects}
    done = await apply(ok, asof, pack, series, ids)
    _, items = await load(asof)
    for sid, its in items.items():
        for i in over_cap(its):
            await db.execute("UPDATE scout.memory_items SET status = 'archived', ended_on = :d, updated_at = now() WHERE id = :i",
                             {"d": asof, "i": i["id"]})
            await log_edit(asof, sid, i["id"], "archive", f"卡上超过 {CARD_ITEMS} 条，自动移出重要度最低、最早的一条", [], source="python")
    cutoff = dormant_cutoff(asof)
    await db.execute("UPDATE scout.memory_subjects s SET status = 'dormant', updated_at = now() WHERE kind = 'theme' AND status = 'active' "
                     "AND last_seen < :c AND NOT EXISTS (SELECT 1 FROM scout.memory_items i WHERE i.subject_id = s.id AND i.status = 'active' "
                     "AND i.kind = 'watch')", {"c": cutoff})
    return {**done, "ops": len(ops), "dropped": dropped}


# ── for people ──

async def week_lines(asof: date) -> list[str]:
    """The weekly push: per card, what was added or ended this week."""
    start = asof - timedelta(days=7)
    rows = await db.fetch_all(
        "SELECT s.title, s.kind, e.op, i.text, i.kind AS ikind FROM scout.memory_edits e JOIN scout.memory_subjects s ON s.id = e.subject_id "
        "LEFT JOIN scout.memory_items i ON i.id = e.item_id WHERE e.asof > :a AND e.asof <= :d AND e.source = 'llm' "
        "AND e.op IN ('add', 'supersede', 'resolve') ORDER BY e.id", {"a": start, "d": asof})
    by: dict[str, dict[str, list[str]]] = {}
    for r in rows:
        k = by.setdefault(r["title"], {"new": [], "ended": []})
        (k["ended"] if r["op"] == "resolve" else k["new"]).append(r["text"] or "")
    out = []
    for title, k in by.items():
        bits = []
        if k["new"]:
            bits.append(f"新增 {len(k['new'])} 条（{k['new'][0][:40]}" + ("…" if len(k["new"]) > 1 else "") + "）")
        if k["ended"]:
            bits.append(f"结束 {len(k['ended'])} 条")
        out.append(f"{title}：" + "，".join(bits))
    return out[:8]


async def overview(asof: date) -> dict:
    """Every card with its active items, and the last 30 days of edits (the web page and the agent)."""
    from scout import market_memory

    subjects, items = await load(asof)
    syms = sorted({a["symbol"] for its in items.values() for i in its for a in i.get("anchors") or [] if a.get("symbol")})
    series = await market_memory.closes_for(syms, asof) if syms else {}
    cards = [card(s, items.get(s["id"], []), asof, series) | {"状态": "在用" if s["status"] == "active" else "暂不天天看",
                                                               "最近更新": str(s["last_seen"])}
             for s in subjects if items.get(s["id"]) or s.get("state")]
    edits = await db.fetch_all(
        "SELECT e.asof, e.op, e.reason, e.source, s.title, i.text FROM scout.memory_edits e LEFT JOIN scout.memory_subjects s ON s.id = e.subject_id "
        "LEFT JOIN scout.memory_items i ON i.id = e.item_id WHERE e.asof >= :d ORDER BY e.id DESC LIMIT 200", {"d": asof - timedelta(days=30)})
    cards.sort(key=lambda c: c["最近更新"], reverse=True)
    cards.sort(key=lambda c: (c["状态"] != "在用", c["类型"] != "大盘"))
    return {"cards": cards, "edits": edits}

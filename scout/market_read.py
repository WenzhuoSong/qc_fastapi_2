"""The daily market read (user's request 2026-11-25): after each close, why the market moved, written like a strategist's
note on Python-computed evidence, replacing the separate market lines of the Telegram digest.

Evidence (all computed here or taken from other modules): index, style and cross-asset moves with each one's size in
its own daily sigmas (63 sessions; ≥ UNUSUAL = beyond the ordinary); breadth; each stock's contribution to the S&P 500
(weight from Yahoo's market value, else diluted shares × close, so an estimate); sectors leading and lagging and
the day's trend changes; macro data released today against the forecast (pre-market pack, BLS actuals); prediction
market odds on macro topics with their change; large companies that reported; market headlines (titles, unverified)
and, on a big day, the verified causes (`market_day`); the holdings' β and day; the market filter; yesterday's read.

One structured `SCOUT_AGENT_MODEL` call writes: headline, what happened, 1–4 drivers (each citing evidence keys, its
strength: 强 only with an unusual move, a contribution share ≥ STRONG_SHARE or a data surprise among its keys),
what the media say against the data, the story line against yesterday's read, what it means for the holdings, what
would change the read. Validated (numbers in the pack, keys exist, the strength rule, no forecasts or actions, the
story status consistent), one correction round, else a rule-based read. Explanations after the fact: never a forecast.
Stored as brief `market_read`; the digest's short version carries its summary; `/market`; agent `get_market_read`.
"""
from __future__ import annotations

import json
import logging
import re
from datetime import date, datetime, time, timedelta, timezone
from typing import Literal

import pandas as pd
from pydantic import BaseModel, Field

from scout import db, responses
from scout.config import get_scout_settings
from scout.thesis import allowed_numbers, unsupported_numbers

logger = logging.getLogger("scout.market_read")

VOL_DAYS = 63
UNUSUAL = 2.0                      # daily sigmas: a move this large is beyond the ordinary
STRONG_SHARE = 0.3                 # a contribution carrying this share of the S&P 500's day can be a strong driver
CONTRIB_SHOWN = 5
ODDS_MOVE = 0.03                   # a prediction market outside rates / inflation is shown only after a move this large in a day
RATES = re.compile(r"美联储|降息|加息|利率|通胀|衰退|Fed|rate|inflation|recession", re.I)
ETFS = (("SPY", "标普 500", "大盘"), ("QQQ", "纳指 100", "科技成长"), ("RSP", "等权标普 500", "普通股票"), ("IWM", "罗素 2000", "小盘股"),
        ("DIA", "道琼斯", "老牌大公司"), ("SMH", "半导体", "AI 与芯片"), ("IGV", "软件", "软件"), ("TLT", "长期美债", "价格涨 = 长期利率降"),
        ("GLD", "黄金", "避险与实际利率"), ("UUP", "美元", "美元强弱"), ("USO", "原油", "能源与通胀预期"), ("IBIT", "比特币", "投机情绪"),
        ("LQD", "投资级公司债", "信用"))
LIVE = (("^TNX", "10 年期美债收益率", "长期利率；单位是百分点"), ("^VIX", "VIX", "标普期权隐含的未来 30 天波动；越高越紧张"),
        ("^VIX3M", "VIX 三个月", "高于 VIX 为常态；低于 VIX 表示短期恐慌更重"))
FORECAST = ("将上涨", "将下跌", "会上涨", "会下跌", "有望", "将延续", "会延续", "将继续", "会继续", "将持续", "会持续", "必将", "必然", "一定会",
            "预计将", "看涨后市", "看跌后市", "见底", "见顶", "反向指标", "逆向信号", "往往意味着")
ACTIONS = ("建议买入", "建议卖出", "应该买", "应该卖", "可以买入", "可以卖出", "加仓", "减仓", "抄底", "止盈")


class Driver(BaseModel):
    title: str = Field(description="推动因素，≤ 16 字，例如「大型科技股拖累」")
    explanation: str = Field(description="1–2 句：它怎样推动了今天的市场，引用证据包里的数字；用了外部报道就写出媒体名")
    evidence: list[str] = Field(description="引用的证据 key（证据包里每条都有 key）")
    strength: Literal["强", "中", "弱"] = Field(description="证据强度：强 = 有超出日常波动的读数、贡献占比大或数据明显偏离预期；"
                                                        "中 = 数据支持但不突出；弱 = 只有新闻标题或间接证据")
    theme: str = Field(description="所属主线：和 memory.cards 里某张主线卡说的是同一件事就沿用它的标题（一字不改），否则新起一个 ≤ 12 字的标题")


class View(BaseModel):
    who: str = Field(description="谁说的：机构或人名（如「高盛策略师」「Charles Schwab」），只写外部报道里出现的")
    stance: Literal["看多", "看空", "中性"] = Field(description="对美股或相关市场的倾向")
    claim: str = Field(description="1 句：他们怎么说、理由是什么")
    evidence: list[str] = Field(description="外部报道的 key（fact. 开头）")
    check: Literal["一致", "部分一致", "不一致", "无法核对"] = Field(description="和 Scout 的数据对照")
    check_note: str = Field(description="1 句：Scout 的哪些读数支持或不支持；核对不了就说缺什么")


class Read(BaseModel):
    headline: str = Field(description="一句话：今天市场发生了什么、主要因为什么，≤ 45 字")
    what_happened: str = Field(description="2–3 句：交易日背景（半日市、节前节后、到期日等，普通交易日不提）、指数、风格、"
                                           "利率 / 美元 / 原油 / 波动、宽度，哪些超出日常波动")
    drivers: list[Driver] = Field(description="1–4 个推动因素，按重要性排序")
    media_vs_data: str = Field(description="1–3 句：报道（写出媒体名）怎么解释今天、领涨领跌公司自己有什么消息，Scout 的数据是否支持；"
                                           "没有相关报道就直说")
    views: list[View] = Field(description="各方怎么看：0–4 条外部报道里具名的机构或人的观点，看多看空都有就都写；没有就空列表")
    story_status: Literal["延续", "被推翻", "新出现", "无前一天"] = Field(description="和昨天的市场解读相比")
    story: str = Field(description="1 句：昨天的主要解释今天是延续、被推翻，还是出现了新的故事；为什么")
    yesterday_check: str = Field(description="1 句：昨天写的「什么会说明解释不对」今天出现了没有，引用数据；没有昨天的解读就写「无」")
    history: str = Field(description="1–3 句：放进记忆里看——今天和 memory.cards 里哪些事件、观点、待验证事项有关，"
                                     "那件事从什么时候开始、到现在相关资产走了多少，是加强、减弱、结束还是新出现；只引用 memory 里的事实")
    for_you: str = Field(description="1–2 句：对用户的持仓意味着什么（β、所在板块、今天的盈亏），以及计划现在要求什么")
    mood: str = Field(description="1–2 句：市场情绪和仓位处在历史的什么位置（只引用 sentiment 的读数），不据此推断后市")
    would_change: str = Field(description="1 句：什么样的数据出现，会说明今天的解释不对（明天会拿来核对，要写成看得见的读数）")


PROMPT = """你是一位美股策略分析师，收盘后给一位个人投资者写今天的市场解读。证据包里的读数全部由 Python 计算，外部报道标明了来源：
- session：交易日背景（半日市、休市前后、期权到期、月末）和当天的重要日程；
- moves：指数、风格、利率、美元、原油、黄金、比特币、信用、VIX 的当日 / 5 日 / 20 日变化，「日常波动倍数」= 当日变化除以过去 63 日的日波动，
  abs ≥ 2 标为「超出日常波动」；key 以 global. 开头的是同一天的海外市场：亚洲在美股开盘前已收盘（可能是美股当天波动的源头），
  欧洲和美股上午重叠；还有美元兑日元、美元兑人民币、铜；
- breadth：上涨股票比例、站上 50 日线比例；contributions：按估算市值权重，个股对标普 500 当日涨跌的贡献（百分点）和占比；
- sectors：当日领先和落后的行业，近 20 日相对 SPY，趋势确认变化；macro_data：今天公布的宏观数据实际值和预期；
- odds：预测市场对宏观话题的概率和变化（市场价格，不是事实）；earnings：刚公布财报的大公司和股价反应；
- news：今天这个交易时段的市场新闻标题（未经核实）；company_news：今天拉动 / 拖累指数最多的公司自己的新闻；
- web：今天联网检索到的外部报道（今天涨跌的原因、异常读数的原因、具名机构的观点），每条有媒体、日期和核实状态：
  「已核对」= Scout 打开来源找到了原文，可以引用其中的数字；「未核对」= 来源打不开，只能写「有报道称」，数字已隐去；
- causes：大涨大跌日联网核实过的原因；holdings：用户的持仓（每只的当日涨跌、当日盈亏、占持仓市值，hold.total 是合计）；filter：大盘过滤；
- sentiment：情绪与仓位读数（看跌 / 看涨比、AAII 散户调查、VIX 及期限结构、新高新低、站上 50 日线比例），每项有历史位置和读数
  （偏恐慌 / 偏乐观 / 正常范围）；Scout 检验过这类读数对下周涨跌没有预测力，只用来描述情绪；
- yesterday：昨天的市场解读（标题、推动因素、昨天写的「什么会说明解释不对」；没有就是 null）；
- memory：市场记忆。cards 是按对象（大盘、主线、宏观话题、板块、个股）整理的记忆卡，每张有「现状」和最关键的几条：事件、观点、
  待验证事项，各有日期、来源和「之后」相关资产走了多少；一条留在卡上是因为它还在起作用，不是因为它新；
  recent 是最近几天解读的要点；weeks 是最近 4 周的周度概述。

工作方法：
1. 先说交易日背景（不是普通交易日才说），再描述今天真正异常的是什么（看日常波动倍数），普通的波动不要说成大事。
2. 找推动因素：贡献集中在哪几家公司？这些公司自己有什么消息？风格（大小盘、成长价值、等权市值）怎么分化？利率、美元、原油、波动同时怎么动？
   有没有宏观数据或财报？海外是否先动了（亚洲收盘、日元、人民币、铜）？只有海外读数异常且方向一致时，才把它写成源头。
   把能互相印证的读数和报道放在同一个推动因素里。每个因素标证据强度，引用 key。
3. 对照报道：优先用 web 和 company_news 说明原因并写出媒体名；报道的说法有没有数据支持；只有报道、没有数据支持的，强度最多为「弱」。
   未核对的报道写「有报道称」。
4. 各方怎么看：从 web 里挑具名机构或人的观点，看多看空都有就都写，每条和 Scout 的数据对照；不要把媒体自己的叙述当成机构观点。
5. 和昨天对照：昨天的主要解释今天是延续还是被推翻；昨天写的反证条件今天出现了没有。
6. 记忆：每个推动因素归到一条主线（沿用 memory.cards 里主线卡的标题，或新起一个）；在 history 里把今天和记忆卡里的事件、观点、
   待验证事项联系起来——哪件旧事今天又起作用了、哪个观点之后的走势如何、哪个待验证事项今天有了结果。只用 memory 里的事实，不要回忆证据包以外的历史。
7. 对用户：持仓今天合计盈亏多少、哪几只贡献最大、跟大盘的关系（β），计划要求什么（没有要做的就说照计划持有）。
8. 情绪：用 sentiment 的读数说现在大家是紧张还是乐观、极端与否；读数之间矛盾就直说。不要写「恐慌往往意味着见底」之类的推断。

硬性规则：
- 数字只能原样引用证据包里的数值，不要自己计算；涨跌数字自带正负号，不要写「跌幅为 -1.2%」。
- evidence 只能填证据包里出现的 key；views 的 evidence 只能是 fact. 开头的 key。
- 正文用中文说法，不写证据包的字段名或 key（memory、holdings、move.SPY 之类）；key 只放在 evidence 里。
- 这是事后解释，不是预测：不写「将 / 会 / 有望」上涨下跌、延续、见底见顶；不给买卖建议；转述机构观点时写「某某认为」。
- 解释不了就说解释不了，不要编故事；中文、专业、简洁。"""


# ── evidence ──

def sigma_move(series: pd.Series, asof, level: bool = False) -> dict | None:
    """Day / 5 / 20-session change of a close (or a level for yields) and the day in its own daily sigmas."""
    s = series.dropna()
    s = s[s.index <= asof]
    if len(s) < VOL_DAYS + 2:
        return None
    ch = s.diff() if level else s.pct_change()
    day, past = ch.iloc[-1], ch.iloc[-VOL_DAYS - 1:-1]
    sd = float(past.std())
    out = {"day": float(day), "sigmas": float(day / sd) if sd else None}
    for n in (5, 20):
        out[f"d{n}"] = float(s.iloc[-1] - s.iloc[-1 - n]) if level else float(s.iloc[-1] / s.iloc[-1 - n] - 1)
    out["last"] = float(s.iloc[-1])
    return out


def _pct(x: float | None) -> str | None:
    return None if x is None else f"{x * 100:+.1f}%"


def move_item(key: str, name: str, meaning: str, m: dict, level: bool = False) -> dict:
    f = (lambda x: f"{x:+.2f}") if level else _pct
    item = {"key": key, "名称": name, "含义": meaning, "当日": f(m["day"]), "5 日": f(m["d5"]), "20 日": f(m["d20"])}
    if level:
        item["最新"] = f"{m['last']:.2f}"
    if m.get("sigmas") is not None:
        item["日常波动倍数"] = f"{m['sigmas']:+.1f}"
        item["超出日常波动"] = abs(round(m["sigmas"], 1)) >= UNUSUAL          # as printed: "-2.0" is beyond the ordinary
    return item


def contributions(rets: pd.Series, caps: pd.Series, index_ret: float | None) -> dict | None:
    """Each stock's weight × return in percentage points of the index; the top ones each way and the largest ten's share."""
    df = pd.DataFrame({"r": rets, "cap": caps}).dropna()
    df = df[df["cap"] > 0]
    if len(df) < 100:
        return None
    df["w"] = df["cap"] / df["cap"].sum()
    df["c"] = df["w"] * df["r"]
    total = float(df["c"].sum())
    top10 = df.nlargest(10, "w")
    share = lambda x: x / total if abs(total) > 1e-4 else None  # noqa: E731
    rows = lambda d: [{"代码": t, "权重": f"{r.w * 100:.1f}%", "当日": _pct(r.r), "贡献": f"{r.c * 100:+.2f} 个百分点",  # noqa: E731
                       **({"占指数涨跌": f"{share(r.c) * 100:.0f}%"} if share(r.c) is not None and share(r.c) > 0 else {})}
                      for t, r in d.iterrows()]
    out = {"key": "contrib", "说明": "按估算市值权重（Yahoo 市值，否则稀释股数 × 收盘价），个股对标普 500 当日涨跌的贡献；是估算",
           "估算合计": f"{total * 100:+.2f} 个百分点", "标普 500 实际": _pct(index_ret),
           "最大 10 家合计贡献": f"{top10['c'].sum() * 100:+.2f} 个百分点",
           "拉动最多": rows(df.nlargest(CONTRIB_SHOWN, "c")), "拖累最多": rows(df.nsmallest(CONTRIB_SHOWN, "c"))}
    if share(float(top10["c"].sum())) is not None:
        out["最大 10 家占指数涨跌"] = f"{share(float(top10['c'].sum())) * 100:.0f}%"
    out["_strong"] = [t for t, r in df.iterrows() if share(r.c) is not None and share(r.c) >= STRONG_SHARE]
    out["_top10_share"] = share(float(top10["c"].sum()))
    return out


async def caps(asof: date, closes: pd.Series) -> pd.Series:
    """S&P 500 members' market value: Yahoo's (ownership snapshot within a week), else latest diluted shares × close."""
    from scout import valuation

    members = (await valuation.members()).get("sp500") or []
    snaps = {r["ticker"]: (r["payload"] or {}).get("marketCap") for r in await db.fetch_all(
        "SELECT DISTINCT ON (ticker) ticker, payload FROM scout.research_snapshots WHERE kind = 'ownership' AND ticker = ANY(:t) "
        "AND asof BETWEEN :a AND :d ORDER BY ticker, asof DESC", {"t": members, "a": asof - timedelta(days=7), "d": asof})}
    shares = {r["ticker"]: r["value"] for r in await db.fetch_all(
        "SELECT DISTINCT ON (ticker) ticker, value FROM scout.financials WHERE ticker = ANY(:t) AND metric = 'shares_diluted' "
        "AND filed <= :d ORDER BY ticker, period_end DESC, filed DESC", {"t": members, "d": asof})}
    out = {}
    for t in members:
        if snaps.get(t):
            out[t] = float(snaps[t])
        elif shares.get(t) and pd.notna(closes.get(t)):
            out[t] = float(shares[t]) * float(closes[t])
    return pd.Series(out, dtype=float)


# ── news and the session ──

NEWS_MAX = 8
MOVERS_NEWS = 3                    # largest contributors each way whose own news is shown
MOVER_ITEMS = 2
MARKET_NEWS = re.compile(
    r"stock|share|market|wall street|s&p|nasdaq|dow|index|equit|investor|trader|fed\b|federal reserve|powell|rate|yield|treasur|bond|"
    r"inflation|cpi|pce|payroll|jobs|unemploy|gdp|econom|recession|tariff|trade war|dollar|yen|yuan|currenc|oil|crude|opec|gold|"
    r"earnings|guidance|profit|revenue|chip|semiconductor|\bai\b|nvidia|apple|microsoft|amazon|alphabet|meta|tesla|china|beijing|"
    r"rally|selloff|sell-off|slump|surge|tumble|futures|volatil|vix|credit|bank|ipo|merger|acquisition|buyback|"
    r"ftse|nikkei|hang seng|stoxx|dax|europe|japan|iran|israel|ukraine|russia|sanction|\bwar\b|ceasefire|blockade|opec", re.I)
FLUFF = re.compile(r"^(where|should|is|are|can|will|why|how|what)\b|means for (shareholders|investors)|\bbetter buy\b|\bin \d+ years\b", re.I)


def session_window(asof: date) -> tuple[datetime, datetime]:
    """From the previous session's close to two hours after today's (UTC; 21:00 UTC is 16:00 New York in winter,
    17:00 in summer, close enough for news selection)."""
    from scout.market_calendar import previous_us_equity_trading_day

    prev = previous_us_equity_trading_day(asof)
    return (datetime.combine(prev, time(21, 0), timezone.utc), datetime.combine(asof, time(23, 0), timezone.utc))


def _in_window(published: str | None, window: tuple[datetime, datetime]) -> bool:
    if not published:
        return False
    try:
        t = datetime.strptime(published, "%Y-%m-%d %H:%M").replace(tzinfo=timezone.utc)
    except ValueError:
        return False
    return window[0] <= t <= window[1]


async def day_news(asof: date) -> list[dict]:
    """Market headlines of this session only, and only those about markets or the economy (the macro cache also carries
    general world news: a migrant boat, a hacking story)."""
    from scout import sector_news

    window = session_window(asof)
    items = (await sector_news.macro_headlines(60)) + (await sector_news.market_wraps(window[1].timestamp(), limit=10))
    out, seen = [], set()
    for n in items:
        h = (n.get("headline") or "").strip()
        if not h or h.lower() in seen or not _in_window(n.get("published"), window) or not MARKET_NEWS.search(h):
            continue
        seen.add(h.lower())
        out.append({"key": f"news.{len(out) + 1}", "标题": h, "来源": n.get("source"), "时间": n.get("published")})
        if len(out) >= NEWS_MAX:
            break
    return out


async def movers_news(asof: date, contrib: dict | None) -> list[dict]:
    """The session's own news of the stocks that moved the index most (the summariser's direct, relevant items)."""
    if not contrib:
        return []
    movers = [x["代码"] for x in contrib["拉动最多"][:MOVERS_NEWS] + contrib["拖累最多"][:MOVERS_NEWS]]
    window = session_window(asof)
    rows = await db.fetch_all(
        "SELECT DISTINCT ON (ticker, url) ticker, url, headline, source, llm_summary, sentiment, is_hard_event, credibility, datetime_utc "
        "FROM public.ticker_news_library WHERE ticker = ANY(:t) AND relevance = 'direct' AND datetime_utc BETWEEN :a AND :b "
        "ORDER BY ticker, url, datetime_utc DESC",
        {"t": movers, "a": int(window[0].timestamp()), "b": int(window[1].timestamp())})
    out = []
    for t in movers:
        mine = sorted((r for r in rows if r["ticker"] == t and not FLUFF.search(r["headline"] or "")), key=lambda r: (bool(r["is_hard_event"]), r["credibility"] or 0, r["datetime_utc"]),
                      reverse=True)[:MOVER_ITEMS]
        for i, r in enumerate(mine, 1):
            out.append({"key": f"cnews.{t}.{i}", "代码": t, "标题": r["headline"][:200], "摘要": (r["llm_summary"] or "")[:240] or None,
                        "来源": r["source"], "倾向": r["sentiment"], "硬消息": bool(r["is_hard_event"]),
                        "时间": datetime.fromtimestamp(r["datetime_utc"], timezone.utc).strftime("%Y-%m-%d %H:%M")})
    return out


async def session_context(asof: date) -> dict:
    """What kind of session this was: a half day, around a holiday, an expiry, a month end, the day's scheduled events."""
    from scout import event_calendar
    from scout.market_calendar import (next_us_equity_trading_day, previous_us_equity_trading_day, us_equity_early_close,
                                       us_equity_holiday_name)

    notes = []
    if early := us_equity_early_close(asof):
        notes.append(f"{early}，美东 13:00 提前收盘（半日市），成交通常清淡，涨跌的分量要打折看")
    prev, nxt = previous_us_equity_trading_day(asof), next_us_equity_trading_day(asof)
    gap = [d for d in (prev + timedelta(days=i) for i in range(1, (asof - prev).days)) if us_equity_holiday_name(d)]
    if gap:
        notes.append(f"休市（{us_equity_holiday_name(gap[0])}）后的第一个交易日")
    ahead = [d for d in (asof + timedelta(days=i) for i in range(1, (nxt - asof).days)) if us_equity_holiday_name(d)]
    if ahead:
        notes.append(f"下一天休市（{us_equity_holiday_name(ahead[0])}）前的最后一个交易日")
    third_friday = date(asof.year, asof.month, 15) + timedelta(days=(4 - date(asof.year, asof.month, 15).weekday()) % 7)
    if asof == third_friday or (not is_trading(third_friday) and asof == previous_us_equity_trading_day(third_friday)):
        notes.append("季度四巫日（股指期货、期权同时到期）" if asof.month in (3, 6, 9, 12) else "月度期权到期日")
    if nxt.month != asof.month:
        notes.append(("季末" if asof.month in (3, 6, 9, 12) else "月末") + "最后一个交易日（月末调仓；大盘过滤看的就是月末收盘）")
    elif prev.month != asof.month:
        notes.append("本月第一个交易日")
    events = [{"事件": e["title"], "类别": e["category"], "时间（美东）": e["time_et"]}
              for e in await event_calendar.load(asof, asof) if e["importance"] == "高" and e["kind"] != "holiday"]
    return {"key": "session", "日期": asof.isoformat(), "星期": "一二三四五六日"[asof.weekday()], "背景": notes or ["普通交易日"],
            "当天的重要日程": events}


def is_trading(d: date) -> bool:
    from scout.market_calendar import is_us_equity_trading_day

    return is_us_equity_trading_day(d)


WEB_DAYS = 3                        # reports older than this are not about today
WEB_MAX = 14
OPINION_TYPES = ("市场观点", "分析师评级")


def web_prompt(asof: date, moves: list[dict], contrib: dict | None, data: list[dict] | None = None) -> str:
    by = {m["key"]: m for m in moves}
    idx = ", ".join(f"{by[k]['名称']} {by[k]['当日']}" for k in ("move.SPY", "move.QQQ", "move.RSP", "move.IWM") if k in by)
    odd = [m for m in moves if m.get("超出日常波动") and m["key"] not in ("move.SPY", "move.QQQ")][:3]
    movers = [f"{x['代码']} {x['当日']}" for x in (contrib or {}).get("拉动最多", [])[:3] + (contrib or {}).get("拖累最多", [])[:3]]
    lines = [f"Today is {asof} (US Eastern). US stock market today: {idx}.",
             "Answer from reports published today or yesterday, and say who reported each point:",
             "- What were the main reported reasons for today's move in the US stock market?"]
    if odd:
        lines.append("- Why did these unusual moves happen today: " + "; ".join(f"{m['名称']} {m['当日']}" for m in odd) + "?")
    if movers:
        lines.append("- What news moved these stocks today: " + ", ".join(movers) + "?")
    missing = [e["事件"] for e in data or [] if str(e.get("实际", "")).startswith("数值未取到")]
    if missing:
        lines.append("- What were the actual figures, versus the forecasts, of today's US data releases: " + "; ".join(missing) + "?")
    lines.append("- What are named strategists, banks or fund managers saying about the US stock market outlook right now? "
                 "Give both bullish and bearish views, each with who said it and their reason.")
    return "\n".join(lines)


async def web_facts(asof: date, moves: list[dict], contrib: dict | None, data: list[dict] | None = None) -> list[dict]:
    """One web search a day through the facts store: today's causes, the unusual readings' causes, the movers' news,
    named views. Verified facts in full, unreachable ones as 有报道称 with their numbers masked, mismatches never."""
    from scout import external_facts

    subjects = ["MACRO"] + [x["代码"] for x in (contrib or {}).get("拉动最多", [])[:3] + (contrib or {}).get("拖累最多", [])[:3]]
    found = await external_facts.collect(web_prompt(asof, moves, contrib, data), subjects, "market_read_web", today=asof)
    out = []
    for f in found["facts"]:
        if f["status"] not in ("verified", "unreachable"):
            continue
        if f.get("published") and f["published"] < asof - timedelta(days=WEB_DAYS):
            continue
        ok = f["status"] == "verified"
        out.append({"key": f"fact.{f['id']}", "对象": f["subject"], "类型": f["fact_type"],
                    "内容": f["claim"] if ok else external_facts._DIGITS.sub("…", f["claim"]),
                    **({"原文": f["quote"]} if ok else {}), "媒体": f["outlet"] or f["url"], "日期": str(f["published"] or ""),
                    "核实": "已核对" if ok else "未核对（有报道称）"})
    out.sort(key=lambda x: x["核实"] != "已核对")
    return out[:WEB_MAX]


async def build_pack(p, asof: date, sector_rows: list[dict], g: dict | None, mfilter: dict | None, search: bool = True) -> dict:
    from scout import market_filter, prediction, sector_news, sector_trend
    from scout.data.yahoo import YahooProvider

    close = p["close"]
    moves, unusual = [], []
    for t, name, meaning in ETFS:
        if t in close.columns and (m := sigma_move(close[t], asof)):
            moves.append(move_item(f"move.{t}", f"{name}（{t}）", meaning, m))
    try:
        live = await YahooProvider().daily_bars([s for s, _, _ in LIVE], asof - timedelta(days=150), asof)
    except Exception as exc:
        logger.warning("yahoo live series failed: %s", exc)
        live = {}
    for sym, name, meaning in LIVE:
        bars = live.get(sym)
        if bars is not None and len(bars) and bars.index[-1] == asof:
            level = sym == "^TNX"
            if m := sigma_move(bars["close"], asof, level=level):
                moves.append(move_item(f"move.{sym.strip('^')}", name, meaning, m, level=level))
    from scout import global_markets as gm

    abroad = await gm.closes(asof - timedelta(days=150))
    for sym, name, region, meaning in gm.ALL:
        c = abroad.get(sym)
        c = c[c.index <= asof] if c is not None else None          # a rerun of an earlier day: abroad may be a day ahead
        if c is not None and len(c) and c.index[-1] == asof and (m := sigma_move(c, asof)):
            moves.append(move_item(f"global.{sym.strip('^').replace('=', '').replace('.', '')}", f"{name}（{region}）", meaning, m))
    for a, b, name, meaning in (("RSP", "SPY", "等权相对市值加权", "正 = 普通股票比大公司强，上涨面广；负 = 少数大公司主导"),
                                ("IWM", "SPY", "小盘相对大盘", "正 = 小盘更强，通常风险偏好高或利率预期下行"),
                                ("QQQ", "RSP", "科技成长相对普通股票", "正 = 科技成长更强")):
        if a in close.columns and b in close.columns:
            rel = (close[a] / close[b]).dropna()
            if m := sigma_move(rel, asof):
                moves.append(move_item(f"style.{a}_{b}", name, meaning, m))
    unusual = [x["key"] for x in moves if x.get("超出日常波动")]

    rets = p["ret_1d"].loc[asof].reindex(p.stocks)
    liquid = p["liquid"].loc[asof].reindex(p.stocks).fillna(False).astype(bool)
    upto = close[p.stocks].loc[:asof]
    ma50 = upto.iloc[-50:].mean()
    breadth = {"key": "breadth", "上涨股票比例": f"{(rets[liquid] > 0).mean() * 100:.0f}%",
               "站上 50 日线比例": f"{(upto.iloc[-1][liquid] > ma50[liquid]).mean() * 100:.0f}%",
               "含义": "流动性足够的股票里，今天上涨的比例和站上 50 日均线的比例"}

    spy_ret = float(p["ret_1d"].at[asof, "SPY"]) if pd.notna(p["ret_1d"].at[asof, "SPY"]) else None
    contrib = None
    try:
        contrib = contributions(rets, await caps(asof, close.loc[asof]), spy_ret)
    except Exception as exc:
        logger.warning("index contributions failed: %s", exc)

    secs = sorted((r for r in sector_rows if r.get("kind") == "sector" and r.get("ret_1d") is not None), key=lambda r: -r["ret_1d"])
    sec_item = lambda r: {"ETF": r["key"], "名称": r["name"], "当日": _pct(r["ret_1d"]), "20 日相对 SPY": _pct(r.get("rel_20"))}  # noqa: E731
    changes = [sector_trend.change_text(r["name"], ch) for r in sector_rows for ch in r.get("trend_changes") or []]
    sectors = {"key": "sectors", "领先": [sec_item(r) for r in secs[:3]], "落后": [sec_item(r) for r in secs[-3:][::-1]],
               "趋势确认变化": changes[:6]}

    pre = await db.fetch_one("SELECT payload FROM scout.briefs WHERE kind = 'premarket' AND asof = :d ORDER BY id DESC LIMIT 1", {"d": asof})
    econ = [e for e in (((pre or {}).get("payload") or {}).get("pack") or {}).get("economic_today", [])
            if e.get("实际") or e.get("日期") == asof.isoformat() and e.get("重要性") == "高"]
    macro_data = [{"key": f"macro.{i + 1}", "事件": e["事件"], "实际": e.get("实际") or "数值未取到（看外部报道）", "预期": e.get("预期"),
                   "对比预期": e.get("对比预期"), "前值": e.get("前值")} for i, e in enumerate(econ)]
    surprises = [x["key"] for x in macro_data if x.get("对比预期") in ("高于预期", "低于预期")]

    odds = []
    try:
        def moved(e):
            return max((abs((o.get("prob") or 0) - o["before"]) for o in e["outcomes"] if o.get("before") is not None), default=0)
        board = [e for e in await prediction.board(topic="macro", week=False) if RATES.search(e["title"] + " " + (e.get("title_en") or ""))
                 or moved(e) >= ODDS_MOVE]
        for i, e in enumerate(board[:4]):
            odds.append({"key": f"odds.{i + 1}", "市场": e["title"], "来源": e["source"],
                         "各结果": [{"结果": o["label"], "现在": _pct(o["prob"])[1:] if o.get("prob") is not None else None,
                                   "约一天前": _pct(o["before"])[1:] if o.get("before") is not None else None} for o in e["outcomes"]],
                         "说明": "预测市场价格，大致看作市场认为的概率；不是事实"})
    except Exception as exc:
        logger.warning("prediction odds failed: %s", exc)

    earn = []
    if contrib is not None:
        big = {x["代码"] for x in contrib["拉动最多"] + contrib["拖累最多"]}
        rows = await db.fetch_all("SELECT DISTINCT ticker FROM scout.market_events WHERE event_type = 'earnings' AND event_date BETWEEN :a AND :d",
                                  {"a": asof - timedelta(days=1), "d": asof})
        earn = [{"key": f"earn.{r['ticker']}", "代码": r["ticker"], "当日": _pct(float(rets.get(r["ticker"])))} for r in rows
                if r["ticker"] in big and pd.notna(rets.get(r["ticker"]))]

    news = await day_news(asof)
    company_news = await movers_news(asof, contrib)
    md = (g or {}).get("market_day") or {}
    causes = [{"key": f"cause.{i + 1}", **c} for i, c in enumerate(md.get("cause") or [])]

    from scout import levels, portfolio
    from scout.telegram import next_step

    holdings, values, days = [], {}, {}
    for t in (g or {}).get("held_rows") or []:
        f = (g.get("feats") or {}).get(t["ticker"], {})
        m = portfolio.metrics(t)
        step = next_step(t, m)
        if m.get("price") and m.get("remaining"):
            values[t["ticker"]] = m["price"] * m["remaining"]
            r = f.get("ret_1d")
            if r is not None and pd.notna(r):
                days[t["ticker"]] = values[t["ticker"]] * r / (1 + r)
        holdings.append({"key": f"hold.{t['ticker']}", "代码": t["ticker"], "核心仓": levels.is_core(t["ticker"]),
                         "当日": _pct(f.get("ret_1d")), "β": None if f.get("beta") is None else f"{f['beta']:.2f}",
                         "板块": t.get("sector"), "计划": step or "照计划持有"})
    total = sum(values.values())
    for h in holdings:
        tk = h["代码"]
        if total and tk in values:
            h["占持仓市值"] = f"{values[tk] / total * 100:.0f}%"
        if tk in days:
            h["当日盈亏"] = f"{days[tk]:+.0f} 美元"
    if total and days:
        holdings.append({"key": "hold.total", "持仓当日盈亏合计": f"{sum(days.values()):+.0f} 美元",
                         "占持仓市值": f"{sum(days.values()) / total * 100:+.2f}%", "持仓市值": f"{total:.0f} 美元"})

    from scout import market_memory

    series: dict[str, pd.Series] = {c: close[c] for c in close.columns}
    series.update({sym: bars["close"] for sym, bars in live.items() if bars is not None and len(bars)})
    series.update(abroad)
    memory = {}
    for part, get in (("recent", lambda: market_memory.recent(asof)), ("weeks", lambda: market_memory.weekly(asof))):
        try:                           # each layer on its own: the read goes on without the ones that fail
            memory[part] = await get()
        except Exception as exc:
            logger.warning("market memory %s failed: %s", part, exc)
            memory[part] = []

    from scout import sentiment

    try:
        mood = await sentiment.readings(asof)
    except Exception as exc:
        logger.warning("sentiment readings failed: %s", exc)
        mood = []

    prev = await db.fetch_one("SELECT asof, payload FROM scout.briefs WHERE kind = 'market_read' AND asof < :d ORDER BY asof DESC, id DESC LIMIT 1",
                              {"d": asof})
    yesterday = None
    if prev and (r := (prev["payload"] or {}).get("read")):
        yesterday = {"日期": str(prev["asof"]), "标题": r["headline"], "推动因素": [d["title"] for d in r["drivers"]],
                     "当时说什么会说明解释不对": r.get("would_change")}

    web = []
    if search:
        try:
            web = await web_facts(asof, moves, contrib, macro_data)
        except Exception as exc:
            logger.warning("market read web search failed: %s", exc)

    pack = {"data_date": asof.isoformat(), "moves": moves, "breadth": breadth, "contributions": contrib and
            {k: v for k, v in contrib.items() if not k.startswith("_")}, "sectors": sectors, "macro_data": macro_data, "odds": odds,
            "earnings": earn, "news": news, "company_news": company_news, "web": web, "causes": causes, "session": await session_context(asof), "holdings": holdings, "sentiment": mood, "memory": memory,
            "filter": {"key": "filter", "大盘过滤": market_filter.text(mfilter)} if mfilter else None, "yesterday": yesterday,
            "_strong": sorted(set(unusual) | set(surprises) | ({"contrib"} if contrib and contrib["_strong"] else set())
                              | ({"contrib"} if contrib and (contrib["_top10_share"] or 0) >= 0.5 else set()))}
    from scout import memory_cards

    try:                               # cards are called up by today's evidence, so after the news and the search
        memory["cards"] = await memory_cards.cards_for(asof, pack, series)
    except Exception as exc:
        logger.warning("memory cards failed: %s", exc)
        memory["cards"] = []
    pack["memory"] = {"cards": memory.pop("cards"), **memory}
    pack["_series"] = series
    return pack


def keys(pack: dict) -> set[str]:
    out: set[str] = set()

    def walk(x):
        if isinstance(x, dict):
            if isinstance(x.get("key"), str):
                out.add(x["key"])
            for v in x.values():
                walk(v)
        elif isinstance(x, list):
            for v in x:
                walk(v)
    walk({k: v for k, v in pack.items() if not k.startswith("_")})
    return out


# ── validation ──

def internal_names(pack: dict) -> set[str]:
    """Lower-case field names and key prefixes of the pack (tickers are upper case, so they never match)."""
    names = {k for k in pack if not k.startswith("_")} | set((pack.get("memory") or {}).keys())
    names |= {k.split(".")[0] for k in keys(pack)}
    return names | {"memory", "recent", "themes", "weeks", "pack", "key", "evidence", "story_status", "data_date"}


def validate(r: Read, pack: dict) -> list[str]:
    issues = []
    texts = [r.headline, r.what_happened, r.media_vs_data, r.story, r.yesterday_check, r.for_you, r.would_change, r.mood, r.history] + \
            [d.title + "。" + d.explanation for d in r.drivers] + [v.who + "：" + v.claim + "。" + v.check_note for v in r.views]
    body = "\n".join(texts)
    allowed = allowed_numbers({k: v for k, v in pack.items() if not k.startswith("_")})
    bad = unsupported_numbers(body, allowed)
    if bad:
        issues.append(f"这些数字不在证据包里：{'、'.join(bad[:8])}")
    known = keys(pack)
    for d in r.drivers:
        unknown = [k for k in d.evidence if k not in known]
        if unknown:
            issues.append(f"「{d.title}」引用了不存在的 key：{'、'.join(unknown)}")
        if d.strength == "强" and not any(k in pack["_strong"] or k.split(".")[0] == "contrib" and "contrib" in pack["_strong"]
                                          for k in d.evidence):
            issues.append(f"「{d.title}」标为「强」，但引用的证据里没有超出日常波动的读数、集中的贡献或偏离预期的数据")
        if not d.evidence:
            issues.append(f"「{d.title}」没有引用证据")
        if not d.theme.strip() or len(d.theme.strip()) > 16:
            issues.append(f"「{d.title}」的主线标题要有，且不超过 16 字")
    facts = {x["key"]: x for x in pack.get("web") or []}
    for v in r.views:
        if not v.evidence or any(k not in facts for k in v.evidence):
            issues.append(f"「{v.who}」的观点要引用外部报道的 key（fact. 开头）：{'、'.join(v.evidence) or '没有引用'}")
    if len(r.views) > 4:
        issues.append("各方观点最多 4 条")
    if not r.views and any(x["类型"] in OPINION_TYPES for x in facts.values()):
        issues.append("外部报道里有机构或分析师的观点，views 不能为空")
    if pack.get("yesterday") is None and r.yesterday_check.strip() != "无":
        issues.append("没有昨天的解读，yesterday_check 应为「无」")
    if not 1 <= len(r.drivers) <= 4:
        issues.append("推动因素要 1–4 个")
    for w in FORECAST + ACTIONS:
        if w in body:
            issues.append(f"出现了预测或操作用语「{w}」：这是事后解释")
    if pack.get("yesterday") is None and r.story_status != "无前一天":
        issues.append("没有昨天的解读，story_status 应为「无前一天」")
    if pack.get("yesterday") is not None and r.story_status == "无前一天":
        issues.append("有昨天的解读，story_status 不能是「无前一天」")
    named = sorted({w for w in re.findall(r"[a-z_]{3,}", body) if w in internal_names(pack)})
    if named:
        issues.append(f"正文里出现了证据包的字段名「{'、'.join(named)}」：用中文说法（如「近期记录」「持仓」），key 只放在 evidence 里")
    if re.search(r"(?:跌幅|下跌|回落)(?:为|了|约)?\s*-\d", body):
        issues.append("双重否定：涨跌数字自带正负号")
    return issues


def fallback(pack: dict) -> Read:
    """Rule-based read: the unusual moves and the concentration of the index's day, no story."""
    spy = next((m for m in pack["moves"] if m["key"] == "move.SPY"), {})
    odd = [m for m in pack["moves"] if m.get("超出日常波动")]
    drivers = [Driver(title=m["名称"][:16], explanation=f"{m['名称']}当日 {m['当日']}，约 {m['日常波动倍数']} 倍日常波动",
                      evidence=[m["key"]], strength="强", theme="（规则整理）") for m in odd[:3]]
    c = pack.get("contributions")
    if c and c.get("最大 10 家占指数涨跌"):
        drivers.append(Driver(title="大公司贡献", explanation=f"最大 10 家合计贡献 {c['最大 10 家合计贡献']}", evidence=["contrib"], strength="中", theme="（规则整理）"))
    if not drivers:
        drivers = [Driver(title="普通波动", explanation="没有读数超出日常波动", evidence=["move.SPY"], strength="弱", theme="（规则整理）")]
    return Read(headline=f"标普 500 当日 {spy.get('当日', '—')}" + ("，有读数超出日常波动" if odd else "，在日常波动之内"),
                what_happened="、".join(f"{m['名称']} {m['当日']}" for m in pack["moves"][:4]),
                drivers=drivers[:4], media_vs_data="（按规则整理，没有对照新闻）",
                views=[], story_status="无前一天" if pack.get("yesterday") is None else "新出现", story="（按规则整理，没有对照昨天）",
                yesterday_check="无" if pack.get("yesterday") is None else "（按规则整理，没有核对）",
                for_you="持仓照计划管理", would_change="—", history="（按规则整理，没有对照历史）",
                mood="；".join(f"{x['名称']} {x['数值']}，{x['读数']}" for x in pack.get("sentiment") or []) or "没有情绪读数")


async def write(pack: dict) -> tuple[Read, str, list]:
    settings = get_scout_settings()
    if not settings.openai_api_key:
        return fallback(pack), "off", []
    from scout.viewdesk import strict_schema

    messages = [{"role": "user", "content": json.dumps({k: v for k, v in pack.items() if not k.startswith("_")},
                                                       ensure_ascii=False, default=str)}]
    tries = []
    for _ in (1, 2):
        try:
            data = await responses.create({
                "model": settings.scout_agent_model, "reasoning": {"effort": "low"}, "instructions": PROMPT, "input": messages,
                "text": {"format": {"type": "json_schema", "name": "market_read", "schema": strict_schema(Read), "strict": True}}},
                timeout=240, purpose="market_read")
            parsed = Read.model_validate_json(responses.output_text(data))
        except Exception as exc:
            logger.warning("market read LLM call failed: %s", exc)
            tries.append([f"LLM 调用失败：{type(exc).__name__}"])
            break
        issues = validate(parsed, pack)
        tries.append(issues)
        if not issues:
            return parsed, "llm", tries
        messages += [{"role": "assistant", "content": parsed.model_dump_json()},
                     {"role": "user", "content": "校验未通过，请修正后完整重写：\n" + "\n".join(issues)}]
    return fallback(pack), "rules", tries


async def generate(p, asof: date, sector_rows: list[dict], g: dict | None, mfilter: dict | None) -> dict:
    pack = await build_pack(p, asof, sector_rows, g, mfilter)
    read, source, tries = await write(pack)
    series = pack.pop("_series", {})
    rec = {"source": source, "read": read.model_dump(), "pack": pack, "validation": tries}
    if source == "llm":                # the rule-based read names no themes
        from scout import memory_cards

        try:
            rec["memory"] = await memory_cards.update(rec["read"], pack, series, asof)
        except Exception as exc:
            logger.warning("memory cards update failed: %s", exc)
            rec["memory"] = {"failed": f"{type(exc).__name__}: {exc}"[:300]}
    rec["view_sources"] = view_sources(read, pack)
    content = render_text(read, asof, source, pack)
    await db.execute("INSERT INTO scout.briefs (kind, asof, content, payload) VALUES ('market_read', :d, :c, CAST(:p AS JSONB))",
                     {"d": asof, "c": content, "p": db.jsonb(rec)})
    return {**rec, "content": content}


async def latest() -> dict | None:
    row = await db.fetch_one("SELECT asof, content, payload FROM scout.briefs WHERE kind = 'market_read' ORDER BY id DESC LIMIT 1")
    return {**row["payload"], "asof": row["asof"], "content": row["content"]} if row else None


# ── text ──

NOTE = "事后解释，不是预测；数字由 Python 计算，新闻标题和未核对的报道未经核实，机构观点是他们的看法"


def view_sources(r: Read, pack: dict) -> list[str]:
    """Each view's outlet, date and verification, from the facts it cites (Python, not the model)."""
    facts = {x["key"]: x for x in pack.get("web") or []}
    out = []
    for v in r.views:
        f = next((facts[k] for k in v.evidence if k in facts), None)
        out.append(f"{f['媒体']} {f['日期']}".strip() + ("" if f["核实"] == "已核对" else "，未核对") if f else "")
    return out


def view_line(v: dict, source: str) -> str:
    return f"· {v['stance']}｜{v['who']}" + (f"（{source}）" if source else "") + f"：{v['claim']} → {v['check']}：{v['check_note']}"


def render_text(r: Read, asof: date, source: str, pack: dict | None = None) -> str:
    lines = [f"【市场解读 · {asof}】{r.headline}", r.what_happened, "主要推动："]
    lines += [f"· {d.title}（证据{d.strength}，主线：{d.theme}）：{d.explanation}" for d in r.drivers]
    lines.append(f"新闻与数据：{r.media_vs_data}")
    if r.views:
        lines.append("各方怎么看：")
        lines += [view_line(v.model_dump(), src) for v, src in zip(r.views, view_sources(r, pack or {}))]
    lines += [f"放进记忆里看：{r.history}", f"故事线（{r.story_status}）：{r.story}"]
    if r.yesterday_check.strip() != "无":
        lines.append(f"昨天的反证条件：{r.yesterday_check}")
    lines += [f"对你：{r.for_you}", f"情绪：{r.mood}", f"什么会说明这个解释不对：{r.would_change}",
              f"（{NOTE}" + ({"llm": "", "off": "；模型写作已关闭，按规则整理"}.get(source, "；AI 解读未通过校验，按规则整理")) + "）"]
    return "\n".join(lines)


def short_lines(rec: dict | None) -> list[str]:
    """For the Telegram digest: headline, the drivers in one line each, the story line, what it means for the user."""
    from scout.telegram import esc

    if not rec:
        return []
    r = rec["read"]
    lines = ["<b>【市场解读】</b>" + esc(r["headline"])]
    lines += [f"• {esc(d['title'])}（证据{d['strength']}）：{esc(d['explanation'])}" for d in r["drivers"][:3]]
    views = r.get("views") or []
    if views:
        lines.append("各方：" + "；".join(esc(f"{v['who']}{v['stance']}（{v['check']}）") for v in views[:4]))
    lines.append(f"历史：{esc(r['history'])}" if r.get("history") else f"故事线（{r['story_status']}）：{esc(r['story'])}")
    if r.get("mood"):
        lines.append(f"情绪：{esc(r['mood'])}")
    lines.append(f"对你：{esc(r['for_you'])}")
    return lines

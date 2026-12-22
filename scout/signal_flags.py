"""Display flags on rule signals (user's decision 2026-12-02, after TECH and SN: "只标注不剔除").

收购中 = a pending acquisition of the stock: the price follows the deal, not a chart pattern (TECH, pinned at Merck
KGaA's $73). 指数调整日 = the signal falls in an index add / delete window: the volume is passive funds (SN joined
the S&P 500 at the 2026-12-02 open with 13× its usual volume the day before).

Flags only: they never change which stocks the detectors pick or what the forward test records. Shown on the
signal board, the opportunity cards and the agent / analyst output, for the analyst's independent analysis.

Sources: the stock's own merger filings (proxy / information statement, tender offer, the target's 14D-9), until
an 8-K reports completion or delisting; otherwise target-side headlines ("buyout", "to be acquired" …), marked
unverified. Index changes from headlines (S&P Dow Jones announces a week or two before the effective date).
"""
from __future__ import annotations

import re
from datetime import date, datetime, timedelta, timezone

from scout import db

MERGER_FORMS = {"PREM14A", "DEFM14A", "PREM14C", "DEFM14C", "SC 14D9", "SC TO-T"}
DONE_ITEMS = ("2.01", "3.01")             # 8-K: acquisition completed / delisting notice
MERGER_DAYS = 400                         # a deal rarely takes longer from the proxy to the close
NEWS_MERGER_DAYS = 200
# target-side wording only: "X to acquire Y" sits in X's feed too, and "tender offer" mostly in the bidder's
TARGET_RE = re.compile(r"\b(buyout|to be acquired|agrees? to be acquired|agreed to be acquired|to be bought|"
                       r"go-private|take-private|taken private)\b", re.I)
RUMOR_RE = re.compile(r"\b(eyes|eyeing|potential|reports?|reported|talks|explor\w*|consider\w*|weighs?|mulls?|"
                      r"could|may|possible|interest|said to)\b", re.I)
INDEX_RE = re.compile(
    r"\b(set to join|to join|joins|joining|join|added to|to be added to|addition to|replaces?|replacing|removed from|"
    r"to be removed from|leaves|leaving|exits?|dropped from)\b[^.;]{0,40}\b(S&P (500|MidCap 400|SmallCap 600)|Nasdaq-100)"
    r"|\b(S&P (500|MidCap 400|SmallCap 600)|Nasdaq-100) (addition|inclusion|deletion|rebalanc)", re.I)
INDEX_DAYS = 21                           # announcement → effective date, with room
_PREFILTER = ["%S&P%", "%Nasdaq-100%", "%buyout%", "%acquired%", "%to be bought%", "%private%", "%tender offer%"]


def merger_flag(filings: list[dict], headlines: list[dict], day: date) -> dict | None:
    """收购中 on `day` from the stock's filings (verified) or its headlines (unverified)."""
    deal = [f for f in filings if f["form"] in MERGER_FORMS and day - timedelta(days=MERGER_DAYS) <= f["filed"] <= day]
    if deal:
        last = max(deal, key=lambda f: f["filed"])
        done = [f for f in filings if f["form"].startswith("8-K") and last["filed"] < f["filed"] <= day
                and any(i in (f.get("items") or "") for i in DONE_ITEMS)]
        if not done:
            return {"kind": "收购中", "why": f"SEC {last['form']} {last['filed']}", "verified": True}
    for h in sorted(headlines, key=lambda h: h["date"], reverse=True):
        if day - timedelta(days=NEWS_MERGER_DAYS) <= h["date"] <= day and TARGET_RE.search(h["headline"]):
            kind = "收购传闻" if RUMOR_RE.search(h["headline"]) else "收购中"
            return {"kind": kind, "why": f"据新闻标题（未核实）{h['date']}：{h['headline'][:120]}", "verified": False}
    return None


def index_flag(headlines: list[dict], day: date) -> dict | None:
    """指数调整日 when an index add / delete headline about the stock falls in the 21 days before `day`."""
    for h in sorted(headlines, key=lambda h: h["date"], reverse=True):
        if day - timedelta(days=INDEX_DAYS) <= h["date"] <= day and INDEX_RE.search(h["headline"]):
            return {"kind": "指数调整日", "why": f"据新闻标题（未核实）{h['date']}：{h['headline'][:120]}", "verified": False}
    return None


async def flags(pairs: list[tuple[str, date]]) -> dict[tuple[str, date], list[dict]]:
    """{(ticker, signal date): [flag, ...]} for the pairs that have any."""
    if not pairs:
        return {}
    tickers = sorted({t for t, _ in pairs})
    first = min(d for _, d in pairs) - timedelta(days=MERGER_DAYS)
    fil = await db.fetch_all(
        "SELECT ticker, form, filed, items FROM scout.sec_filings WHERE ticker = ANY(:t) AND filed >= :s "
        "AND (form = ANY(:f) OR form LIKE '8-K%')", {"t": tickers, "s": first, "f": sorted(MERGER_FORMS)})
    since = int(datetime.combine(first, datetime.min.time(), timezone.utc).timestamp())
    news = await db.fetch_all(
        "SELECT ticker, headline, datetime_utc FROM public.ticker_news_archive WHERE ticker = ANY(:t) "
        "AND datetime_utc >= :s AND headline ILIKE ANY(:p)", {"t": tickers, "s": since, "p": _PREFILTER})
    by_fil: dict[str, list[dict]] = {}
    for f in fil:
        by_fil.setdefault(f["ticker"], []).append(dict(f))
    by_news: dict[str, list[dict]] = {}
    for n in news:
        d = datetime.fromtimestamp(n["datetime_utc"], timezone.utc).date()
        by_news.setdefault(n["ticker"], []).append({"date": d, "headline": n["headline"]})
    out = {}
    for t, d in pairs:
        got = [f for f in (merger_flag(by_fil.get(t, []), by_news.get(t, []), d), index_flag(by_news.get(t, []), d)) if f]
        if got:
            out[(t, d)] = got
    return out


def text(fl: list[dict] | None) -> str:
    """One line for a card or a board row."""
    return "；".join(f"{f['kind']}（{f['why']}）" for f in fl or [])

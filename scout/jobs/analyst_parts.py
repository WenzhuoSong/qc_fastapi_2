"""A manufacturer with its own finance company, split into its parts (plan_claude_analyst_v1, P1.2; after the DE error).

    .venv/bin/python -m scout.jobs.analyst_parts journal/data/parts_DE_input.json --price 627.04

Consolidated P/E and EV/EBITDA mix a factory with a lender. This reads the two apart from the company's own
consolidating statements and works backwards: market value less the finance arm on a small fixed range of price / book
gives what the market pays for the equipment business, on its latest and its average reported profit. It states no
fair value, picks no exit multiple and gives no buy or sell verdict.

Input file (figures in millions as filed; every figure must stand in a quote copied from the filing, and the tool
opens the page and looks for each quote itself; one figure that cannot be confirmed stops the run):
{"ticker": "DE", "fiscal_end": "2026-11-01", "url": "https://www.sec.gov/…",
 "figures": {"equipment_net_income": {"values": [3975, 4137, 6404], "quote": "…"}, "finance_net_income": {…},
             "finance_equity": {"values": [7077, 7069], "quote": "…"}, "equipment_debt": {…}, "equipment_cash": {…},
             "due_from_finance": {…}, "diluted_shares": {"values": [271.0], "quote": "…"},
             "shares_outstanding": {"values": [269615382], "quote": "… cover page, single shares …"}}}
Values run from the latest year back. Equipment profit needs at least three years; a cyclical's single year is not a
basis.
"""
from __future__ import annotations

import argparse
import asyncio
import json
import math
import re
import sys
from datetime import date
from pathlib import Path

from scout.jobs import analyst_record as rec

NEED = {"equipment_net_income": 3, "finance_net_income": 1, "finance_equity": 2, "equipment_debt": 1, "equipment_cash": 1,
        "due_from_finance": 1, "diluted_shares": 1, "shares_outstanding": 1}
POSITIVE = {"equipment_debt", "equipment_cash", "diluted_shares", "shares_outstanding"}
BOOK_RANGE = (0.8, 1.0, 1.2, 1.5)     # a sensitivity, fixed here; not an estimate of the right multiple
MAX_AGE = 400


NEGATIVE = r"(?:\(\s*\$?\s*|(?<![\w.,)])[-−–‑]\$?|(?<![\w.,)])\$[-−–‑])(?=\d)"
UNCLEAR = r"[-−–‑]\s+\$?\s*\d"          # "income - 500": a minus or a dash


def signed(text: str, mark: str = " 000000") -> str:
    """Negative figures marked inside the number: the page comparison keeps letters and digits only and would lose the
    sign, so -500 becomes 000000500, which is not the 500 of a quote that left the minus out."""
    return re.sub(NEGATIVE, mark, text)


def validate(d: dict, page: str | None, today: date) -> list[str]:
    from scout.jobs.analyst_source import status_of

    bad = []
    if page is None:
        return ["申报页面打不开，不能计算"]
    age = (today - date.fromisoformat(d["fiscal_end"])).days
    if not 0 <= age <= MAX_AGE:
        bad.append(f"财年末 {d['fiscal_end']} 距今 {age} 天，不是最近一份年报")
    end = date.fromisoformat(d["fiscal_end"])
    if f"{end:%B} {end.day}, {end.year}" not in re.sub(r"\s+", " ", page):
        bad.append(f"申报页面里没有财年末 {d['fiscal_end']}")
    if "in millions" not in page.lower():
        bad.append("申报页面没有写明单位是百万美元")
    for k, n in NEED.items():
        f = d["figures"].get(k)
        if not f:
            bad.append(f"缺 {k}")
            continue
        vals = f.get("values") or []
        if len(vals) < n or not all(isinstance(v, (int, float)) and math.isfinite(v) for v in vals):
            bad.append(f"{k} 至少要 {n} 个有效数字")
            continue
        # (7,077) is a negative number in a filing; the sign is part of the figure
        if re.search(UNCLEAR, f.get("quote", "")):
            bad.append(f"{k} 的引文里有横线加空格再加数字，分不清是不是负号：换一段引文")
            continue
        quoted = [float(x.replace(",", "")) * (-1 if neg else 1)
                  for neg, x in re.findall(r"(neg)?(\d[\d,]*(?:\.\d+)?)", signed(f.get("quote", ""), " neg"))]
        if k in POSITIVE and any(v < 0 for v in vals):
            bad.append(f"{k} 不应为负")
            continue
        # shown values may be sums of quoted lines only when the parts are given
        parts = f.get("parts")
        if parts:
            if any(abs(sum(p) - v) > 1e-6 for p, v in zip(parts, vals)) or len(parts) != len(vals):
                bad.append(f"{k} 的分项加总不等于所填数字")
            need = [x for p in parts for x in p]
        else:
            need = list(vals)
        if any(not any(abs(q - v) < 1e-6 for q in quoted) for v in need):
            bad.append(f"{k} 的数字（含正负号）不在引文里")
        elif not parts and not in_order(vals, quoted):
            bad.append(f"{k} 的年份顺序与引文不同（应从最近年起）")
        elif status_of(signed(f["quote"]), signed(page))[0] != "verified":
            bad.append(f"{k} 的引文（含正负号）在申报页面里找不到")
    return bad


def in_order(vals: list, quoted: list) -> bool:
    i = 0
    for v in vals:
        while i < len(quoted) and abs(quoted[i] - v) >= 1e-6:
            i += 1
        if i == len(quoted):
            return False
        i += 1
    return True


def compute(d: dict, price: float) -> dict:
    f = {k: v["values"] for k, v in d["figures"].items()}
    count = f["shares_outstanding"][0] / 1e6         # the cover page counts single shares
    if not 0.8 <= count / f["diluted_shares"][0] <= 1.1:
        raise SystemExit("不计算：封面流通股数与稀释股数相差过大，查单位、拆股和股份类别")
    cap = price * count
    eq, latest = f["equipment_net_income"], f["equipment_net_income"][0]
    mean = sum(eq) / len(eq)
    net_debt = f["equipment_debt"][0] - f["equipment_cash"][0] - f["due_from_finance"][0]
    rows = []
    for pb in BOOK_RANGE:
        left = cap - pb * f["finance_equity"][0]
        rows.append({"金融子公司市净率": pb, "金融子公司价值": pb * f["finance_equity"][0], "设备业务隐含股权价值": left,
                     "÷ 最近一年利润": left / latest if latest > 0 else None, f"÷ {len(eq)} 年平均利润": left / mean if mean > 0 else None})
    return {"ticker": d["ticker"], "财年末": d["fiscal_end"], "价格": price, "流通股数（百万，年报封面）": count, "市值（百万）": cap,
            "按稀释股数的市值（百万，敏感性）": price * f["diluted_shares"][0],
            "金融子公司 ROE": f["finance_net_income"][0] / (sum(f["finance_equity"][:2]) / 2),
            "设备业务利润（最近年起）": eq, "设备业务净负债（扣除金融子公司欠款）": net_debt, "隐含倍数": rows,
            "说明": "反推，不是目标价：市净率是固定的敏感性范围；倍数是设备业务股权价值 ÷ 归母净利润，已含其净负债的影响；"
                  "平均利润只是已报告年份的平均，不等于周期中值；股数是年报封面日期的流通股数，之后的回购或增发不在内；数字属于哪个分部由人对照年报栏目确认"}


def main(argv: list[str] | None = None) -> int:
    from scout.jobs import analyst_source

    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument("input", type=Path)
    ap.add_argument("--price", type=float, required=True)
    a = ap.parse_args(argv)
    d = json.loads(a.input.read_text(encoding="utf-8"))
    if not math.isfinite(a.price) or a.price <= 0:
        raise SystemExit("--price 无效")
    bad = validate(d, asyncio.run(analyst_source.fetch(d["url"])), rec.ny_now().date())
    if bad:
        raise SystemExit("不计算：" + "；".join(bad))
    r = {"made": rec.ny_now().isoformat(timespec="seconds"), "来源": d["url"], "输入文件": str(a.input), **compute(d, a.price)}
    out = rec.JOURNAL / "data" / f"parts_{d['ticker']}_{rec.ny_now():%Y-%m-%d_%H%M%S_%f}.json"
    rec.write_atomic(out, json.dumps(r, ensure_ascii=False, indent=1))
    print(json.dumps(r, ensure_ascii=False, indent=1))
    print(f"数据：{out}")
    return 0


if __name__ == "__main__":
    sys.exit(main())

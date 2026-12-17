"""Implied expectations and earnings quality from SEC XBRL company facts (read-only, analyst tool).

    .venv/bin/python -m scout.jobs.implied_expectations TICKER PRICE [--cik N] [--r 0.08,0.09,0.10]

What the current price requires (Mauboussin & Rappaport, reverse DCF), never a target price:
  A. Equity model (works for companies with a finance arm, e.g. DE): net income grows g for 10 years, then 2.5 %;
     the cash returned to owners each year is NI x (1 - g / ROE) (growth needs reinvestment at the company's ROE).
     Solved for the g that makes the value per share equal the price. Run on TTM net income and on the
     current revenue times the median historical net margin.
  B. Equity cash-flow proxy (skipped with --no-fcf): revenue grows at a fixed margin under zero net borrowing.
     Compare OCF - capex, with and without an SBC charge, to equity market value.
Discount rates are inputs (cost of equity), shown as a grid; the user picks, the script does not.

Earnings quality (Penman, Schilit): cash conversion, accruals, receivables / inventory vs revenue, SBC, net
dilution after buybacks, capex vs depreciation. Descriptive only (Scout tested accruals as a ranker).

Source: https://data.sec.gov/api/xbrl/companyfacts/CIK##########.json (as filed; latest filing per period).
"""
from __future__ import annotations

import argparse
import json
import math
import statistics
import urllib.request
from datetime import date

UA = {"User-Agent": "scout-analyst research contact@example.com"}
CIKS = {"ULTA": 1403568, "DE": 315189, "COO": 711404, "UBER": 1543151, "DOCU": 1261333}
TERMINAL_G = 0.025
YEARS = 10

FLOW = {
    "revenue": ["Revenues", "RevenueFromContractWithCustomerExcludingAssessedTax", "SalesRevenueNet"],
    "net_income": ["NetIncomeLoss", "NetIncomeLossAvailableToCommonStockholdersBasic"],
    "ocf": ["NetCashProvidedByUsedInOperatingActivities"],
    "capex": ["PaymentsToAcquirePropertyPlantAndEquipment"],
    "sbc": ["ShareBasedCompensation", "AllocatedShareBasedCompensationExpense"],
    "buybacks": ["PaymentsForRepurchaseOfCommonStock"],
    "dna": ["DepreciationDepletionAndAmortization", "DepreciationAndAmortization", "DepreciationAmortizationAndAccretionNet"],
    "diluted_shares": ["WeightedAverageNumberOfDilutedSharesOutstanding"],
}
STOCK = {
    "equity": ["StockholdersEquity"],
    "assets": ["Assets"],
    "receivables": ["AccountsReceivableNetCurrent", "ReceivablesNetCurrent"],
    "inventory": ["InventoryNet"],
}


def cik_for(ticker: str) -> int:
    if ticker in CIKS:
        return CIKS[ticker]
    req = urllib.request.Request("https://www.sec.gov/files/company_tickers.json", headers=UA)
    with urllib.request.urlopen(req, timeout=60) as r:
        for row in json.load(r).values():
            if row["ticker"].upper() == ticker:
                return int(row["cik_str"])
    raise SystemExit(f"no CIK for {ticker}")


def fetch(cik: int) -> dict:
    url = f"https://data.sec.gov/api/xbrl/companyfacts/CIK{cik:010d}.json"
    with urllib.request.urlopen(urllib.request.Request(url, headers=UA), timeout=60) as r:
        return json.load(r)


def d(s: str) -> date:
    return date.fromisoformat(s)


def entries(facts: dict, names: list[str], unit_hint: str = "USD") -> tuple[str | None, list[dict]]:
    """One row per (start, end), the latest filing, from the concepts in priority order: a period missing in the
    first concept is filled from the next (companies switch tags, e.g. Revenues -> RevenueFromContract... after
    2018, so the first tag alone can stop years ago). The name returned lists every concept that contributed."""
    merged: dict = {}
    used = []
    for name in names:
        node = facts["facts"].get("us-gaap", {}).get(name)
        if not node or unit_hint not in node["units"]:
            continue
        best: dict = {}
        for e in node["units"][unit_hint]:
            if e.get("form") not in ("10-K", "10-Q", "10-K/A", "10-Q/A"):
                continue
            key = (e.get("start"), e["end"])
            if key not in best or e["filed"] > best[key]["filed"]:
                best[key] = e
        new = {k: v for k, v in best.items() if k not in merged}
        if new:
            merged.update(new)
            used.append(name)
    if not merged:
        return None, []
    return "+".join(used), sorted(merged.values(), key=lambda e: e["end"])


def dur(e: dict) -> int:
    return (d(e["end"]) - d(e["start"])).days


def annuals(rows: list[dict]) -> list[dict]:
    return [e for e in rows if e.get("start") and 350 <= dur(e) <= 380]


def ttm(rows: list[dict]) -> tuple[float | None, str | None]:
    """Latest annual + latest year-to-date - same year-to-date a year earlier."""
    if not rows:
        return None, None
    latest = max(rows, key=lambda e: (e["end"], -dur(e) if e.get("start") else 0))
    if not latest.get("start"):
        return None, None
    if 350 <= dur(latest) <= 380:
        return latest["val"], latest["end"]
    ytd = max((e for e in rows if e["end"] == latest["end"] and e.get("start")), key=dur)
    prior = [e for e in rows if e.get("start") and abs(dur(e) - dur(ytd)) <= 10
             and 350 <= (d(ytd["end"]) - d(e["end"])).days <= 380]
    ann = [e for e in annuals(rows) if d(e["end"]) < d(ytd["end"]) and (d(ytd["end"]) - d(e["end"])).days < 370]
    if not prior or not ann:
        return None, None
    return ann[-1]["val"] + ytd["val"] - prior[-1]["val"], ytd["end"]


def latest_instant(rows: list[dict], before_days: int = 0, at: str | None = None) -> dict | None:
    """Latest balance-sheet value; with `at`, only a value dated within 100 days of it (no stale concepts)."""
    inst = [e for e in rows if not e.get("start")]
    if at:
        inst = [e for e in inst if abs((d(at) - d(e["end"])).days) <= 100]
    if not inst:
        return None
    if not before_days:
        return inst[-1]
    end = d(inst[-1]["end"])
    older = [e for e in inst if 350 <= (end - d(e["end"])).days <= 380]
    return older[-1] if older else None


def solve(f, lo=-0.5, hi=1.0) -> float | None:
    """g with f(g) = 0 by bisection; None when the price is outside the range."""
    flo, fhi = f(lo), f(hi)
    if not math.isfinite(flo) or not math.isfinite(fhi) or lo >= hi or flo * fhi > 0:
        return None
    for _ in range(100):
        mid = (lo + hi) / 2
        fm = f(mid)
        if flo * fm <= 0:
            hi = mid
        else:
            lo, flo = mid, fm
    return (lo + hi) / 2


def equity_value(ni0: float, roe: float, g: float, r: float, mature_roe: float | None = None) -> float:
    terminal_roe = roe if mature_roe is None else mature_roe
    pv, ni = 0.0, ni0
    for t in range(1, YEARS + 1):
        ni *= 1 + g
        period_roe = roe + (terminal_roe - roe) * t / YEARS
        pv += ni * (1 - g / period_roe) / (1 + r) ** t
    tv = ni * (1 + TERMINAL_G) * (1 - TERMINAL_G / terminal_roe) / (r - TERMINAL_G)
    return pv + tv / (1 + r) ** YEARS


def implied_equity_growth(base: float, roe: float, rate: float, market_cap: float,
                          mature_roe: float | None = None) -> float | None:
    lowest_roe = roe if mature_roe is None else min(roe, mature_roe)
    if base <= 0 or lowest_roe <= TERMINAL_G or rate <= TERMINAL_G:
        return None
    lo, hi = -0.5, min(0.6, lowest_roe * 0.99)

    def residual(g: float) -> float:
        return equity_value(base, roe, g, rate, mature_roe) - market_cap

    # Payout falls as growth rises. Detect multiple crossings before bisecting.
    points = [lo + (hi - lo) * i / 128 for i in range(129)]
    values = [residual(g) for g in points]
    roots = [g for g, v in zip(points, values) if v == 0]
    crossings = [(a, b) for a, b, va, vb in zip(points, points[1:], values, values[1:]) if va * vb < 0]
    if len(roots) + len(crossings) != 1:
        return None
    return roots[0] if roots else solve(residual, *crossings[0])


def fcf_equity_value(rev0: float, margin: float, g: float, r: float) -> float:
    pv, rev = 0.0, rev0
    for t in range(1, YEARS + 1):
        rev *= 1 + g
        pv += rev * margin / (1 + r) ** t
    tv = rev * (1 + TERMINAL_G) * margin / (r - TERMINAL_G)
    return pv + tv / (1 + r) ** YEARS


def pct(x: float | None, digits: int = 1) -> str:
    return "n/a" if x is None else f"{x * 100:.{digits}f}%"


def cagr(series: list[dict], years: int) -> float | None:
    if len(series) <= years or series[-1 - years]["val"] <= 0 or series[-1]["val"] <= 0:
        return None
    elapsed = (d(series[-1]["end"]) - d(series[-1 - years]["end"])).days / 365.2425
    if abs(elapsed - years) > 0.1:
        return None
    return (series[-1]["val"] / series[-1 - years]["val"]) ** (1 / years) - 1


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("ticker")
    ap.add_argument("price", type=float)
    ap.add_argument("--cik", type=int)
    ap.add_argument("--r", default="0.08,0.09,0.10", help="costs of equity to show")
    ap.add_argument("--mature-roe", type=float, help="optional year-10 and terminal ROE as a decimal, e.g. 0.15")
    ap.add_argument("--no-fcf", action="store_true", help="skip the equity cash-flow proxy (finance arms, material debt changes)")
    ap.add_argument("--json", action="store_true", help="append one machine-readable result line")
    ap.add_argument("--market-cap", type=float, help="verified equity market value in USD at the quoted price")
    a = ap.parse_args()
    t = a.ticker.upper()
    facts = fetch(a.cik or cik_for(t))
    rates = [float(x) for x in a.r.split(",")]
    if not all(math.isfinite(r) and r > TERMINAL_G for r in rates):
        ap.error("discount rates must exceed terminal growth (2.5%)")
    if a.mature_roe is not None and not (math.isfinite(a.mature_roe) and a.mature_roe > TERMINAL_G):
        ap.error("mature ROE must be finite and exceed terminal growth (2.5%)")
    if not math.isfinite(a.price) or a.price <= 0 or (
        a.market_cap is not None and (not math.isfinite(a.market_cap) or a.market_cap <= 0)
    ):
        ap.error("price and supplied market cap must be finite and positive")

    flow = {k: entries(facts, v, "shares" if k == "diluted_shares" else "USD") for k, v in FLOW.items()}
    stock = {k: entries(facts, v) for k, v in STOCK.items()}
    cover = facts["facts"].get("dei", {}).get("EntityCommonStockSharesOutstanding", {}).get("units", {}).get("shares", [])
    shares_row = max(cover, key=lambda e: e["end"]) if cover else None

    out: dict = {"ticker": t, "price": a.price, "source": "SEC XBRL companyfacts", "concepts": {}}
    tt = {}
    for k, (name, rows) in flow.items():
        out["concepts"][k] = name
        tt[k] = ttm(rows)
    ann = {k: annuals(rows) for k, (_, rows) in flow.items()}
    shares = shares_row["val"] if shares_row else None
    mcap = a.market_cap if a.market_cap is not None else a.price * shares if shares else None

    print(f"== {t} @ {a.price}  (SEC XBRL companyfacts; TTM to {tt['revenue'][1]})")
    if not mcap:
        raise SystemExit("Market cap unavailable. Supply a verified --market-cap.")
    basis = "user-supplied market cap" if a.market_cap is not None else f"provisional: {shares:,.0f} cover-page shares dated {shares_row['end']}; verify split/share classes"
    print(f"market value ${mcap / 1e9:.2f}B ({basis})")
    rev, ni, ocf, capex = (tt[k][0] for k in ("revenue", "net_income", "ocf", "capex"))
    required = ("revenue", "net_income", "ocf", "capex")
    dates = {tt[k][1] for k in required}
    if None in dates or len(dates) != 1 or rev <= 0:
        raise SystemExit(f"Missing or mismatched core TTM periods: {[(k, tt[k][1]) for k in required]}")
    print(f"TTM revenue ${rev / 1e9:.2f}B  net income ${ni / 1e9:.3f}B  OCF ${ocf / 1e9:.3f}B  capex ${capex / 1e9:.3f}B")
    eq_rows = stock["equity"][1]
    eq_now = latest_instant(eq_rows)
    eq_prev = latest_instant(eq_rows, 365)
    avg_eq = None
    if eq_now and eq_prev and eq_now["end"] == tt["net_income"][1] and min(eq_now["val"], eq_prev["val"]) > 0:
        avg_eq = (eq_now["val"] + eq_prev["val"]) / 2
    roe = ni / avg_eq if avg_eq is not None else None
    print(f"ROE TTM {pct(roe)}  P/E {f'{mcap / ni:.1f}' if ni > 0 else 'n/a'}")

    # history
    r_ann, n_ann = ann["revenue"], ann["net_income"]
    print("\nfiscal years (revenue / net income, $B):")
    for e in r_ann[-10:]:
        n = next((x["val"] for x in n_ann if x["end"] == e["end"]), None)
        print(f"  {e['end']}  {e['val'] / 1e9:7.2f}  {'' if n is None else f'{n / 1e9:6.3f}'}")
    print(f"revenue CAGR 5y {pct(cagr(r_ann, 5))}  10y {pct(cagr(r_ann, 10))}"
          f"   net income CAGR 5y {pct(cagr(n_ann, 5))}  10y {pct(cagr(n_ann, 10))}")
    annual_revenue = {x["end"]: x["val"] for x in r_ann}
    net_margins = [x["val"] / annual_revenue[x["end"]] for x in n_ann[-10:] if annual_revenue.get(x["end"], 0) > 0]
    normal_ni = rev * statistics.median(net_margins) if len(net_margins) >= 5 else None

    # A. equity model
    roes = []
    for n in n_ann[-5:]:
        e1 = next((x["val"] for x in eq_rows if x["end"] == n["end"] and not x.get("start")), None)
        e0 = next((x["val"] for x in eq_rows if not x.get("start") and 350 <= (d(n["end"]) - d(x["end"])).days <= 380), None)
        if e1 is not None and e0 is not None and min(e1, e0) > 0:
            roes.append(n["val"] / ((e1 + e0) / 2))
    roe_med = statistics.median(roes) if roes else None
    print(f"\nA. equity model: g on net income for {YEARS} years, then {pct(TERMINAL_G)}; payout = 1 - g/ROE")
    print(f"  ROE TTM {pct(roe)}; fiscal-year ROE last 5: {', '.join(pct(x) for x in roes)} (median {pct(roe_med)})")
    print("  'n/a' = no unique solution found in the search range or unsuitable inputs")
    bases = [("TTM net income", ni)]
    if normal_ni is not None:
        bases.append((f"TTM revenue x median net margin ({len(net_margins)} fiscal years)", normal_ni))
    out["equity_model"] = []
    for label, base in bases:
        for rl, rv in (("ROE TTM", roe), ("ROE 5y median", roe_med)):
            if rv is None or (rl != "ROE TTM" and roe is not None and abs(rv - roe) < 0.005):
                continue
            cells = [implied_equity_growth(base, rv, r, mcap) for r in rates]
            out["equity_model"].append({"base": label, "roe": rl, "implied_g": dict(zip(map(str, rates), cells))})
            print(f"  {label + ', ' + rl:46s} " + "  ".join(f"r {pct(r, 0)}: {pct(g)}" for r, g in zip(rates, cells)))
            if a.mature_roe is not None and a.mature_roe < rv:
                fade = [implied_equity_growth(base, rv, r, mcap, a.mature_roe) for r in rates]
                out["equity_model"][-1]["roe_fade"] = {
                    "start_roe": rv, "mature_roe": a.mature_roe, "implied_g": dict(zip(map(str, rates), fade)),
                }
                print(f"    ROE fades {pct(rv)} to {pct(a.mature_roe)} by year {YEARS}: "
                      + "  ".join(f"r {pct(r, 1)}: {pct(g)}" for r, g in zip(rates, fade)))
            elif a.mature_roe is not None:
                print("    ROE fade: n/a (mature ROE must be below the starting ROE)")

    # B. Equity cash-flow proxy
    if not a.no_fcf:
        print("\nB. Equity cash-flow proxy: zero net borrowing; fixed margin; discount at cost of equity to market cap")
        out["fcf_model"] = []
        for sbc_adjusted in (False, True):
            keys = ("ocf", "capex", "sbc") if sbc_adjusted else ("ocf", "capex")
            label = "OCF - capex - SBC" if sbc_adjusted else "OCF - capex"
            margins = []
            annual_inputs = [{x["end"]: x["val"] for x in ann[k]} for k in keys]
            for e in r_ann[-5:]:
                if e["val"] <= 0 or not all(e["end"] in rows for rows in annual_inputs):
                    continue
                cash, *charges = [rows[e["end"]] for rows in annual_inputs]
                margins.append((cash - sum(charges)) / e["val"])
            bases = []
            if all(tt[k][1] == tt["revenue"][1] for k in keys):
                cash, *charges = [tt[k][0] for k in keys]
                bases.append(("TTM", (cash - sum(charges)) / rev))
            if len(margins) >= 3:
                bases.append((f"median ({len(margins)} fiscal years)", statistics.median(margins)))
            if not bases:
                print(f"  {label}: n/a (missing aligned data)")
            for period, margin in bases:
                cells = [solve(lambda g: fcf_equity_value(rev, margin, g, r) - mcap) if margin > 0 else None for r in rates]
                out["fcf_model"].append({"margin": f"{label} {period}", "value": margin, "implied_g": dict(zip(map(str, rates), cells))})
                print(f"  {label} {period} ({pct(margin)}): " + "  ".join(f"r {pct(r, 1)}: {pct(g)}" for r, g in zip(rates, cells)))

    # quality
    print("\nearnings quality (descriptive):")
    q = {}
    q["cash_conversion_ttm"] = ocf / ni if ni > 0 else None
    conv = [next((o["val"] for o in ann["ocf"] if o["end"] == n["end"]), None) for n in n_ann[-5:]]
    conv = [c / n["val"] for c, n in zip(conv, n_ann[-5:]) if c is not None and n["val"] > 0]
    q["cash_conversion_5y_median"] = statistics.median(conv) if conv else None
    print("  OCF / net income: TTM {}  5-year median {}".format(
        *(f"{q[k]:.2f}" if q[k] is not None else "n/a" for k in ("cash_conversion_ttm", "cash_conversion_5y_median"))
    ))
    a_rows = stock["assets"][1]
    acc = []
    for n in n_ann[-3:]:
        o = next((x["val"] for x in ann["ocf"] if x["end"] == n["end"]), None)
        a1 = next((x["val"] for x in a_rows if x["end"] == n["end"] and not x.get("start")), None)
        a0 = next((x["val"] for x in a_rows if not x.get("start") and 350 <= (d(n["end"]) - d(x["end"])).days <= 380), None)
        if o is not None and a1 and a0:
            acc.append((n["end"][:4], (n["val"] - o) / ((a1 + a0) / 2)))
    q["accruals"] = acc
    print("  accruals (NI - OCF) / avg assets: " + ", ".join(f"{y} {pct(v)}" for y, v in acc))
    for k in ("receivables", "inventory"):
        now, prev = latest_instant(stock[k][1]), latest_instant(stock[k][1], 365)
        if now and prev and prev["val"]:
            grow = now["val"] / prev["val"] - 1
            q[f"{k}_yoy"] = grow
            print(f"  {k} y/y {pct(grow)} ({prev['end']} -> {now['end']})")
    rev_rows = flow["revenue"][1]
    r_now = ttm(rev_rows)[0]
    rev_end = d(tt["revenue"][1])
    r_prev, prev_end = ttm([e for e in rev_rows if (rev_end - d(e["end"])).days >= 350])
    if r_prev and 350 <= (rev_end - d(prev_end)).days <= 380:
        q["revenue_ttm_yoy"] = r_now / r_prev - 1
        print(f"  revenue TTM y/y {pct(q['revenue_ttm_yoy'])}")
    sbc, sbc_end = tt["sbc"]
    bb = tt["buybacks"][0]
    if sbc_end is not None and sbc_end != tt["revenue"][1]:
        q["sbc_status"] = "period_mismatch"
        print(f"  SBC 期间不一致，未计算（SBC {sbc_end}，收入 {tt['revenue'][1]}）")
    elif sbc is None:
        q["sbc_status"] = "insufficient_ttm_data"
        print("  SBC TTM 数据不足，未计算")
    else:
        q["sbc_status"] = "ok"
        q["sbc_pct_revenue"] = sbc / rev
        print(f"  SBC TTM ${sbc / 1e6:.0f}M = {pct(sbc / rev, 2)} of revenue, {pct(sbc / ni if ni > 0 else None)} of net income")
    if bb is not None:
        print(f"  buybacks TTM ${bb / 1e9:.2f}B = {pct(bb / mcap)} of market value")
    ds = ann["diluted_shares"]
    if len(ds) >= 4:
        q["diluted_shares_3y"] = ds[-1]["val"] / ds[-4]["val"] - 1
        print(f"  diluted shares {ds[-4]['end'][:4]} -> {ds[-1]['end'][:4]}: {pct(q['diluted_shares_3y'])}")
    dna = tt["dna"][0]
    if dna and tt["dna"][1] == tt["capex"][1]:
        q["capex_to_dna"] = capex / dna
        print(f"  capex / D&A TTM {capex / dna:.2f}")
    out["quality"] = q
    print("\nconcepts used: " + ", ".join(f"{k}={v}" for k, v in out["concepts"].items()))
    if a.json:
        out.update(market_cap=mcap, market_cap_basis=basis, ttm_end=tt["revenue"][1], terminal_growth=TERMINAL_G)
        print(json.dumps(out))


if __name__ == "__main__":
    main()

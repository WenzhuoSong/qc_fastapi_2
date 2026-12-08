"""Screen Scout's research pool: growth the price requires vs the company's own record (read-only, analyst tool).

    railway run -s Postgres .venv/bin/python -m scout.jobs.prod_read scout/jobs/implied_screen.py [r]

Screen non-financial, non-real-estate stocks with at least 24 aligned consecutive quarters and a recent ownership snapshot.
Calculate the growth the close implies at the base cost of equity (default 9%) and +/- 1 percentage point,
using trailing earnings and current revenue times the five-year median net margin. Rank by the smallest
historical earnings-growth gap across the scenarios within separate five- and ten-year groups. A research lead list, never a
signal: Scout's value / quality screens did not pass its gate. Writes journal/data/implied_screen_<date>.json.
"""
from __future__ import annotations

import asyncio
import json
import math
import statistics
import sys
from collections import Counter, defaultdict
from datetime import date
from pathlib import Path

from scout.jobs import implied_expectations as ie  # noqa: E402

from scout import db  # noqa: E402

from scout.valuation import CHECK, FRESH  # noqa: E402

METRICS = ["revenue", "net_income", "operating_cash_flow", "equity"]
SNAPSHOT_MAX_AGE_DAYS = 5


def trailing_at(rows: dict, ends: list, back: int = 0) -> float | None:
    window = ends[len(ends) - back - 4:len(ends) - back]
    if len(window) != 4 or not all(end in rows for end in window):
        return None
    return sum(rows[end]["value"] for end in window)


def consecutive(rows: list[dict]) -> bool:
    return all(abs((b["period_start"] - a["period_end"]).days) <= 1 for a, b in zip(rows, rows[1:]))


async def main(base_rate: float) -> None:
    rates = [base_rate - 0.01, base_rate, base_rate + 0.01]
    pool = [r["ticker"] for r in await db.fetch_all(
        "SELECT ticker FROM scout.instruments WHERE kind = 'stock' AND in_scan")]
    rows = await db.fetch_all(
        """WITH closes AS (
               SELECT ticker, max(date) AS price_date FROM scout.bars_daily
               WHERE ticker = ANY(:t) AND date >= current_date - 10 GROUP BY ticker
           )
           SELECT DISTINCT ON (f.ticker, f.metric, f.period_end)
                  f.ticker, f.metric, f.period_start, f.period_end, f.value
           FROM scout.financials f JOIN closes c ON c.ticker = f.ticker
           WHERE f.metric = ANY(:m) AND f.period_end >= '2014-01-01'
             AND f.filed < c.price_date AND f.unit = 'USD'
           ORDER BY f.ticker, f.metric, f.period_end, f.filed DESC""",
        {"t": pool, "m": METRICS},
    )
    closes = {r["ticker"]: (r["close"], r["date"]) for r in await db.fetch_all(
        """SELECT DISTINCT ON (ticker) ticker, date, close FROM scout.bars_daily WHERE ticker = ANY(:t)
           AND date >= current_date - 10 ORDER BY ticker, date DESC""", {"t": pool})}
    info = {r["ticker"]: r for r in await db.fetch_all(
        "SELECT ticker, name, sector, industry FROM scout.instruments WHERE ticker = ANY(:t)", {"t": pool})}
    ownership = defaultdict(list)
    for row in await db.fetch_all(
        """SELECT ticker, asof, payload FROM scout.research_snapshots
           WHERE kind = 'ownership' AND ticker = ANY(:t) AND asof >= current_date - 15
           ORDER BY ticker, asof DESC""", {"t": pool}):
        ownership[row["ticker"]].append(row)

    data: dict = defaultdict(lambda: defaultdict(list))
    for r in rows:
        data[r["ticker"]][r["metric"]].append(r)
    out = []
    excluded = {}
    for t in sorted(pool):
        m = data[t]
        sector = (info.get(t, {}).get("sector") or "").lower()
        if not sector or sector in {"financials", "financial services", "real estate"}:
            excluded[t] = "unsupported_or_missing_sector"
            continue
        if t not in closes:
            excluded[t] = "missing_recent_close"
            continue
        q = {}
        for k in ("revenue", "net_income", "operating_cash_flow"):
            q[k] = [r for r in m[k] if r["period_start"] and 80 <= (r["period_end"] - r["period_start"]).days <= 100]
        by_end = {k: {x["period_end"]: x for x in series} for k, series in q.items()}
        if not all(by_end[k] for k in ("net_income", "revenue")):
            excluded[t] = "missing_quarterly_income_or_revenue"
            continue
        if max(by_end["net_income"]) != max(by_end["revenue"]):
            excluded[t] = "latest_quarters_misaligned"
            continue
        ends = sorted(by_end["net_income"].keys() & by_end["revenue"].keys())[-44:]
        for horizon in (10, 5):
            window = ends[-(4 * horizon + 4):]
            if len(window) == 4 * horizon + 4 and all(
                consecutive([by_end[k][end] for end in window]) for k in ("net_income", "revenue")
            ):
                ends = window
                break
        else:
            excluded[t] = "fewer_than_24_aligned_consecutive_quarters"
            continue
        price, pdate = closes[t]
        if not price or price <= 0 or (pdate - ends[-1]).days > FRESH["quarter"]:
            excluded[t] = "invalid_close_or_stale_financials"
            continue
        ni_hist = [trailing_at(by_end["net_income"], ends, 4 * y) for y in range(horizon + 1)]
        rev_hist = [trailing_at(by_end["revenue"], ends, 4 * y) for y in range(horizon + 1)]
        ni, rev = ni_hist[0], rev_hist[0]
        ocf = trailing_at(by_end["operating_cash_flow"], ends)
        eq = {r["period_end"]: r["value"] for r in m["equity"] if not r["period_start"]}
        roes = []
        for y in range(5):
            e1 = ends[-1 - 4 * y]
            e0 = ends[-5 - 4 * y]
            if e1 in eq and e0 in eq and eq[e1] > 0 and eq[e0] > 0 and ni_hist[y] is not None:
                roes.append(ni_hist[y] / ((eq[e1] + eq[e0]) / 2))
        if ni <= 0 or rev <= 0 or len(roes) < 3:
            excluded[t] = "nonpositive_earnings_or_revenue_or_insufficient_roe"
            continue
        roe = statistics.median(roes)
        if roe <= 0.06:
            excluded[t] = "median_roe_at_or_below_6pct"
            continue
        conv = [cash / ni_hist[y] for y in range(5)
                if ni_hist[y] > 0 and (cash := trailing_at(by_end["operating_cash_flow"], ends, 4 * y)) is not None]
        conversion = statistics.median(conv) if len(conv) >= 3 else None
        if ocf is None or conversion is None:
            excluded[t] = "insufficient_cash_conversion_history"
            continue
        if ocf <= 0 or conversion < 1:
            excluded[t] = "weak_cash_conversion"
            continue
        ni_yoy = ni / ni_hist[1] - 1 if ni_hist[1] > 0 else None
        if ni_yoy is None or ni_yoy >= 0.5:
            excluded[t] = "profit_spike_or_nonpositive_prior_profit"
            continue
        snapshot = next((row for row in ownership[t]
                         if 0 <= (pdate - row["asof"]).days <= SNAPSHOT_MAX_AGE_DAYS
                         and (payload := row["payload"] or {}).get("sharesOutstanding", 0)
                         and payload.get("marketCap", 0)), None)
        if snapshot is None:
            excluded[t] = "no_usable_ownership_snapshot_within_5_days"
            continue
        snap = snapshot["payload"]
        shares, reported_cap = snap.get("sharesOutstanding"), snap.get("marketCap")
        if not shares or not reported_cap or shares <= 0 or reported_cap <= 0:
            excluded[t] = "invalid_ownership_snapshot"
            continue
        mcap = price * shares
        if not CHECK[0] <= mcap / reported_cap <= CHECK[1]:
            excluded[t] = "market_cap_mismatch"
            continue

        def cagr(h, y):
            return (h[0] / h[y]) ** (1 / y) - 1 if y < len(h) and h[y] > 0 and h[0] > 0 else None

        revenue_cagr = cagr(rev_hist, horizon)
        if revenue_cagr is None or revenue_cagr < 0.03:
            excluded[t] = "revenue_cagr_below_3pct_or_unavailable"
            continue

        margins = [n / revenue for n, revenue in zip(ni_hist[:5], rev_hist[:5]) if revenue > 0]
        normal_ni = rev * statistics.median(margins) if len(margins) == 5 else 0
        ttm_grid = [ie.implied_equity_growth(ni, roe, rate, mcap) for rate in rates]
        normal_grid = [ie.implied_equity_growth(normal_ni, roe, rate, mcap) for rate in rates]
        g_ttm = ttm_grid[1]
        ni10 = cagr(ni_hist, 10)
        scenarios = ttm_grid + normal_grid
        ni_cagr = cagr(ni_hist, horizon)
        if ni_cagr is None or any(g is None for g in scenarios):
            excluded[t] = "no_comparable_earnings_growth_or_incomplete_model_grid"
            continue
        robust_gap = ni_cagr - max(scenarios)
        out.append({
            "ticker": t, "name": info.get(t, {}).get("name"), "sector": info.get(t, {}).get("sector"),
            "industry": info.get(t, {}).get("industry"), "close": price, "close_date": str(pdate),
            "mcap_b": round(mcap / 1e9, 2), "pe": round(mcap / ni, 1), "roe_5y_median": round(roe, 3),
            "g_required_ttm": None if g_ttm is None else round(g_ttm, 3),
            "g_required_normalized": normal_grid[1],
            "g_ttm_grid": ttm_grid, "g_normalized_grid": normal_grid,
            "market_cap_basis": "Yahoo snapshot shares outstanding x Scout close",
            "ownership_asof": str(snapshot["asof"]),
            "ownership_age_days": (pdate - snapshot["asof"]).days,
            "history_years": horizon,
            "ni_cagr_10y": None if ni10 is None else round(ni10, 3),
            "ni_cagr_5y": None if cagr(ni_hist, 5) is None else round(cagr(ni_hist, 5), 3),
            "rev_cagr_10y": None if cagr(rev_hist, 10) is None else round(cagr(rev_hist, 10), 3),
            "rev_cagr_5y": round(cagr(rev_hist, 5), 3) if cagr(rev_hist, 5) is not None else None,
            "rev_yoy": None if not rev_hist[1] else round(rev / rev_hist[1] - 1, 3),
            "ni_yoy": round(ni_yoy, 3),
            "ocf_to_ni_ttm": None if ocf is None else round(ocf / ni, 2),
            "ocf_to_ni_5y_median": round(conversion, 2),
            "cash_conversion_observations": len(conv),
            "gap": round(ni_cagr - g_ttm, 3),
            "robust_gap": robust_gap,
            "ttm_end": str(ends[-1]),
        })
    out.sort(key=lambda x: (-x["history_years"], -x["robust_gap"]))
    path = Path("journal/data") / f"implied_screen_{date.today()}.json"
    path.write_text(json.dumps({
        "r": base_rate, "rates": rates, "n": len(out), "pool": len(pool), "rows": out,
        "eligible_by_history_years": dict(Counter(row["history_years"] for row in out)),
        "excluded": excluded, "exclusion_counts": dict(Counter(excluded.values())),
    }, ensure_ascii=False, indent=1))
    print(path, len(out), "of", len(pool))


if __name__ == "__main__":
    r = float(sys.argv[1]) if len(sys.argv) > 1 else 0.09
    if not math.isfinite(r) or r - 0.01 <= ie.TERMINAL_G:
        raise SystemExit("All discount-rate scenarios must exceed terminal growth (2.5%).")
    asyncio.run(main(r))

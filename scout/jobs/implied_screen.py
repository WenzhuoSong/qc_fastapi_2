"""Screen Scout's research pool: growth the price requires vs the company's own record (read-only, analyst tool).

    railway run -s Postgres .venv/bin/python -m scout.jobs.prod_read scout/jobs/implied_screen.py [r]

Screen non-financial, non-real-estate stocks with at least 24 aligned consecutive quarters. Market value = Scout close x
Yahoo's shares outstanding when an ownership snapshot within 5 days agrees with Yahoo's market value; otherwise the
filed diluted share count (median of the last three periods, moved onto today's split basis with Yahoo's split
history) x the split-only close, kept only when it agrees with the latest quarter's net income / diluted EPS.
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
from datetime import date, timedelta
from pathlib import Path

from scout.jobs import implied_expectations as ie  # noqa: E402

from scout import db  # noqa: E402

from scout.valuation import CHECK, FRESH, as_of, shares, split_factor, versions  # noqa: E402

METRICS = ["revenue", "net_income", "operating_cash_flow", "equity"]
SNAPSHOT_MAX_AGE_DAYS = 5
PERIOD_DAYS = 2        # filers tag a quarter's start a day or two apart; of 23,807 quarters since 2020 only two differ by more


def trailing_at(rows: dict, ends: list, back: int = 0) -> float | None:
    window = ends[len(ends) - back - 4:len(ends) - back]
    if len(window) != 4 or not all(end in rows for end in window):
        return None
    return sum(rows[end]["value"] for end in window)


def consecutive(rows: list[dict]) -> bool:
    return all(abs((b["period_start"] - a["period_end"]).days) <= 1 for a, b in zip(rows, rows[1:]))


def same_periods(rows: dict, income: dict) -> tuple[dict, set]:
    """Cash flows measured over the same days as that quarter's net income, and the quarter ends where they are not: a longer
    cash-flow period counts days twice over four quarters and makes the conversion look better (seventh audit 2026-12-22)."""
    kept = {e: r for e, r in rows.items() if e in income and abs((r["period_start"] - income[e]["period_start"]).days) <= PERIOD_DAYS}
    return kept, {e for e in rows if e in income} - kept.keys()


async def share_inputs(tickers: list[str]):
    """Filed net income / diluted shares / diluted EPS and Yahoo's split-only closes with split dates."""
    from scout.data.yahoo import unadjusted_closes

    rows = await db.fetch_all(
        "SELECT ticker, metric, period_start, period_end, filed, value FROM scout.financials "
        "WHERE ticker = ANY(:t) AND metric IN ('net_income', 'shares_diluted', 'eps_diluted') "
        "AND period_end >= current_date - 1100", {"t": tickers})
    split_closes, splits = await unadjusted_closes(tickers, date.today() - timedelta(days=800))
    return versions([dict(r) for r in rows]), split_closes, splits


def filed_market_cap(t: str, fin: dict, split_closes, splits: dict, pdate: date):
    """(market value, basis fields) from the filed diluted share count, or the exclusion reason."""
    if split_closes is None or t not in split_closes.columns:
        return "no_snapshot_and_no_yahoo_split_history"
    series = split_closes[t].dropna()
    series = series[[d <= pdate for d in series.index]]
    if series.empty or series.index[-1] != pdate:
        return "no_snapshot_and_no_recent_split_only_close"
    n = shares(fin.get((t, "shares_diluted"), []), splits.get(t, []), pdate)
    if not n or n <= 0:
        return "no_snapshot_and_no_filed_diluted_shares"
    # Latest quarter with both figures (Q4 EPS is often only in the annual report): its NI / diluted EPS is the
    # filer's own share count, moved onto today's split basis like `n`.
    ni_q = {end: val for end, sp, val, _ in as_of(fin.get((t, "net_income"), []), pdate) if sp == "quarter"}
    check = None
    for end, sp, eps, filed in reversed(as_of(fin.get((t, "eps_diluted"), []), pdate)):
        if sp == "quarter" and end in ni_q and abs(eps) >= 0.1 and (ni_q[end] > 0) == (eps > 0):
            check = (end, ni_q[end] / eps * split_factor(splits.get(t, []), filed))
            break
    if check is None or (pdate - check[0]).days > FRESH["quarter"]:
        return "no_snapshot_and_share_check_unavailable"
    implied = check[1]
    if not CHECK[0] <= n / implied <= CHECK[1]:
        return "no_snapshot_and_shares_disagree_with_ni_over_eps"
    split_close = float(series.iloc[-1])
    if not math.isfinite(split_close) or split_close <= 0:
        return "invalid_split_only_close"
    return split_close * n, {
        "market_cap_basis": "filed diluted shares (median of 3 periods, split-adjusted) x Yahoo split-only close",
        "split_only_close": round(split_close, 2), "split_only_close_date": str(series.index[-1]),
        "shares_vs_ni_over_eps": round(n / implied, 3), "share_check_quarter": str(check[0]),
        "yahoo_splits_in_window": [[str(d), r] for d, r in splits.get(t, [])],
    }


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

    fallback = sorted(t for t in closes if not any(
        0 <= (closes[t][1] - row["asof"]).days <= SNAPSHOT_MAX_AGE_DAYS for row in ownership[t]))
    fin, split_closes, splits = await share_inputs(fallback) if fallback else ({}, None, {})

    data: dict = defaultdict(lambda: defaultdict(list))
    for r in rows:
        data[r["ticker"]][r["metric"]].append(r)
    from scout.market_filter import completed
    expected = completed()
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
        if pdate != expected:
            excluded[t] = "stale_or_unfinished_session"
            continue
        if not price or not math.isfinite(price) or price <= 0 or not 0 <= (pdate - ends[-1]).days <= FRESH["quarter"]:
            excluded[t] = "invalid_close_or_stale_financials"
            continue
        ni_hist = [trailing_at(by_end["net_income"], ends, 4 * y) for y in range(horizon + 1)]
        rev_hist = [trailing_at(by_end["revenue"], ends, 4 * y) for y in range(horizon + 1)]
        ni, rev = ni_hist[0], rev_hist[0]
        by_end["operating_cash_flow"], misfit = same_periods(by_end["operating_cash_flow"], by_end["net_income"])
        ocf = trailing_at(by_end["operating_cash_flow"], ends)
        eq = {r["period_end"]: r["value"] for r in m["equity"] if not r["period_start"]}
        roes = []
        for y in range(5):
            e1 = ends[-1 - 4 * y]
            e0 = ends[-5 - 4 * y]
            if e1 in eq and e0 in eq and eq[e1] > 0 and eq[e0] > 0 and ni_hist[y] is not None:
                roes.append(ni_hist[y] / ((eq[e1] + eq[e0]) / 2))
        if not all(x is not None and math.isfinite(x) for x in ni_hist + rev_hist + roes):
            excluded[t] = "nonfinite_financial_history"
            continue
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
            excluded[t] = "cash_flow_periods_do_not_match_income" if misfit & set(ends[-20:]) else "insufficient_cash_conversion_history"
            continue
        if not all(map(math.isfinite, conv)) or ocf <= 0 or conversion < 1:
            excluded[t] = "weak_cash_conversion"
            continue
        ni_yoy = ni / ni_hist[1] - 1 if ni_hist[1] > 0 else None
        if ni_yoy is None or ni_yoy >= 0.5:
            excluded[t] = "profit_spike_or_nonpositive_prior_profit"
            continue
        snapshot = next((row for row in ownership[t]
                         if 0 <= (pdate - row["asof"]).days <= SNAPSHOT_MAX_AGE_DAYS
                         and ((payload := row["payload"] or {}).get("sharesOutstanding") or 0) > 0
                         and (payload.get("marketCap") or 0) > 0
                         and CHECK[0] <= price * payload["sharesOutstanding"] / payload["marketCap"] <= CHECK[1]), None)
        if snapshot is not None:
            mcap = price * snapshot["payload"]["sharesOutstanding"]
            basis = {"market_cap_basis": "Yahoo snapshot shares outstanding x Scout close",
                     "ownership_asof": str(snapshot["asof"]), "ownership_age_days": (pdate - snapshot["asof"]).days}
        else:
            if ownership[t] and t not in fallback:
                excluded[t] = "ownership_snapshot_market_cap_mismatch"
                continue
            filed = filed_market_cap(t, fin, split_closes, splits, pdate)
            if isinstance(filed, str):
                excluded[t] = filed
                continue
            mcap, basis = filed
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
        fade = [ie.implied_equity_growth(x, roe, r, mcap, min(.15, roe)) for x in (ni, normal_ni) for r in rates]
        flags = []
        if any(x is None for x in fade):
            flags.append("roe_fade_unresolved")
        elif max(fade) >= ni_cagr:
            flags.append("gap_lost_under_roe_fade")
        if len(conv) < 5 or ocf < ni:
            flags.append("incomplete_or_weak_current_conversion")
        if ni_cagr > revenue_cagr + .05:
            flags.append("earnings_outpace_revenue_by_over_5pp")
        if robust_gap <= 0:
            flags.append("no_positive_robust_gap")
        out.append({
            "ticker": t, "name": info.get(t, {}).get("name"), "sector": info.get(t, {}).get("sector"),
            "industry": info.get(t, {}).get("industry"), "close": price, "close_date": str(pdate),
            "mcap_b": round(mcap / 1e9, 2), "pe": round(mcap / ni, 1), "roe_5y_median": round(roe, 3),
            "g_required_ttm": None if g_ttm is None else round(g_ttm, 3),
            "g_required_normalized": normal_grid[1],
            "g_ttm_grid": ttm_grid, "g_normalized_grid": normal_grid,
            **basis,
            "history_years": horizon, "review_flags": flags, "roe_fade_grid": fade,
            "roe_fade_endpoint": min(.15, roe),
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
    out.sort(key=lambda x: (-x["history_years"], bool(x["review_flags"]), -x["robust_gap"]))
    path = Path("journal/data") / f"implied_screen_{date.today()}.json"
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps({
        "expected_session": str(expected), "review_counts": dict(Counter(f for row in out for f in row["review_flags"])),
        "r": base_rate, "rates": rates, "n": len(out), "pool": len(pool), "rows": out,
        "eligible_by_history_years": dict(Counter(row["history_years"] for row in out)),
        "market_cap_basis_counts": dict(Counter(row["market_cap_basis"] for row in out)),
        "excluded": excluded, "exclusion_counts": dict(Counter(excluded.values())),
    }, ensure_ascii=False, indent=1))
    print(path, len(out), "of", len(pool))


if __name__ == "__main__":
    r = float(sys.argv[1]) if len(sys.argv) > 1 else 0.09
    if not math.isfinite(r) or r - 0.01 <= ie.TERMINAL_G:
        raise SystemExit("All discount-rate scenarios must exceed terminal growth (2.5%).")
    asyncio.run(main(r))

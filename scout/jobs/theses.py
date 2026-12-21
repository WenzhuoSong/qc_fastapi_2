"""Thesis cards (plan 2026-12-21): `python -m scout.jobs.theses add '<json>' | kpi-fail TICKER | list`.

add: {"ticker", "thesis", "pack", "also_high", "kpis": [{name, threshold, check_on}], "deadline", "backfilled",
"written_on"}; bear / base / bull are read from the valuation pack (`journal/data/valuation_<T>_*.json` made by
`scout.jobs.valuation`, r 9 %), never typed: a pack without the structure check or flagged for captive finance is
refused (value the parts first). An active card for the same stock is superseded (kept, never deleted).
kpi-fail: a report missed two or more business tests → exit 4 fires on the next to-do list. Writes production
when run there: only with the user's yes.
"""
from __future__ import annotations

import json
import sys
from datetime import date

from scout import db
from scout.jobs._run import run

REQUIRED = ("ticker", "thesis", "base", "bull")


def from_pack(card: dict) -> dict:
    """Fill bear / base / bull and source from the pack (2026-12-21 review: hand-typed values became rules)."""
    import hashlib
    from pathlib import Path

    path = Path(card["pack"])
    raw = path.read_bytes()
    pack = json.loads(raw)
    if (pack.get("ticker") or "").upper() != card["ticker"]:
        raise SystemExit(f"pack is for {pack.get('ticker')}, not {card['ticker']}")
    if "structure" not in pack:
        raise SystemExit("pack predates the captive-finance check: rerun scout.jobs.valuation")
    if (pack.get("structure") or {}).get("captive_finance"):
        raise SystemExit("captive finance: value the parts first; no card from consolidated scenarios")
    sc = pack.get("scenarios") or {}
    try:
        vals = {k: round(float(sc[k]["r9"]), 2) for k in ("bear", "base", "bull")}
    except (KeyError, TypeError):
        raise SystemExit("pack has no bear / base / bull scenario values")
    for k, v in vals.items():
        if card.get(k) is not None and abs(float(card[k]) / v - 1) > 0.005:
            raise SystemExit(f"{k} {card[k]} differs from the pack's {v}")
    card.update(vals)
    card["source"] = f"{path} sha256:{hashlib.sha256(raw).hexdigest()[:16]} scenarios:{sc.get('source', '默认')}"
    return card


def parse(raw: str) -> dict:
    card = json.loads(raw)
    missing = [k for k in ("ticker", "thesis", "pack") if card.get(k) in (None, "")]
    if missing:
        raise SystemExit(f"missing: {', '.join(missing)}")
    card["ticker"] = card["ticker"].upper()
    card = from_pack(card)
    if not card["bear"] < card["base"] < card["bull"]:
        raise SystemExit("values must rise: bear < base < bull")
    return card


async def add(card: dict) -> dict:
    await db.execute("UPDATE scout.stock_theses SET superseded_at = now() WHERE ticker = :t AND superseded_at IS NULL",
                     {"t": card["ticker"]})
    row = await db.execute_returning(
        """INSERT INTO scout.stock_theses (ticker, written_on, backfilled, thesis, bear, base, bull, also_high, kpis, deadline, source)
           VALUES (:ticker, :written_on, :backfilled, :thesis, :bear, :base, :bull, :also_high, CAST(:kpis AS JSONB), :deadline, :source)
           RETURNING id""",
        {"ticker": card["ticker"], "written_on": date.fromisoformat(card.get("written_on") or date.today().isoformat()),
         "backfilled": bool(card.get("backfilled")), "thesis": card["thesis"], "bear": card.get("bear"),
         "base": float(card["base"]), "bull": float(card["bull"]), "also_high": bool(card.get("also_high")),
         "kpis": db.jsonb(card.get("kpis") or []),
         "deadline": date.fromisoformat(card["deadline"]) if card.get("deadline") else None, "source": card.get("source")})
    return {"added": card["ticker"], "id": row["id"]}


async def kpi_fail(ticker: str) -> dict:
    await db.execute("UPDATE scout.stock_theses SET kpi_failed = true WHERE ticker = :t AND superseded_at IS NULL",
                     {"t": ticker.upper()})
    return {"kpi_failed": ticker.upper()}


async def listing() -> dict:
    rows = await db.fetch_all("SELECT id, ticker, written_on, bear, base, bull, also_high, kpi_failed, deadline "
                              "FROM scout.stock_theses WHERE superseded_at IS NULL ORDER BY ticker")
    for r in rows:
        print({k: str(v) for k, v in r.items()})
    return {"cards": len(rows)}


def main(argv: list[str]) -> None:
    if not argv or argv[0] not in ("add", "kpi-fail", "list"):
        raise SystemExit(__doc__)
    if argv[0] == "add":
        card = parse(argv[1])
        run("theses", lambda: add(card), alert=False)
    elif argv[0] == "kpi-fail":
        run("theses", lambda: kpi_fail(argv[1]), alert=False)
    else:
        run("theses", listing, alert=False)


if __name__ == "__main__":
    main(sys.argv[1:])

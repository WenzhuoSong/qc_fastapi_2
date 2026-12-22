"""Data packs for the Claude Code analyst (user's decision 2026-11-30: Scout collects and preprocesses on its schedule;
the analyst in Claude Code reads Scout plus outside sources and works with the user). Read-only: run through
`prod_read`, which opens the database read-only and blanks the model and Telegram keys.

    railway run -s Postgres .venv/bin/python -m scout.jobs.prod_read scout/jobs/analyst.py daily
    ... analyst.py weekly
    ... analyst.py ticker NVDA
    ... analyst.py tool get_news '{"ticker": "NVDA", "days": 7}'

Each pack is a bundle of the agent's read tools (`scout.agent`, the same functions the Telegram assistant uses), so
the analyst sees what the pages show. The JSON goes to `journal/data/<pack>[_<ticker>]_<date>.json` (git-ignored);
the path and the size of each part are printed. Tools that search the web, call a model or store results are not
offered here (`EXCLUDED`).
"""
from __future__ import annotations

import asyncio
import json
import sys
import time
from datetime import date, datetime
from pathlib import Path

OUT = Path("journal/data")
# web search, a model call, or a cache write (refused on the read-only connection; the evidence pack has the fundamentals)
EXCLUDED = {"research_company", "research_views", "get_ai_insight", "get_price_map", "get_fundamentals"}

PACKS = {
    "daily": (("get_todo", {}), ("get_my_rules", {}), ("get_holdings", {}), ("get_entry_watch", {}), ("get_market_read", {}), ("get_market_memory", {}),
              ("get_sectors", {}), ("get_calendar", {}), ("get_prediction_markets", {}), ("get_briefs", {"kind": "b0_rank"}),
              ("get_briefs", {"kind": "eod"}), ("get_trade_journal", {"limit": 10})),
    "weekly": (("get_todo", {}), ("get_my_rules", {}), ("get_holdings", {}), ("get_trade_journal", {"limit": 30}), ("get_market_memory", {}),
               ("get_sectors", {}), ("get_calendar", {}), ("get_scoreboard", {}), ("get_ledger", {}), ("get_research", {}),
               ("get_briefs", {"kind": "market_read"}), ("get_briefs", {"kind": "weekly"}), ("get_screens", {"screen_id": "board"}),
               ("get_strategy_view", {})),
    "ticker": (("get_snapshot", {}), ("get_price_history", {"days": 120}), ("get_evidence", {}),
               ("get_events", {}), ("get_news", {"days": 7}), ("get_earnings", {}), ("get_company_profile", {}), ("get_norms", {}),
               ("get_industry_kpis", {}), ("get_strategy_view", {}), ("get_external_facts", {}), ("get_propagation", {}),
               ("get_ledger", {}), ("get_views", {})),
}


def calls(pack: str, args: list[str]) -> list[tuple[str, dict]]:
    if pack == "tool":
        return [(args[0], json.loads(args[1]) if len(args) > 1 else {})]
    if pack == "ticker":
        t = args[0].upper()
        key = {"get_external_facts": "subject"}
        return [(name, {**kw, key.get(name, "ticker"): t}) for name, kw in PACKS["ticker"]]
    return list(PACKS[pack])


async def run(pack: str, args: list[str]) -> Path:
    from scout import agent

    out, sizes = {}, []
    for name, kw in calls(pack, args):
        if name in EXCLUDED or name not in agent.HANDLERS:
            out[name] = {"error": "not available to the analyst pack"}
            continue
        label = name + (f"({kw['kind']})" if "kind" in kw else "")
        t0 = time.monotonic()
        try:
            out[label] = await agent.HANDLERS[name](**kw)
        except Exception as exc:                         # one failed part does not lose the pack
            out[label] = {"error": f"{type(exc).__name__}: {exc}"[:300]}
        sizes.append(f"{label} {len(json.dumps(out[label], ensure_ascii=False, default=str)) // 1000}k {time.monotonic() - t0:.1f}s")
    OUT.mkdir(parents=True, exist_ok=True)
    path = OUT / f"{pack}{'_' + args[0].upper() if pack in ('ticker',) else ''}_{date.today()}.json"
    if pack == "tool":
        import re
        name = re.sub("[^A-Za-z0-9_]", "_", args[0])[:64]
        path = OUT / f"tool_{name}_{datetime.now():%Y-%m-%d_%H%M%S_%f}.json"
    made = datetime.now().astimezone()
    payload = json.dumps({"pack": pack, "args": args, "made": made.isoformat(timespec="seconds"), **out},
                         ensure_ascii=False, default=str, indent=1)
    if pack != "tool":
        # Keep the dated alias for scheduled readers and retain the actual evidence used by the note.
        path.write_text(payload, encoding="utf-8")
        path = path.with_name(f"{path.stem}_{made:%H%M%S_%f}.json")
    path.write_text(payload, encoding="utf-8")
    print(path)
    print("\n".join(sizes))
    return path


def main(argv: list[str]) -> None:
    if not argv or argv[0] not in (*PACKS, "tool"):
        raise SystemExit("usage: analyst.py daily | weekly | ticker <TICKER> | tool <name> [json args]")
    asyncio.run(run(argv[0], argv[1:]))


if __name__ == "__main__":
    main(sys.argv[1:])

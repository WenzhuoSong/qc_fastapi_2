"""Independent verification of a note's decision claims (layer 5, user's decision 2026-12-22).

For real-money answers (F holding reviews, G plan checks) a second agent, started without the analyst's context,
re-checks every decision claim before the answer goes out:

1. `python -m scout.jobs.analyst_verify claims <F|G> <note> [--section HH:MM]` prints the numbered claims (decision
   clauses with a number, a tag, an action or 待确认) and the section hash; the analyst passes this list and the note
   path to the verifier agent (prompt in references/citations.md).
2. The verifier opens every cited file and source itself and writes results as JSON
   `[{"n": 1, "ok": true, "why": "…"}]`, then runs
   `python -m scout.jobs.analyst_verify record --run <run_id> <F|G> <note> [--section HH:MM] --results <file> --agent <id>`.
   The tool re-fetches every cited source page and re-checks the quote (mechanical, not trusted from the agent),
   requires one result per claim, and stores `journal/verify/<run>_<note>_<hash>.json` with the section hash.
`analyst_check` F / G then requires a record for this run whose hash equals the current section (an edit after
verification voids it), with every claim and every source re-check ok.
"""
from __future__ import annotations

import argparse
import asyncio
import hashlib
import json
import re
import sys
from pathlib import Path

from scout.jobs import analyst_cite as cite
from scout.jobs import analyst_record as rec

VERIFY_DIR = rec.JOURNAL / "verify"


def section_of(note: Path, start: str | None) -> str:
    from scout.jobs.analyst_check import section

    return section(note.read_text(encoding="utf-8"), start)


def sha(text: str) -> str:
    return hashlib.sha256(text.encode("utf-8")).hexdigest()[:16]


def decision_text(fmt: str, sec: str) -> str:
    from scout.jobs.analyst_check import SECTIONS, block

    return "\n".join(block(sec, label, SECTIONS[fmt]) for label in cite.DECISION.get(fmt, []))


def claims(fmt: str, sec: str) -> list[str]:
    out = []
    for c in cite.clauses(decision_text(fmt, sec)):
        if "skill 核对" in c or c.startswith("|---"):
            continue
        if cite.material(c) or cite.TAG.search(c) or cite.ACTION.search(c) or "待确认" in c:
            out.append(c)
    return out


def cited_sources(text: str) -> list[str]:
    return sorted({b.strip() for k, b in cite.TAG.findall(text) if k == "来源"}
                  | {r.strip() for k, b in cite.TAG.findall(text) if k == "推算"
                     for kk, r in re.findall(r"(来源)[:：]\s*([^,，;；\]]+)", b)})


def recheck(ids: list[str]) -> dict[str, str]:
    """Fetch each cited source again and look for its quote: id → status."""
    from scout.jobs import analyst_source as src

    known = src.by_id()

    async def one(i: str) -> tuple[str, str]:
        s = known.get(i)
        if not s:
            return i, "unregistered"
        page = await src.fetch(s["url"])
        return i, src.status_of(s["quote"], page)[0]

    async def all_() -> list[tuple[str, str]]:
        return await asyncio.gather(*(one(i) for i in ids))

    return dict(asyncio.run(all_())) if ids else {}


def record(run: str, fmt: str, note: Path, start: str | None, results: list[dict], agent: str,
           fetched: dict[str, str] | None = None) -> dict:
    sec = section_of(note, start)
    cl = claims(fmt, sec)
    by_n = {int(r["n"]): r for r in results}
    if not cl or len(results) != len(cl) or set(by_n) != set(range(1, len(cl) + 1)):
        raise SystemExit("复核必须与非空论断逐条对应，编号不能重复或缺失")
    if any(type(r.get("ok")) is not bool or not isinstance(r.get("why"), str) or not r["why"].strip()
           for r in results):
        raise SystemExit("逐条写布尔值 ok 和具体核验依据 why")
    if agent.strip().lower() in {"", "myself", "self", "analyst", "本人", "自己"}:
        raise SystemExit("--agent：写复核 agent 的标识（独立启动的复核者）")
    ids = cited_sources(decision_text(fmt, sec))
    src_state = fetched if fetched is not None else recheck(ids)
    row = {"run_id": run, "format": fmt, "note": str(note), "section_sha": sha(sec), "agent": agent,
           "claims": [{"n": i, "text": c, "ok": bool(by_n[i].get("ok")), "why": str(by_n[i].get("why", ""))[:400]}
                      for i, c in enumerate(cl, 1)],
           "sources": src_state,
           "ok": all(bool(by_n[i].get("ok")) for i in range(1, len(cl) + 1))
                 and set(ids) == set(src_state) and all(v == "verified" for v in src_state.values())}
    with rec.locked():
        rec.require_run(run)
        VERIFY_DIR.mkdir(parents=True, exist_ok=True)
        path = VERIFY_DIR / f"{run}_{note.stem}_{row['section_sha']}.json"
        rec.write_atomic(path, json.dumps(row, ensure_ascii=False, indent=1))
        rec.log_event(run, "verify", evidence_sha=sha(path.read_text(encoding="utf-8")), note=str(note), section_sha=row["section_sha"], path=str(path), ok=row["ok"])
    return row


def status(run: str, note: Path, sec: str) -> tuple[bool, str]:
    """For analyst_check: is there an ok verification of exactly this section in this run?"""
    h = sha(sec)
    hits = [e for e in rec.events(run or "-") if e.get("op") == "verify" and Path(e.get("note", "")) == note]
    if not hits:
        return False, ("没有独立复核记录：analyst_verify claims → 独立 agent 复核 → analyst_verify record "
                       "（references/citations.md）")
    same = [e for e in hits if e.get("section_sha") == h]
    if not same:
        return False, "复核之后笔记又改过（哈希不同）：重新复核"
    if not same[-1].get("ok"):
        return False, f"复核未通过：见 {same[-1].get('path')}"
    path = Path(same[-1].get("path", ""))
    if not path.is_file() or sha(path.read_text(encoding="utf-8")) != same[-1].get("evidence_sha"):
        return False, "复核依据缺失或改过，请重新复核"
    return True, ""


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    sub = ap.add_subparsers(dest="cmd", required=True)
    c = sub.add_parser("claims")
    c.add_argument("format", choices=["F", "G"])
    c.add_argument("note", type=Path)
    c.add_argument("--section")
    r = sub.add_parser("record")
    r.add_argument("--run", required=True)
    r.add_argument("format", choices=["F", "G"])
    r.add_argument("note", type=Path)
    r.add_argument("--section")
    r.add_argument("--results", required=True, type=Path)
    r.add_argument("--agent", required=True)
    a = ap.parse_args(argv)
    if a.cmd == "claims":
        sec = section_of(a.note, a.section)
        print(f"section_sha {sha(sec)}")
        for i, cl in enumerate(claims(a.format, sec), 1):
            print(f"{i}. {cl}")
        return 0
    row = record(a.run, a.format, a.note, a.section, json.loads(a.results.read_text(encoding="utf-8")), a.agent)
    bad = [x for x in row["claims"] if not x["ok"]] + [{"n": k, "why": v} for k, v in row["sources"].items() if v != "verified"]
    print(("✅ 复核通过" if row["ok"] else "❌ 复核未通过") + f"（{len(row['claims'])} 条论断，{len(row['sources'])} 个来源）")
    for x in bad:
        print(f"  ❌ {x['n']}：{x['why']}")
    return 0 if row["ok"] else 1


if __name__ == "__main__":
    sys.exit(main())

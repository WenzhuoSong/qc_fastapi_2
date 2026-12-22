"""Verified outside sources for the analyst (user's decision 2026-12-22: no assumptions; unsure → search and verify).

`python -m scout.jobs.analyst_source add --run <run_id> --url URL --quote "sentence copied from the page"
 [--outlet NAME] [--published YYYY-MM-DD]` opens the page itself (SEC hosts with the EDGAR user agent), looks for the
quote with `external_facts.check` (letters / digits / CJK; exact, or close = ≥ 90 % of the words and every number within one stretch of the page)
and appends the source to `journal/sources.jsonl` with an id S<n> and a status:
- verified — the quote is on the page: a note may cite it as `[来源:S<n>]` behind a number the quote contains;
- unreachable — the page could not be read (paywall, block, PDF): may be cited only as 有报道称 outside decision
  sections, never behind a decision number;
- mismatch — the page was read and the quote is not on it: never cited.
`list [--run <run_id>]` prints the sources. Written through analyst_record's lock and logged (op `source`).
"""
from __future__ import annotations

import argparse
import asyncio
import hashlib
import json
import re
import sys
from datetime import datetime
from urllib.parse import urlparse

from scout.jobs import analyst_record as rec

PATH = rec.JOURNAL / "sources.jsonl"
SEC_UA = "scout-analyst research contact@example.com"
BROWSER_UA = ("Mozilla/5.0 (Macintosh; Intel Mac OS X 14_0) AppleWebKit/537.36 (KHTML, like Gecko) "
              "Chrome/124 Safari/537.36")
CITABLE = ("verified",)
SEC_MAX = 30_000_000


def load() -> list[dict]:
    if not PATH.exists():
        return []
    out = []
    for line in PATH.read_text(encoding="utf-8").splitlines():
        try:
            out.append(json.loads(line))
        except ValueError:
            continue
    return out


def by_id() -> dict[str, dict]:
    return {s["id"]: s for s in load()}


async def fetch(url: str) -> str | None:
    import httpx

    from scout.external_facts import fetch_text

    host = urlparse(url).netloc.lower()
    ua = SEC_UA if host.endswith("sec.gov") else BROWSER_UA
    async with httpx.AsyncClient(timeout=60 if ua == SEC_UA else 25, follow_redirects=True,
                                 headers={"User-Agent": ua, "Accept-Language": "en-US,en;q=0.9"}) as client:
        if ua == SEC_UA:                         # annual reports run past external_facts.MAX_PAGE (DE's 10-K: 10.8 MB)
            from scout.company_profile import html_text

            try:
                r = await client.get(url)
            except httpx.HTTPError:
                return None
            kind = r.headers.get("content-type", "")
            if r.status_code != 200 or len(r.content) > SEC_MAX or not ("html" in kind or "text" in kind):
                return None
            text = html_text(r.text)
            return text if len(text) >= 400 else None
        return await fetch_text(client, url)


def status_of(quote: str, page: str | None) -> tuple[str, str | None]:
    from scout.external_facts import check

    if page is None:
        return "unreachable", None
    m = check(quote, page)
    if m == "close" and not near(quote, page):
        m = None
    return ("verified", m) if m else ("mismatch", None)


def near(quote: str, page: str) -> bool:
    """A close match must stand in one place: every number of the quote and ≥ 90 % of its words within one stretch of
    the page. Anywhere on the page is no evidence on an annual report, where almost any number occurs somewhere."""
    low = re.sub(r"(?<=\d),(?=\d)", "", page.lower())
    q = re.sub(r"(?<=\d),(?=\d)", "", quote.lower())
    words, nums = re.findall(r"[a-z]{4,}|[一-鿿]{2,}", q), re.findall(r"\d+(?:\.\d+)?", q)
    if not words:
        return False
    span = 2 * len(quote) + 100
    anchor = nums[0] if nums else max(words, key=len)
    for m in re.finditer(rf"(?<![\d.]){re.escape(anchor)}(?!\d)" if nums else re.escape(anchor), low):
        part = low[max(0, m.start() - span):m.end() + span]
        found = set(re.findall(r"\d+(?:\.\d+)?", part))
        if all(n in found for n in nums) and sum(w in part for w in words) / len(words) >= 0.9:
            return True
    return False


def add(run: str, url: str, quote: str, outlet: str = "", published: str = "", page: str | None = None,
        fetched: bool = False) -> dict:
    from scout.external_facts import MIN_QUOTE, norm

    if len(norm(quote)) < MIN_QUOTE:
        raise SystemExit(f"quote too short to prove anything (≥ {MIN_QUOTE} letters / digits): copy a full sentence")
    if not fetched:
        page = asyncio.run(fetch(url))
    status, match = status_of(quote, page)
    with rec.locked():
        rec.require_run(run)
        n = len(load()) + 1
        row = {"id": f"S{n}", "run_id": run, "url": url, "quote": quote.strip()[:600], "outlet": outlet,
               "published": published, "status": status, "match": match,
               "page_sha": hashlib.sha256(page.encode("utf-8")).hexdigest()[:16] if page else None,
               "checked_at": datetime.now().astimezone().isoformat(timespec="seconds")}
        with open(PATH, "a", encoding="utf-8") as f:
            f.write(json.dumps(row, ensure_ascii=False) + "\n")
        rec.log_event(run, "source", id=row["id"], url=url, status=status)
    return row


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    sub = ap.add_subparsers(dest="cmd", required=True)
    a = sub.add_parser("add")
    a.add_argument("--run", required=True)
    a.add_argument("--url", required=True)
    a.add_argument("--quote", required=True)
    a.add_argument("--outlet", default="")
    a.add_argument("--published", default="")
    ls = sub.add_parser("list")
    ls.add_argument("--run")
    args = ap.parse_args(argv)
    if args.cmd == "add":
        row = add(args.run, args.url, args.quote, args.outlet, args.published)
        cite = {"verified": f"可引用：[来源:{row['id']}]",
                "unreachable": "页面打不开：只能写「有报道称」，不能放在决策段落的数字后面",
                "mismatch": "页面里找不到这句话：不能引用，请从页面原样复制句子"}[row["status"]]
        print(f"{row['id']} {row['status']}{'（' + row['match'] + '）' if row['match'] else ''} — {cite}")
        return 0 if row["status"] == "verified" else 1
    for s in load():
        if not args.run or s["run_id"] == args.run:
            print(f"{s['id']}\t{s['status']}\t{s['url']}\t{s['quote'][:80]}")
    return 0


if __name__ == "__main__":
    sys.exit(main())

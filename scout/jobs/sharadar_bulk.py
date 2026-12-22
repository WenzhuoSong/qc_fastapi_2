"""Sharadar bulk download to local files: `python -m scout.jobs.sharadar_bulk [table ...] | retype <table ...> | purge`.

Local only (option A): writes `exports/sharadar/raw/*.zip`, `parquet/*.parquet` and
`manifest.json` (git-ignored); nothing goes to the database. Run with the key in the
environment, e.g. `railway run -s scout-web -- python -m scout.jobs.sharadar_bulk`.
Tables already in the manifest are skipped (`--force` refetches); a partial file is resumed.
Each table is stored with typed columns (descriptions' unit types); `retype` redoes that step.
`purge` deletes every local copy (licence: within 30 days of ending the subscription).
"""
import json
import logging
import os
import sys
import threading
from concurrent.futures import ThreadPoolExecutor

import httpx

from scout.data import sharadar

logger = logging.getLogger("scout.jobs.sharadar_bulk")
PARALLEL = 4                  # tables fetched at once (each file is one stream)


def main() -> None:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s | %(levelname)s | %(name)s | %(message)s")
    logging.getLogger("httpx").setLevel(logging.WARNING)       # request URLs can carry tokens
    args = sys.argv[1:]
    if args == ["purge"]:
        sharadar.purge()
        logger.info("deleted %s", sharadar.ROOT)
        return
    if args[:1] == ["retype"]:
        for t in args[1:]:
            sharadar.write_manifest([sharadar.retype(t)])
            logger.info("%s typed", t)
        return
    key = os.environ.get("SCOUT_SHARADAR_API_KEY", "")
    if not key:
        raise SystemExit("SCOUT_SHARADAR_API_KEY is not set")
    force = "--force" in args
    tables = [a for a in args if a != "--force"] or list(sharadar.TABLES)
    done = set(json.loads((sharadar.ROOT / "manifest.json").read_text())) if (sharadar.ROOT / "manifest.json").exists() else set()
    todo = [t for t in tables if force or t not in done]
    lock = threading.Lock()

    def one(t: str) -> None:
        try:
            with httpx.Client(timeout=httpx.Timeout(60.0, read=600.0)) as client:
                d = sharadar.download(key, t, client=client)
            p = sharadar.to_parquet(t)
            if t != "descriptions":
                p = {**p, **sharadar.retype(t)}
            with lock:
                sharadar.write_manifest([{**d, **p}])
            logger.info("%s: %.1f MB zip, %d rows, %.1f MB parquet", t, d["bytes"] / 1e6, p["rows"], p["parquet_bytes"] / 1e6)
        except Exception as exc:          # one table must not stop the others
            logger.warning("%s failed: %s", t, exc)

    with ThreadPoolExecutor(max_workers=PARALLEL) as ex:
        list(ex.map(one, todo))


if __name__ == "__main__":
    main()

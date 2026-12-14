"""Incremental ingestion of NYC Motor Vehicle Collisions into a bronze parquet layer.

Source: NYC Open Data, dataset h9gi-nx95 (Socrata SODA API).

How it works
------------
* A watermark (latest ``crash_date`` already ingested) is kept in ``<bronze>/_state.json``.
* Each run pulls rows with ``crash_date >= watermark - lookback_days``. The lookback re-reads
  recent days because NYPD keeps adding and amending crashes after the fact (late-arriving data).
  Duplicates this creates are removed downstream in the dbt staging model by ``collision_id``.
* Pages are fetched as CSV, ordered by ``collision_id`` so paging is stable, and every column is
  kept as raw text. Typing and cleaning happen in dbt, not here: bronze is an exact copy of
  what the source said, plus ingestion metadata.
"""

from __future__ import annotations

import argparse
import datetime as dt
import json
import logging
import os
import time
import uuid
from pathlib import Path

import duckdb
import requests

log = logging.getLogger("ingest")

DATASET_URL = "https://data.cityofnewyork.us/resource/h9gi-nx95.csv"
COLUMNS = [
    "collision_id",
    "crash_date",
    "crash_time",
    "borough",
    "zip_code",
    "latitude",
    "longitude",
    "number_of_persons_injured",
    "number_of_persons_killed",
    "number_of_pedestrians_injured",
    "number_of_pedestrians_killed",
    "number_of_cyclist_injured",
    "number_of_cyclist_killed",
    "number_of_motorist_injured",
    "number_of_motorist_killed",
    "contributing_factor_vehicle_1",
    "vehicle_type_code1",
]
DEFAULT_START = "2018-01-01"
DEFAULT_PAGE_SIZE = 50_000


def read_state(bronze_dir: Path) -> dict:
    path = bronze_dir / "_state.json"
    return json.loads(path.read_text()) if path.exists() else {}


def write_state(bronze_dir: Path, state: dict) -> None:
    (bronze_dir / "_state.json").write_text(json.dumps(state, indent=2) + "\n")


def window_start(state: dict, start: str, lookback_days: int) -> str:
    """First crash_date to request: the configured start, or watermark minus lookback."""
    watermark = state.get("watermark")
    if not watermark:
        return start
    since = dt.date.fromisoformat(watermark) - dt.timedelta(days=lookback_days)
    return max(since, dt.date.fromisoformat(start)).isoformat()


def fetch_page(session: requests.Session, since: str, offset: int, limit: int,
               app_token: str | None = None, retries: int = 6, backoff: float = 2.0) -> str:
    params = {
        "$select": ",".join(COLUMNS),
        "$where": f"crash_date >= '{since}T00:00:00'",
        "$order": "collision_id",
        "$limit": limit,
        "$offset": offset,
    }
    headers = {"X-App-Token": app_token} if app_token else {}
    for attempt in range(1, retries + 1):
        try:
            resp = session.get(DATASET_URL, params=params, headers=headers, timeout=120)
            if resp.status_code in (429, 500, 502, 503, 504):
                raise requests.HTTPError(f"HTTP {resp.status_code}", response=resp)
            resp.raise_for_status()
            return resp.text
        # RequestException also covers dropped connections mid-body (ChunkedEncodingError),
        # which the API does now and then on large pages.
        except requests.RequestException as exc:
            if attempt == retries:
                raise
            wait = backoff ** attempt
            log.warning("page at offset %s failed (%s), retrying in %ss", offset, exc, wait)
            time.sleep(wait)
    raise AssertionError("unreachable")


def csv_to_parquet(csv_text: str, out_path: Path, run_id: str, ingested_at: str) -> tuple[int, str | None]:
    """Write one CSV page to parquet with every source column as text.

    Returns the row count and the page's latest crash_date (YYYY-MM-DD).
    """
    tmp = out_path.with_suffix(".csv")
    tmp.write_text(csv_text)
    con = duckdb.connect()
    try:
        con.execute(
            "create table page as select *, ?::varchar as _run_id, ?::timestamp as _ingested_at "
            "from read_csv(?, header=true, all_varchar=true)",
            [run_id, ingested_at, tmp.as_posix()],
        )
        con.execute(f"copy page to '{out_path.as_posix()}' (format parquet)")
        return con.execute("select count(*), max(left(crash_date, 10)) from page").fetchone()
    finally:
        con.close()
        tmp.unlink(missing_ok=True)


def run(bronze_dir: Path, start: str = DEFAULT_START, lookback_days: int = 30,
        page_size: int = DEFAULT_PAGE_SIZE, max_pages: int | None = None,
        session: requests.Session | None = None, app_token: str | None = None) -> dict:
    bronze_dir.mkdir(parents=True, exist_ok=True)
    session = session or requests.Session()
    state = read_state(bronze_dir)
    since = window_start(state, start, lookback_days)

    run_id = dt.datetime.now(dt.timezone.utc).strftime("%Y%m%dT%H%M%S%fZ") + "-" + uuid.uuid4().hex[:6]
    ingested_at = dt.datetime.now(dt.timezone.utc).replace(tzinfo=None).isoformat(timespec="microseconds")
    run_dir = bronze_dir / f"run={run_id}"
    run_dir.mkdir()
    log.info("run %s: requesting crash_date >= %s", run_id, since)

    rows, page, watermark = 0, 0, state.get("watermark")
    while max_pages is None or page < max_pages:
        text = fetch_page(session, since, offset=page * page_size, limit=page_size, app_token=app_token)
        if text.count("\n") <= 1:  # header only
            break
        n, page_max = csv_to_parquet(text, run_dir / f"part-{page:05d}.parquet", run_id, ingested_at)
        if page_max and (watermark is None or page_max > watermark):
            watermark = page_max
        rows += n
        page += 1
        log.info("page %s: %s rows (total %s)", page, n, rows)
        if n < page_size:
            break

    if rows == 0:
        run_dir.rmdir()
    runs = state.get("runs", [])
    runs.append({"run_id": run_id, "since": since, "rows": rows, "pages": page,
                 "ingested_at": ingested_at})
    state.update({"watermark": watermark, "start": start, "runs": runs[-50:]})
    write_state(bronze_dir, state)
    log.info("run %s done: %s rows, watermark %s", run_id, rows, watermark)
    return state


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--bronze-dir", type=Path, default=Path("data/bronze"))
    parser.add_argument("--start", default=os.getenv("NYC_START_DATE", DEFAULT_START))
    parser.add_argument("--lookback-days", type=int, default=30)
    parser.add_argument("--page-size", type=int, default=DEFAULT_PAGE_SIZE)
    parser.add_argument("--max-pages", type=int, default=None)
    args = parser.parse_args()
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    run(args.bronze_dir, args.start, args.lookback_days, args.page_size, args.max_pages,
        app_token=os.getenv("SOCRATA_APP_TOKEN"))


if __name__ == "__main__":
    main()

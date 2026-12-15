"""Export the gold marts as one compact JSON file for the portfolio project page.

The page only ever sees aggregates produced by the dbt marts, so every number on it can be
traced back to SQL in this repository. Tables are written as ``{"columns": [...], "rows": [...]}``
to keep the file small.
"""

from __future__ import annotations

import argparse
import datetime as dt
import json
from pathlib import Path

import duckdb

TABLES = {
    "monthly": "select * from mart_monthly order by crash_month, borough",
    "heat": "select borough, crash_dow, crash_hour, crashes, injury_crashes, persons_injured, "
            "persons_killed from mart_hour_weekday order by 1, 2, 3",
    "factors": "select * from mart_factors order by borough, crashes desc",
    "vehicles": "select * from mart_vehicles order by borough, crashes desc",
    "grid": "select lat, lon, borough, crashes, injury_crashes, persons_injured, persons_killed, "
            "pedestrian_casualties, cyclist_casualties from mart_grid order by lat, lon",
}


def _jsonable(value):
    if isinstance(value, (dt.date, dt.datetime)):
        return value.isoformat()
    if isinstance(value, float):
        return round(value, 4)
    return value


def table(con: duckdb.DuckDBPyConnection, sql: str) -> dict:
    cur = con.execute(sql)
    columns = [d[0] for d in cur.description]
    rows = [[_jsonable(v) for v in row] for row in cur.fetchall()]
    return {"columns": columns, "rows": rows}


def test_summary(run_results: Path) -> dict:
    """Summarise the last `dbt build` from target/run_results.json."""
    if not run_results.exists():
        return {}
    results = json.loads(run_results.read_text())["results"]
    tests = [r for r in results if r["unique_id"].startswith("test.")]
    summary = {"total": len(tests)}
    for status in ("pass", "warn", "fail", "error"):
        summary[status] = sum(1 for r in tests if r["status"] == status)
    summary["names"] = sorted({r["unique_id"].split(".")[2] for r in tests})
    return summary


def export(db_path: Path, out_path: Path, run_results: Path, state_path: Path) -> dict:
    con = duckdb.connect(db_path.as_posix(), read_only=True)
    try:
        stats = table(con, "select * from mart_pipeline_stats")
        meta = dict(zip(stats["columns"], stats["rows"][0], strict=True))
        payload = {
            "meta": {
                "generated_at": dt.datetime.now(dt.timezone.utc).isoformat(timespec="seconds"),
                "source": "NYC Open Data, Motor Vehicle Collisions - Crashes (h9gi-nx95)",
                "source_url": "https://data.cityofnewyork.us/Public-Safety/"
                              "Motor-Vehicle-Collisions-Crashes/h9gi-nx95",
                **meta,
                "tests": test_summary(run_results),
                "runs": json.loads(state_path.read_text()).get("runs", [])[-12:]
                if state_path.exists() else [],
            },
            **{name: table(con, sql) for name, sql in TABLES.items()},
        }
    finally:
        con.close()
    out_path.parent.mkdir(parents=True, exist_ok=True)
    out_path.write_text(json.dumps(payload, separators=(",", ":")))
    return payload


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--db", type=Path, default=Path("data/warehouse.duckdb"))
    parser.add_argument("--out", type=Path, default=Path("site_data/nyc_collisions.json"))
    parser.add_argument("--run-results", type=Path, default=Path("dbt/target/run_results.json"))
    parser.add_argument("--state", type=Path, default=Path("data/bronze/_state.json"))
    args = parser.parse_args()
    payload = export(args.db, args.out, args.run_results, args.state)
    size_kb = args.out.stat().st_size / 1024
    print(f"wrote {args.out} ({size_kb:.0f} KB), {payload['meta']['rows_in_silver']} crashes")


if __name__ == "__main__":
    main()

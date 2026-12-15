"""End to end: fake API -> bronze parquet -> dbt build (models + tests) -> JSON export."""

import hashlib
import json
import os
import subprocess
from pathlib import Path

import duckdb
import pytest

from nyc_collisions import export, ingest

DBT_DIR = Path(__file__).parents[1] / "dbt"


def cid(n: int) -> str:
    """Fixture ids are hashes, like the real source (it switched from integers)."""
    return hashlib.md5(str(n).encode()).hexdigest()


@pytest.fixture(scope="module")
def built(tmp_path_factory, fixtures_dir=Path(__file__).parent / "fixtures"):
    from tests.conftest import FakeSession

    root = tmp_path_factory.mktemp("pipeline")
    bronze, db = root / "bronze", root / "warehouse.duckdb"
    ingest.run(bronze, start="2024-01-01", session=FakeSession(fixtures_dir / "sample_crashes.csv"))
    ingest.run(bronze, start="2024-01-01", session=FakeSession(fixtures_dir / "sample_amendment.csv"))

    target = root / "target"
    env = {**os.environ, "NYC_DUCKDB_PATH": db.as_posix(), "DBT_TARGET_PATH": target.as_posix()}
    result = subprocess.run(
        ["dbt", "build", "--profiles-dir", ".", "--vars",
         json.dumps({"bronze_glob": f"{bronze.as_posix()}/run=*/*.parquet"})],
        cwd=DBT_DIR, env=env, capture_output=True, text=True, check=False,
    )
    assert result.returncode == 0, result.stdout[-4000:]
    out = root / "site.json"
    payload = export.export(db, out, target / "run_results.json", bronze / "_state.json")
    return {"db": db, "payload": payload, "out": out}


def test_duplicates_are_removed_keeping_latest(built):
    con = duckdb.connect(built["db"].as_posix(), read_only=True)
    n, injured = con.execute(
        "select count(*), max(persons_injured) filter (where collision_id = ?) from fct_crashes",
        [cid(4000010)],
    ).fetchone()
    assert n == 60
    assert injured == 3  # the amended copy from the second run wins


def test_cleaning_rules(built):
    con = duckdb.connect(built["db"].as_posix(), read_only=True)
    row = lambda n: con.execute(
        "select borough, latitude, had_bad_coordinates, crash_hour, persons_injured "
        "from fct_crashes where collision_id = ?", [cid(n)]).fetchone()
    assert row(4000003)[0] == "UNKNOWN"
    assert row(4000004)[1] is None and row(4000004)[2] is True
    assert row(4000005)[1] is None and row(4000005)[2] is False
    assert row(4000007)[3] is None
    assert row(4000006)[4] == 0
    factors = {r[0] for r in con.execute("select distinct contributing_factor from fct_crashes").fetchall()}
    assert "Unspecified" not in factors and "Illnes" not in factors


def test_export_payload(built):
    meta = built["payload"]["meta"]
    assert meta["rows_in_bronze"] == 61
    assert meta["duplicates_removed"] == 1
    assert meta["tests"]["fail"] == 0 and meta["tests"]["error"] == 0
    assert meta["tests"]["total"] >= 15
    for key in ("monthly", "heat", "factors", "vehicles", "grid"):
        assert built["payload"][key]["rows"], key
    assert json.loads(built["out"].read_text())["meta"]["rows_in_silver"] == 60
    # every fixture crash's first vehicle is a "Sedan", which belongs in the car bucket
    vehicles = built["payload"]["vehicles"]
    group = vehicles["columns"].index("vehicle_group")
    assert {r[group] for r in vehicles["rows"]} == {"Car or SUV"}


def test_export_keeps_run_count_and_run_log_separate(built):
    meta = built["payload"]["meta"]
    assert meta["ingest_runs"] == 2
    assert [r["rows"] for r in meta["runs"]] == [60, 1]

import duckdb

from nyc_collisions import ingest


def test_window_start_uses_start_date_on_first_run():
    assert ingest.window_start({}, "2018-01-01", 30) == "2018-01-01"


def test_window_start_applies_lookback_to_watermark():
    assert ingest.window_start({"watermark": "2024-06-30"}, "2018-01-01", 30) == "2024-05-31"


def test_window_start_never_goes_before_start():
    assert ingest.window_start({"watermark": "2018-01-10"}, "2018-01-01", 30) == "2018-01-01"


def test_run_pages_writes_parquet_and_state(tmp_path, fixtures_dir, fake_session):
    session = fake_session(fixtures_dir / "sample_crashes.csv")
    state = ingest.run(tmp_path, start="2024-01-01", page_size=25, session=session)

    # 60 rows at 25 per page = 3 pages, stopping on the short last page.
    assert [c["$offset"] for c in session.calls] == [0, 25, 50]
    assert state["runs"][-1]["rows"] == 60
    assert state["watermark"] == "2024-06-27"

    files = list(tmp_path.glob("run=*/*.parquet"))
    assert len(files) == 3
    con = duckdb.connect()
    rows, types = con.execute(
        f"select count(*), list_distinct(list(typeof(collision_id))) "
        f"from read_parquet('{tmp_path}/run=*/*.parquet')"
    ).fetchone()
    assert rows == 60
    assert types == ["VARCHAR"]  # bronze keeps raw text


def test_second_run_requests_lookback_window(tmp_path, fixtures_dir, fake_session):
    ingest.run(tmp_path, start="2024-01-01", session=fake_session(fixtures_dir / "sample_crashes.csv"))
    session = fake_session(fixtures_dir / "sample_amendment.csv")
    ingest.run(tmp_path, start="2024-01-01", lookback_days=30, session=session)
    assert session.calls[0]["$where"] == "crash_date >= '2024-05-28T00:00:00'"
    assert len(ingest.read_state(tmp_path)["runs"]) == 2


def test_empty_response_leaves_no_run_folder(tmp_path, fake_session, fixtures_dir):
    empty = tmp_path / "empty.csv"
    empty.write_text((fixtures_dir / "sample_crashes.csv").read_text().splitlines()[0] + "\n")
    bronze = tmp_path / "bronze"
    ingest.run(bronze, session=fake_session(empty))
    assert list(bronze.glob("run=*")) == []


def test_fetch_page_retries_dropped_connections():
    import requests

    from tests.conftest import FakeResponse

    class Flaky:
        calls = 0

        def get(self, *args, **kwargs):
            Flaky.calls += 1
            if Flaky.calls < 3:
                raise requests.exceptions.ChunkedEncodingError("connection broken")
            return FakeResponse("collision_id\n1\n")

    text = ingest.fetch_page(Flaky(), "2024-01-01", 0, 10, backoff=0)
    assert text.startswith("collision_id")
    assert Flaky.calls == 3

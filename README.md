# NYC Collisions Pipeline

![ci](https://github.com/anand25116/NYC-collisions/actions/workflows/ci.yml/badge.svg)
![refresh data](https://github.com/anand25116/NYC-collisions/actions/workflows/refresh.yml/badge.svg)

**An incremental, tested pipeline over every motor vehicle crash reported in New York City since 2018,
refreshed weekly, feeding an interactive project page.**

**Project page:** https://anand25116.github.io/projects/nyc-collisions/

This started as a one-off notebook (still in [`notebooks/`](notebooks/exploratory_analysis.ipynb)) that
analysed a static Excel export. It is now a pipeline: it pulls straight from NYC Open Data, keeps
an immutable raw layer, models the data in dbt with tests on every run, and publishes aggregates
that the project page turns into charts.

## Architecture

```mermaid
flowchart LR
    API["NYC Open Data<br/>SODA API (h9gi-nx95)"] -->|"incremental pull<br/>watermark + 30-day lookback"| BR
    subgraph wh["DuckDB warehouse"]
        BR["bronze<br/>raw parquet, all text,<br/>one folder per run"] --> SV["silver: stg_crashes<br/>dedupe, type, clean"]
        SV --> GD["gold<br/>fct_crashes + 5 marts"]
    end
    GD -->|"dbt tests gate the run"| EX["export<br/>site_data/nyc_collisions.json"]
    EX --> PAGE["Portfolio page<br/>interactive charts"]
    GH["GitHub Actions<br/>weekly schedule"] -.runs.-> API
```

| Step | Code | What it does |
|---|---|---|
| Ingest | [`src/nyc_collisions/ingest.py`](src/nyc_collisions/ingest.py) | Pages through the API as CSV ordered by `collision_id`. Keeps a `crash_date` watermark in `data/bronze/_state.json` and re-reads the last 30 days each run, because crashes are added and amended after the fact. Retries with backoff. Writes raw text columns plus `_run_id` and `_ingested_at`. |
| Silver | [`dbt/models/staging/stg_crashes.sql`](dbt/models/staging/stg_crashes.sql) | Keeps the latest copy of each `collision_id`, casts types, nulls coordinates outside the NYC bounding box (the source has `0,0` points), maps `Unspecified` to `Not recorded`, merges misspelled factors, derives hour, weekday and month. |
| Gold | [`dbt/models/marts/`](dbt/models/marts) | `fct_crashes` plus marts for monthly trend, hour by weekday, contributing factors, a ~500 m map grid, and pipeline stats. |
| Tests | [`schema.yml`](dbt/models/marts/schema.yml), [`dbt/tests/`](dbt/tests) | Uniqueness and not-null on keys, accepted values for borough, hour and weekday, non-negative casualty counts, no future dates, every mart reconciles to the fact table, and a freshness warning. |
| Export | [`src/nyc_collisions/export.py`](src/nyc_collisions/export.py) | Writes the marts, row counts at each layer and the dbt test results into one compact JSON file. |
| Orchestration | [`.github/workflows/refresh.yml`](.github/workflows/refresh.yml) | Weekly run. Bronze is cached between runs so only new days are pulled. Commits the refreshed JSON, which the page reads directly. |

## Run it

```bash
python -m venv .venv && source .venv/bin/activate
make install
make all      # ingest -> dbt build (models + tests) -> export
make test     # unit tests + an end-to-end run against a fake API
```

The first run pulls everything since `NYC_START_DATE` (default `2018-01-01`, about a million rows).
Later runs only pull new and recently amended days. Set `SOCRATA_APP_TOKEN` for higher API limits.

Query the warehouse directly:

```bash
duckdb data/warehouse.duckdb "select borough, count(*) from fct_crashes group by 1 order by 2 desc"
```

## Data source

[Motor Vehicle Collisions - Crashes](https://data.cityofnewyork.us/Public-Safety/Motor-Vehicle-Collisions-Crashes/h9gi-nx95),
NYC Open Data / NYPD. A crash is reported when someone is injured or killed, or damage is over $1,000.
Contributing factors are the reporting officer's judgement, and many crashes have none recorded.

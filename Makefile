.PHONY: install ingest build export all test lint clean

DBT = cd dbt && dbt

install:
	pip install -e ".[dev]"

ingest:            ## pull new and recently amended crashes into data/bronze
	python -m nyc_collisions.ingest

build:             ## dbt: staging -> marts, then run every data test
	$(DBT) build --profiles-dir .

export:            ## write site_data/nyc_collisions.json for the portfolio page
	python -m nyc_collisions.export

all: ingest build export

test:
	pytest -q

lint:
	ruff check src tests

clean:
	rm -rf data dbt/target dbt/logs

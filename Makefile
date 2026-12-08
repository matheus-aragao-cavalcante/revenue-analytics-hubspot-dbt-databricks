PYTHON ?= $(CURDIR)/.venv/bin/python
DBT ?= $(CURDIR)/.venv/bin/dbt
MF ?= $(CURDIR)/.venv/bin/mf
RUFF ?= $(CURDIR)/.venv/bin/ruff
PYTEST ?= $(CURDIR)/.venv/bin/pytest
TARGET ?= dev

.PHONY: setup synth extract upload deps stage build test ci docs clean

setup:
	uv venv .venv --python 3.12
	uv pip install --python $(PYTHON) -r requirements.txt -r requirements-dev.txt
	$(MAKE) deps

synth:
	$(PYTHON) -m ingestion synth

extract:
	$(PYTHON) -m ingestion extract

upload:
	$(PYTHON) -m ingestion upload

deps:
	cd dbt && $(DBT) deps

stage:
	cd dbt && LANDING_DIR="$(CURDIR)/data/landing" $(DBT) run-operation stage_landing --target $(TARGET)

build:
	cd dbt && $(DBT) seed --target $(TARGET)
	cd dbt && LANDING_DIR="$(CURDIR)/data/landing" $(DBT) run --empty --target $(TARGET)
	cd dbt && LANDING_DIR="$(CURDIR)/data/landing" $(DBT) build --target $(TARGET)

test:
	$(RUFF) check .
	$(PYTEST) -q

ci: test synth
	cd dbt && $(DBT) deps
	cd dbt && $(DBT) parse --target databricks --no-partial-parse --show-all-deprecations --warn-error-options '{"error": ["Deprecations"]}'
	cd dbt && $(DBT) parse --target ci --no-partial-parse --show-all-deprecations --warn-error-options '{"error": ["Deprecations"]}'
	cd dbt && LANDING_DIR="$(CURDIR)/data/landing" $(DBT) run-operation stage_landing --target ci
	cd dbt && $(DBT) seed --target ci
	cd dbt && LANDING_DIR="$(CURDIR)/data/landing" $(DBT) run --empty --target ci
	cd dbt && LANDING_DIR="$(CURDIR)/data/landing" $(DBT) build --target ci
	cd dbt && DBT_PROFILES_DIR=. DBT_TARGET=ci $(MF) validate-configs
	cd dbt && DBT_PROFILES_DIR=. DBT_TARGET=ci $(MF) query --metrics bookings
	$(PYTHON) scripts/dbx_offline_compile.py --project-dir dbt --profiles-dir dbt --target databricks --target-path "$(abspath dbt/target/databricks)"
	$(PYTHON) scripts/check_databricks_sql.py dbt/target/databricks/compiled
	cd dbt && $(DBT) docs generate --target ci

docs:
	cd dbt && $(DBT) docs generate --target $(TARGET)

clean:
	rm -rf data/ dbt/target/ dbt/logs/ dbt/dev.duckdb* dbt/ci.duckdb* .pytest_cache/ .ruff_cache/

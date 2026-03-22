# Makefile — Dagster project shortcuts
# Usage: make <target>  e.g.  make dev   make run DATE=2024-01-15

MODULE    := dagster_test
DATE      ?= $(shell date -v-1d +%Y-%m-%d 2>/dev/null || date -d yesterday +%Y-%m-%d)
PARTITION := $(DATE)

export DAGSTER_HOME := $(shell pwd)

.PHONY: help install dev assets jobs schedules sensors run run-date \
        run-ingest run-transform docker-up docker-down docker-logs clean

help:   ## Show this help
	@grep -E '^[a-zA-Z_-]+:.*?## .*$$' $(MAKEFILE_LIST) \
	  | awk 'BEGIN {FS = ":.*?## "}; {printf "  \033[36m%-18s\033[0m %s\n", $$1, $$2}'

# ── Setup ──────────────────────────────────────────────────────────────────

install:   ## Install all dependencies via uv
	uv add dagster dagster-webserver dagster-postgres dagster-docker dagster-k8s \
	       dagster-cli pandas faker tabulate

# ── Development ───────────────────────────────────────────────────────────

dev:   ## Start Dagster UI + daemon (http://localhost:3000)
	uv run dagster dev

# ── Assets ────────────────────────────────────────────────────────────────

assets:   ## List all assets
	uv run dagster asset list -m $(MODULE)

run:   ## Materialize full pipeline for yesterday (or DATE=YYYY-MM-DD)
	uv run dagster asset materialize -m $(MODULE) --select "*" --partition "$(PARTITION)"

run-date:   ## Materialize full pipeline for DATE=YYYY-MM-DD  (e.g. make run-date DATE=2024-01-15)
	uv run dagster asset materialize -m $(MODULE) --select "*" --partition "$(DATE)"

run-ingest:   ## Materialize ingestion group only
	uv run dagster asset materialize -m $(MODULE) --select "group:ingestion" --partition "$(PARTITION)"

run-transform:   ## Materialize transformation group only
	uv run dagster asset materialize -m $(MODULE) --select "group:transformation" --partition "$(PARTITION)"

# ── Jobs ──────────────────────────────────────────────────────────────────

jobs:   ## List all jobs
	uv run dagster job list -m $(MODULE)

# ── Schedules & Sensors ───────────────────────────────────────────────────

schedules:   ## List all schedules
	uv run dagster schedule list -m $(MODULE)

sensors:   ## List all sensors
	uv run dagster sensor list -m $(MODULE)

# ── Docker ────────────────────────────────────────────────────────────────

docker-reload:   ## Reload code changes without rebuild (restart user code server)
	docker compose restart dagster_user_code

docker-rebuild:   ## Rebuild user code image only (after dep changes), keep other services up
	docker compose build dagster_user_code && docker compose up -d dagster_user_code

docker-up:   ## Start full Docker stack (webserver + daemon + postgres)
	docker compose up --build

docker-up-bg:   ## Start Docker stack in background
	docker compose up --build -d

docker-down:   ## Stop Docker stack
	docker compose down

docker-wipe:   ## Stop Docker stack and delete all data volumes
	docker compose down -v

docker-logs:   ## Tail logs for all services
	docker compose logs -f

docker-logs-daemon:   ## Tail daemon logs (schedules + sensors)
	docker compose logs -f dagster_daemon

# ── Cleanup ───────────────────────────────────────────────────────────────

clean:   ## Remove local dagster storage and compiled Python files
	rm -rf /tmp/dagster_storage dagster_demo.db
	find . -type d -name __pycache__ -exec rm -rf {} + 2>/dev/null || true
	find . -name "*.pyc" -delete 2>/dev/null || true

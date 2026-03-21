# Dagster POC — Sales Analytics Pipeline

A complete Dagster demo to evaluate against Airflow.
Models a realistic daily Sales ETL: **Extract → Transform → Report**.

---

## Quick Start (Local — 3 commands)

```bash
# 1. Install dependencies
uv add dagster dagster-webserver dagster-postgres dagster-docker dagster-k8s pandas faker tabulate

# 2. Point DAGSTER_HOME to this project (add to your ~/.zshrc to make permanent)
export DAGSTER_HOME=$(pwd)

# 3. Launch Dagster (UI + daemon in one command)
uv run dagster dev

# 4. Open the UI
open http://localhost:3000
```

> First time? Read **[docs/01_OVERVIEW.md](docs/01_OVERVIEW.md)** for the Airflow → Dagster translation guide.

---

## What's in this repo

```
src/
└── dagster_test/
    ├── assets/
    │   ├── ingestion.py       ← raw_sales_data       (Extract)
    │   ├── transformation.py  ← cleaned_sales_data    (Transform)
    │   │                         daily_sales_summary
    │   └── reporting.py       ← sales_report          (Load/Report)
    ├── resources/
    │   └── resources.py       ← DatabaseResource, NotificationResource
    ├── jobs/
    │   └── jobs.py            ← full_etl_job, ingestion_only_job
    ├── schedules/
    │   └── schedules.py       ← daily_etl_schedule (01:00 AM daily)
    ├── sensors/
    │   └── sensors.py         ← new_data_file_sensor
    ├── partitions/
    │   └── partitions.py      ← DailyPartitionsDefinition
    └── __init__.py            ← Definitions (wires everything together)

docs/
├── 01_OVERVIEW.md         ← Dagster vs Airflow comparison
├── 02_CONCEPTS.md         ← Core Dagster concepts
├── 03_ASSETS.md           ← Assets deep dive
├── 04_RESOURCES.md        ← Resources guide
├── 05_JOBS_SCHEDULES_SENSORS.md
├── 06_PARTITIONS.md
├── 07_DOCKER.md
└── 08_KUBERNETES.md

Dockerfile                 ← Multi-stage image (src layout aware)
docker-compose.yml         ← Full stack (webserver + daemon + postgres)
k8s/helm-values.yaml       ← Helm chart values for K8s deployment
pyproject.toml             ← src layout: [tool.hatch.build.targets.wheel]
```

---

## Dagster CLI Cheatsheet

> Most commands need either `-m dagster_test` (code location) or `DAGSTER_HOME` set.
> Use `make` shortcuts below, or set `export DAGSTER_HOME=$(pwd)` once in your shell.

```bash
# ── Development ────────────────────────────────────────────────────────────
uv run dagster dev                                     # Start UI + daemon (reads pyproject.toml)
uv run dagster dev --port 4000                         # Custom port

# ── Assets ────────────────────────────────────────────────────────────────
uv run dagster asset list -m dagster_test
uv run dagster asset materialize -m dagster_test --select "raw_sales_data" --partition "2024-01-15"
uv run dagster asset materialize -m dagster_test --select "group:ingestion" --partition "2024-01-15"
uv run dagster asset materialize -m dagster_test --select "raw_sales_data+" --partition "2024-01-15"
uv run dagster asset materialize -m dagster_test --select "*" --partition "2024-01-15"

# ── Jobs ──────────────────────────────────────────────────────────────────
uv run dagster job list -m dagster_test
uv run dagster job execute -j full_etl_job -m dagster_test

# ── Schedules & Sensors (require DAGSTER_HOME) ────────────────────────────
export DAGSTER_HOME=$(pwd)
uv run dagster schedule list -m dagster_test
uv run dagster schedule start -m dagster_test daily_etl_schedule
uv run dagster sensor list -m dagster_test
uv run dagster sensor start -m dagster_test new_data_file_sensor

# ── Runs (require DAGSTER_HOME) ───────────────────────────────────────────
uv run dagster run list
uv run dagster run wipe                                # dev only!

# ── Docker ────────────────────────────────────────────────────────────────
docker compose up --build                              # Start full stack
docker compose logs -f dagster_daemon                  # Watch scheduler logs
docker compose down -v                                 # Wipe everything
```

### Makefile shortcuts (run `make help`)

```bash
make dev          # dagster dev
make assets       # list all assets
make run          # materialize full pipeline for today
make run-date DATE=2024-01-15   # materialize for a specific date
make docker-up    # docker compose up --build
make docker-down  # docker compose down
```

---

## Pipeline Architecture

```
                    ┌─────────────────────────────────────┐
                    │           DAGSTER UI (port 3000)      │
                    │  Asset Catalog  │  Runs  │  Sensors   │
                    └─────────────────────────────────────┘

  Partition: 2024-01-15
  ┌─────────────────┐    ┌──────────────────────┐    ┌──────────────┐
  │  raw_sales_data │───▶│  cleaned_sales_data  │───▶│ sales_report │
  │  [ingestion]    │    │  [transformation]    │    │ [reporting]  │
  └─────────────────┘    └──────────────────────┘    └──────────────┘
                                    │
                         ┌──────────────────────┐
                         │  daily_sales_summary │
                         │  [transformation]    │
                         └──────────────────────┘
```

---

## Run modes

| Mode       | Command                        | Use case                      |
|------------|--------------------------------|-------------------------------|
| Local dev  | `uv run dagster dev`           | Development, testing          |
| Docker     | `docker compose up --build`    | Team demo, staging            |
| Kubernetes | Helm install (see k8s/)        | Production                    |

---

## Documentation

| Doc | Contents |
|-----|----------|
| [01 Overview](docs/01_OVERVIEW.md) | Dagster vs Airflow — concept mapping |
| [02 Concepts](docs/02_CONCEPTS.md) | Assets, Ops, Jobs, Resources explained |
| [03 Assets](docs/03_ASSETS.md) | Deep dive: writing & connecting assets |
| [04 Resources](docs/04_RESOURCES.md) | Configurable resources per environment |
| [05 Jobs/Schedules/Sensors](docs/05_JOBS_SCHEDULES_SENSORS.md) | Triggering pipelines |
| [06 Partitions](docs/06_PARTITIONS.md) | Time-partitioned data processing |
| [07 Docker](docs/07_DOCKER.md) | Docker Compose deployment guide |
| [08 Kubernetes](docs/08_KUBERNETES.md) | Helm chart deployment guide |

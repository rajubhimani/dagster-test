# 02 — Core Dagster Concepts

## The 6 Building Blocks

```
┌─────────────────────────────────────────────────────────────────────┐
│                        Definitions (entry point)                     │
│                                                                      │
│  ┌─────────┐  ┌──────────┐  ┌──────────┐  ┌──────────┐  ┌───────┐ │
│  │ Assets  │  │  Jobs    │  │Schedules │  │ Sensors  │  │  Res- │ │
│  │         │  │          │  │          │  │          │  │ ources│ │
│  └─────────┘  └──────────┘  └──────────┘  └──────────┘  └───────┘ │
└─────────────────────────────────────────────────────────────────────┘
```

---

## 1. Assets (`@asset`)

An **asset** is a named, persistent data object — a table, a file, a trained model.

```python
from dagster import asset
import pandas as pd

@asset(
    group_name="ingestion",          # organises assets in the UI
    description="Raw sales records", # shown in the asset catalog
)
def raw_sales_data() -> pd.DataFrame:
    return pd.read_csv("s3://my-bucket/sales.csv")
```

**Key properties:**
- The function NAME becomes the asset name (`raw_sales_data`)
- The RETURN VALUE is the asset's data
- Dependencies are declared as **function parameters**

```python
@asset
def cleaned_data(raw_sales_data: pd.DataFrame) -> pd.DataFrame:
    #              ↑ Dagster sees this and wires up the dependency automatically
    return raw_sales_data.dropna()
```

**vs Airflow:** In Airflow you write tasks. In Dagster you write assets (data).
The execution order comes from data dependencies, not explicit `>>` arrows.

---

## 2. Asset Execution Context (`AssetExecutionContext`)

Every asset can receive a `context` parameter for logging and metadata:

```python
from dagster import asset, AssetExecutionContext

@asset
def my_asset(context: AssetExecutionContext) -> pd.DataFrame:
    context.log.info("Starting...")           # structured logging
    df = fetch_data()
    context.add_output_metadata({             # shown in UI asset details
        "row_count": len(df),
        "preview": df.head(5).to_dict("records"),
    })
    return df
```

---

## 3. Jobs (`define_asset_job`)

A **job** is a named, schedulable selection of assets.
Think of it as "I want to materialise these assets together."

```python
from dagster import define_asset_job, AssetSelection

full_etl_job = define_asset_job(
    name="full_etl_job",
    selection=AssetSelection.groups("ingestion", "transformation", "reporting"),
)

ingestion_only_job = define_asset_job(
    name="ingestion_only_job",
    selection=AssetSelection.assets("raw_sales_data"),  # just one asset
)
```

**vs Airflow:** A Job = a DAG. But unlike Airflow DAGs, you don't define task order here.
The order comes from asset dependencies.

---

## 4. Resources (`ConfigurableResource`)

A **resource** is a shared, configurable dependency (database, API client, S3 connection).

```python
from dagster import ConfigurableResource

class DatabaseResource(ConfigurableResource):
    connection_string: str = "sqlite:///local.db"

    def query(self, sql: str) -> list[dict]:
        # ... real implementation
        return []
```

Use in an asset:
```python
@asset
def my_asset(database: DatabaseResource) -> pd.DataFrame:
    rows = database.query("SELECT * FROM sales")
    return pd.DataFrame(rows)
```

Wire at the `Definitions` level:
```python
defs = Definitions(
    assets=[my_asset],
    resources={
        "database": DatabaseResource(connection_string="postgresql://prod-host/db"),
    },
)
```

**vs Airflow Connections:** Resources are Python code (version-controlled, testable).
Airflow Connections are stored in the metadata DB (hard to audit, no types).

---

## 5. Schedules

```python
from dagster import build_schedule_from_partitioned_job

daily_schedule = build_schedule_from_partitioned_job(
    job=full_etl_job,
    hour_of_day=1,   # 01:00 AM
)
```

**vs Airflow:** Same cron syntax. Key difference: Dagster schedules are defined in
Python code alongside your pipeline — not in the scheduler configuration.

---

## 6. Sensors

Sensors are **event-driven triggers** — they run on a poll interval and fire when
a condition is met.

```python
from dagster import sensor, RunRequest, SkipReason

@sensor(job=ingestion_only_job, minimum_interval_seconds=60)
def my_sensor(context):
    if data_is_ready():
        yield RunRequest(run_key="unique-id")
    else:
        yield SkipReason("Data not ready yet")
```

**vs Airflow Sensors:** Dagster sensors can yield **multiple** RunRequests per tick
(e.g., one per new file). Airflow sensors can only trigger one run.

---

## 7. Partitions

Partitions let you process data in time-based (or other) chunks:

```python
from dagster import DailyPartitionsDefinition, asset

daily_partitions = DailyPartitionsDefinition(start_date="2024-01-01")

@asset(partitions_def=daily_partitions)
def raw_sales_data(context) -> pd.DataFrame:
    date = context.partition_key   # "2024-01-15"
    return fetch_data_for(date)
```

**vs Airflow execution_date:** Dagster partitions are:
- Visible in the UI — see which partitions have been materialised
- Backfillable — select a date range in the UI, click "Backfill"
- Trackable — each partition has its own run status and metadata

---

## 8. Definitions (Entry Point)

Everything is registered in one `Definitions` object:

```python
# src/dagster_test/__init__.py
from dagster import Definitions, load_assets_from_modules

defs = Definitions(
    assets=load_assets_from_modules([ingestion, transformation, reporting]),
    jobs=[full_etl_job],
    schedules=[daily_schedule],
    sensors=[file_sensor],
    resources={"database": DatabaseResource()},
)
```

**vs Airflow DAG folder:** Airflow scans a folder for `DAG` objects.
Dagster has one explicit entry point — predictable, testable, no surprises.

---

## Next: [03 Assets Deep Dive →](03_ASSETS.md)

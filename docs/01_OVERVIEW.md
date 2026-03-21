# 01 — Dagster vs Airflow: The Big Picture

## Why consider Dagster?

| Pain point in Airflow | How Dagster solves it |
|---|---|
| No native data lineage — you have to infer it from task names | **Asset lineage is automatic** — Dagster tracks what data each task produces |
| XCom has a size limit; passing DataFrames requires S3/GCS manually | **IO Managers** handle data passing transparently (local, S3, BigQuery, etc.) |
| DAG = task topology only; no concept of "what data was produced" | **Software-Defined Assets (SDA)** — the data itself is the first-class citizen |
| Backfills re-run whole DAGs; hard to backfill one step | **Partition-level backfills** — select exact date ranges to re-run in the UI |
| Connections stored in the metadata DB, hard to audit or version | **Resources** are Python code, version-controlled, type-safe |
| Requires separate tools for data quality (Great Expectations hooks) | **Asset checks** built in — attach data tests directly to assets |
| Debugging requires reading raw logs or connecting to the DB | **Rich UI** — metadata, row counts, previews attached to every run |
| Scheduler and worker architecture is complex to scale | **Simple architecture** — one daemon process handles scheduling + sensing |

---

## Concept Mapping

| Airflow | Dagster | Notes |
|---------|---------|-------|
| `DAG` | `Job` + `Asset Graph` | Dagster separates "what data" (assets) from "how to run" (jobs) |
| `PythonOperator` / `Task` | `@asset` or `@op` | `@asset` is preferred — it declares what it *produces* |
| `XCom.push / pull` | Function parameters | `def clean(raw: pd.DataFrame)` — Dagster auto-wires |
| `Connection` | `Resource` | Python class, type-safe, testable, version-controlled |
| `Variable` | `Config` / `EnvVar` | Pydantic-validated config, passed at run time |
| `schedule_interval` | `ScheduleDefinition` or `build_schedule_from_partitioned_job` | Cron string same syntax |
| `FileSensor` / `HttpSensor` | `@sensor` | More flexible — can yield multiple runs per tick |
| `execution_date` / `ds` | `context.partition_key` | Explicit, not implicit |
| `dag_folder` scan | `Definitions` object | Single entry point, no magic file scanning |
| `TaskInstance` state | `Run` + `StepExecution` | Stored in PostgreSQL or SQLite |
| Airflow Scheduler | `dagster-daemon` | One process handles schedules, sensors, and run queue |
| Airflow Webserver | `dagster-webserver` | Includes asset catalog, lineage graph, run history |
| Airflow Workers (Celery/K8s) | Run Launcher | Docker or K8s run launcher replaces Celery/KubernetesExecutor |

---

## The Killer Feature: Software-Defined Assets

In Airflow, you write tasks. In Dagster, you write **assets** — descriptions of data
objects that should exist.

**Airflow style:**
```python
# You manage the data flow manually
def extract(**context):
    data = fetch_from_api()
    context["ti"].xcom_push("raw_data", data)   # manual

def transform(**context):
    data = context["ti"].xcom_pull("raw_data")   # manual, error-prone
    ...

with DAG("etl"):
    t1 = PythonOperator(task_id="extract", python_callable=extract)
    t2 = PythonOperator(task_id="transform", python_callable=transform)
    t1 >> t2   # explicit ordering
```

**Dagster style:**
```python
# Dagster manages the data flow — you just declare what you produce
@asset
def raw_sales_data() -> pd.DataFrame:
    return fetch_from_api()   # return the data — Dagster stores it

@asset
def cleaned_sales_data(raw_sales_data: pd.DataFrame) -> pd.DataFrame:
    # raw_sales_data is AUTOMATICALLY passed in — no xcom_pull needed
    return raw_sales_data.dropna()

# Dagster infers: raw_sales_data must run before cleaned_sales_data
# No >> operator needed. The function signature IS the dependency.
```

---

## Architecture Comparison

```
AIRFLOW                              DAGSTER
─────────────────────────────────    ─────────────────────────────────
Webserver  (UI)                      dagster-webserver  (UI + API)
Scheduler  (trigger DAGs)            dagster-daemon     (schedules + sensors)
Workers    (Celery / KubernetesExec) Run Launcher       (Docker / K8s Jobs)
Metadata DB (PostgreSQL)             Metadata DB        (PostgreSQL or SQLite)
DAG folder  (Python files)           Definitions object (single entry point)
```

Dagster's architecture is simpler: **3 processes** (webserver, daemon, user code server)
vs Airflow's **4–5 processes** (webserver, scheduler, workers, flower, triggerer).

---

## Next Steps

- **[02 Concepts](02_CONCEPTS.md)** — Deep dive into Assets, Jobs, Resources
- **[03 Assets](03_ASSETS.md)** — Walk through this repo's asset code
- **[07 Docker](07_DOCKER.md)** — Run the full stack with Docker Compose

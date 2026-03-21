# 06 — Partitions

## What are partitions?

Partitions let you **slice your pipeline by time (or any dimension)**.
Instead of one big run for all data, you have one run per day/week/month.

→ **Airflow equivalent:** `execution_date` / `ds` macro
→ **Key advantage:** Dagster tracks the materialisation status of **every partition** in the UI.

---

## File: `src/dagster_test/partitions/partitions.py`

```python
from dagster import DailyPartitionsDefinition

daily_partitions = DailyPartitionsDefinition(
    start_date="2024-01-01",
)
```

Attach to any asset:

```python
@asset(partitions_def=daily_partitions)
def raw_sales_data(context) -> pd.DataFrame:
    date = context.partition_key   # "2024-01-15"
    return fetch_data_for(date)
```

---

## Partition Types

```python
from dagster import (
    DailyPartitionsDefinition,
    HourlyPartitionsDefinition,
    WeeklyPartitionsDefinition,
    MonthlyPartitionsDefinition,
    StaticPartitionsDefinition,
    MultiPartitionsDefinition,
)

# Time-based
daily   = DailyPartitionsDefinition(start_date="2024-01-01")
hourly  = HourlyPartitionsDefinition(start_date="2024-01-01-00:00")
weekly  = WeeklyPartitionsDefinition(start_date="2024-01-01")
monthly = MonthlyPartitionsDefinition(start_date="2024-01-01")

# Static (any list of values)
regions = StaticPartitionsDefinition(["North", "South", "East", "West"])

# Multi-dimensional (date × region)
date_x_region = MultiPartitionsDefinition({
    "date":   DailyPartitionsDefinition(start_date="2024-01-01"),
    "region": StaticPartitionsDefinition(["North", "South", "East", "West"]),
})
```

---

## Using Partition Key in Assets

```python
@asset(partitions_def=daily_partitions)
def raw_sales_data(context: AssetExecutionContext) -> pd.DataFrame:
    # The date string for this specific run
    partition_date = context.partition_key   # "2024-01-15"

    # Use it to scope your data fetch
    df = fetch_data(start=partition_date, end=partition_date)
    return df
```

For `HourlyPartitionsDefinition`, `partition_key` = `"2024-01-15-03:00"`.
For `MonthlyPartitionsDefinition`, `partition_key` = `"2024-01-01"` (first day of month).

---

## Backfilling Partitions

### Via CLI

```bash
# Materialise a single date partition
uv run dagster asset materialize \
  --select "raw_sales_data" \
  --partition "2024-01-15"

# Materialise a range of partitions (use the UI for this — it's easier)
```

### Via UI

1. Open the Dagster UI → **Assets**
2. Click on any partitioned asset
3. Click **"Materialize selected partitions"**
4. A grid of all partitions appears — select any range (click + drag)
5. Click **"Launch backfill"**

This is the Dagster superpower vs Airflow: **visual partition management**.
In Airflow, backfilling requires `airflow dags backfill -s ... -e ...` on the CLI.

---

## Partition Status in the UI

The UI shows a **colour-coded grid** for each partitioned asset:
- 🟢 Green: Materialised successfully
- 🔴 Red: Failed
- ⬜ White: Never run
- 🟡 Yellow: Running now

You can see at a glance: "I'm missing last Tuesday's data" and click to backfill it.

---

## Partition Dependency Propagation

If `raw_sales_data` and `cleaned_sales_data` both use `daily_partitions`:
- Running `cleaned_sales_data` for `2024-01-15` automatically uses `raw_sales_data` for `2024-01-15`
- No date passing needed — the partition context propagates through the dependency chain

```
raw_sales_data[2024-01-15] ──▶ cleaned_sales_data[2024-01-15] ──▶ sales_report[2024-01-15]
raw_sales_data[2024-01-16] ──▶ cleaned_sales_data[2024-01-16] ──▶ sales_report[2024-01-16]
```

---

## Schedule + Partition Integration

`build_schedule_from_partitioned_job` automatically runs yesterday's partition:

```python
daily_etl_schedule = build_schedule_from_partitioned_job(
    job=full_etl_job,
    hour_of_day=1,    # runs at 01:00 AM
)
```

On Jan 16 at 01:00 AM → processes partition `"2024-01-15"` (yesterday's completed data).

---

## Next: [07 Docker →](07_DOCKER.md)

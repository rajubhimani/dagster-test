# 03 — Assets Deep Dive

## The Asset Graph in this repo

```
Group: ingestion          Group: transformation          Group: reporting
┌──────────────────┐      ┌────────────────────────┐    ┌──────────────┐
│  raw_sales_data  │─────▶│  cleaned_sales_data    │───▶│ sales_report │
└──────────────────┘  │   └────────────────────────┘ │  └──────────────┘
                      │   ┌────────────────────────┐ │
                      └──▶│  daily_sales_summary   │─┘
                          └────────────────────────┘
```

All four assets are partitioned by day — run them for any date independently.

---

## File: `src/dagster_test/assets/ingestion.py`

### `raw_sales_data`

```python
@asset(
    group_name="ingestion",
    partitions_def=daily_partitions,
    description="Raw sales records fetched from the source system for a given day.",
    metadata={
        "owner": "data-engineering@company.com",
        "source": "Sales API v2",
    },
)
def raw_sales_data(context: AssetExecutionContext) -> pd.DataFrame:
    partition_date = context.partition_key   # "2024-01-15"
    ...
    context.add_output_metadata({"num_records": len(df), ...})
    return df
```

**What to notice:**
- `partitions_def=daily_partitions` — this asset knows about dates
- `context.partition_key` — the date string for this run
- `context.add_output_metadata(...)` — data visible in the UI without reading logs
- Returns a `pd.DataFrame` — Dagster stores it and passes it to downstream assets

**In production, replace the Faker simulation with:**
```python
import requests

response = requests.get(
    f"https://api.example.com/sales",
    params={"date": partition_date},
    headers={"Authorization": f"Bearer {api_token}"},
)
df = pd.DataFrame(response.json()["records"])
```

---

## File: `src/dagster_test/assets/transformation.py`

### `cleaned_sales_data`

```python
@asset(
    group_name="transformation",
    partitions_def=daily_partitions,
)
def cleaned_sales_data(
    context: AssetExecutionContext,
    raw_sales_data: pd.DataFrame,   # ← dependency declared here
) -> pd.DataFrame:
    df = raw_sales_data.dropna(subset=["status"])
    ...
    return df
```

**What to notice:**
- `raw_sales_data: pd.DataFrame` in the function signature = "I depend on raw_sales_data"
- Dagster finds `raw_sales_data` in the same partition and passes it automatically
- No `xcom_pull`, no S3 path management, no file naming conventions

### `daily_sales_summary`

```python
@asset(group_name="transformation", partitions_def=daily_partitions)
def daily_sales_summary(
    context: AssetExecutionContext,
    cleaned_sales_data: pd.DataFrame,   # depends on the asset above
) -> pd.DataFrame:
    summary = cleaned_sales_data.groupby(["product", "region", "status"]).agg(...)
    return summary
```

Two-level dependency chain: `raw → cleaned → summary`. Dagster runs them in order.

---

## File: `src/dagster_test/assets/reporting.py`

### `sales_report`

```python
@asset(group_name="reporting", partitions_def=daily_partitions)
def sales_report(
    context: AssetExecutionContext,
    daily_sales_summary: pd.DataFrame,   # ← asset dependency
    notifications: NotificationResource, # ← resource dependency
) -> str:
    ...
    notifications.send(subject=..., body=...)
    return report_markdown
```

**What to notice:**
- Two types of dependencies in one function:
  - `daily_sales_summary: pd.DataFrame` → an upstream **asset** (auto-injected by Dagster)
  - `notifications: NotificationResource` → a **resource** (injected from Definitions)
- Dagster distinguishes them by the type annotation

---

## Asset Selection Syntax (CLI + UI)

```bash
# List all assets
uv run dagster asset list -m dagster_test

# Single asset for a partition
uv run dagster asset materialize -m dagster_test --select "raw_sales_data" --partition "2024-01-15"

# All assets in a group
uv run dagster asset materialize -m dagster_test --select "group:ingestion" --partition "2024-01-15"

# Asset + everything downstream
uv run dagster asset materialize -m dagster_test --select "raw_sales_data+" --partition "2024-01-15"

# Everything upstream of an asset
uv run dagster asset materialize -m dagster_test --select "+sales_report" --partition "2024-01-15"

# Entire pipeline
uv run dagster asset materialize -m dagster_test --select "*" --partition "2024-01-15"
```

---

## Asset Checks (Data Quality)

Attach data quality tests directly to assets:

```python
from dagster import asset_check, AssetCheckResult

@asset_check(asset=raw_sales_data, description="No null order IDs")
def check_no_null_order_ids(raw_sales_data: pd.DataFrame) -> AssetCheckResult:
    null_count = raw_sales_data["order_id"].isna().sum()
    return AssetCheckResult(
        passed=null_count == 0,
        metadata={"null_order_ids": null_count},
    )
```

Asset checks appear in the UI alongside the asset — green ✓ or red ✗ per partition.
**This replaces Great Expectations / dbt tests integration in Airflow setups.**

---

## IO Managers (Advanced)

By default, Dagster stores asset outputs **in memory** (fine for single-machine pipelines).
For production, use an IO Manager to persist assets to S3, GCS, BigQuery, etc.:

```python
from dagster_aws.s3 import S3PickleIOManager, S3Resource

defs = Definitions(
    assets=all_assets,
    resources={
        "io_manager": S3PickleIOManager(
            s3_resource=S3Resource(),
            s3_bucket="my-pipeline-bucket",
            s3_prefix="dagster/outputs",
        ),
    },
)
```

Now every asset output is automatically saved to S3 as a pickle file.
No code changes in the assets themselves — just swap the IO Manager.

---

## Next: [04 Resources →](04_RESOURCES.md)

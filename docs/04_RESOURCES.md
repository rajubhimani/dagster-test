# 04 — Resources: Configurable Dependencies

## What is a Resource?

A resource is any **shared dependency** your assets need:
- Database connection
- API client (Slack, SendGrid, Salesforce)
- File system (S3, GCS, local)
- ML model registry

Resources are:
- **Type-safe** — Pydantic validates all config
- **Swappable** — different config in dev vs prod without changing asset code
- **Testable** — pass a mock resource in unit tests
- **Version-controlled** — defined in Python, not in a metadata DB

---

## File: `src/dagster_test/resources/resources.py`

### `DatabaseResource`

```python
class DatabaseResource(ConfigurableResource):
    connection_string: str = "sqlite:///dagster_demo.db"
    pool_size: int = 5

    def query(self, sql: str) -> list[dict]:
        # Replace with real SQLAlchemy / psycopg2 / etc.
        ...
```

### `NotificationResource`

```python
class NotificationResource(ConfigurableResource):
    webhook_url: str = "http://mock-webhook-url"
    channel: str = "#data-alerts"
    enabled: bool = True

    def send(self, subject: str, body: str) -> None:
        # Replace with requests.post(self.webhook_url, ...)
        ...
```

---

## Wiring Resources to Assets

### Step 1: Declare the resource in the asset

```python
@asset
def sales_report(
    context: AssetExecutionContext,
    notifications: NotificationResource,  # ← parameter name must match key in Definitions
) -> str:
    notifications.send(subject="Report", body="Done!")
```

### Step 2: Register the resource in Definitions

```python
# src/dagster_test/__init__.py
defs = Definitions(
    assets=all_assets,
    resources={
        "notifications": NotificationResource(   # ← key = "notifications"
            webhook_url="http://mock",
            enabled=True,
        ),
    },
)
```

The parameter name in the `@asset` function must match the key in the `resources` dict.

---

## Environment-Specific Configuration

### Pattern 1: EnvVar (recommended for production)

```python
from dagster import EnvVar

defs = Definitions(
    resources={
        "database": DatabaseResource(
            connection_string=EnvVar("DATABASE_URL"),
        ),
        "notifications": NotificationResource(
            webhook_url=EnvVar("SLACK_WEBHOOK_URL"),
            enabled=EnvVar.int("NOTIFICATIONS_ENABLED"),
        ),
    },
)
```

`EnvVar` reads from environment variables at run time (not import time),
so you can use the same code in dev and prod.

### Pattern 2: Per-environment Definitions

```python
import os

ENV = os.environ.get("DAGSTER_ENV", "dev")

RESOURCES = {
    "dev": {
        "database": DatabaseResource(connection_string="sqlite:///local.db"),
        "notifications": NotificationResource(enabled=False),
    },
    "prod": {
        "database": DatabaseResource(connection_string=EnvVar("DATABASE_URL")),
        "notifications": NotificationResource(webhook_url=EnvVar("SLACK_WEBHOOK_URL")),
    },
}

defs = Definitions(
    assets=all_assets,
    resources=RESOURCES[ENV],
)
```

---

## Testing with Mock Resources

```python
# tests/test_assets.py
from dagster import materialize
from dagster_test.assets.reporting import sales_report
from dagster_test.resources.resources import NotificationResource

def test_sales_report():
    result = materialize(
        [sales_report],
        resources={
            "notifications": NotificationResource(enabled=False),  # ← mock: no real webhook
        },
        partition_key="2024-01-15",
    )
    assert result.success
    output = result.output_for_node("sales_report")
    assert "2024-01-15" in output
```

---

## Built-in Dagster Resources (useful integrations)

```python
# AWS S3
from dagster_aws.s3 import S3Resource
s3 = S3Resource(region_name="us-east-1")

# Google BigQuery
from dagster_gcp.bigquery import BigQueryResource
bq = BigQueryResource(project="my-gcp-project")

# Snowflake
from dagster_snowflake import SnowflakeResource
sf = SnowflakeResource(account="xxx", user="yyy", password=EnvVar("SF_PASSWORD"))

# dbt
from dagster_dbt import DbtCliResource
dbt = DbtCliResource(project_dir="./dbt_project")

# Slack
from dagster_slack import SlackResource
slack = SlackResource(token=EnvVar("SLACK_BOT_TOKEN"))
```

All of these are drop-in replacements for your `NotificationResource` and `DatabaseResource`.

---

## Next: [05 Jobs, Schedules & Sensors →](05_JOBS_SCHEDULES_SENSORS.md)

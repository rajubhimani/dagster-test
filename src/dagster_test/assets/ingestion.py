"""
INGESTION ASSETS — Group: "ingestion"

Responsibility: Pull raw data from the source system.
→ Airflow equivalent: An extract task / PythonOperator that writes to XCom or S3.

Key Dagster advantage:
  - The OUTPUT (the DataFrame) IS the asset. Dagster tracks it automatically.
  - No XCom size limits — IO managers handle large datasets transparently.
  - Automatic data lineage: Dagster knows raw_sales_data feeds into cleaned_sales_data.
"""

import random

import pandas as pd
from faker import Faker

from dagster import AssetExecutionContext, asset

from dagster_test.partitions.partitions import daily_partitions

fake = Faker()


@asset(
    group_name="ingestion",                          # Groups assets visually in the UI
    partitions_def=daily_partitions,                 # One run per day of data
    description="Raw sales records fetched from the source system for a given day.",
    metadata={                                        # Shown in Dagster UI asset catalog
        "owner": "data-engineering@company.com",
        "source": "Sales API v2",
        "docs_url": "https://internal-wiki/sales-api",
    },
)
def raw_sales_data(context: AssetExecutionContext) -> pd.DataFrame:
    """
    Simulates pulling raw sales records from an upstream API or database.

    In production, replace the Faker simulation with your real API call:
        response = requests.get(f"https://api.example.com/sales?date={partition_date}")
        df = pd.DataFrame(response.json()["records"])
    """
    partition_date = context.partition_key  # e.g. "2024-01-15"
    context.log.info("Ingesting raw sales data for partition: %s", partition_date)

    # ── Simulate API response ────────────────────────────────────────────────
    seed = int(partition_date.replace("-", ""))
    random.seed(seed)
    Faker.seed(seed)

    n_records = random.randint(80, 120)

    records = [
        {
            "order_id":       f"ORD-{seed}-{i:04d}",
            "customer_id":    fake.uuid4(),
            "customer_name":  fake.name(),
            "product":        random.choice(["Widget Pro", "Gadget Plus", "Doohickey Max", "Widget Lite"]),
            "category":       random.choice(["Electronics", "Tools", "Accessories"]),
            "amount":         round(random.uniform(9.99, 499.99), 2),
            "quantity":       random.randint(1, 10),
            # Intentional data quality issues for the transform step to fix:
            "status":         random.choice(["completed", "completed", "pending", "cancelled", None]),
            "region":         random.choice(["North", "South", "East", "West"]),
            "date":           partition_date,
        }
        for i in range(n_records)
    ]

    df = pd.DataFrame(records)

    # ── Attach metadata visible in the Dagster UI ────────────────────────────
    # This shows up in the "Asset Details" panel — great for debugging & auditing.
    context.add_output_metadata(
        {
            "num_records":    len(df),
            "partition_date": partition_date,
            "columns":        df.columns.tolist(),
            "null_statuses":  int(df["status"].isna().sum()),
            "preview":        df.head(5).to_dict("records"),   # shown as table in UI
        }
    )

    context.log.info("Ingested %d records for %s", len(df), partition_date)
    return df

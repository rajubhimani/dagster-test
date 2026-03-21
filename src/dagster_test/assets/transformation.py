"""
TRANSFORMATION ASSETS — Group: "transformation"

Responsibility: Clean, validate, and aggregate raw data.
→ Airflow equivalent: Transform tasks that read from / write to intermediate storage.

Key Dagster advantage:
  - Asset dependencies are declared as FUNCTION PARAMETERS (raw_sales_data: pd.DataFrame)
  - Dagster automatically passes the upstream asset's value — no manual XCom.pull()
  - The UI shows a visual lineage graph: raw → cleaned → summary
"""

import pandas as pd
from dagster import AssetExecutionContext, asset

from dagster_test.partitions.partitions import daily_partitions


# ── Asset 1: Cleaned Sales Data ──────────────────────────────────────────────
@asset(
    group_name="transformation",
    partitions_def=daily_partitions,
    description="Validated and cleaned sales records — nulls removed, types normalised.",
)
def cleaned_sales_data(
    context: AssetExecutionContext,
    raw_sales_data: pd.DataFrame,  # ← Dagster sees this and wires up the dependency
) -> pd.DataFrame:
    """
    Cleans raw_sales_data:
      1. Drops rows where status is NULL
      2. Filters out invalid amounts (<= 0)
      3. Normalises status to lowercase

    The parameter `raw_sales_data` tells Dagster:
      "this asset depends on raw_sales_data — run that first and pass its output here."
    No explicit task_id references, no XCom.pull(), no file path passing.
    """
    context.log.info("Cleaning and validating sales data...")
    original_count = len(raw_sales_data)
    df = raw_sales_data.copy()

    # Step 1: Drop rows with null status
    df = df.dropna(subset=["status"])
    nulls_removed = original_count - len(df)

    # Step 2: Drop rows with invalid amounts
    before_amount_filter = len(df)
    df = df[df["amount"] > 0]
    invalid_amounts = before_amount_filter - len(df)

    # Step 3: Normalise text fields
    df["status"] = df["status"].str.lower().str.strip()
    df["product"] = df["product"].str.strip()
    df["region"] = df["region"].str.strip()

    # Step 4: Ensure correct dtypes
    df["amount"] = df["amount"].astype(float)
    df["quantity"] = df["quantity"].astype(int)

    context.add_output_metadata(
        {
            "original_records": original_count,
            "cleaned_records":  len(df),
            "nulls_removed":    nulls_removed,
            "invalid_amounts":  invalid_amounts,
            "pass_rate_pct":    round(len(df) / original_count * 100, 1),
        }
    )
    context.log.info("Cleaning done: %d → %d records", original_count, len(df))
    return df


# ── Asset 2: Daily Sales Summary ─────────────────────────────────────────────
@asset(
    group_name="transformation",
    partitions_def=daily_partitions,
    description="Aggregated daily metrics grouped by product, region, and status.",
)
def daily_sales_summary(
    context: AssetExecutionContext,
    cleaned_sales_data: pd.DataFrame,  # ← Depends on the asset above
) -> pd.DataFrame:
    """
    Aggregates cleaned_sales_data into per-product/region/status metrics.

    Output columns:
      product, region, status,
      total_revenue, total_orders, avg_order_value, total_quantity
    """
    context.log.info("Computing daily sales summary...")

    summary = (
        cleaned_sales_data
        .groupby(["product", "region", "status"], as_index=False)
        .agg(
            total_revenue=("amount",   "sum"),
            total_orders= ("order_id", "count"),
            avg_order_value=("amount", "mean"),
            total_quantity=("quantity","sum"),
        )
    )
    summary["total_revenue"]    = summary["total_revenue"].round(2)
    summary["avg_order_value"]  = summary["avg_order_value"].round(2)

    context.add_output_metadata(
        {
            "total_revenue":  float(summary["total_revenue"].sum()),
            "total_orders":   int(summary["total_orders"].sum()),
            "products":       sorted(summary["product"].unique().tolist()),
            "regions":        sorted(summary["region"].unique().tolist()),
            "preview":        summary.head(10).to_dict("records"),
        }
    )
    context.log.info("Summary computed: %d group rows", len(summary))
    return summary

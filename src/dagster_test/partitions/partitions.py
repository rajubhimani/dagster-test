"""
Partition definitions for the sales pipeline.

Partitions let you process data in time-based (or other) chunks.
→ Airflow equivalent: execution_date / ds — but with full backfill UI support.

Key benefit over Airflow:
  - Visual backfill selector in UI (pick any date range, re-run individual partitions)
  - Automatic data lineage per-partition
  - Never accidentally reprocess wrong day's data
"""

from dagster import DailyPartitionsDefinition, WeeklyPartitionsDefinition

# ── Daily Partitions ─────────────────────────────────────────────────────────
# Each partition = one day of data.
# When you run the pipeline for "2024-01-15", `context.partition_key` = "2024-01-15"
daily_partitions = DailyPartitionsDefinition(
    start_date="2024-01-01",
    # end_date="2024-12-31",  # Leave open for a running pipeline
    # timezone="America/New_York",  # Optional: timezone-aware partitions
)

# ── Weekly Partitions ────────────────────────────────────────────────────────
# Each partition = one week of data (Monday–Sunday).
weekly_partitions = WeeklyPartitionsDefinition(
    start_date="2024-01-01",
)

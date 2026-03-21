"""
SCHEDULES — Time-based triggers for jobs.

→ Airflow equivalent: schedule_interval in a DAG definition.

Two schedule styles shown:
  1. build_schedule_from_partitioned_job  — auto-aligns with partition cadence (recommended)
  2. ScheduleDefinition with cron string  — manual cron, for non-partitioned jobs
"""

from dagster import ScheduleDefinition, build_schedule_from_partitioned_job

from dagster_test.jobs.jobs import full_etl_job, ingestion_only_job

# ── Style 1: Partition-aware schedule (RECOMMENDED for partitioned jobs) ──────
#
# build_schedule_from_partitioned_job automatically:
#   - Knows the partition cadence (daily in our case)
#   - Sets the correct partition_key for each run (yesterday's date)
#   - Prevents re-running already-completed partitions
#
daily_etl_schedule = build_schedule_from_partitioned_job(
    job=full_etl_job,
    name="daily_etl_schedule",
    hour_of_day=1,      # 01:00 AM — process yesterday's data
    minute_of_hour=0,
    # default_status=DefaultScheduleStatus.RUNNING,  # Auto-start on deploy
)

# ── Style 2: Plain cron schedule (for non-partitioned jobs or custom timing) ──
#
# ingestion_hourly_schedule = ScheduleDefinition(
#     job=ingestion_only_job,
#     cron_schedule="0 * * * *",   # every hour
#     name="ingestion_hourly_schedule",
#     description="Runs ingestion every hour for near-real-time data.",
# )

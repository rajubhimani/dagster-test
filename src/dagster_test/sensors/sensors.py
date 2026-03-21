"""
SENSORS — Event-driven triggers (polling-based).

→ Airflow equivalent: FileSensor, ExternalTaskSensor, HttpSensor, etc.

─────────────────────────────────────────────────────────────────────
PERFORMANCE: The Watermark Cursor Pattern
─────────────────────────────────────────────────────────────────────
❌ WRONG approach (what beginners do):
    cursor = comma-separated list of ALL seen filenames
    Problem: with 15 years of data (5,000+ files) —
      - listing the full directory every 30s is slow
      - cursor string grows to megabytes
      - set diff is O(n) on every tick

✅ RIGHT approach (what's implemented below):
    cursor = a single TIMESTAMP (last time we found new files)
    Each tick: only look at files NEWER than that timestamp.
    No matter how many historical files exist, each tick is O(new files only).

The same pattern applies everywhere:
  - Local filesystem  → os.path.getmtime()
  - S3               → obj["LastModified"]
  - Database          → WHERE created_at > last_cursor_ts
  - REST API          → ?updated_since=<cursor_iso>
─────────────────────────────────────────────────────────────────────
"""

import os
from datetime import datetime, timezone

from dagster import RunRequest, SensorEvaluationContext, SkipReason, sensor

from dagster_test.jobs.jobs import ingestion_only_job


# ── Sensor 1: Local filesystem — timestamp watermark ─────────────────────────

@sensor(
    job=ingestion_only_job,
    minimum_interval_seconds=30,
    description=(
        "Watches DATA_WATCH_DIR for CSV files newer than the last check. "
        "Timestamp-cursor pattern — safe for directories with years of historical data."
    ),
)
def new_data_file_sensor(context: SensorEvaluationContext):
    """
    Timestamp-watermark sensor for a local directory.

    Cursor  = Unix timestamp (float) of the newest file we've already processed.
    Each tick = only check files with mtime > cursor  →  O(new files), not O(all files).

    With 15 years / 5,000 files:
      ❌ Old pattern: loads all 5,000 names into cursor, diffs two huge sets every tick.
      ✅ This pattern: one float in cursor, stat each file once, skip if not newer.

    To test manually:
        mkdir -p /tmp/dagster_incoming
        touch /tmp/dagster_incoming/sales_2024-01-20.csv
    Then: Dagster UI → Sensors → new_data_file_sensor → "Preview Tick"
    """
    watch_dir = os.environ.get("DATA_WATCH_DIR", "/tmp/dagster_incoming")

    if not os.path.exists(watch_dir):
        yield SkipReason(f"Watch directory does not exist: {watch_dir}")
        return

    # ── Cursor = single float (Unix mtime of last processed file) ───────────
    # On first run cursor is None → use 0.0 to catch all existing files.
    # On subsequent runs → only files newer than this timestamp are processed.
    last_mtime: float = float(context.cursor) if context.cursor else 0.0

    new_max_mtime = last_mtime
    new_files: list[tuple[float, str]] = []

    for filename in os.listdir(watch_dir):
        if not filename.endswith(".csv"):
            continue
        filepath = os.path.join(watch_dir, filename)
        try:
            mtime = os.path.getmtime(filepath)
        except FileNotFoundError:
            continue  # file deleted between listdir and stat — safe to skip

        if mtime > last_mtime:                           # ← the key check
            new_files.append((mtime, filename))
            new_max_mtime = max(new_max_mtime, mtime)

    if not new_files:
        yield SkipReason(
            f"No CSV files newer than {datetime.fromtimestamp(last_mtime).isoformat()}"
        )
        return

    # ── One RunRequest per new file (oldest-first to process in order) ───────
    for mtime, filename in sorted(new_files):
        date_part = filename.replace("sales_", "").replace(".csv", "")
        context.log.info(
            "New file: %s  (modified: %s)", filename, datetime.fromtimestamp(mtime).isoformat()
        )
        yield RunRequest(
            run_key=filename,        # idempotency key — Dagster deduplicates on this
            partition_key=date_part,
        )

    # ── Advance cursor to the latest mtime we saw ────────────────────────────
    # Next tick will skip everything up to and including this moment.
    context.update_cursor(str(new_max_mtime))


# ── Sensor 2: S3 bucket — timestamp watermark ────────────────────────────────
# Uncomment + uv add dagster-aws boto3
#
# @sensor(job=ingestion_only_job, minimum_interval_seconds=60)
# def s3_data_sensor(context: SensorEvaluationContext):
#     """
#     S3 prefix sensor using LastModified timestamp.
#     Safe for buckets with millions of objects / 15 years of files.
#
#     Cursor = ISO-format UTC datetime of last check.
#     Each tick paginates S3, but skips any object whose LastModified <= cursor.
#     """
#     import boto3
#     BUCKET = os.environ.get("S3_BUCKET", "my-sales-bucket")
#     PREFIX = os.environ.get("S3_PREFIX", "sales/")
#
#     last_check = (
#         datetime.fromisoformat(context.cursor)
#         if context.cursor
#         else datetime.min.replace(tzinfo=timezone.utc)
#     )
#
#     s3 = boto3.client("s3")
#     paginator = s3.get_paginator("list_objects_v2")
#     new_objects: list[dict] = []
#
#     for page in paginator.paginate(Bucket=BUCKET, Prefix=PREFIX):
#         for obj in page.get("Contents", []):
#             if obj["LastModified"] > last_check:   # ← timestamp check
#                 new_objects.append(obj)
#
#     if not new_objects:
#         yield SkipReason(f"No new S3 objects since {last_check.isoformat()}")
#         return
#
#     for obj in sorted(new_objects, key=lambda x: x["LastModified"]):
#         key      = obj["Key"]                       # "sales/sales_2024-01-15.csv"
#         filename = key.split("/")[-1]
#         date_part = filename.replace("sales_", "").replace(".csv", "")
#         yield RunRequest(run_key=key, partition_key=date_part)
#
#     context.update_cursor(datetime.now(timezone.utc).isoformat())


# ── Sensor 3: Database new-rows sensor — max-ID watermark ────────────────────
#
# @sensor(job=ingestion_only_job, minimum_interval_seconds=120)
# def db_new_batch_sensor(context: SensorEvaluationContext):
#     """
#     Polls for new rows using a max-ID cursor.
#     Safe for tables with billions of rows / years of history.
#
#     Cursor = max row ID already processed.
#     Query uses WHERE id > cursor — hits the index, no full table scan.
#     """
#     last_id = int(context.cursor) if context.cursor else 0
#
#     rows = database.query(
#         f"SELECT id, batch_date FROM batches WHERE id > {last_id} ORDER BY id LIMIT 100"
#     )
#     if not rows:
#         yield SkipReason(f"No new batches since id={last_id}")
#         return
#
#     for row in rows:
#         yield RunRequest(run_key=str(row["id"]), partition_key=row["batch_date"])
#
#     context.update_cursor(str(max(r["id"] for r in rows)))

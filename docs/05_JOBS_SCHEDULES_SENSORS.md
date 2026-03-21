# 05 — Jobs, Schedules & Sensors

## Jobs

A **job** is a named, runnable selection of assets. It's how you say:
"Materialise these assets together."

### File: `src/dagster_test/jobs/jobs.py`

```python
from dagster import AssetSelection, define_asset_job

# Full pipeline
full_etl_job = define_asset_job(
    name="full_etl_job",
    selection=AssetSelection.groups("ingestion", "transformation", "reporting"),
    description="Full pipeline: Extract → Transform → Report.",
    tags={"team": "data-engineering"},
)

# Ingestion only (used by sensor)
ingestion_only_job = define_asset_job(
    name="ingestion_only_job",
    selection=AssetSelection.groups("ingestion"),
)
```

### Asset Selection options

```python
AssetSelection.groups("ingestion")                  # all assets in a group
AssetSelection.assets("raw_sales_data")             # specific asset by name
AssetSelection.keys("dagster_test/raw_sales_data")  # by asset key
AssetSelection.all()                                # everything

# Combine with set operations:
AssetSelection.groups("ingestion") | AssetSelection.groups("transformation")  # union
AssetSelection.all() - AssetSelection.groups("reporting")                     # exclude
```

### Run a job from CLI

```bash
# List jobs
uv run dagster job list -m dagster_test

# Run for a specific partition
uv run dagster job execute -j full_etl_job -m dagster_test

# Or use the UI: Jobs → full_etl_job → Launch Run
```

---

## Schedules

### File: `src/dagster_test/schedules/schedules.py`

#### Style 1: Partition-aware (recommended)

```python
from dagster import build_schedule_from_partitioned_job

daily_etl_schedule = build_schedule_from_partitioned_job(
    job=full_etl_job,
    hour_of_day=1,       # 01:00 AM UTC
    minute_of_hour=0,
    name="daily_etl_schedule",
)
```

`build_schedule_from_partitioned_job` automatically:
- Runs at the specified time each day
- Uses **yesterday's date** as the partition key (process yesterday's complete data)
- Skips already-materialised partitions

#### Style 2: Plain cron

```python
from dagster import ScheduleDefinition

hourly_ingestion = ScheduleDefinition(
    job=ingestion_only_job,
    cron_schedule="0 * * * *",   # every hour
    name="hourly_ingestion",
)
```

### Cron quick reference

| Cron expression | Meaning |
|----------------|---------|
| `0 1 * * *` | Every day at 01:00 AM |
| `0 */6 * * *` | Every 6 hours |
| `0 9 * * 1-5` | Weekdays at 9 AM |
| `0 0 1 * *` | First of each month |
| `@hourly` | Every hour |
| `@daily` | Every day at midnight |

### Manage schedules from CLI

```bash
export DAGSTER_HOME=$(pwd)   # required for schedule/sensor commands

uv run dagster schedule list    -m dagster_test
uv run dagster schedule start   -m dagster_test daily_etl_schedule
uv run dagster schedule stop    -m dagster_test daily_etl_schedule
uv run dagster schedule preview -m dagster_test daily_etl_schedule
```

> **Important:** Schedules only fire when `dagster-daemon` is running.
> In local dev, `dagster dev` starts the daemon automatically.
> In Docker/K8s, the daemon is a separate service.

---

## Sensors

A **sensor** polls for an external condition and triggers runs when it's true.

### File: `src/dagster_test/sensors/sensors.py`

---

### The Cursor — and why it matters at scale

The sensor `cursor` is persistent state stored between ticks. How you design it
determines whether your sensor is fast or broken with large datasets.

#### ❌ Naive cursor (breaks with years of data)

```python
# Stores ALL seen filenames — grows unbounded
seen_files = set(context.cursor.split(",")) if context.cursor else set()
current_files = {f for f in os.listdir(watch_dir)}  # loads ALL files every tick
new_files = current_files - seen_files               # O(n) diff

context.update_cursor(",".join(current_files))       # cursor grows forever
```

**With 15 years of data (5,000+ files):**
- Every tick: lists ~5,000 filenames, builds two huge sets, diffs them
- Cursor string grows to megabytes stored in the metadata DB
- Gets progressively slower as data accumulates

#### ✅ Timestamp watermark cursor (production-safe)

```python
# Cursor = one float (Unix mtime). Never grows. Always O(new files only).
last_mtime: float = float(context.cursor) if context.cursor else 0.0

for filename in os.listdir(watch_dir):
    mtime = os.path.getmtime(filepath)
    if mtime > last_mtime:              # ← skip all historical files instantly
        new_files.append((mtime, filename))

context.update_cursor(str(new_max_mtime))   # still just one float
```

**With 15 years of data:** cursor is ~13 bytes, historical files are skipped in one
comparison per file. Performance stays constant no matter how much data accumulates.

---

### Sensor implementation

```python
@sensor(job=ingestion_only_job, minimum_interval_seconds=30)
def new_data_file_sensor(context: SensorEvaluationContext):
    watch_dir = os.environ.get("DATA_WATCH_DIR", "/tmp/dagster_incoming")

    if not os.path.exists(watch_dir):
        yield SkipReason(f"Watch directory does not exist: {watch_dir}")
        return

    last_mtime: float = float(context.cursor) if context.cursor else 0.0
    new_max_mtime = last_mtime
    new_files: list[tuple[float, str]] = []

    for filename in os.listdir(watch_dir):
        if not filename.endswith(".csv"):
            continue
        mtime = os.path.getmtime(os.path.join(watch_dir, filename))
        if mtime > last_mtime:
            new_files.append((mtime, filename))
            new_max_mtime = max(new_max_mtime, mtime)

    if not new_files:
        yield SkipReason(f"No CSV files newer than {datetime.fromtimestamp(last_mtime).isoformat()}")
        return

    for mtime, filename in sorted(new_files):              # oldest-first
        date_part = filename.replace("sales_", "").replace(".csv", "")
        yield RunRequest(run_key=filename, partition_key=date_part)

    context.update_cursor(str(new_max_mtime))
```

---

### Watermark pattern for every source type

| Source | Cursor type | How to filter |
|--------|------------|---------------|
| Local folder | `float` — Unix mtime | `if os.path.getmtime(f) > last_mtime` |
| S3 bucket | `str` — ISO UTC datetime | `if obj["LastModified"] > last_check` |
| Database table | `int` — max row ID | `WHERE id > {last_id} ORDER BY id` |
| REST API | `str` — ISO UTC datetime | `?updated_since={cursor}` |

All three variants (S3, database, API) are in `sensors.py` as commented examples
ready to uncomment.

#### S3 example (from sensors.py)

```python
# Cursor = ISO datetime string — one small string, forever
last_check = (
    datetime.fromisoformat(context.cursor)
    if context.cursor
    else datetime.min.replace(tzinfo=timezone.utc)
)

s3 = boto3.client("s3")
for page in paginator.paginate(Bucket=BUCKET, Prefix=PREFIX):
    for obj in page.get("Contents", []):
        if obj["LastModified"] > last_check:     # ← skip historical objects
            new_objects.append(obj)

context.update_cursor(datetime.now(timezone.utc).isoformat())
```

#### Database example (from sensors.py)

```python
# Cursor = max ID — one integer, forever
last_id = int(context.cursor) if context.cursor else 0

rows = database.query(
    f"SELECT id, batch_date FROM batches WHERE id > {last_id} ORDER BY id LIMIT 100"
)
# WHERE id > {last_id} hits the primary key index — no full table scan ever

context.update_cursor(str(max(r["id"] for r in rows)))
```

---

### Test the sensor manually

```bash
# Create the watch directory and drop a test file
mkdir -p /tmp/dagster_incoming
touch /tmp/dagster_incoming/sales_2024-01-20.csv

# In the UI: Sensors → new_data_file_sensor → "Preview Tick"
# You'll see a RunRequest for partition 2024-01-20

# Or trigger from CLI:
export DAGSTER_HOME=$(pwd)
uv run dagster sensor start -m dagster_test new_data_file_sensor
```

### Manage sensors from CLI

```bash
export DAGSTER_HOME=$(pwd)   # required for sensor commands

uv run dagster sensor list   -m dagster_test
uv run dagster sensor start  -m dagster_test new_data_file_sensor
uv run dagster sensor stop   -m dagster_test new_data_file_sensor
uv run dagster sensor cursor --name new_data_file_sensor -m dagster_test
```

---

## Execution Flow

```
dagster-daemon (running continuously)
    │
    ├── Every minute: check schedules
    │     └── If cron fires → launch full_etl_job run for yesterday's partition
    │
    └── Every 30s: poll sensors
          └── new_data_file_sensor
                ├── mtime check → all historical files skipped in O(1) per file
                ├── No new files → SkipReason (logged, no run)
                └── New file found → RunRequest → launch ingestion_only_job
```

---

## Next: [06 Partitions →](06_PARTITIONS.md)

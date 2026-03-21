"""
JOBS — Selections of assets to materialise together.

→ Airflow equivalent: A DAG (a named, schedulable unit of work).

In Dagster, a "Job" is just a named subset of your asset graph.
You don't define execution order here — that comes from asset dependencies.

Two jobs defined below:
  full_etl_job      — runs the entire pipeline end-to-end
  ingestion_only_job — runs only the ingestion step (useful for backfills)
"""

from dagster import AssetSelection, define_asset_job

# ── Full ETL Job ──────────────────────────────────────────────────────────────
# Selects ALL assets in the three groups: ingestion → transformation → reporting
full_etl_job = define_asset_job(
    name="full_etl_job",
    selection=AssetSelection.groups("ingestion", "transformation", "reporting"),
    description="Full pipeline: Extract → Transform → Report. Runs daily via schedule.",
    tags={
        "team":        "data-engineering",
        "pipeline":    "sales-etl",
        "criticality": "high",
    },
)

# ── Ingestion-Only Job ────────────────────────────────────────────────────────
# Selects only the "ingestion" group — useful for:
#   - Backfilling raw data without re-running transforms
#   - Testing ingestion in isolation
#   - Triggered by the file-sensor when new data arrives
ingestion_only_job = define_asset_job(
    name="ingestion_only_job",
    selection=AssetSelection.groups("ingestion"),
    description="Ingestion only — fetches raw data. Used by the file sensor.",
    tags={"team": "data-engineering"},
)

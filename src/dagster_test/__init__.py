"""
dagster_test — Main Definitions Entry Point

This is the single file Dagster loads when it starts.
It wires EVERYTHING together: assets, jobs, schedules, sensors, resources.

→ Airflow equivalent: The dag_folder (Dagster loads one file; Airflow scans a folder)

The `Definitions` object is the modern Dagster 1.x API (replaces @repository).
Think of it as the "manifest" of your entire pipeline.
"""

from dagster import Definitions, EnvVar, load_assets_from_modules

from dagster_test.assets import ingestion, reporting, transformation
from dagster_test.jobs.jobs import full_etl_job, ingestion_only_job
from dagster_test.resources.resources import DatabaseResource, NotificationResource
from dagster_test.schedules.schedules import daily_etl_schedule
from dagster_test.sensors.sensors import new_data_file_sensor

# ── Collect all assets from the asset modules ─────────────────────────────────
# load_assets_from_modules scans each module for @asset-decorated functions.
# You can also use load_assets_from_package_module for entire packages.
all_assets = load_assets_from_modules([ingestion, transformation, reporting])

# ── Wire everything into one Definitions object ───────────────────────────────
defs = Definitions(
    # Every @asset in your codebase
    assets=all_assets,

    # Named subsets of assets you can trigger / schedule
    jobs=[full_etl_job, ingestion_only_job],

    # Time-based triggers
    schedules=[daily_etl_schedule],

    # Event-driven triggers
    sensors=[new_data_file_sensor],

    # Shared dependencies injected into assets at runtime.
    # Key name must match the parameter name in the @asset function.
    #
    # LOCAL CONFIG (default): SQLite DB, mock notifications
    # PRODUCTION: Override via environment variables or dagster.yaml
    resources={
        "database": DatabaseResource(
            connection_string="sqlite:///dagster_demo.db",
        ),
        "notifications": NotificationResource(
            webhook_url="http://mock-webhook",
            channel="#data-alerts",
            enabled=True,
        ),
    },

    # ── Environment-variable-driven config (production pattern) ────────────
    # Uncomment to drive resource config from env vars:
    #
    # resources={
    #     "database": DatabaseResource(
    #         connection_string=EnvVar("DATABASE_URL"),
    #     ),
    #     "notifications": NotificationResource(
    #         webhook_url=EnvVar("SLACK_WEBHOOK_URL"),
    #         enabled=EnvVar.int("NOTIFICATIONS_ENABLED"),
    #     ),
    # },
)

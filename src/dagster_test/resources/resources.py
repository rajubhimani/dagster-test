"""
Resources — Shared dependencies injected into assets/ops at runtime.

→ Airflow equivalent: Connections + Variables
  But Dagster resources are:
  - Type-safe (Pydantic models)
  - Swappable per environment (dev vs prod config in dagster.yaml or Definitions)
  - Testable (pass a mock resource in unit tests)
  - Visible in the Dagster UI (see resource config per run)

Usage in an asset:
    @asset
    def my_asset(context, database: DatabaseResource):
        conn = database.query("SELECT 1")

Wired together in dagster_test/__init__.py → Definitions(resources={...})
"""

import logging

from dagster import ConfigurableResource

logger = logging.getLogger(__name__)


# ── Database Resource ────────────────────────────────────────────────────────
class DatabaseResource(ConfigurableResource):
    """
    Mock database connection.

    In production, replace the body of query() / execute() with real SQLAlchemy,
    psycopg2, snowflake-connector, etc.

    Config example in dagster.yaml:
        resources:
          database:
            config:
              connection_string: "postgresql://user:pass@localhost/mydb"
    """

    connection_string: str = "sqlite:///dagster_demo.db"
    pool_size: int = 5

    def query(self, sql: str) -> list[dict]:
        """Execute a SELECT and return rows as list of dicts."""
        logger.info("[DB] Executing query: %s", sql[:120])
        # TODO: replace with real DB call, e.g.:
        #   engine = create_engine(self.connection_string)
        #   with engine.connect() as conn:
        #       return [dict(row) for row in conn.execute(text(sql))]
        return []

    def execute(self, sql: str, params: dict | None = None) -> None:
        """Execute an INSERT / UPDATE / DELETE statement."""
        logger.info("[DB] Executing statement: %s", sql[:120])


# ── Notification Resource ────────────────────────────────────────────────────
class NotificationResource(ConfigurableResource):
    """
    Mock notification sender (Slack / email / PagerDuty).

    Disable notifications in tests by setting enabled=False.
    """

    webhook_url: str = "http://mock-webhook-url"
    channel: str = "#data-alerts"
    enabled: bool = True

    def send(self, subject: str, body: str) -> None:
        """Send an alert notification."""
        if not self.enabled:
            logger.info("[NOTIFICATIONS DISABLED] Would send: %s", subject)
            return

        # TODO: replace with real HTTP call, e.g.:
        #   requests.post(self.webhook_url, json={"text": f"*{subject}*\n{body}"})
        logger.info("[NOTIFICATION] Channel : %s", self.channel)
        logger.info("[NOTIFICATION] Subject : %s", subject)
        logger.info("[NOTIFICATION] Body    : %s", body)

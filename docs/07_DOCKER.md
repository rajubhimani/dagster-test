# 07 — Docker Deployment

## Architecture

```
┌─────────────────────────────────────────────────────────────┐
│                     docker-compose.yml                       │
│                                                              │
│  ┌─────────────────┐    ┌──────────────────────────────┐    │
│  │    postgres      │    │     dagster_user_code         │    │
│  │  (port 5432)     │    │     (gRPC port 4000)          │    │
│  │  Metadata store  │    │     Your pipeline code        │    │
│  └────────┬─────────┘    └──────────────┬───────────────┘    │
│           │                             │                    │
│  ┌────────▼─────────┐    ┌──────────────▼───────────────┐    │
│  │ dagster_webserver│    │      dagster_daemon            │    │
│  │  (port 3000)     │    │  Schedules + Sensors           │    │
│  │  UI + GraphQL    │    │  Run queue manager             │    │
│  └──────────────────┘    └──────────────────────────────┘    │
└─────────────────────────────────────────────────────────────┘
```

**Key insight:** `dagster_user_code` is the ONLY container with your pipeline code.
The webserver and daemon are generic Dagster services — they connect to user code via gRPC.
When you update your pipeline, **you only rebuild one image**.

---

## Files

| File | Purpose |
|------|---------|
| `Dockerfile` | Builds your pipeline code image |
| `docker-compose.yml` | Orchestrates all 4 services |
| `dagster_docker.yaml` | Dagster instance config (uses PostgreSQL, Docker run launcher) |
| `workspace_docker.yaml` | Points webserver/daemon to the gRPC user code server |

---

## Quick Start

```bash
# Build and start everything
docker compose up --build

# Open the UI
open http://localhost:3000

# Watch logs for all services
docker compose logs -f

# Watch only the daemon (schedules + sensors)
docker compose logs -f dagster_daemon

# Watch only the user code server
docker compose logs -f dagster_user_code
```

---

## First-time setup in the UI

1. Open `http://localhost:3000`
2. Go to **Assets** → you should see all 4 assets
3. Click **"Materialize all"** → select a partition date (e.g., `2024-01-15`)
4. Go to **Runs** to watch the execution
5. Go to **Assets** → click `raw_sales_data` → see metadata (row count, preview)

---

## Common Commands

```bash
# Rebuild only after code changes (fast)
docker compose build dagster_user_code
docker compose up -d dagster_user_code   # restart just user code

# Full restart
docker compose down && docker compose up --build

# Wipe everything (including postgres data)
docker compose down -v

# Run dagster CLI inside the container
docker compose exec dagster_user_code dagster asset list
docker compose exec dagster_user_code dagster job list

# Inspect the postgres metadata
docker compose exec postgres psql -U dagster -d dagster -c "\dt"
```

---

## Test the file sensor via Docker

```bash
# Create the watch directory on your host
mkdir -p /tmp/dagster_incoming

# Drop a file (sensor polls every 30s)
touch /tmp/dagster_incoming/sales_2024-01-20.csv

# Watch the daemon pick it up
docker compose logs -f dagster_daemon
```

The `docker-compose.yml` mounts `/tmp/dagster_incoming` into the containers
(see the `volumes` section in `dagster_docker.yaml`).

---

## Environment Variables

Override resource config without rebuilding:

```bash
# Using a .env file (create .env in project root)
DATABASE_URL=postgresql://user:pass@my-rds-host/db
SLACK_WEBHOOK_URL=https://hooks.slack.com/services/xxx/yyy/zzz
NOTIFICATIONS_ENABLED=1

# Then reference in docker-compose.yml:
environment:
  DATABASE_URL: ${DATABASE_URL}
  SLACK_WEBHOOK_URL: ${SLACK_WEBHOOK_URL}
```

---

## Production Considerations

1. **Image tags:** Use versioned tags (`dagster-test:v1.2.3`) not `latest` in production
2. **Secrets:** Use Docker secrets or a secrets manager (Vault, AWS Secrets Manager) — not `.env` files
3. **Postgres:** Use a managed database (RDS, Cloud SQL) — not a container — for persistence
4. **Networking:** Put the webserver behind an auth-aware reverse proxy (nginx + oauth2-proxy)
5. **Health checks:** Add `/health` endpoint check to the webserver service
6. **Logging:** Mount a log volume or ship logs to a centralized system (ELK, CloudWatch)

---

## Dockerfile walkthrough

```dockerfile
# Stage 1: Install dependencies with uv (layer-cached — only rebuilds if deps change)
FROM python:3.12-slim AS builder
RUN pip install uv
COPY pyproject.toml ./
RUN uv venv .venv && uv pip install --python .venv/bin/python dagster dagster-webserver ...

# Stage 2: Runtime (no build tools — smaller image)
FROM python:3.12-slim AS runtime
COPY --from=builder /app/.venv /app/.venv

# PYTHONPATH must point to src/ for the src layout
# dagster_test lives at /app/src/dagster_test — NOT /app/dagster_test
# No `pip install -e .` needed — source is directly on the Python path
ENV PATH="/app/.venv/bin:$PATH"
ENV PYTHONPATH="/app/src"

COPY src/ ./src/

CMD ["dagster", "api", "grpc", "--host", "0.0.0.0", "--port", "4000", "--module-name", "dagster_test"]
```

Multi-stage build: the final image only contains Python + your venv + your code.

---

## Known Gotchas (and fixes)

### 1. `ModuleNotFoundError: No module named 'dagster_test'`

**Cause:** `PYTHONPATH` was set to `/app` but the package is at `/app/src/dagster_test` (src layout).
**Fix:** Set `ENV PYTHONPATH="/app/src"` in the Dockerfile — no `pip install -e .` needed.

### 2. `OSError: Readme file does not exist: README.md`

**Cause:** Using `pip install -e .` with hatchling — it validates all files declared in `pyproject.toml`
(including `readme = "README.md"`) even at install time, and `README.md` wasn't copied.
**Fix:** Since we use `PYTHONPATH` directly, we don't need `pip install -e .` at all. Removed.

### 3. `dagster-daemon: No arguments given and no [tool.dagster] block found`

**Cause:** In Dagster 1.12, `dagster-daemon run` requires an explicit `-w` workspace flag.
It does not auto-discover `$DAGSTER_HOME/workspace.yaml` without it.
**Fix:** Pass `-w /dagster_home/workspace.yaml` in the daemon command:
```yaml
command: ["dagster-daemon", "run", "-w", "/dagster_home/workspace.yaml"]
```

---

## Next: [08 Kubernetes →](08_KUBERNETES.md)

# ─────────────────────────────────────────────────────────────────────────────
# Dockerfile — Dagster User Code Server
#
# This image runs the dagster gRPC server that serves YOUR pipeline code.
# The webserver and daemon connect to this container at port 4000.
#
# Build:  docker build -t dagster-test:latest .
# Run:    docker compose up
# ─────────────────────────────────────────────────────────────────────────────

# ── Stage 1: Dependency installer (uses uv for fast installs) ────────────────
FROM python:3.12-slim AS builder

WORKDIR /app

# Install uv (fast Python package manager)
RUN pip install --no-cache-dir uv

# Copy only dependency files first (good layer-cache: rebuilds only if deps change)
COPY pyproject.toml ./
COPY uv.lock* ./

# Install all third-party dependencies into /app/.venv
RUN uv venv .venv && \
    uv pip install --python .venv/bin/python \
        dagster \
        dagster-webserver \
        dagster-postgres \
        dagster-docker \
        dagster-k8s \
        pandas \
        faker \
        tabulate

# ── Stage 2: Runtime image ────────────────────────────────────────────────────
FROM python:3.12-slim AS runtime

WORKDIR /app

# Copy the virtual environment from builder (all third-party packages)
COPY --from=builder /app/.venv /app/.venv

# ── PATH & PYTHONPATH ─────────────────────────────────────────────────────────
# PATH  : venv first so `dagster`, `python`, etc. resolve from the venv
# PYTHONPATH: /app/src — because the package lives at src/dagster_test/
#   With src layout, `import dagster_test` resolves to /app/src/dagster_test.
#   No `pip install -e .` needed — we put the source directly on the path.
ENV PATH="/app/.venv/bin:$PATH"
ENV PYTHONPATH="/app/src"
ENV PYTHONDONTWRITEBYTECODE=1
ENV PYTHONUNBUFFERED=1

# Copy pipeline source code (the only layer that changes on code updates)
COPY src/ ./src/

# Dagster home — metadata storage config inside the container
ENV DAGSTER_HOME=/dagster_home
RUN mkdir -p /dagster_home

# Expose the gRPC port
EXPOSE 4000

# ── Default command: gRPC code server ─────────────────────────────────────────
# dagster-webserver and dagster-daemon connect here at dagster_user_code:4000
CMD ["dagster", "api", "grpc", "--host", "0.0.0.0", "--port", "4000", "--module-name", "dagster_test"]

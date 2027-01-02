# syntax=docker/dockerfile:1
FROM python:3.12.16-slim-trixie@sha256:df5f432ededef71dda688441d1e57f631b2427541ac6cce5cf65da41745d3f76

WORKDIR /app
COPY pyproject.toml requirements.lock ./
COPY orch_worker ./orch_worker
RUN pip install --no-cache-dir --require-hashes -r requirements.lock \
    && pip install --no-cache-dir --no-deps --no-build-isolation . \
    && pip uninstall --yes setuptools \
    && useradd --system --uid 10001 worker
COPY profiles ./profiles

# Non-root by default. compose.yaml overrides this with root, because it
# mounts the Docker socket (root-equivalent on the host either way).
USER worker
# Exec form, so the agent is PID 1 and receives docker stop's SIGTERM itself.
ENTRYPOINT ["orch-worker"]

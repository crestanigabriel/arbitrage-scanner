# syntax=docker/dockerfile:1
# Multi-stage build of the detector: uv installs the locked dependencies and the project into a
# virtual environment, and the runtime stage copies it onto the same slim Python, running as
# non-root. Build context: services/detector (generated code lives in src/arbscanner).

FROM ghcr.io/astral-sh/uv:0.11.25 AS uv

FROM python:3.13-slim-trixie AS build
COPY --from=uv /uv /usr/local/bin/uv
# Use the image's Python, compile bytecode at install time, and copy out of the cache mount.
ENV UV_PYTHON_DOWNLOADS=never \
    UV_COMPILE_BYTECODE=1 \
    UV_LINK_MODE=copy \
    UV_PROJECT_ENVIRONMENT=/app/.venv
WORKDIR /src
# Dependencies first, so source changes reuse this layer.
COPY pyproject.toml uv.lock .python-version ./
RUN --mount=type=cache,target=/root/.cache/uv \
    uv sync --locked --no-dev --no-install-project
COPY src ./src
RUN --mount=type=cache,target=/root/.cache/uv \
    uv sync --locked --no-dev --no-editable

# Same base as the build stage: the venv points at its /usr/local/bin/python3.
FROM python:3.13-slim-trixie
COPY --from=build /app/.venv /app/.venv
ENV PATH="/app/.venv/bin:$PATH" \
    PYTHONUNBUFFERED=1
# The uid of distroless' nonroot, as in the ingestor image.
USER 65532:65532
# Prometheus /metrics (METRICS_PORT).
EXPOSE 8081
HEALTHCHECK --interval=10s --timeout=5s --start-period=10s --retries=3 CMD ["detector", "healthcheck"]
ENTRYPOINT ["detector"]

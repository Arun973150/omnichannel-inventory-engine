# syntax=docker/dockerfile:1
ARG PYTHON_IMAGE=python:3.12-alpine

# Build stage: resolve dependencies into a standalone virtualenv, then strip
# debug symbols and C/Cython sources that are not needed at runtime.
FROM ${PYTHON_IMAGE} AS builder
COPY --from=ghcr.io/astral-sh/uv:0.12.23 /uv /bin/uv
RUN apk add --no-cache binutils
ENV UV_COMPILE_BYTECODE=1 \
    UV_LINK_MODE=copy \
    UV_PYTHON_DOWNLOADS=never \
    UV_PROJECT_ENVIRONMENT=/opt/venv
WORKDIR /src
RUN --mount=type=cache,target=/root/.cache/uv \
    --mount=type=bind,source=pyproject.toml,target=pyproject.toml \
    --mount=type=bind,source=uv.lock,target=uv.lock \
    uv sync --frozen --no-dev \
 && find /opt/venv -name '*.so' -exec strip --strip-unneeded {} + \
 && find /opt/venv \( -name '*.c' -o -name '*.pyx' -o -name '*.pxd' -o -name '*.h' \) -delete \
 && find /opt/venv -type d -name tests -prune -exec rm -rf {} +

# Runtime stage: no compilers, no package manager, non-root.
FROM ${PYTHON_IMAGE}
ENV PATH=/opt/venv/bin:$PATH \
    PYTHONUNBUFFERED=1 \
    PYTHONDONTWRITEBYTECODE=1
RUN adduser -S -D -H -u 10001 app
WORKDIR /app
COPY --from=builder /opt/venv /opt/venv
COPY alembic.ini ./
COPY migrations ./migrations
COPY app ./app
RUN python -m compileall -q app
USER app
EXPOSE 8000
# Worker processes come from $WEB_CONCURRENCY (uvicorn reads it); default 1.
# A cold import can exceed uvicorn's 5 s worker healthcheck on a busy host.
# Keep-alive outlives nginx's (30 s) so nginx, not uvicorn, closes idle
# connections; otherwise a request can race the close and get a reset.
CMD ["uvicorn", "app.main:app", "--host", "0.0.0.0", "--port", "8000", \
     "--no-access-log", "--timeout-graceful-shutdown", "20", \
     "--timeout-worker-healthcheck", "60", "--timeout-keep-alive", "75"]

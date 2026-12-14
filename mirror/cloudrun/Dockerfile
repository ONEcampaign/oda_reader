# Image for the Cloud Run job oda-mirror-refresh, which runs the mirror refresher
# (scripts/mirror/refresh_oecd_mirror.py) with the `mirror` dependency group.
# Build context is the repository root:
#   docker build -f mirror/cloudrun/Dockerfile .
# deploy.sh copies this file to the root of a staged source tree for Cloud Build.
FROM python:3.13-slim

COPY --from=ghcr.io/astral-sh/uv:0.11 /uv /usr/local/bin/uv

ENV UV_COMPILE_BYTECODE=1 \
    UV_LINK_MODE=copy \
    UV_PYTHON_DOWNLOADS=never \
    PYTHONUNBUFFERED=1

WORKDIR /app

# Dependencies first, so a source-only change reuses this layer.
COPY pyproject.toml uv.lock README.md ./
RUN uv sync --frozen --no-default-groups --group mirror --no-install-project

COPY src ./src
COPY scripts ./scripts
RUN uv sync --frozen --no-default-groups --group mirror

RUN useradd --create-home --uid 10001 refresher
USER refresher
ENV PATH="/app/.venv/bin:$PATH"

# Arguments go to the refresher, for example
#   gcloud run jobs execute oda-mirror-refresh --args=--dry-run
ENTRYPOINT ["python", "-m", "scripts.mirror.refresh_oecd_mirror"]

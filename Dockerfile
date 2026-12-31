FROM ghcr.io/astral-sh/uv:0.11-python3.12-trixie-slim AS build
ENV UV_LINK_MODE=copy UV_COMPILE_BYTECODE=1 UV_PYTHON_DOWNLOADS=0
WORKDIR /app
# The dependencies change rarely, so they get a layer of their own.
COPY pyproject.toml uv.lock README.md ./
RUN uv sync --locked --no-dev --no-install-project
COPY relayq relayq
RUN uv sync --locked --no-dev --no-editable

FROM python:3.12-slim-trixie
WORKDIR /app
COPY --from=build /app/.venv .venv
# The server takes these files from the image, so a commit and its setup always match.
COPY deploy/compose.yaml deploy/Caddyfile deploy/deploy.sh deploy/up.sh deploy/
ENV PATH=/app/.venv/bin:$PATH PYTHONUNBUFFERED=1 PYTHONDONTWRITEBYTECODE=1
USER 10001
# Not through a shell: SIGTERM has to reach the worker, or it cannot finish its jobs.
ENTRYPOINT ["relayq"]
# Without a command, one container does everything. deploy/compose.yaml runs the parts alone.
CMD ["all", "--host", "0.0.0.0"]

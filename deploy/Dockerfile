FROM python:3.13-slim

COPY --from=ghcr.io/astral-sh/uv:0.14.0 /uv /uvx /bin/

ENV PYTHONUNBUFFERED=1 \
    UV_COMPILE_BYTECODE=1 \
    UV_LINK_MODE=copy

WORKDIR /app

COPY pyproject.toml uv.lock ./
RUN uv sync --frozen --no-dev --no-install-project

COPY shared ./shared
COPY services ./services
COPY scripts ./scripts

ENV PATH="/app/.venv/bin:$PATH"

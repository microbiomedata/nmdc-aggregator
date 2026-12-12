FROM python:3.12-slim
COPY --from=ghcr.io/astral-sh/uv:0.13.14 /uv /uvx /bin/

WORKDIR /app

# Install dependencies first for layer caching
COPY pyproject.toml uv.lock ./
RUN uv sync --frozen --no-dev --no-install-project


ADD . /src

WORKDIR /src

ENV PATH="/app/.venv/bin:$PATH"

# Make the entrypoint script executable so it can be run as a program.
RUN chmod +x ./agg.sh

ENTRYPOINT ./agg.sh

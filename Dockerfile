FROM python:3.12-slim

ARG DATABRICKS_CLI_VERSION=1.31.0
ARG TARGETARCH=amd64

COPY --from=ghcr.io/astral-sh/uv:0.11.8 /uv /uvx /bin/

RUN apt-get update \
    && apt-get install --no-install-recommends -y ca-certificates curl unzip \
    && curl -fsSL \
        "https://github.com/databricks/cli/releases/download/v${DATABRICKS_CLI_VERSION}/databricks_cli_${DATABRICKS_CLI_VERSION}_linux_${TARGETARCH}.zip" \
        -o /tmp/databricks-cli.zip \
    && unzip -q /tmp/databricks-cli.zip databricks -d /usr/local/bin \
    && chmod 0755 /usr/local/bin/databricks \
    && rm -f /tmp/databricks-cli.zip \
    && apt-get purge -y --auto-remove curl unzip \
    && rm -rf /var/lib/apt/lists/*

WORKDIR /app
COPY . .
RUN uv sync --frozen --extra dev \
    && useradd --create-home --uid 10001 app \
    && chown -R app:app /app /home/app

ENV HOME=/home/app \
    PATH="/app/.venv/bin:${PATH}" \
    PYTHONUNBUFFERED=1

USER app

CMD ["python", "scripts/run_pipeline.py", "--stage", "all"]

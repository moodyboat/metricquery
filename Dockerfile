FROM node:24.24.0-bookworm-slim AS node
FROM python:3.11-slim-bookworm
WORKDIR /app
COPY --from=node /usr/local/bin/node /usr/local/bin/node
COPY --from=node /usr/local/lib/node_modules/npm /usr/local/lib/node_modules/npm
RUN ln -s /usr/local/lib/node_modules/npm/bin/npm-cli.js /usr/local/bin/npm && \
    apt-get update && apt-get install -y --no-install-recommends git ca-certificates && rm -rf /var/lib/apt/lists/*
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
COPY scripts/ scripts/
COPY metricquery/__init__.py metricquery/dsh_worker.py metricquery/dsh_tools.mjs metricquery/
RUN python scripts/install_dsh.py
COPY metricquery/ metricquery/
CMD ["python", "-m", "metricquery", "serve", "--host", "0.0.0.0"]

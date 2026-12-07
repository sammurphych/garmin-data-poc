# Airflow plus uv and Node. The DAGs' tasks run the pipeline with `uv run` in the project's own venv, which uv
# builds on first use in /opt/state/venv (see docker-compose.yml), so Airflow's pins never meet dlt's. Node
# builds the Evidence dashboards (dashboards/publish.sh).
FROM apache/airflow:3.3.2-python3.12
COPY --from=ghcr.io/astral-sh/uv:0.13.9 /uv /usr/local/bin/uv
COPY --from=node:22-bookworm-slim /usr/local/bin/node /usr/local/bin/node
COPY --from=node:22-bookworm-slim /usr/local/lib/node_modules/npm /usr/local/lib/node_modules/npm
USER root
RUN ln -s ../lib/node_modules/npm/bin/npm-cli.js /usr/local/bin/npm \
 && ln -s ../lib/node_modules/npm/bin/npx-cli.js /usr/local/bin/npx
USER airflow

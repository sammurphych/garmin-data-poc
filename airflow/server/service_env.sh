#!/bin/sh
# Writes state/cube.env and state/mcp.env from the repo's .env, so each container gets only the secrets it
# needs, not the whole pipeline's. install.sh and deploy.sh run it before starting the containers.
set -eu
cd "$(dirname "$0")"
get() { sed -n "s/^$1=//p" ../../.env | tail -n 1; }

umask 077
mkdir -p state
{
  # The dashboards token (read-only on MotherDuck's Business plan), never the pipeline's read/write one.
  echo "CUBEJS_DB_DUCKDB_MOTHERDUCK_TOKEN=$(get MOTHERDUCK_READ_TOKEN)"
  echo "motherduck_token=$(get MOTHERDUCK_READ_TOKEN)"  # the MotherDuck extension reads this name itself
  echo "CUBEJS_API_SECRET=$(get CUBEJS_API_SECRET)"
} > state/cube.env
echo "CUBEJS_API_SECRET=$(get CUBEJS_API_SECRET)" > state/mcp.env

#!/bin/sh
# Pull-based deploy: brings the server up to the `production` branch, which CI moves to a commit on main once
# every check on it has passed (.github/workflows/ci.yml). The health-deploy timer runs this every 5 minutes
# (install.sh sets it up), so nothing outside reaches into the server, and the public repo needs no credentials.
#
# The DAG processor picks up DAG changes by itself. A change to the server's files, the pipeline's
# dependencies or Cube and the MCP server rebuilds and restarts the containers that changed; a change to the
# dashboards rebuilds the site.
set -eu
cd "$(dirname "$0")/../.."
SERVER=airflow/server

. "$SERVER/alerts.sh"

trap 'ntfy "Server deploy failed" "deploy.sh failed on $(hostname): journalctl -u health-deploy"' EXIT

# Every run that gets to the end pings healthchecks.io, so a server, timer or deploy that stops gets an alert
# from there (README, Monitoring).
finish() {
  trap - EXIT
  hc_ping deploy
  exit 0
}

# Until CI's first run on main there's no production branch, so nothing to deploy.
git ls-remote --exit-code -q origin production >/dev/null || finish
git fetch -q origin production
new=$(git rev-parse FETCH_HEAD)
[ "$new" = "$(git rev-parse HEAD)" ] && finish

changed=$(git diff --name-only HEAD "$new")
git merge -q --ff-only "$new"
echo "Deployed $(git log --oneline -1)"

if echo "$changed" | grep -qE '^(airflow/server/|semantic/|pyproject\.toml$|uv\.lock$)'; then
  echo "Server, Cube, MCP or dependency files changed: rebuilding what changed"
  "$SERVER/service_env.sh"
  (cd "$SERVER" && docker compose up -d --build)
fi
if echo "$changed" | grep -q '^airflow/server/Caddyfile$'; then
  # Caddy mounts the one file, and git replaces files rather than editing them, so the container would
  # keep reading the old one until it restarts.
  (cd "$SERVER" && docker compose restart caddy)
fi
if echo "$changed" | grep -q '^dashboards/'; then
  echo "Dashboards changed: rebuilding the site"
  (cd "$SERVER" && docker compose exec -T scheduler airflow dags trigger dashboards >/dev/null)
fi
finish

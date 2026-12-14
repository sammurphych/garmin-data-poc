#!/bin/sh
# Builds the Evidence site and publishes it to the folder Caddy serves (airflow/server/docker-compose.yml).
# Run by the dashboards DAG on the server, with the repo's .env loaded; locally, use `npm run dev`.
#
# Each build goes into its own releases/<time>/ folder, then the `current` link is switched to it in one step,
# so visitors never see a half-built site. The last 3 releases are kept.
set -eu
cd "$(dirname "$0")"
SITE_DIR="${SITE_DIR:?set SITE_DIR to the folder Caddy serves}"

# Reinstall only when package-lock.json has changed since the last install.
[ node_modules/.package-lock.json -nt package-lock.json ] || npm ci --no-audit --no-fund

# The dashboards' own MotherDuck token, not the pipeline's read/write one.
export EVIDENCE_SOURCE__motherduck__token="${MOTHERDUCK_READ_TOKEN:?}"
npm run sources
# Evidence leaves old files in build/, so a renamed or deleted page would still be published.
rm -rf build
npm run build

release="$(date -u +%Y%m%dT%H%M%SZ)"
mkdir -p "$SITE_DIR/releases"
cp -R build "$SITE_DIR/releases/$release"
ln -sfn "releases/$release" "$SITE_DIR/current.new"
mv -T "$SITE_DIR/current.new" "$SITE_DIR/current"
ls -1d "$SITE_DIR"/releases/* | sort | head -n -3 | xargs -r rm -rf
echo "Published $release"

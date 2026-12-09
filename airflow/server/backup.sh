#!/bin/sh
# Nightly backup of what only this server has, encrypted, to the health-backups bucket (infra/oracle/backups.tf):
#   - both .env files (the pipeline's secrets, and Airflow's, the MCP server's and the alerts')
#   - state/passwords.json (the Airflow login)
#   - a dump of Airflow's database (run history, and the Variables the DAGs keep: seen activities, sent flags)
# Everything else rebuilds by itself: the data from the landing bucket, dlt's state (kept in that bucket too),
# the Withings token (in the state database), the venv, the dashboards and Caddy's certificates.
#
# health-backup.timer runs it daily (install.sh sets it up). It's encrypted with age to the public key in
# backup.pub, so the server can write backups but not read them: only the private key, kept off the server,
# decrypts one. A failure sends an ntfy alert, and each success pings healthchecks.io's `backup` check.
#
# To restore (docs/rebuild.md has the whole rebuild):
#   1. Download the latest object from the bucket (Oracle console → Buckets → health-backups).
#   2. age -d -i <your private key file> <file>.tar.gz.age | tar -xz      → a backup/ folder
#   3. Copy backup/pipeline.env to the repo's .env, backup/server.env to airflow/server/.env, and
#      backup/passwords.json to airflow/server/state/.
#   4. After install.sh has started the containers:
#      docker compose exec -T postgres pg_restore -U airflow -d airflow --clean --if-exists < backup/airflow.dump
set -eu
cd "$(dirname "$0")"
SERVER=.
REPO=$(cd ../.. && pwd)
AGE=/usr/local/bin/age
. ./alerts.sh

work=""
failed() {
  [ -n "$work" ] && rm -rf "$work"
  ntfy "Server backup failed" "backup.sh failed on $(hostname): journalctl -u health-backup"
}
trap failed EXIT

[ -s backup.pub ] || { echo "No backup.pub: commit the age public key that backups are encrypted to." >&2; exit 1; }
[ -x "$AGE" ] || { echo "No $AGE: install.sh installs age." >&2; exit 1; }

umask 077
work=$(mktemp -d)
mkdir "$work/backup"

docker compose exec -T postgres pg_dump -U airflow -Fc airflow > "$work/backup/airflow.dump"
cp "$REPO/.env" "$work/backup/pipeline.env"
cp .env "$work/backup/server.env"
cp state/passwords.json "$work/backup/passwords.json"

tar -C "$work" -czf - backup | "$AGE" -R backup.pub > "$work/backup.tar.gz.age"
name="$(date -u +%Y/%m/%Y-%m-%dT%H%M%SZ).tar.gz.age"

# The upload runs in the scheduler container, with the pipeline's own S3 client and the landing user's key.
docker compose exec -T scheduler sh -c 'cd /opt/health && /opt/state/venv/bin/python airflow/server/upload_backup.py "$1"' \
  upload "$name" < "$work/backup.tar.gz.age"
echo "Backed up $(wc -c < "$work/backup.tar.gz.age") bytes to health-backups/$name"

rm -rf "$work"
trap - EXIT
hc_ping backup

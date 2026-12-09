#!/bin/sh
# Sets NAME=value in an env file without the value touching the screen, the shell history or a chat:
# it asks for the value silently, then replaces NAME's line (or adds one) and keeps the file private.
#
#   airflow/server/set_secret.sh .env GARMIN_API_KEY                    (on the laptop)
#   ssh -t opc@<server> garmin-data-poc/airflow/server/set_secret.sh garmin-data-poc/.env GARMIN_API_KEY
#
# A value that isn't secret (an expiry date) can be passed as a third argument instead.
# docs/secrets.md says which file each secret belongs in and what to restart afterwards.
set -eu
[ $# -ge 2 ] || { echo "usage: $0 <env file> <NAME> [value]" >&2; exit 2; }
file=$1 name=$2
echo "$name" | grep -qE '^[A-Z][A-Z0-9_]*$' || { echo "not a variable name: $name" >&2; exit 2; }

if [ $# -ge 3 ]; then
  value=$3
else
  printf 'New value for %s (hidden; paste it and press Enter): ' "$name" >&2
  stty -echo 2>/dev/null || true
  IFS= read -r value || true
  stty echo 2>/dev/null || true
  echo >&2
fi
[ -n "$value" ] || { echo "empty value: nothing changed" >&2; exit 1; }

umask 077
touch "$file"
tmp=$(mktemp "$file.XXXXXX")
# awk reads the value from the environment, so no character in it (/, &, quotes) can break the edit.
NAME=$name VALUE=$value awk '
  BEGIN { done = 0 }
  index($0, ENVIRON["NAME"] "=") == 1 { if (!done) print ENVIRON["NAME"] "=" ENVIRON["VALUE"]; done = 1; next }
  { print }
  END { if (!done) print ENVIRON["NAME"] "=" ENVIRON["VALUE"] }
' "$file" > "$tmp"
mv "$tmp" "$file"
echo "Set $name in $file" >&2

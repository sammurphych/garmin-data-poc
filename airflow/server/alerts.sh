# Shared by the server's scripts (deploy.sh, backup.sh): reading airflow/server/.env, phone alerts through ntfy,
# and healthchecks.io pings (README, Monitoring). Sourced, not run: set SERVER to airflow/server's path first.

env_value() { sed -n "s/^$1=//p" "$SERVER/.env" 2>/dev/null | tail -n 1; }

# ntfy <title> <message>: a high-priority phone alert. Never fails, so it can't hide the error it reports.
ntfy() {
  topic=$(env_value NTFY_TOPIC)
  [ -n "$topic" ] && curl -fsS -m 10 -o /dev/null -H "Title: $1" -H "Priority: high" -d "$2" \
    "https://ntfy.sh/$topic" || true
}

# hc_ping <check>: tells healthchecks.io the check just succeeded; it alerts if the next ping is late.
hc_ping() {
  key=$(env_value HC_PING_KEY)
  [ -n "$key" ] && curl -fsS -m 10 --retry 3 -o /dev/null "https://hc-ping.com/$key/$1?create=1" || true
}

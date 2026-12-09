"""The health pipeline as five DAGs that hand over through Assets; see health_common.py for the picture.

Everything starts paused. Run them in one place at a time (the laptop or the server): two copies would
both load the same data. The dashboards DAG only works on the server, where Caddy serves what it builds.
"""

from __future__ import annotations

import json

import pendulum
from airflow.sdk import Variable, dag, task

from health_common import (
    DEFAULT_ARGS, GARMIN_POOL, MARTS, RAW_WEATHER, RAW_WITHINGS, REPO_ROOT, SQLMESH_POOL, UV, WITHINGS_POOL,
    garmin_then_weather, heartbeat, list_recent_activities, load_raw, pipeline, seen_activities,
    send_ntfy,
)
from health_common import true_up as true_up_command

START = pendulum.datetime(2026, 11, 1, tz="UTC")
POLL_EVERY = "*/30 * * * *"
# The data_checks keys already notified, so each flag is sent once.
ALERTED_FLAGS = "data_checks_alerted"


@dag(schedule=POLL_EVERY, start_date=START, catchup=False, max_active_runs=1, default_args=DEFAULT_ARGS,
     tags=["health", "garmin"])
def garmin_poll():
    """Loads Garmin (and the weather) only when an activity has appeared since the last load. Garmin's
    Personal API can't notify us, so this asks every half hour, which is one small API call."""
    ids = list_recent_activities()

    @task.short_circuit
    def new_activity(ids_json: str) -> bool:
        """False skips everything after it, and the run still counts as a success."""
        new = set(json.loads(ids_json)) - seen_activities()
        print(f"New activities: {sorted(new) or 'none'}")
        return bool(new)

    new_activity(ids) >> garmin_then_weather(ids)


@dag(schedule="0 7 * * *", start_date=START, catchup=False, max_active_runs=1, default_args=DEFAULT_ARGS,
     tags=["health", "garmin"])
def garmin_daily():
    """Loads Garmin once a day whatever happened, for the data that arrives without an activity (sleep, HRV,
    steps, resting heart rate) and for Garmin's own late corrections to the last 3 days."""
    ids = list_recent_activities()
    ids >> garmin_then_weather(ids)


@dag(schedule=POLL_EVERY, start_date=START, catchup=False, max_active_runs=1, default_args=DEFAULT_ARGS,
     tags=["health", "withings"])
def withings_poll():
    """Loads Withings only when a weigh-in was added or edited. Withings could call a webhook instead, but
    it needs a public URL, so that waits for the server."""

    @task.bash(cwd=str(REPO_ROOT), pool=WITHINGS_POOL)
    def count_new_weigh_ins() -> str:
        return f"{UV} run python -m ingest.changes withings"

    @task.short_circuit
    def new_weigh_in(count: str) -> bool:
        print(f"New or edited weigh-ins: {count}")
        return int(count) > 0

    @task.bash(cwd=str(REPO_ROOT), pool=WITHINGS_POOL)
    def land_withings() -> str:
        return pipeline("withings")

    @task.bash(cwd=str(REPO_ROOT), pool=WITHINGS_POOL, outlets=[RAW_WITHINGS])
    def load_raw_withings() -> str:
        return load_raw("withings")

    new_weigh_in(count_new_weigh_ins()) >> land_withings() >> load_raw_withings()


@dag(schedule=(RAW_WEATHER | RAW_WITHINGS), start_date=START, catchup=False, max_active_runs=1,
     default_args={**DEFAULT_ARGS, "retries": 0}, tags=["health"])
def transform():
    """Runs whenever new Garmin (with its weather) or Withings data has loaded. --ignore-cron with the
    models' allow_partials processes today so far, so a run shows up within the hour; events that arrive
    while it runs are picked up by one more run straight after."""

    @task.bash(cwd=str(REPO_ROOT), outlets=[MARTS], pool=SQLMESH_POOL)
    def sqlmesh_run() -> str:
        return f"{UV} run sqlmesh -p transform run prod --ignore-cron"

    sqlmesh_run() >> heartbeat("transform")


@dag(schedule="0 3 * * 0", start_date=START, catchup=False, max_active_runs=1, default_args=DEFAULT_ARGS,
     tags=["health"])
def true_up():
    """Once a week, what the daily loads can't see: Garmin has no "changed since" query and Withings doesn't
    report deletions, so the loads only revisit the last 3 days. This lists every activity and weigh-in (edits
    of any age land, and staging marks what's missing as deleted), fetches Garmin's daily data again for 90
    days and the recordings of activities whose distance or duration changed, then restates the marts."""

    @task.bash(cwd=str(REPO_ROOT), pool=GARMIN_POOL, retries=2)
    def land_garmin() -> str:
        return true_up_command("garmin")

    # No outlets: the restatement below recomputes the marts, so transform needn't run as well.
    @task.bash(cwd=str(REPO_ROOT), pool=GARMIN_POOL)
    def load_raw_garmin() -> str:
        return load_raw("garmin")

    @task.bash(cwd=str(REPO_ROOT), pool=WITHINGS_POOL, retries=2)
    def land_withings() -> str:
        return true_up_command("withings")

    @task.bash(cwd=str(REPO_ROOT), pool=WITHINGS_POOL)
    def load_raw_withings() -> str:
        return load_raw("withings")

    @task.bash(cwd=str(REPO_ROOT), pool=SQLMESH_POOL, outlets=[MARTS])
    def restate() -> str:
        return f"{UV} run python transform/restate.py"

    loads = [land_garmin() >> load_raw_garmin(), land_withings() >> load_raw_withings()]
    loads >> restate() >> heartbeat("true-up")


@dag(schedule=MARTS, start_date=START, catchup=False, max_active_runs=1, default_args=DEFAULT_ARGS,
     tags=["health"])
def dashboards():
    """Rebuilds the Evidence dashboards after every transform and publishes them to the folder Caddy serves
    (dashboards/publish.sh). A build takes a minute or two; transforms that finish meanwhile are covered by
    one more run straight after."""

    @task.bash(cwd=str(REPO_ROOT), retry_delay=pendulum.duration(minutes=2))
    def build_and_publish() -> str:
        # The trailing space matters: Airflow reads a command ending in ".sh" as a template file to load.
        return "set -a && . ./.env && set +a && dashboards/publish.sh "

    build_and_publish()


@dag(schedule="0 9 * * *", start_date=START, catchup=False, max_active_runs=1, default_args=DEFAULT_ARGS,
     tags=["health"])
def data_checks():
    """Once a day, after the morning load: a phone notification for each newly flagged activity or weigh-in
    (transform/data_checks.py says what's flagged), one for each source past its freshness SLA, and reminders
    before a secret with a known expiry date (the Garmin API key) stops working. Flags are suspect data, not
    failures, so they're normal-priority notifications and the run still succeeds."""

    @task.bash(cwd=str(REPO_ROOT))
    def check_marts() -> str:
        return f"{UV} run python transform/data_checks.py"

    @task
    def notify(result_json: str) -> None:
        result = json.loads(result_json)
        for stale in result["stale_sources"]:
            source = stale["source"].title()
            send_ntfy(f"No new {source} data", f"The latest day with {source} data is {stale['days_behind']} "
                      f"days ago (the SLA is {stale['sla_days']}). {stale['hint']}", priority="high", tags="warning")
        for secret in result.get("expiring_secrets", []):
            left = secret["days_left"]
            when = (f"expires in {left} day{'s' if left > 1 else ''}" if left > 0
                    else "expires today" if left == 0 else "has expired")
            send_ntfy(f"{secret['secret']} {when}", f"It expires on {secret['expires']}. {secret['hint']}",
                      priority="high" if left <= 7 else "default", tags="key")
        for t in result.get("raw_shrunk", []):
            send_ntfy("Raw lost rows", f"{t['table']} has {t['rows']} rows but {t['appended']} were appended. "
                      "Raw is append-only: rebuild it from the landing bucket.", priority="high", tags="warning")
        sent = set(json.loads(Variable.get(ALERTED_FLAGS, default="[]")))
        new = [f for f in result["flagged"] if f["key"] not in sent]
        for flag in new:
            send_ntfy(flag["title"], flag["detail"], tags="mag")
        print(f"{len(result['stale_sources'])} stale sources; {len(new)} new flags of {len(result['flagged'])}")
        # Keep only the keys still in the 14-day window, so the Variable doesn't grow forever.
        Variable.set(ALERTED_FLAGS, json.dumps(sorted({f["key"] for f in result["flagged"]})))

    notify(check_marts()) >> heartbeat("data-checks")


garmin_poll()
garmin_daily()
withings_poll()
transform()
true_up()
dashboards()
data_checks()

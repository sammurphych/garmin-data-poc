"""Checks on the modelled data that are worth a phone notification, for Airflow's data_checks DAG.

    uv run python transform/data_checks.py

Prints one line of JSON (the last line is what Airflow's bash task passes on):
    {"stale_sources": [{"source": "garmin", "days_behind": 3, "sla_days": 2, "hint": "..."}],
     "flagged": [{"key": "activity:123", "title": "...", "detail": "..."}],
     "raw_shrunk": [{"table": "raw.garmin.sleep", "rows": 10, "appended": 12}],
     "expiring_secrets": [{"secret": "GARMIN_API_KEY", "expires": "2027-11-30", "days_left": 14, "hint": "..."}]}

- stale_sources: sources whose newest data is older than its freshness SLA (FRESHNESS below). A failing
  task already alerts, so this catches the quiet failures: a load that succeeds but brings nothing.
- flagged: activities and weigh-ins from the last 14 days that training.fct_activity_quality or
  body.fct_weight_daily flag. The DAG remembers the keys it has already sent, so each is sent once.
- raw_shrunk: raw tables with fewer rows than their manifest (_loaded_files) says were appended.
  Raw is append-only, so any entry means something removed rows outside ingest/load_raw.py.
- expiring_secrets: secrets with a known expiry date (EXPIRING_SECRETS below) that expire within 30 days,
  on the days worth a reminder (REMIND_AT_DAYS_LEFT), and every day once they've expired.

The SQLMesh audits catch data that's wrong (and stop the run); these catch data that's real but suspect.
"""

from __future__ import annotations

import json
import os
from collections.abc import Mapping
from datetime import date
from pathlib import Path

import duckdb
from dotenv import load_dotenv

REPO_ROOT = Path(__file__).resolve().parents[1]
RECENT_DAYS = 14

# Each source's freshness SLA: its newest day of data may be this many days old before it's worth a
# notification. Weather has none: it's fetched only for activities, so a quiet week is normal.
FRESHNESS = {
    "garmin": {
        "latest": "select max(calendar_date) from wellness.fct_daily_health where steps is not null",
        "sla_days": 2,
        "hint": "Is the Personal API key still valid (it lasts a year)? Check the garmin_daily runs.",
    },
    "withings": {
        "latest": "select max(calendar_date) from body.fct_weight_daily",
        "sla_days": 14,
        "hint": "No weigh-in for two weeks: is the scale still syncing, and the Withings link still valid?",
    },
}


# Secrets that stop working on a known date. Each one's expiry date (YYYY-MM-DD) is in .env as <SECRET>_EXPIRES,
# set when the secret is issued; how to replace each is in docs/secrets.md.
EXPIRING_SECRETS = {
    "GARMIN_API_KEY": "Create a new key in Garmin Connect (Personal API), then update GARMIN_API_KEY and "
                      "GARMIN_API_KEY_EXPIRES in .env on the server and the laptop (docs/secrets.md).",
}
# A reminder 30, 14 and 7 days before, then each of the last 3 days, then every day once it has expired.
REMIND_AT_DAYS_LEFT = {30, 14, 7, 3, 2, 1}


def expiry_dates(environ: Mapping[str, str]) -> dict[str, date | None]:
    """Each expiring secret's expiry date from <SECRET>_EXPIRES (None: not set). A malformed date raises, so a
    typo fails the check loudly instead of silently turning the reminder off."""
    return {secret: date.fromisoformat(environ[f"{secret}_EXPIRES"]) if environ.get(f"{secret}_EXPIRES") else None
            for secret in EXPIRING_SECRETS}


def expiring_secrets(expires: dict[str, date | None], today: date) -> list[dict]:
    """The secrets due a reminder today, given each one's expiry date (None: unknown, so never reminded)."""
    due = []
    for secret, expiry in expires.items():
        if expiry is None:
            continue
        days_left = (expiry - today).days
        if days_left in REMIND_AT_DAYS_LEFT or days_left <= 0:
            due.append({"secret": secret, "expires": expiry.isoformat(), "days_left": days_left,
                        "hint": EXPIRING_SECRETS[secret]})
    return due


def stale_sources(days_behind: dict[str, int | None]) -> list[dict]:
    """The sources past their SLA, given how many days old each one's newest data is (None: no data yet)."""
    return [
        {"source": source, "days_behind": behind, "sla_days": FRESHNESS[source]["sla_days"],
         "hint": FRESHNESS[source]["hint"]}
        for source, behind in days_behind.items()
        if behind is not None and behind > FRESHNESS[source]["sla_days"]
    ]


def run_checks(con: duckdb.DuckDBPyConnection, environ: Mapping[str, str] = os.environ,
               today: date | None = None) -> dict:
    # Days counted from the warehouse's current_date (UTC), so the laptop's time zone doesn't matter.
    days_behind = {source: con.sql(f"select current_date - ({check['latest']})").fetchone()[0]
                   for source, check in FRESHNESS.items()}
    activities = con.sql(f"""
        select activity_id, activity_date, activity_name, activity_type, likely_type, is_type_mismatch,
               gps_jumps, vehicle_speed_samples
        from training.fct_activity_quality
        where activity_date >= current_date - {RECENT_DAYS} and (is_type_mismatch or is_gps_suspect)
        order by activity_date
    """).fetchall()
    weigh_ins = con.sql(f"""
        select calendar_date, weight_kg, change_kg
        from body.fct_weight_daily
        where calendar_date >= current_date - {RECENT_DAYS} and is_suspect
        order by calendar_date
    """).fetchall()

    flagged = []
    for activity_id, day, name, recorded, likely, mismatch, jumps, vehicle in activities:
        if mismatch and vehicle >= 30:
            detail = f"Recorded as {recorded}, but {vehicle} s faster than 8 m/s: a vehicle?"
        elif mismatch:
            detail = f"Recorded as {recorded}, but it looks like a {likely}. Change the type in Garmin Connect?"
        else:
            detail = f"{jumps} GPS jumps; best efforts skip those stretches."
        flagged.append({"key": f"activity:{activity_id}", "title": f"Check {name} ({day})", "detail": detail})
    for day, weight, change in weigh_ins:
        change_text = (f"{change:+.1f} kg on the previous weigh-in" if change is not None
                       else "far from the day's lowest")
        flagged.append({"key": f"weight:{day}", "title": f"Check the weigh-in on {day}",
                        "detail": f"{weight:.1f} kg, {change_text}. Someone else on the scale?"})
    return {"stale_sources": stale_sources(days_behind), "flagged": flagged, "raw_shrunk": raw_shrunk(con),
            "expiring_secrets": expiring_secrets(expiry_dates(environ), today or date.today())}


def raw_shrunk(con: duckdb.DuckDBPyConnection) -> list[dict]:
    shrunk = []
    for schema, in con.sql("""
        select table_schema from information_schema.tables
        where table_catalog = 'raw' and table_name = '_loaded_files'
    """).fetchall():
        for table, appended in con.sql(
                f"select table_name, sum(row_count) from raw.{schema}._loaded_files group by table_name").fetchall():
            rows = con.sql(f'select count(*) from raw.{schema}."{table}"').fetchone()[0]
            if rows < appended:
                shrunk.append({"table": f"raw.{schema}.{table}", "rows": rows, "appended": appended})
    return shrunk


if __name__ == "__main__":
    load_dotenv(REPO_ROOT / ".env")
    if os.getenv("WAREHOUSE", "local") == "motherduck":
        database = f"md:{os.getenv('MOTHERDUCK_DATABASE', 'health')}?motherduck_token={os.environ['MOTHERDUCK_TOKEN']}"
    else:
        database = str(REPO_ROOT / "health.duckdb")
    with duckdb.connect(database, read_only=not database.startswith("md:")) as con:
        print(json.dumps(run_checks(con), default=str))

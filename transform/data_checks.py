"""Checks on the modelled data that are worth a phone notification, for Airflow's data_checks DAG.

    uv run python transform/data_checks.py

Prints one line of JSON (the last line is what Airflow's bash task passes on):
    {"stale_sources": [{"source": "garmin", "days_behind": 3, "sla_days": 2, "hint": "..."}],
     "flagged": [{"key": "activity:123", "title": "...", "detail": "..."}],
     "raw_shrunk": [{"table": "raw.garmin.sleep", "rows": 10, "appended": 12}]}

- stale_sources: sources whose newest data is older than its freshness SLA (FRESHNESS below). A failing
  task already alerts, so this catches the quiet failures: a load that succeeds but brings nothing.
- flagged: activities and weigh-ins from the last 14 days that training.fct_activity_quality or
  body.fct_weight_daily flag. The DAG remembers the keys it has already sent, so each is sent once.
- raw_shrunk: raw tables with fewer rows than their manifest (_loaded_files) says were appended.
  Raw is append-only, so any entry means something removed rows outside ingest/load_raw.py.

The SQLMesh audits catch data that's wrong (and stop the run); these catch data that's real but suspect.
"""

from __future__ import annotations

import json
import os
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


def stale_sources(days_behind: dict[str, int | None]) -> list[dict]:
    """The sources past their SLA, given how many days old each one's newest data is (None: no data yet)."""
    return [
        {"source": source, "days_behind": behind, "sla_days": FRESHNESS[source]["sla_days"],
         "hint": FRESHNESS[source]["hint"]}
        for source, behind in days_behind.items()
        if behind is not None and behind > FRESHNESS[source]["sla_days"]
    ]


def run_checks(con: duckdb.DuckDBPyConnection) -> dict:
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
    return {"stale_sources": stale_sources(days_behind), "flagged": flagged, "raw_shrunk": raw_shrunk(con)}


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

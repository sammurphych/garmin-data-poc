"""Run the source loads into the landing zone (see ingest/landing.py).

    uv run python -m ingest.pipeline                # every configured source
    uv run python -m ingest.pipeline withings       # one source
    uv run python -m ingest.pipeline garmin --true-up   # the weekly true-up (see garmin_source.py)

Each source is its own dlt pipeline, writing each load's rows as new Parquet files under <source>/ in the
landing zone. Every resource is appended, never merged: a row Garmin sends again is a new copy, and the
staging models keep the latest. ingest/load_raw.py then appends the new files to raw.<source> in the
warehouse.
"""

from __future__ import annotations

import os
import sys
from pathlib import Path

import dlt
from dotenv import load_dotenv

from ingest import landing

REPO_ROOT = Path(__file__).resolve().parents[1]


def _run(source_name: str, source):
    for resource in source.resources.values():
        resource.apply_hints(write_disposition="append")  # raw keeps every version; staging dedupes
    pipeline = dlt.pipeline(
        pipeline_name=landing.pipeline_name(source_name),
        destination=landing.destination(),
        dataset_name=source_name,
        pipelines_dir=os.getenv("DLT_PIPELINES_DIR"),  # None -> ~/.dlt; state is also kept in the landing zone
    )
    info = pipeline.run(source, loader_file_format="parquet")
    print(info)
    return info


def run_garmin(true_up: bool = False):
    from ingest.garmin_source import garmin_source

    def source(true_up: bool):
        return garmin_source(api_key=os.environ["GARMIN_API_KEY"],
                             start_date=os.getenv("GARMIN_START_DATE", "2009-12-01"), true_up=true_up)

    info = _run("garmin", source(true_up))
    if true_up:
        # Then the recordings the true-up found changed (and the usual window's), in a load of their own.
        info = _run("garmin", source(False).with_resources("activity_samples"))
    return info


def withings_configured() -> bool:
    return bool(os.getenv("WITHINGS_CLIENT_ID") and os.getenv("WITHINGS_CLIENT_SECRET"))


def run_withings(true_up: bool = False):
    from ingest.withings_source import withings_source

    return _run("withings", withings_source(true_up=true_up))


def _warehouse():
    import duckdb

    if os.getenv("WAREHOUSE", "local") == "motherduck":
        db = os.getenv("MOTHERDUCK_DATABASE", "health")
        return duckdb.connect(f"md:{db}", config={"motherduck_token": os.environ["MOTHERDUCK_TOKEN"]})
    return duckdb.connect(str(REPO_ROOT / "health.duckdb"), read_only=True)


def run_weather(true_up: bool = False):  # no true-up: the weather of a past hour doesn't change
    """Weather for the activities already loaded, so it runs after Garmin."""
    from ingest.weather_source import weather_source

    with _warehouse() as con:
        # Each activity's latest version in raw, as staging.stg_garmin__activities picks it.
        starts = con.execute("""
            SELECT activity_id, start_latitude, start_longitude, CAST(CAST(start_time_gmt AS TIMESTAMP) AS DATE)
            FROM (
                SELECT * FROM raw.garmin.activities
                QUALIFY ROW_NUMBER() OVER (PARTITION BY activity_id ORDER BY _dlt_load_id DESC, _landed_file DESC) = 1
            )
            WHERE start_latitude IS NOT NULL AND start_longitude IS NOT NULL
        """).fetchall()
    return _run("weather", weather_source(starts))


SOURCES = {"garmin": run_garmin, "withings": run_withings, "weather": run_weather}


if __name__ == "__main__":
    load_dotenv(REPO_ROOT / ".env")
    args = sys.argv[1:]
    true_up = "--true-up" in args
    names = [a for a in args if a != "--true-up"] or [n for n in SOURCES if n != "withings" or withings_configured()]
    for name in names:
        SOURCES[name](true_up=true_up)

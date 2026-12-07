"""One-off: move from the merged raw_* tables to landing zone -> bronze. Delete this file after the cutover.

    uv run python -m ingest.cutover backfill     # each raw_* table, as is, to <source>/<table>/backfill/ in the landing zone
    uv run python -m ingest.cutover seed-state   # each <source>_landing pipeline starts where <source>_motherduck stopped

backfill makes no API calls: the history Garmin, Withings and Open-Meteo already sent is copied from
MotherDuck, with its dlt columns, so bronze starts with it. seed-state copies the old pipelines' progress
(last loaded dates, Withings' lastupdate, weather days fetched), so the first landing load doesn't backfill
again from 2009. Run both on the same day: the 3-day lookback then covers whatever the old pipeline loaded
after the backfill.
"""

from __future__ import annotations

import copy
import os
import sys
import tempfile

import dlt
import duckdb
from dotenv import load_dotenv

from ingest import landing
from ingest.load_bronze import SOURCES


def _motherduck():
    con = duckdb.connect(f"md:{os.getenv('MOTHERDUCK_DATABASE', 'health')}",
                         config={"motherduck_token": os.environ["MOTHERDUCK_TOKEN"]})
    landing.create_duckdb_secret(con, in_motherduck=True)
    return con


def backfill() -> None:
    fs = landing.filesystem()
    with _motherduck() as con, tempfile.TemporaryDirectory() as scratch:
        tables = con.execute("""
            SELECT table_schema, table_name FROM information_schema.tables
            WHERE table_catalog = current_database() AND table_schema IN ('raw_garmin', 'raw_withings', 'raw_weather')
              AND NOT starts_with(table_name, '_dlt')
            ORDER BY 1, 2
        """).fetchall()
        for schema, table in tables:
            source = schema.removeprefix("raw_")
            target = f"{landing.duckdb_url()}/{source}/{table}/backfill/raw_{table}.parquet"
            if fs.exists(target):
                print(f"{schema}.{table}: already backfilled")
                continue
            # Written here, then uploaded with dlt's own client: DuckDB's multipart upload fails against Oracle.
            local = f"{scratch}/{table}.parquet"
            con.execute(f'COPY (SELECT * FROM "{schema}"."{table}") TO \'{local}\' (FORMAT parquet)')
            fs.put_file(local, target)
            rows = con.execute(f"SELECT count(*) FROM read_parquet('{target}')").fetchone()[0]
            expected = con.execute(f'SELECT count(*) FROM "{schema}"."{table}"').fetchone()[0]
            print(f"{schema}.{table}: {rows} rows (of {expected}) -> {target}")


def seed_state() -> None:
    old_destination = dlt.destinations.motherduck(credentials={
        "database": os.getenv("MOTHERDUCK_DATABASE", "health"), "password": os.environ["MOTHERDUCK_TOKEN"]})
    with tempfile.TemporaryDirectory() as scratch:
        for source in SOURCES:
            # The old pipeline's state as MotherDuck has it (the server's latest), not this machine's copy.
            old = dlt.pipeline(f"{source}_motherduck", destination=old_destination, dataset_name=f"raw_{source}",
                               pipelines_dir=scratch)
            old.sync_destination()
            sources = copy.deepcopy(old.state.get("sources", {}))

            new = dlt.pipeline(landing.pipeline_name(source), destination=landing.destination(),
                               dataset_name=source, pipelines_dir=os.getenv("DLT_PIPELINES_DIR"))
            new.sync_destination()
            if new.state.get("sources"):
                print(f"{source}: {new.pipeline_name} already has state, left as is")
                continue
            with new.managed_state() as state:
                state["sources"] = sources
            resources = sources.get(source, {}).get("resources", {})
            print(f"{source}: seeded {new.pipeline_name} with " + ", ".join(
                f"{name} ({', '.join(f'{k}={v}' for k, v in r.items() if not isinstance(v, (dict, list)))})"
                for name, r in resources.items()))


if __name__ == "__main__":
    load_dotenv(landing.REPO_ROOT / ".env")
    {"backfill": backfill, "seed-state": seed_state}[sys.argv[1]]()

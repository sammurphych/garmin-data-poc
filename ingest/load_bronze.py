"""Append new landing-zone files to the bronze tables: the warehouse's untouched, append-only copy of every
load, like Snowflake's COPY INTO.

    uv run python -m ingest.load_bronze garmin      # one source
    uv run python -m ingest.load_bronze             # every source

For each table of a source, the files not yet in bronze_<source>._loaded_files are appended to
bronze_<source>.<table>, with the file each row came from (_landed_file), in one transaction with the
manifest, so a rerun loads nothing twice. Only completed loads are taken: dlt writes _dlt_loads/ last.

Bronze is only ever appended to: this module runs CREATE TABLE, ALTER TABLE ... ADD COLUMN and INSERT, never
UPDATE, DELETE or a replace. A source that sends a row again (Garmin re-sends the last few days on every load)
gets a second copy, and the staging models keep the latest. So bronze holds every version ever received.
"""

from __future__ import annotations

import os
import re
import sys

import duckdb
from dotenv import load_dotenv

from ingest import landing

SOURCES = ("garmin", "withings", "weather")
MANIFEST = "_loaded_files"
_LOAD_ID = re.compile(r"__(\d+\.\d+)\.jsonl$")


def _q(name: str) -> str:
    return '"' + name.replace('"', '""') + '"'


def _lit(value: str) -> str:
    return "'" + value.replace("'", "''") + "'"


def connect(database: str | None = None) -> duckdb.DuckDBPyConnection:
    if database is None and os.getenv("WAREHOUSE", "local") == "motherduck":
        con = duckdb.connect(f"md:{os.getenv('MOTHERDUCK_DATABASE', 'health')}",
                             config={"motherduck_token": os.environ["MOTHERDUCK_TOKEN"]})
        landing.create_duckdb_secret(con, in_motherduck=True)
        return con
    con = duckdb.connect(database or str(landing.REPO_ROOT / "health.duckdb"))
    landing.create_duckdb_secret(con, in_motherduck=False)
    return con


def _glob(con, pattern: str) -> list[str]:
    return [row[0] for row in con.execute("SELECT file FROM glob(?)", [pattern]).fetchall()]


def loadable_files(con, root: str, source: str) -> dict[str, list[str]]:
    """Files of completed loads, by table. A table is the first folder under the source; dlt's own
    folders (_dlt_*) aren't tables."""
    completed = {m.group(1) for f in _glob(con, f"{root}/{source}/_dlt_loads/*.jsonl") if (m := _LOAD_ID.search(f))}
    by_table: dict[str, list[str]] = {}
    prefix = f"{root}/{source}/"
    for f in _glob(con, f"{root}/{source}/*/**/*.parquet"):
        table, rest = f.removeprefix(prefix).split("/", 1)
        if table.startswith("_dlt"):
            continue
        load_id = ".".join(rest.rsplit("/", 1)[-1].split(".")[:2])  # <load_id>.<file_id>.parquet
        if rest.startswith("backfill/") or load_id in completed:
            by_table.setdefault(table, []).append(f)
    return by_table


def load_source(con, source: str, root: str | None = None) -> dict[str, int]:
    """Appends the new files of one source. Returns the rows appended, by table."""
    root = root or landing.duckdb_url()
    schema = f"bronze_{source}"
    manifest = f"{_q(schema)}.{MANIFEST}"
    con.execute(f"CREATE SCHEMA IF NOT EXISTS {_q(schema)}")
    con.execute(f"""
        CREATE TABLE IF NOT EXISTS {manifest} (
            file VARCHAR PRIMARY KEY, table_name VARCHAR NOT NULL, row_count BIGINT NOT NULL,
            loaded_at TIMESTAMPTZ NOT NULL DEFAULT current_timestamp
        )
    """)
    done = {row[0] for row in con.execute(f"SELECT file FROM {manifest}").fetchall()}
    existing = {row[0] for row in con.execute(
        "SELECT table_name FROM information_schema.tables WHERE table_schema = ?", [schema]).fetchall()}

    appended: dict[str, int] = {}
    for table, files in sorted(loadable_files(con, root, source).items()):
        new = sorted(f for f in files if f not in done)
        if not new:
            continue
        target = f"{_q(schema)}.{_q(table)}"
        files_sql = "[" + ", ".join(_lit(f) for f in new) + "]"
        rows_sql = (f"SELECT * EXCLUDE (filename), filename AS _landed_file, current_timestamp AS _bronze_loaded_at "
                    f"FROM read_parquet({files_sql}, union_by_name = true, filename = true)")
        con.execute("BEGIN TRANSACTION")
        try:
            if table not in existing:
                con.execute(f"CREATE TABLE {target} AS {rows_sql}")
            else:
                # Sources add fields over time: add the new columns, then append by name.
                have = {row[0] for row in con.execute(
                    "SELECT column_name FROM information_schema.columns WHERE table_schema = ? AND table_name = ?",
                    [schema, table]).fetchall()}
                for name, dtype, *_ in con.execute(f"DESCRIBE {rows_sql}").fetchall():
                    if name not in have:
                        con.execute(f"ALTER TABLE {target} ADD COLUMN {_q(name)} {dtype}")
                con.execute(f"INSERT INTO {target} BY NAME {rows_sql}")
            counts = con.execute(
                f"SELECT _landed_file, count(*) FROM {target} WHERE _landed_file IN ({files_sql[1:-1]}) "
                f"GROUP BY _landed_file").fetchall()
            counted = dict(counts)
            con.executemany(f"INSERT INTO {manifest} (file, table_name, row_count) VALUES (?, ?, ?)",
                            [[f, table, counted.get(f, 0)] for f in new])
            con.execute("COMMIT")
        except Exception:
            con.execute("ROLLBACK")
            raise
        appended[table] = sum(counted.values())
    return appended


if __name__ == "__main__":
    load_dotenv(landing.REPO_ROOT / ".env")
    with connect() as con:
        for source in sys.argv[1:] or SOURCES:
            appended = load_source(con, source)
            print(f"{source}: " + (", ".join(f"{t} +{n}" for t, n in appended.items()) or "no new files"))

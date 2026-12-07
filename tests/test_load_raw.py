"""The raw loader against a local landing folder written by dlt itself, into an attached raw database.

    uv run python -m unittest discover tests
"""

from __future__ import annotations

import re
import tempfile
import unittest
from pathlib import Path

import dlt
import duckdb

from ingest import load_raw

LAYOUT = "{table_name}/{YYYY}/{MM}/{DD}/{load_id}.{file_id}.{ext}"


class RecordingConnection:
    """Passes every call to DuckDB and keeps the SQL, to check the loader never changes rows."""

    def __init__(self, con):
        self.con, self.sql = con, []

    def execute(self, sql, *args):
        self.sql.append(sql)
        return self.con.execute(sql, *args)

    def executemany(self, sql, *args):
        self.sql.append(sql)
        return self.con.executemany(sql, *args)


class LoadRawTest(unittest.TestCase):
    def setUp(self):
        self.tmp = Path(tempfile.mkdtemp())
        self.root = str(self.tmp / "landing")
        con = duckdb.connect(str(self.tmp / "warehouse.duckdb"))
        con.execute(f"ATTACH '{self.tmp / 'raw.duckdb'}' AS raw")  # as the real raw database is attached
        self.con = RecordingConnection(con)

    def land(self, rows: list[dict]) -> None:
        """One dlt load of a 'things' table (with a child table) into the landing folder, appended."""
        @dlt.source(name="demo")
        def demo():
            @dlt.resource(primary_key="id", write_disposition="append")
            def things():
                yield rows
            return things

        pipeline = dlt.pipeline("demo_test", pipelines_dir=str(self.tmp / "pipelines"), dataset_name="demo",
                                destination=dlt.destinations.filesystem(bucket_url=Path(self.root).as_uri(),
                                                                        layout=LAYOUT))
        pipeline.run(demo(), loader_file_format="parquet")

    def count(self, table: str) -> int:
        return self.con.execute(f"SELECT count(*) FROM raw.demo.{table}").fetchone()[0]

    def test_appends_every_version_once(self):
        self.land([{"id": 1, "v": "a", "kids": [{"x": 1}]}])
        self.land([{"id": 1, "v": "b", "kids": [{"x": 2}]}])  # the same key again, changed
        appended = load_raw.load_source(self.con, "demo", self.root)

        self.assertEqual(appended, {"things": 2, "things__kids": 2})
        self.assertEqual([r[0] for r in self.con.execute(
            "SELECT v FROM raw.demo.things ORDER BY _dlt_load_id").fetchall()], ["a", "b"])
        self.assertEqual(load_raw.load_source(self.con, "demo", self.root), {})  # a rerun loads nothing
        self.assertEqual(self.count("things"), 2)

    def test_adds_new_columns(self):
        self.land([{"id": 1, "v": "a"}])
        load_raw.load_source(self.con, "demo", self.root)
        self.land([{"id": 2, "v": "b", "extra": 3.5}])
        load_raw.load_source(self.con, "demo", self.root)

        self.assertEqual(self.con.execute(
            "SELECT id, extra FROM raw.demo.things ORDER BY id").fetchall(), [(1, None), (2, 3.5)])

    def test_skips_loads_that_did_not_complete(self):
        self.land([{"id": 1, "v": "a"}])
        for marker in Path(self.root, "demo", "_dlt_loads").iterdir():
            marker.unlink()  # as if dlt stopped before marking the load complete

        self.assertEqual(load_raw.load_source(self.con, "demo", self.root), {})

    def test_backfill_files_need_no_load_marker(self):
        folder = Path(self.root, "demo", "things", "backfill")
        folder.mkdir(parents=True)
        duckdb.sql(f"COPY (SELECT 1 AS id, 'old' AS v, '1.1' AS _dlt_load_id) TO '{folder}/raw_things.parquet'")

        self.assertEqual(load_raw.load_source(self.con, "demo", self.root), {"things": 1})

    def test_never_changes_or_removes_rows(self):
        self.land([{"id": 1, "v": "a", "kids": [{"x": 1}]}])
        load_raw.load_source(self.con, "demo", self.root)
        self.land([{"id": 1, "v": "b", "extra": 1, "kids": [{"x": 2}]}])
        load_raw.load_source(self.con, "demo", self.root)

        changing = [s for s in self.con.sql if re.search(r"\b(UPDATE|DELETE|DROP|TRUNCATE|REPLACE|MERGE)\b", s, re.I)]
        self.assertEqual(changing, [])


if __name__ == "__main__":
    unittest.main()

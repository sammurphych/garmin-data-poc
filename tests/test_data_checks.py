"""The freshness SLAs in transform/data_checks.py.

    uv run python -m unittest discover tests
"""

from __future__ import annotations

import unittest

import duckdb

from transform import data_checks


class StaleSourcesTest(unittest.TestCase):
    def test_only_sources_past_their_sla(self):
        stale = data_checks.stale_sources({"garmin": 3, "withings": 14})
        self.assertEqual([s["source"] for s in stale], ["garmin"])
        self.assertEqual(stale[0]["days_behind"], 3)
        self.assertEqual(stale[0]["sla_days"], data_checks.FRESHNESS["garmin"]["sla_days"])

    def test_the_sla_day_itself_is_still_fresh(self):
        self.assertEqual(data_checks.stale_sources({"garmin": 2}), [])

    def test_a_source_with_no_data_yet_is_not_stale(self):
        self.assertEqual(data_checks.stale_sources({"garmin": None, "withings": None}), [])


class FreshnessQueriesTest(unittest.TestCase):
    """The SLA queries against the marts' columns, in an in-memory warehouse with no flags or raw tables."""

    def setUp(self):
        self.con = duckdb.connect()
        self.con.execute("""
            create schema wellness; create schema body; create schema training;
            create table wellness.fct_daily_health (calendar_date date, steps integer);
            -- The day Garmin last had steps for, then a newer day without (still syncing): 5 days behind.
            insert into wellness.fct_daily_health values (current_date - 5, 8000), (current_date - 1, null);
            create table body.fct_weight_daily (calendar_date date, weight_kg double, change_kg double,
                                                is_suspect boolean);
            insert into body.fct_weight_daily values (current_date - 3, 80.0, 0.1, false);
            create table training.fct_activity_quality (
                activity_id bigint, activity_date date, activity_name varchar, activity_type varchar,
                likely_type varchar, is_type_mismatch boolean, is_gps_suspect boolean, gps_jumps integer,
                vehicle_speed_samples integer);
        """)

    def tearDown(self):
        self.con.close()

    def test_garmin_counts_from_the_last_day_with_steps(self):
        result = data_checks.run_checks(self.con)
        self.assertEqual([(s["source"], s["days_behind"]) for s in result["stale_sources"]], [("garmin", 5)])
        self.assertEqual(result["flagged"], [])


if __name__ == "__main__":
    unittest.main()

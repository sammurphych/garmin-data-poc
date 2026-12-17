"""Rows from a FIT file's messages (ingest/garmin_fit.rows_from_messages), with made-up messages."""

import io
import unittest
import zipfile

from ingest.garmin_fit import FIT_EPOCH_S, fit_from_zip, rows_from_messages

START = 1_166_185_358  # a FIT timestamp: seconds since 1989-12-31


def record(t, speed=3.0, **fields):
    return {"timestamp": START + t, "distance": 3.0 * t, "enhanced_speed": speed, **fields}


def timer(t, kind):
    return {"timestamp": START + t, "event": "timer", "event_type": kind}


class RowsFromMessagesTest(unittest.TestCase):
    def test_timer_time_leaves_out_a_pause(self):
        messages = {
            "record_mesgs": [record(0), record(1), record(2), record(10), record(11)],
            "event_mesgs": [timer(0, "start"), timer(2, "stop_all"), timer(10, "start"), timer(11, "stop_all")],
        }
        rows = rows_from_messages(1, messages)
        self.assertEqual([r["sumDuration"] for r in rows], [0, 1, 2, 2, 3])
        self.assertEqual([r["sumElapsedDuration"] for r in rows], [0, 1, 2, 10, 11])
        # Moving time grows only with the timer, so the pause isn't counted.
        self.assertEqual([r["sumMovingDuration"] for r in rows], [0, 1, 2, 2, 3])

    def test_moving_time_skips_standing_still(self):
        messages = {"record_mesgs": [record(0), record(1, speed=0), record(2)], "event_mesgs": [timer(0, "start")]}
        self.assertEqual([r["sumMovingDuration"] for r in rows_from_messages(1, messages)], [0, 0, 1])

    def test_fields_map_to_garmins_keys_and_units(self):
        # Garmin's own fields have numbers, not names: 138 is available stamina, 143 body battery.
        sample = {**record(0, cadence=87, fractional_cadence=0.5, step_length=1219.0, vertical_oscillation=93.4,
                           heart_rate=115), 138: 99, 143: 79}
        messages = {"record_mesgs": [sample]}
        row = rows_from_messages(7, messages)[0]
        self.assertEqual(row["activity_id"], 7)
        self.assertEqual(row["sample_index"], 0)
        self.assertEqual(row["directTimestamp"], (START + FIT_EPOCH_S) * 1000)
        self.assertEqual(row["directRunCadence"], 87)
        self.assertEqual(row["directDoubleCadence"], 175)
        self.assertAlmostEqual(row["directStrideLength"], 121.9)
        self.assertAlmostEqual(row["directVerticalOscillation"], 9.34)
        self.assertEqual(row["directHeartRate"], 115)
        self.assertEqual(row["directAvailableStamina"], 99)
        self.assertEqual(row["directBodyBattery"], 79)

    def test_gps_is_left_out(self):
        messages = {"record_mesgs": [record(0, position_lat=1, position_long=2)]}
        row = rows_from_messages(1, messages)[0]
        self.assertFalse(any("lat" in k.lower() or "long" in k.lower() for k in row))

    def test_no_records_no_rows(self):
        self.assertEqual(rows_from_messages(1, {}), [])


class FitFromZipTest(unittest.TestCase):
    def zipped(self, name):
        buf = io.BytesIO()
        with zipfile.ZipFile(buf, "w") as z:
            z.writestr(name, b"data")
        return buf.getvalue()

    def test_finds_the_fit_file(self):
        self.assertEqual(fit_from_zip(self.zipped("1_ACTIVITY.fit")), b"data")

    def test_a_gpx_upload_has_none(self):
        self.assertIsNone(fit_from_zip(self.zipped("1_ACTIVITY.gpx")))


if __name__ == "__main__":
    unittest.main()

"""Which recordings the weekly true-up fetches again (ingest/garmin_source.changed_recordings)."""

import unittest

from ingest.garmin_source import changed_recordings


def activity(activity_id, distance=5000.0, duration=1500.0):
    return {"activityId": activity_id, "distance": distance, "duration": duration,
            "elapsedDuration": duration, "movingDuration": duration}


class ChangedRecordingsTest(unittest.TestCase):
    def test_first_sight_records_without_refetching(self):
        fingerprints = {}
        self.assertEqual(changed_recordings(fingerprints, [activity(1), activity(2)]), [])
        self.assertEqual(set(fingerprints), {"1", "2"})

    def test_a_trimmed_activity_is_refetched_once(self):
        fingerprints = {}
        changed_recordings(fingerprints, [activity(1), activity(2)])
        self.assertEqual(changed_recordings(fingerprints, [activity(1, distance=4800.0), activity(2)]), [1])
        self.assertEqual(changed_recordings(fingerprints, [activity(1, distance=4800.0), activity(2)]), [])

    def test_a_renamed_activity_keeps_its_recording(self):
        fingerprints = {}
        changed_recordings(fingerprints, [activity(1)])
        self.assertEqual(changed_recordings(fingerprints, [{**activity(1), "activityName": "Renamed"}]), [])


if __name__ == "__main__":
    unittest.main()

"""An activity's per-second recording, from the original FIT file the watch uploaded.

The Personal API serves the FIT file (/download-service/files/activity/<id>, a zip holding one .fit), but not
Garmin's own per-second JSON (/activity-service/activity/<id>/details answers 404 since 17 December 2026). This
turns the FIT file's record messages into the rows that JSON gave, with the same Garmin metric keys
(sumDistance, directHeartRate, ...), so raw.garmin.activity_samples and the models keep their columns.

Checked against the JSON for the same runs: one record per JSON sample, and every mapped value equal. The
JSON's grade-adjusted speed is missing: Garmin calculates it on its servers. Moving time is the timer time
during which the watch reported any speed: equal to the JSON's on recent watches, but a 2015 run was 205 s
over 16 minutes, as older watches report speed differently. Nothing downstream uses moving time.
"""

from __future__ import annotations

import io
import zipfile

from garmin_fit_sdk import Decoder, Stream

FIT_EPOCH_S = 631065600  # FIT timestamps count seconds from 1989-12-31 00:00 UTC

# FIT record field -> (Garmin metric key, multiplier).
FIELDS = {
    "distance": ("sumDistance", 1),
    "enhanced_speed": ("directSpeed", 1),
    "enhanced_altitude": ("directElevation", 1),
    "heart_rate": ("directHeartRate", 1),
    "cadence": ("directRunCadence", 1),
    "fractional_cadence": ("directFractionalCadence", 1),
    "power": ("directPower", 1),
    "accumulated_power": ("sumAccumulatedPower", 1),
    "step_length": ("directStrideLength", 0.1),  # mm -> cm
    "vertical_oscillation": ("directVerticalOscillation", 0.1),  # mm -> cm
    "vertical_ratio": ("directVerticalRatio", 1),
    "stance_time": ("directGroundContactTime", 1),  # ms
    "enhanced_respiration_rate": ("directRespirationRate", 1),
    "temperature": ("directAirTemperature", 1),
    # Garmin's own fields, which the FIT profile doesn't name. Matched one for one against the JSON.
    90: ("directPerformanceCondition", 1),
    137: ("directPotentialStamina", 1),
    138: ("directAvailableStamina", 1),
    143: ("directBodyBattery", 1),
}


def fit_from_zip(content: bytes) -> bytes | None:
    """The .fit file inside the zip Garmin's download serves, or None for an activity uploaded as GPX or TCX."""
    with zipfile.ZipFile(io.BytesIO(content)) as z:
        name = next((n for n in z.namelist() if n.lower().endswith(".fit")), None)
        return z.read(name) if name else None


def samples(activity_id: int, fit: bytes | None) -> list[dict]:
    """One row per record message, in the shape of Garmin's per-second JSON. No GPS: exact location shows
    where you live and run, and nothing downstream needs it."""
    if fit is None:
        return []
    messages, errors = Decoder(Stream.from_byte_array(bytearray(fit))).read(convert_datetimes_to_dates=False)
    if errors:
        raise ValueError(f"Activity {activity_id}'s FIT file didn't decode: {errors[0]}")
    return rows_from_messages(activity_id, messages)


def rows_from_messages(activity_id: int, messages: dict) -> list[dict]:
    """The rows for a decoded FIT file's messages (garmin_fit_sdk's Decoder.read, timestamps as FIT seconds)."""
    records = messages.get("record_mesgs", [])
    if not records:
        return []  # manual entries and some indoor activities have no recording

    # The timer runs between a timer start event and the next stop, so timer time leaves out pauses.
    timer_events = sorted(
        (e["timestamp"], e["event_type"]) for e in messages.get("event_mesgs", [])
        if e.get("event") == "timer" and e.get("event_type") in ("start", "stop", "stop_all")
    )
    first = records[0]["timestamp"]
    rows = []
    timer_before = 0.0  # timer time of the finished start-stop stretches
    started_at = first  # start of the current stretch, or None while stopped
    moving = 0.0
    previous_timer = None
    events = iter(timer_events)
    event = next(events, None)
    for i, r in enumerate(records):
        ts = r["timestamp"]
        while event is not None and event[0] <= ts:
            at, kind = event
            if kind == "start" and started_at is None:
                started_at = at
            elif kind != "start" and started_at is not None:
                timer_before += at - started_at
                started_at = None
            event = next(events, None)
        timer = timer_before + (ts - started_at if started_at is not None else 0)
        # Moving time: the timer time since the previous record, when the watch reports any speed.
        if previous_timer is not None and (r.get("enhanced_speed") or 0) > 0:
            moving += timer - previous_timer
        previous_timer = timer

        row = {
            "activity_id": activity_id,
            "sample_index": i,
            "directTimestamp": (ts + FIT_EPOCH_S) * 1000,
            "sumDuration": float(timer),
            "sumElapsedDuration": float(ts - first),
            "sumMovingDuration": moving,
        }
        for field, (key, scale) in FIELDS.items():
            value = r.get(field)
            if value is not None:
                row[key] = value * scale if scale != 1 else value
        if r.get("cadence") is not None:
            # Steps per minute, both feet: the FIT file has one foot's cadence and its fraction.
            row["directDoubleCadence"] = 2 * (r["cadence"] + (r.get("fractional_cadence") or 0))
        rows.append(row)
    return rows

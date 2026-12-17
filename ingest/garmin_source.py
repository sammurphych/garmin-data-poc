"""dlt source for the Garmin Connect Personal API (read-only, own data).

Each resource keeps the last loaded date in dlt state (stored in the destination,
so a fresh machine or container picks up where the last load stopped). Every run re-pulls the last
`lookback_days` because Garmin keeps updating recent days (late syncs, sleep
scoring); raw keeps every copy and staging the latest.

The weekly true-up (`true_up=True`, the true_up DAG) catches what that window misses. It lists every activity
ever recorded, so edits to old ones land and staging can tell which were deleted (they're missing from the
list), and fetches the daily data again for TRUE_UP_DAYS. Garmin has no "changed since" query, so this is the
only way to see either. An activity whose distance or duration changed has its recording fetched again on the
next samples load.
"""

from __future__ import annotations

import time
from collections.abc import Iterator
from datetime import UTC, date, datetime, timedelta

import dlt
from dlt.common import logger
from dlt.sources.helpers import requests

from ingest.garmin_auth import BASE_URL, get_access_token

# Max date range per request, from Garmin's Personal API spec.
MAX_DAYS_DAILY_SUMMARY = 365
MAX_DAYS_SLEEP = 31
MAX_DAYS_HRV = 28  # not documented; kept conservative
MAX_DAYS_ACTIVITIES = 365
MAX_DAYS_VO2MAX = 365  # not documented; a full year is accepted
ACTIVITY_PAGE_SIZE = 99
# Per-second recordings are ~1 MB and ~2 s each, so a run fetches at most this many days of them.
# The first backfill (~2,500 runs since 2009) then spreads over a couple of weeks of daily runs,
# and an interrupted run loses at most one window.
SAMPLES_DAYS_PER_RUN = 366
DETAIL_MAX_SAMPLES = 100_000  # above any real activity (a 5 h run at 1 Hz is 18,000), so nothing is downsampled
# Left out of the recordings: exact location shows where you live and run, and nothing downstream needs it.
GPS_METRICS = {"directLatitude", "directLongitude"}
REQUEST_PAUSE_S = 0.5  # rate limits aren't published, so be polite
# A recording that still fails after the request retries (Garmin sometimes answers 504) is skipped and fetched
# again on the next runs, up to this many runs. More failures than MAX_SKIPPED_PER_RUN in one run means Garmin
# itself is down, so the run fails instead.
SAMPLE_ATTEMPTS = 5
MAX_SKIPPED_PER_RUN = 5
# How far back the weekly true-up fetches the daily data again. Garmin rarely changes older days.
TRUE_UP_DAYS = 90
# The summary fields that change when a recording is trimmed or corrected, so it needs fetching again.
RECORDING_FIELDS = ("distance", "duration", "elapsedDuration", "movingDuration")


class GarminClient:
    def __init__(self, api_key: str):
        self._headers = {"Authorization": f"Bearer {get_access_token(api_key)}", "Accept": "application/json"}

    def get(self, path: str, params: dict | None = None):
        resp = requests.get(f"{BASE_URL}{path}", headers=self._headers, params=params, timeout=60)
        time.sleep(REQUEST_PAUSE_S)
        if resp.status_code == 204 or not resp.content:
            return None
        resp.raise_for_status()
        return resp.json()


def _is_temporary(e: requests.RequestException) -> bool:
    """A server error or timeout, as opposed to a bad request or an expired login."""
    status = e.response.status_code if e.response is not None else None
    return status is None or status >= 500


def _chunks(start: date, end: date, max_days: int) -> Iterator[tuple[date, date]]:
    cur = start
    while cur <= end:
        chunk_end = min(cur + timedelta(days=max_days - 1), end)
        yield cur, chunk_end
        cur = chunk_end + timedelta(days=1)


def _window(start_date: str, lookback_days: int, max_days: int | None = None) -> tuple[date, date]:
    """Date range to fetch for the current resource, based on its dlt state.

    With max_days, the range stops max_days after its start, so a long backfill
    advances one window per run instead of fetching everything at once.
    """
    state = dlt.current.resource_state()
    first = date.fromisoformat(start_date)
    last = state.get("last_loaded_date")
    begin = max(first, date.fromisoformat(last) - timedelta(days=lookback_days)) if last else first
    end = date.today()
    if max_days is not None:
        end = min(end, begin + timedelta(days=max_days - 1))
    return begin, end


def _mark_loaded(end: date) -> None:
    dlt.current.resource_state()["last_loaded_date"] = end.isoformat()


def recording_fingerprint(activity: dict) -> str:
    return "|".join(str(activity.get(f)) for f in RECORDING_FIELDS)


def changed_recordings(fingerprints: dict[str, str], activities: list[dict]) -> list[int]:
    """Records each activity's fingerprint, and returns the ids of those whose recording changed since the last
    time they were seen. An activity seen for the first time isn't counted: its recording is fetched anyway
    (a new one), or was fetched when it was new (the first true-up, which only records what's there)."""
    changed = []
    for a in activities:
        key, new = str(a["activityId"]), recording_fingerprint(a)
        if fingerprints.get(key, new) != new:
            changed.append(a["activityId"])
        fingerprints[key] = new
    return changed


# Nested objects (heartRate.restingValue, sleepScores.overall.value, ...) are flattened by dlt
# into columns like heart_rate__resting_value; remaining lists become child tables.
@dlt.source(name="garmin")
def garmin_source(
    api_key: str = dlt.secrets.value,
    start_date: str = "2009-12-01",
    lookback_days: int = 3,
    true_up: bool = False,
):
    client = GarminClient(api_key)
    if true_up:
        lookback_days = max(lookback_days, TRUE_UP_DAYS)

    @dlt.resource(name="daily_summaries", primary_key="calendarDate", write_disposition="merge")
    def daily_summaries():
        begin, end = _window(start_date, lookback_days)
        for s, e in _chunks(begin, end, MAX_DAYS_DAILY_SUMMARY):
            body = client.get("/usersummary-service/v2/dailysummaries",
                              {"startDate": s.isoformat(), "endDate": e.isoformat()})
            if body:
                yield body.get("data", body) if isinstance(body, dict) else body
        _mark_loaded(end)

    def activity_pages(begin: date, end: date) -> Iterator[list[dict]]:
        for s, e in _chunks(begin, end, MAX_DAYS_ACTIVITIES):
            offset = 0
            while True:
                page = client.get("/activitylist-service/activities/search/activities", {
                    "startDate": s.isoformat(), "endDate": e.isoformat(),
                    "start": offset, "limit": ACTIVITY_PAGE_SIZE, "sortOrder": "asc",
                }) or []
                if page:
                    yield page
                if len(page) < ACTIVITY_PAGE_SIZE:
                    break
                offset += ACTIVITY_PAGE_SIZE

    # splitSummaries (per-segment totals: warm-up, intervals, run/walk) arrives with each activity and lands
    # in the child table activities__split_summaries.
    #
    # The true-up lists every activity since start_date, not just the window.
    @dlt.resource(name="activities", primary_key="activityId", write_disposition="merge")
    def activities():
        begin, end = (date.fromisoformat(start_date), date.today()) if true_up else _window(start_date, lookback_days)
        state = dlt.current.source_state()
        fingerprints = state.setdefault("recording_fingerprints", {})
        refetch = state.setdefault("recordings_to_refetch", [])
        for page in activity_pages(begin, end):
            # Drop social/large nested lists we don't model.
            for a in page:
                a.pop("comments", None)
                a.pop("summarizedExerciseSets", None)
            changed = changed_recordings(fingerprints, page)
            if true_up:  # in the daily window the recordings are fetched again anyway
                refetch.extend(i for i in changed if i not in refetch)
            yield page
        _mark_loaded(end)

    # One row per true-up: the load whose activities are the complete list, so staging can tell that an
    # activity missing from it was deleted.
    @dlt.resource(name="full_listings", write_disposition="append")
    def full_listings():
        yield {"table_name": "activities", "listed_at": datetime.now(UTC)}

    # One row per recorded sample (about one a second) of each activity: elapsed/timer/moving time, distance,
    # heart rate, speed, grade-adjusted speed, elevation, cadence, power, running dynamics. Column names follow
    # Garmin's metric keys (directHeartRate -> direct_heart_rate), and older watches record fewer of them.
    # An activity's rows are replaced as a whole when it is fetched again (lookback days).
    def recording(activity_id: int) -> list[dict]:
        body = client.get(f"/activity-service/activity/{activity_id}/details",
                          {"maxChartSize": DETAIL_MAX_SAMPLES, "maxPolylineSize": 0})
        samples = (body or {}).get("activityDetailMetrics") or []
        if not samples:
            return []  # manual entries and some indoor activities have no recording
        keys = {d["metricsIndex"]: d["key"] for d in body["metricDescriptors"]}
        return [
            {"activity_id": activity_id, "sample_index": i,
             **{keys[j]: v for j, v in enumerate(s["metrics"]) if keys.get(j) not in GPS_METRICS}}
            for i, s in enumerate(samples)
        ]

    @dlt.resource(name="activity_samples", merge_key="activity_id",
                  write_disposition={"disposition": "merge", "strategy": "delete-insert"},
                  columns={"activity_id": {"data_type": "bigint"}, "sample_index": {"data_type": "bigint"}})
    def activity_samples():
        state = dlt.current.resource_state()
        failed = state.setdefault("failed_attempts", {})  # activity id (str) -> runs it has failed in
        skipped_this_run = 0
        missing = []  # answered 404: asked for again on every run, until Garmin serves them

        def fetch(activity_id: int) -> list[dict]:
            nonlocal skipped_this_run
            try:
                rows = recording(activity_id)
            except requests.RequestException as e:
                # Since 17 December 2026 the Personal API answers 404 for every recording: the details path
                # isn't on its list of allowed paths. Load the rest of Garmin's data without the recording, and
                # keep the activity on the refetch list so a later run, or a fix, can fetch it.
                if e.response is not None and e.response.status_code == 404:
                    logger.warning(f"No recording for activity {activity_id} yet: Garmin answered 404")
                    missing.append(activity_id)
                    return []
                if not _is_temporary(e):
                    raise
                skipped_this_run += 1
                if skipped_this_run > MAX_SKIPPED_PER_RUN:
                    raise
                attempts = failed.get(str(activity_id), 0) + 1
                if attempts >= SAMPLE_ATTEMPTS:
                    failed.pop(str(activity_id), None)
                    logger.warning(f"Giving up on the recording of activity {activity_id} after {attempts} runs: {e}")
                else:
                    failed[str(activity_id)] = attempts
                    logger.warning(f"Skipping the recording of activity {activity_id} until the next run: {e}")
                return []
            failed.pop(str(activity_id), None)
            return rows

        # Skipped on earlier runs, and those the true-up found changed (activities, above).
        refetch = dlt.current.source_state().setdefault("recordings_to_refetch", [])
        retried = list(dict.fromkeys([int(i) for i in failed] + [int(i) for i in refetch]))
        for activity_id in retried:
            if rows := fetch(activity_id):
                yield rows
        refetch.clear()
        begin, end = _window(start_date, lookback_days, max_days=SAMPLES_DAYS_PER_RUN)
        for page in activity_pages(begin, end):
            for a in page:
                if a["activityId"] in retried:
                    continue  # fetched above; loading it twice would duplicate its rows
                if rows := fetch(a["activityId"]):
                    yield rows
        refetch.extend(missing)
        _mark_loaded(end)

    @dlt.resource(name="sleep", primary_key="calendarDate", write_disposition="merge")
    def sleep():
        begin, end = _window(start_date, lookback_days)
        for s, e in _chunks(begin, end, MAX_DAYS_SLEEP):
            body = client.get("/sleep-service/sleep/dailySleepSummariesByDate",
                              {"startDate": s.isoformat(), "endDate": e.isoformat()})
            # Nights with no recorded sleep come back as placeholder rows with every field null.
            nights = [n for n in body or [] if n.get("calendarDate")]
            if nights:
                yield nights
        _mark_loaded(end)

    @dlt.resource(name="hrv", primary_key="calendarDate", write_disposition="merge")
    def hrv():
        begin, end = _window(start_date, lookback_days)
        for s, e in _chunks(begin, end, MAX_DAYS_HRV):
            body = client.get(f"/hrv-service/hrv/daily/{s.isoformat()}/{e.isoformat()}")
            if body and body.get("hrvSummaries"):
                yield body["hrvSummaries"]
        _mark_loaded(end)

    # Flattened here rather than by dlt, so the cycling column exists even when no cycling estimate has arrived yet.
    @dlt.resource(name="vo2max", primary_key="calendarDate", write_disposition="merge",
                  columns={"runningVo2max": {"data_type": "double"}, "cyclingVo2max": {"data_type": "double"}})
    def vo2max():
        begin, end = _window(start_date, lookback_days)
        for s, e in _chunks(begin, end, MAX_DAYS_VO2MAX):
            days = client.get(f"/metrics-service/metrics/maxmet/daily/{s.isoformat()}/{e.isoformat()}") or []
            # Each day has a running ("generic") and a cycling estimate; days with neither are skipped.
            rows = [{"calendarDate": (d.get("generic") or d.get("cycling"))["calendarDate"],
                     "runningVo2max": (d.get("generic") or {}).get("vo2MaxPreciseValue"),
                     "cyclingVo2max": (d.get("cycling") or {}).get("vo2MaxPreciseValue")}
                    for d in days if d.get("generic") or d.get("cycling")]
            if rows:
                yield rows
        _mark_loaded(end)

    if true_up:
        # The samples resource isn't part of it: the recordings it finds changed are fetched by the next
        # samples load (ingest/pipeline.py runs one straight after).
        return daily_summaries, activities, full_listings, sleep, hrv, vo2max
    return daily_summaries, activities, activity_samples, sleep, hrv, vo2max

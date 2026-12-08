MODEL (
  name staging.stg_garmin__activities,
  kind VIEW,
  grain activity_id,
  audits (
    not_null(columns := (activity_id, start_time_local, is_deleted)), unique_values(columns := (activity_id))
  )
);

WITH latest AS (  -- the latest version of each activity: raw keeps every version received
  SELECT * FROM raw.garmin.activities
  QUALIFY @latest_version(activity_id)
),

-- The weekly true-up's complete lists of activities (ingest/garmin_source.py). Each lands every activity that
-- exists, so an activity with a list taken after its latest version wasn't in that list: deleted in Garmin.
-- deleted_at is when that first list was taken.
listings AS (
  SELECT
    _dlt_load_id,
    listed_at
  FROM raw.garmin.full_listings
  WHERE table_name = 'activities'
),

flagged AS (
  SELECT
    latest.*,
    listings.listed_at AS deleted_at
  FROM latest
  ASOF LEFT JOIN listings ON latest._dlt_load_id < listings._dlt_load_id
)

SELECT
  activity_id,
  activity_name,
  activity_type__type_key             AS activity_type,
  event_type__type_key                AS event_type,
  CAST(start_time_local AS TIMESTAMP) AS start_time_local,
  CAST(start_time_gmt AS TIMESTAMP)   AS start_time_utc,
  CAST(start_time_local AS DATE)      AS activity_date,
  distance / 1000.0                   AS distance_km,
  duration / 60.0                     AS duration_minutes,
  moving_duration / 60.0              AS moving_minutes,
  elevation_gain                      AS elevation_gain_m,
  average_speed                       AS avg_speed_mps,
  average_hr                          AS avg_hr,
  max_hr,
  calories,
  activity_training_load              AS training_load,
  aerobic_training_effect,
  anaerobic_training_effect,
  -- Soft-deleted: kept here, and left out of the marts.
  deleted_at IS NOT NULL              AS is_deleted,
  deleted_at
FROM flagged

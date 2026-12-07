MODEL (
  name staging.stg_weather__activity_areas,
  kind VIEW,
  grain activity_id,
  audits (unique_values(columns := (activity_id)), not_null(columns := (activity_id, latitude, longitude)))
);

-- The area whose weather applies to each activity: its start point rounded to 0.1 degrees (about 11 km).
WITH latest AS (  -- the latest version of each activity: raw keeps every version received
  SELECT * FROM raw.weather.activity_areas
  QUALIFY @latest_version(activity_id)
)

SELECT
  activity_id,
  latitude,
  longitude
FROM latest

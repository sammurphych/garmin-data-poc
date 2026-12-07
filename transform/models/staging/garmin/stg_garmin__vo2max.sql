MODEL (
  name staging.stg_garmin__vo2max,
  kind VIEW,
  grain calendar_date,
  audits (unique_values(columns := (calendar_date)))
);

WITH latest AS (  -- the latest version of each day: raw keeps every version received
  SELECT * FROM raw.garmin.vo2max
  QUALIFY @latest_version(calendar_date)
)

SELECT
  CAST(calendar_date AS DATE) AS calendar_date,
  running_vo2max,
  cycling_vo2max
FROM latest

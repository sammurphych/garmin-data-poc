MODEL (
  name staging.stg_garmin__daily_summaries,
  kind VIEW,
  grain calendar_date,
  audits (not_null(columns := (calendar_date)), unique_values(columns := (calendar_date)))
);

WITH latest AS (  -- the latest version of each day: raw keeps every version received
  SELECT * FROM raw.garmin.daily_summaries
  QUALIFY @latest_version(calendar_date)
)

SELECT
  CAST(calendar_date AS DATE)      AS calendar_date,
  movement__steps__value           AS steps,
  movement__floors_ascended__value AS floors_ascended,
  calories__burned_total           AS calories_total,
  calories__burned_active          AS calories_active,
  heart_rate__resting_value        AS resting_hr,
  heart_rate__min_value            AS min_hr,
  heart_rate__max_value            AS max_hr,
  intensity_minutes__moderate      AS intensity_minutes_moderate,
  intensity_minutes__vigorous      AS intensity_minutes_vigorous,
  stress__avg_level                AS stress_avg,
  stress__max_level                AS stress_max,
  body_battery__min_value          AS body_battery_min,
  body_battery__max_value          AS body_battery_max,
  body_battery__charged_value      AS body_battery_charged,
  body_battery__drained_value      AS body_battery_drained,
  respiration__avg_value           AS respiration_avg
FROM latest

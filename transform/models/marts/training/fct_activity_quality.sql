MODEL (
  name training.fct_activity_quality,
  kind VIEW,
  grain activity_id,
  audits (unique_values(columns := (activity_id)))
);

-- What each activity's recording says it really was, and how far its GPS can be trusted, for the dashboards'
-- Data quality page and the daily phone checks (transform/data_checks.py). The rules are in
-- intermediate.int_activities_classified.
SELECT
  activity_id,
  activity_date,
  activity_name,
  activity_type,
  distance_km,
  median_cadence_spm,
  median_speed_mps,
  p95_speed_mps,
  gps_jumps,
  vehicle_speed_samples,
  samples,
  likely_type,
  is_type_mismatch,
  is_gps_suspect
FROM intermediate.int_activities_classified

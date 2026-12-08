MODEL (
  name intermediate.int_runs,
  kind VIEW,
  grain activity_id,
  audits (unique_values(columns := (activity_id)), not_null(columns := (activity_id, activity_date)))
);

-- The activities that really are runs: recorded as running (road, trail, treadmill, track), and not a ride or a
-- walk by their recording (intermediate.int_activities_classified). Short activities and ones with no
-- recording aren't classified, so they're taken as recorded. Km splits and best efforts both start here.
SELECT
  a.activity_id,
  a.activity_date,
  a.distance_km
FROM staging.stg_garmin__activities AS a
LEFT JOIN intermediate.int_activities_classified AS c ON a.activity_id = c.activity_id
WHERE a.activity_type ILIKE '%running%'
  AND NOT a.is_deleted
  AND COALESCE(c.likely_type, 'run') = 'run'

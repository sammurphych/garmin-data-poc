MODEL (
  name core.fct_deleted_records,
  kind VIEW,
  grain (record_type, record_id),
  audits (unique_values(columns := (record_type, record_id)))
);

-- Activities and weigh-ins deleted at the source, as the weekly true-up found them (the staging models'
-- is_deleted). The marts leave them out; raw still has every version. For the dashboards' Data quality page.
SELECT
  'activity'                                                                        AS record_type,
  CAST(activity_id AS VARCHAR)                                                      AS record_id,
  activity_date                                                                     AS record_date,
  activity_name || ' (' || activity_type || ', ' || ROUND(distance_km, 1) || ' km)' AS description,
  deleted_at
FROM staging.stg_garmin__activities
WHERE is_deleted

UNION ALL

SELECT
  'weigh-in'                   AS record_type,
  CAST(grpid AS VARCHAR)       AS record_id,
  measured_date                AS record_date,
  ROUND(weight_kg, 1) || ' kg' AS description,
  deleted_at
FROM staging.stg_withings__measures
WHERE is_deleted

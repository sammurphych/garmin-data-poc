MODEL (
  name staging.stg_withings__measures,
  kind VIEW,
  grain grpid,
  audits (
    not_null(columns := (grpid, measured_at, is_deleted)),
    unique_values(columns := (grpid)),
    accepted_range(column := weight_kg, min_v := 20, max_v := 300)
  )
);

-- One row per Withings weigh-in. measured_date is the local date of the weigh-in.
WITH latest AS (  -- the latest version of each weigh-in: raw keeps every version received
  SELECT * FROM raw.withings.measures
  QUALIFY @latest_version(grpid)
),

-- The weekly true-up's complete lists of weigh-ins (ingest/withings_source.py). A weigh-in with a list taken
-- after its latest version wasn't in that list: deleted in Withings. deleted_at is when that list was taken.
listings AS (
  SELECT
    _dlt_load_id,
    listed_at
  FROM raw.withings.full_listings
  WHERE table_name = 'measures'
),

flagged AS (
  SELECT
    latest.*,
    listings.listed_at AS deleted_at
  FROM latest
  ASOF LEFT JOIN listings ON latest._dlt_load_id < listings._dlt_load_id
)

SELECT
  grpid,
  measured_at,
  COALESCE(timezone, 'UTC')                                        AS timezone,
  CAST(measured_at AT TIME ZONE COALESCE(timezone, 'UTC') AS DATE) AS measured_date,
  weight_kg,
  fat_ratio_pct,
  fat_mass_kg,
  fat_free_mass_kg,
  muscle_mass_kg,
  bone_mass_kg,
  hydration_kg,
  deviceid                                                         AS device_id,
  -- Soft-deleted: kept here, and left out of the marts.
  deleted_at IS NOT NULL                                           AS is_deleted,
  deleted_at
FROM flagged

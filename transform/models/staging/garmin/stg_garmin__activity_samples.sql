MODEL (
  name staging.stg_garmin__activity_samples,
  kind VIEW,
  grain (activity_id, sample_index),
  audits (not_null(columns := (activity_id, sample_index)))
);

-- One row per recorded sample of an activity, about one a second. Older watches record fewer metrics.
WITH latest AS (  -- the latest version of each activity's latest recording: raw keeps every version received
  SELECT * FROM raw.garmin.activity_samples
  QUALIFY @latest_load(activity_id)
),

-- Grade-adjusted speed where Garmin didn't send it: before July 2025 (older recordings have none) and from
-- 17 December 2026 (recordings come from the FIT file, and Garmin calculates it on its servers). The estimate
-- is Garmin's own curve, fitted to the 317 runs that have both:
--   grade  = elevation change over the trailing 80 m of distance / the distance actually covered
--   factor = 1 + 1.964g + 13.43g^2 + 42.70g^3 + 79.92g^4, with g clamped to +/-20%
--   gap    = speed * factor
-- On held-out runs, per-km grade-adjusted pace came out within 0.5 s/km of Garmin's (median), and 95% of kms
-- within 2.8 s/km; hilly kms and the first km of a run, where the altimeter is still settling, are the least
-- exact. The first 80 m of a run has no grade, so its factor is 1.
graded AS (
  SELECT
    cur.*,
    CASE
      WHEN prev.sum_distance IS NOT NULL AND cur.direct_elevation IS NOT NULL AND prev.direct_elevation IS NOT NULL
        THEN GREATEST(-0.2, LEAST(
            0.2,
            (cur.direct_elevation - prev.direct_elevation) / (cur.sum_distance - prev.sum_distance)
          ))
      ELSE 0
    END AS grade
  FROM latest AS cur
  ASOF LEFT JOIN latest AS prev
    ON cur.activity_id = prev.activity_id AND prev.sum_distance <= cur.sum_distance - 80  -- noqa: ST09
)

SELECT
  activity_id,
  sample_index,
  -- timer time: excludes auto-pause and manual pauses
  sum_duration                                                     AS timer_s,
  sum_elapsed_duration                                             AS elapsed_s,
  sum_moving_duration                                              AS moving_s,
  sum_distance                                                     AS distance_m,
  direct_heart_rate                                                AS heart_rate,
  direct_speed                                                     AS speed_mps,
  COALESCE(
    direct_grade_adjusted_speed,
    direct_speed * (1 + grade * (1.964 + grade * (13.43 + grade * (42.70 + grade * 79.92))))
  )                                                                AS gap_speed_mps,
  direct_grade_adjusted_speed IS NULL AND direct_speed IS NOT NULL AS gap_is_estimated,
  direct_elevation                                                 AS elevation_m,
  direct_double_cadence                                            AS cadence_spm,  -- steps per minute, both feet
  direct_power                                                     AS power_w,
  direct_stride_length                                             AS stride_length_cm,
  direct_ground_contact_time                                       AS ground_contact_ms,
  direct_vertical_oscillation                                      AS vertical_oscillation_cm,
  direct_respiration_rate                                          AS respiration_rate,
  direct_performance_condition                                     AS performance_condition,
  direct_available_stamina                                         AS available_stamina,
  -- A GPS jump: since the previous sample the distance moved faster than 8 m/s (2:05/km, about 800 m
  -- world-record pace) AND at least 20 m further than the watch's own speed accounts for. A lost signal
  -- snapping back does this; the metre or two of GPS wobble in every recording doesn't. Gaps shorter than a
  -- second count as one second.
  COALESCE(
    sum_distance - LAG(sum_distance) OVER w > 8 * GREATEST(sum_duration - LAG(sum_duration) OVER w, 1)
    AND sum_distance - LAG(sum_distance) OVER w
    - COALESCE(direct_speed, 0) * GREATEST(sum_duration - LAG(sum_duration) OVER w, 1) > 20,
    FALSE
  )                                                                AS is_gps_jump
FROM graded
WINDOW w AS (PARTITION BY activity_id ORDER BY sample_index)

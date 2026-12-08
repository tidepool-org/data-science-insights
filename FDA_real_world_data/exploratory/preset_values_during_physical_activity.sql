-- =============================================================================
-- Preset values during physical activity: can the data show them?
-- =============================================================================
-- Context (MC, 2026-12-07): "Exploratory script to see if we can look at
-- preset values during physical activity". A feasibility probe: it measures
-- what the extract holds before any analysis is designed. The extract can mark
-- physical activity three ways, and this file measures all three:
--
--   (a) Activity records: rows of type 'physicalActivity', which come from
--       outside Loop (for example a workout saved in Apple Health). They have
--       a start time and may carry a duration, distance, energy, name, and
--       reported intensity. They mark exercise independently of any preset.
--   (b) Loop's own workout override: every override record carries an
--       `overrideType`. The values are listed in result 2 rather than assumed.
--       The FDA staging reads only overrides with a preset name
--       (`overridePreset IS NOT NULL`, data_staging/export_overrides_all.py),
--       so an override with no name is in no staged table. This file reads
--       every override record.
--   (c) Presets whose name reads as exercise: a keyword and symbol match on
--       the preset name (the rule is below, at NAME_CLASS). Only the class is
--       reported, never a preset name. An activity's name is shown only when at
--       least 20 users' records carry it (result 8), so a name one person typed
--       is never written.
--
-- Second version (2026-12-07, after the first run of 21:05Z, whose query is
-- filed beside its results on Drive): insulin needs follow the pipeline's rule
-- that a Loop override recording no factor is at 100% (the first run left such
-- overrides out of the percentiles); override records report their source app;
-- activities are split by whether they fall on one of the user's days in the
-- day table, since activity records reach back years before any override
-- record; and result 8 adds the activities' names.
--
-- A preset's values are its overall insulin needs (`basalRateScaleFactor`,
-- shown as a percentage), its target range (`bgTarget` low and high, stored in
-- mmol/L and converted to mg/dL with the factor of
-- data_staging/cohort_constants.py, MMOL_TO_MGDL = 18.01559, one decimal), and
-- its duration.
--
-- Override windows follow the staging: one record per user and activation
-- time (the most recently created, then an order on the record's own values,
-- NMA decision D28); `duration` read as seconds, as the staging reads it; the
-- window ends at the stated duration or at the next activation, whichever is
-- first. A window with neither has no known end and is counted in result 2,
-- not matched. Activity records are deduplicated the same way, by user and
-- start time. An activity is "under" an override when the override's window
-- contains the activity's start (results 4 and 6), or overlaps any part of the
-- activity when the activity's duration is known (result 5).
--
-- Universe: the users of the day table (dev.fda_510k_rwd.loop_recommendations),
-- every diagnosis group (dev.fda_510k_rwd.user_diagnosis_type; a user with no
-- row there is labelled 'no lookup row'). Results split by diagnosis group
-- carry an 'all' row. Times are UTC, as the staging's are; no local time is
-- needed, because only the order of records within a user is compared.
-- Aggregates only: no user id, preset name, or activity name is written.
--
-- Run through analysis/export_sql_results_to_csv.py (in DEFAULT_JOBS with skip
-- none; or --sql preset_values_during_physical_activity.sql --skip none).
-- Outputs result_0 to result_9 + manifest.csv in
-- analysis/outputs/preset_values_during_physical_activity/; download to Drive
-- 510k/claude/rebuild/data/. Databricks only. Three scratch tables are built
-- and dropped at the end.
--
-- EXPORT: result_0 activity records by diagnosis group: records, activities
--         after deduplication, users, date span, and field coverage;
--         result_1 activities by source app, duration units, and reported
--         intensity, with the median duration;
--         result_2 override records by record type, overrideType, whether
--         named, method, and source app: activations, users, field coverage,
--         unknown ends, and the median stated duration;
--         result_3 preset values by overrideType and name class, by diagnosis
--         group: the share recording a needs factor, insulin needs and target
--         percentiles, own-target share, and duration percentiles;
--         result_4 activities by the override in effect at their start, by
--         diagnosis group and by whether on a day of the day table;
--         result_5 the same for an override overlapping any part of the
--         activity, activities with a known duration only;
--         result_6 for users with an activity record, preset values of
--         activations in effect at an activity's start against the rest;
--         result_7 users by which of the three markers they have, by
--         diagnosis group;
--         result_8 activities by name (names of at least 20 users), with
--         the median duration and how many had an override at their start;
--         result_9 Loop overrides from 2 hours before each workout on a Loop
--         day to its end, by timing (in effect at the start, ended before
--         the start, started during), with the minutes from workout start,
--         the share of the workout elapsed, and the values.
--
-- Third version (MC, 2026-12-07: "What if they start during the activity"):
-- result 9 added; results 0 to 8 are unchanged from the second version.
-- =============================================================================

SET TIME ZONE 'UTC';

-- --- Scratch 1: the activity records of the universe, one per user and start --
-- A table, so the extract is read once (serverless compute has no CACHE TABLE).
DROP TABLE IF EXISTS dev.fda_510k_rwd.pva_activity;

CREATE TABLE dev.fda_510k_rwd.pva_activity AS
WITH universe AS (
  SELECT u._userId, COALESCE(d.diagnosis_group, 'no lookup row') AS diagnosis_group
  FROM (SELECT DISTINCT _userId FROM dev.fda_510k_rwd.loop_recommendations) u
  LEFT JOIN dev.fda_510k_rwd.user_diagnosis_type d
    ON u._userId = d._userId
),
raw_activity AS (
  SELECT
    s._userId,
    TRY_CAST(s.time_string AS TIMESTAMP)                                    AS activity_start,
    -- the duration as plain JSON {"units": ..., "value": ...}, as a Mongo-wrapped value, or a bare number
    COALESCE(TRY_CAST(get_json_object(s.duration, '$.value') AS DOUBLE),
             TRY_CAST(get_json_object(s.duration, '$.value.$numberDouble') AS DOUBLE),
             TRY_CAST(get_json_object(s.duration, '$.value.$numberInt') AS DOUBLE)) AS duration_value,
    LOWER(get_json_object(s.duration, '$.units'))                           AS duration_units,
    TRY_CAST(s.duration AS DOUBLE)                                          AS duration_bare_number,
    s.distance IS NOT NULL                                                  AS has_distance,
    s.energy IS NOT NULL                                                    AS has_energy,
    s.name IS NOT NULL                                                      AS has_name,
    s.name                                                                  AS activity_name,
    LOWER(CAST(s.reportedIntensity AS STRING))                              AS reported_intensity,
    -- an app identifier is kept; anything else (a person's device name could appear) is not
    CASE WHEN get_json_object(s.origin, '$.name') IS NULL THEN 'no origin name'
         WHEN get_json_object(s.origin, '$.name') RLIKE '^[A-Za-z0-9._-]+$' THEN get_json_object(s.origin, '$.name')
         ELSE 'other (not an app identifier)' END                           AS origin_name,
    s.created_timestamp
  FROM dev.default.bddp_sample_all_2 s
  WHERE s.type = 'physicalActivity'
    AND TRY_CAST(s.time_string AS TIMESTAMP) IS NOT NULL
),
ranked AS (
  SELECT r.*,
         COUNT(*) OVER (PARTITION BY r._userId, r.activity_start) AS records_at_this_start,
         ROW_NUMBER() OVER (
           PARTITION BY r._userId, r.activity_start
           ORDER BY r.created_timestamp DESC, r.duration_value ASC NULLS LAST, r.duration_units ASC NULLS LAST,
                    r.origin_name ASC, r.reported_intensity ASC NULLS LAST
         ) AS rn
  FROM raw_activity r
)
SELECT
  k._userId,
  u.diagnosis_group,
  k.activity_start,
  k.records_at_this_start,
  k.duration_value,
  k.duration_units,
  k.duration_bare_number,
  CASE WHEN k.duration_units IN ('seconds', 'second', 's') THEN k.duration_value
       WHEN k.duration_units IN ('minutes', 'minute', 'min') THEN k.duration_value * 60
       WHEN k.duration_units IN ('hours', 'hour', 'h') THEN k.duration_value * 3600
       END                                                                  AS duration_seconds,
  k.has_distance,
  k.has_energy,
  k.has_name,
  k.activity_name,
  k.reported_intensity,
  k.origin_name,
  -- whether the activity falls on a day of the user's in the day table (UTC dates, as the day table's)
  l._userId IS NOT NULL                                                     AS on_a_loop_day
FROM ranked k
INNER JOIN universe u
  ON k._userId = u._userId
LEFT JOIN (SELECT DISTINCT _userId, day FROM dev.fda_510k_rwd.loop_recommendations) l
  ON k._userId = l._userId
 AND CAST(k.activity_start AS DATE) = l.day
WHERE k.rn = 1;

-- --- Scratch 2: every override activation of the universe, with its window ---
-- NAME_CLASS: a preset name is 'exercise-like' when, in lower case, it holds a
-- word starting with one of the stems, one of the whole words, or one of the
-- symbols below; any other name is 'other name'; no name is 'no name'. The
-- stems and words are matched at a word start so that, for example, "brunch"
-- does not match "run". The rule is a first pass for a probe, to be read
-- against the counts, not a definition.
DROP TABLE IF EXISTS dev.fda_510k_rwd.pva_override_windows;

CREATE TABLE dev.fda_510k_rwd.pva_override_windows AS
WITH universe AS (
  SELECT u._userId, COALESCE(d.diagnosis_group, 'no lookup row') AS diagnosis_group
  FROM (SELECT DISTINCT _userId FROM dev.fda_510k_rwd.loop_recommendations) u
  LEFT JOIN dev.fda_510k_rwd.user_diagnosis_type d
    ON u._userId = d._userId
),
raw_overrides AS (
  SELECT
    s._userId,
    CONCAT(s.type, '/', COALESCE(s.subType, 'no subType'))                  AS record_type,
    TRY_CAST(s.time_string AS TIMESTAMP)                                    AS override_time,
    COALESCE(s.overrideType, 'no overrideType')                             AS override_type,
    s.overridePreset IS NOT NULL                                            AS is_named,
    CASE
      WHEN s.overridePreset IS NULL THEN 'no name'
      WHEN LOWER(s.overridePreset) RLIKE
           '(^|[^a-z])(exercis|workout|work out|swim|bicycl|cycling|biking|jogg|hiking|tennis|soccer|football|hockey|basketball|baseball|softball|volleyball|lacrosse|rugby|skiing|snowboard|yoga|pilates|zumba|crossfit|pickleball|golf|danc|peloton|cardio|climb|sweat|physical|athlet|sport|marathon|training|practice|weightlift|treadmill|elliptical|hiit|kayak|paddl|surf|skating|gymnastic|karate|martial|boxing|wrestl)'
        OR LOWER(s.overridePreset) RLIKE
           '(^|[^a-z])(run|runs|running|jog|bike|walk|walking|hike|gym|ski|row|rowing|spin|lift|lifting|weights|game|games|race|match|pe|pt|active|activity|cycle|train)($|[^a-z])'
        OR s.overridePreset RLIKE '(🏃|🚴|🚵|🏊|🏋|⛹|🤸|🧗|🏄|🚣|🤾|🏌|⛷|🏂|🎾|⚽|🏀|🏈|⚾|🏐|🏒|🥊|🧘|🚶|🥾|💪|🏓|🏸|⛸|🛹)'
        THEN 'exercise-like name'
      ELSE 'other name'
    END                                                                     AS name_class,
    COALESCE(LOWER(CAST(s.method AS STRING)), 'no method')                  AS method,
    CASE WHEN get_json_object(s.origin, '$.name') IS NULL THEN 'no origin name'
         WHEN get_json_object(s.origin, '$.name') RLIKE '^[A-Za-z0-9._-]+$' THEN get_json_object(s.origin, '$.name')
         ELSE 'other (not an app identifier)' END                           AS origin_name,
    TRY_CAST(s.basalRateScaleFactor AS DOUBLE) > 0                          AS needs_factor_recorded,
    -- the pipeline's rule (data_staging/cohort_constants.preset_insulin_needs_sql, MC 2026-12-03):
    -- a Loop override that records no factor changes the target only and leaves the needs at 100%.
    -- Applied to the override types Loop writes with a method (preset, custom, preprandial);
    -- the others carry no factor at all, and their needs are left unknown.
    CASE WHEN TRY_CAST(s.basalRateScaleFactor AS DOUBLE) > 0 THEN TRY_CAST(s.basalRateScaleFactor AS DOUBLE) * 100
         WHEN s.overrideType IN ('preset', 'custom', 'preprandial') THEN 100.0
         END                                                                AS insulin_needs_pct,
    ROUND(TRY_CAST(s.bgTarget:low AS DOUBLE) * 18.01559, 1)                 AS target_low_mgdl,
    ROUND(TRY_CAST(s.bgTarget:high AS DOUBLE) * 18.01559, 1)                AS target_high_mgdl,
    TRY_CAST(s.duration AS BIGINT)                                          AS stated_duration_seconds,
    TRY_CAST(s.expectedDuration AS BIGINT)                                  AS expected_duration_seconds,
    s.created_timestamp,
    s.overridePreset
  FROM dev.default.bddp_sample_all_2 s
  WHERE (s.subType = 'pumpSettingsOverride' OR s.overridePreset IS NOT NULL)
    AND TRY_CAST(s.time_string AS TIMESTAMP) IS NOT NULL
),
ranked AS (
  SELECT r.*,
         ROW_NUMBER() OVER (
           PARTITION BY r._userId, r.override_time
           ORDER BY r.created_timestamp DESC, r.override_type ASC, r.overridePreset ASC NULLS LAST,
                    r.stated_duration_seconds ASC NULLS LAST, r.insulin_needs_pct ASC NULLS LAST,
                    r.target_low_mgdl ASC NULLS LAST, r.target_high_mgdl ASC NULLS LAST
         ) AS rn
  FROM raw_overrides r
),
activations AS (
  SELECT k.*,
         LEAD(k.override_time) OVER (PARTITION BY k._userId ORDER BY k.override_time) AS next_override_time
  FROM ranked k
  WHERE k.rn = 1
)
SELECT
  a._userId,
  u.diagnosis_group,
  a.record_type,
  a.override_time,
  -- LEAST skips a NULL, so the end is the earlier of the two, or the one that exists
  LEAST(TIMESTAMPADD(SECOND, a.stated_duration_seconds, a.override_time), a.next_override_time) AS override_end,
  a.override_type,
  a.is_named,
  a.name_class,
  a.method,
  a.origin_name,
  a.needs_factor_recorded,
  a.insulin_needs_pct,
  a.target_low_mgdl,
  a.target_high_mgdl,
  a.stated_duration_seconds,
  a.expected_duration_seconds
FROM activations a
INNER JOIN universe u
  ON a._userId = u._userId;

-- --- Scratch 3: each activity with the override in effect at its start, and --
-- whether any override overlaps it (when its duration is known). Overrides do
-- not overlap one another (a window ends at the next activation), so at most
-- one is in effect at a moment; the latest start is kept should two be.
DROP TABLE IF EXISTS dev.fda_510k_rwd.pva_activity_overrides;

CREATE TABLE dev.fda_510k_rwd.pva_activity_overrides AS
WITH at_start AS (
  SELECT a._userId, a.activity_start, o.override_time, o.override_type, o.name_class,
         ROW_NUMBER() OVER (PARTITION BY a._userId, a.activity_start ORDER BY o.override_time DESC) AS rn
  FROM dev.fda_510k_rwd.pva_activity a
  INNER JOIN dev.fda_510k_rwd.pva_override_windows o
    ON a._userId = o._userId
   AND o.override_time <= a.activity_start
   AND o.override_end > a.activity_start
),
overlapping AS (
  SELECT a._userId, a.activity_start, o.override_type, o.name_class, o.override_time,
         ROW_NUMBER() OVER (PARTITION BY a._userId, a.activity_start ORDER BY o.override_time ASC) AS rn
  FROM dev.fda_510k_rwd.pva_activity a
  INNER JOIN dev.fda_510k_rwd.pva_override_windows o
    ON a._userId = o._userId
   AND a.duration_seconds IS NOT NULL
   AND o.override_time < TIMESTAMPADD(SECOND, CAST(a.duration_seconds AS BIGINT), a.activity_start)
   AND o.override_end > a.activity_start
)
SELECT
  a._userId,
  a.diagnosis_group,
  a.activity_start,
  a.on_a_loop_day,
  a.duration_seconds,
  s.override_time                                                           AS override_at_start_time,
  COALESCE(CONCAT(s.override_type, ', ', s.name_class), 'no override')      AS override_at_start,
  CASE WHEN a.duration_seconds IS NULL THEN NULL
       ELSE COALESCE(CONCAT(v.override_type, ', ', v.name_class), 'no override') END AS first_override_overlapping
FROM dev.fda_510k_rwd.pva_activity a
LEFT JOIN at_start s
  ON a._userId = s._userId AND a.activity_start = s.activity_start AND s.rn = 1
LEFT JOIN overlapping v
  ON a._userId = v._userId AND a.activity_start = v.activity_start AND v.rn = 1;


-- 0) Activity records by diagnosis group: how many, and which fields they carry
SELECT
  COALESCE(diagnosis_group, 'all')                                          AS diagnosis_group,
  SUM(records_at_this_start)                                                AS records,
  COUNT(*)                                                                  AS activities,
  COUNT(DISTINCT _userId)                                                   AS users,
  CAST(MIN(activity_start) AS DATE)                                         AS first_date,
  CAST(MAX(activity_start) AS DATE)                                         AS last_date,
  SUM(CASE WHEN duration_seconds IS NOT NULL THEN 1 ELSE 0 END)             AS with_duration_read,
  SUM(CASE WHEN duration_seconds IS NULL AND (duration_value IS NOT NULL OR duration_bare_number IS NOT NULL)
           THEN 1 ELSE 0 END)                                               AS with_duration_units_not_read,
  SUM(CASE WHEN has_distance THEN 1 ELSE 0 END)                             AS with_distance,
  SUM(CASE WHEN has_energy THEN 1 ELSE 0 END)                               AS with_energy,
  SUM(CASE WHEN has_name THEN 1 ELSE 0 END)                                 AS with_name,
  SUM(CASE WHEN reported_intensity IS NOT NULL THEN 1 ELSE 0 END)           AS with_reported_intensity
FROM dev.fda_510k_rwd.pva_activity
GROUP BY GROUPING SETS ((diagnosis_group), ())
ORDER BY diagnosis_group;

-- 1) Activities by source app, duration units, and reported intensity ----------
SELECT
  origin_name,
  COALESCE(duration_units, CASE WHEN duration_bare_number IS NOT NULL THEN 'bare number' ELSE 'no duration' END) AS duration_units,
  COALESCE(reported_intensity, 'none')                                      AS reported_intensity,
  COUNT(*)                                                                  AS activities,
  COUNT(DISTINCT _userId)                                                   AS users,
  ROUND(percentile_approx(duration_seconds / 60.0, 0.5), 1)                 AS median_duration_minutes
FROM dev.fda_510k_rwd.pva_activity
GROUP BY 1, 2, 3
ORDER BY activities DESC;

-- 2) Override records by record type, overrideType, name, and method ----------
SELECT
  record_type,
  override_type,
  is_named,
  method,
  origin_name,
  COUNT(*)                                                                  AS activations,
  COUNT(DISTINCT _userId)                                                   AS users,
  SUM(CASE WHEN stated_duration_seconds IS NOT NULL THEN 1 ELSE 0 END)      AS with_duration,
  SUM(CASE WHEN expected_duration_seconds IS NOT NULL THEN 1 ELSE 0 END)    AS with_expected_duration,
  SUM(CASE WHEN expected_duration_seconds IS NOT NULL AND stated_duration_seconds IS NOT NULL
            AND expected_duration_seconds <> stated_duration_seconds THEN 1 ELSE 0 END) AS duration_differs_from_expected,
  SUM(CASE WHEN needs_factor_recorded THEN 1 ELSE 0 END)                    AS with_insulin_needs_factor,
  SUM(CASE WHEN target_low_mgdl IS NOT NULL THEN 1 ELSE 0 END)              AS with_own_target,
  SUM(CASE WHEN override_end IS NULL THEN 1 ELSE 0 END)                     AS with_no_known_end,
  ROUND(percentile_approx(stated_duration_seconds / 3600.0, 0.5), 2)        AS median_stated_duration_hours
FROM dev.fda_510k_rwd.pva_override_windows
GROUP BY record_type, override_type, is_named, method, origin_name
ORDER BY activations DESC;

-- 3) Preset values by overrideType and name class, by diagnosis group ---------
SELECT
  COALESCE(diagnosis_group, 'all')                                          AS diagnosis_group,
  override_type,
  name_class,
  COUNT(*)                                                                  AS activations,
  COUNT(DISTINCT _userId)                                                   AS users,
  ROUND(AVG(CASE WHEN needs_factor_recorded THEN 1.0 ELSE 0.0 END), 3)      AS share_needs_factor_recorded,
  ROUND(percentile_approx(insulin_needs_pct, 0.10), 0)                      AS insulin_needs_pct_p10,
  ROUND(percentile_approx(insulin_needs_pct, 0.25), 0)                      AS insulin_needs_pct_p25,
  ROUND(percentile_approx(insulin_needs_pct, 0.50), 0)                      AS insulin_needs_pct_p50,
  ROUND(percentile_approx(insulin_needs_pct, 0.75), 0)                      AS insulin_needs_pct_p75,
  ROUND(percentile_approx(insulin_needs_pct, 0.90), 0)                      AS insulin_needs_pct_p90,
  ROUND(AVG(CASE WHEN insulin_needs_pct < 100 THEN 1.0 WHEN insulin_needs_pct IS NOT NULL THEN 0.0 END), 3) AS share_insulin_needs_below_100,
  ROUND(AVG(CASE WHEN insulin_needs_pct > 100 THEN 1.0 WHEN insulin_needs_pct IS NOT NULL THEN 0.0 END), 3) AS share_insulin_needs_above_100,
  ROUND(AVG(CASE WHEN target_low_mgdl IS NOT NULL THEN 1.0 ELSE 0.0 END), 3) AS share_with_own_target,
  percentile_approx(target_low_mgdl, 0.25)                                  AS target_low_mgdl_p25,
  percentile_approx(target_low_mgdl, 0.50)                                  AS target_low_mgdl_p50,
  percentile_approx(target_low_mgdl, 0.75)                                  AS target_low_mgdl_p75,
  percentile_approx(target_high_mgdl, 0.25)                                 AS target_high_mgdl_p25,
  percentile_approx(target_high_mgdl, 0.50)                                 AS target_high_mgdl_p50,
  percentile_approx(target_high_mgdl, 0.75)                                 AS target_high_mgdl_p75,
  ROUND(percentile_approx(stated_duration_seconds / 3600.0, 0.25), 2)       AS stated_duration_hours_p25,
  ROUND(percentile_approx(stated_duration_seconds / 3600.0, 0.50), 2)       AS stated_duration_hours_p50,
  ROUND(percentile_approx(stated_duration_seconds / 3600.0, 0.75), 2)       AS stated_duration_hours_p75
FROM dev.fda_510k_rwd.pva_override_windows
GROUP BY GROUPING SETS ((diagnosis_group, override_type, name_class), (override_type, name_class))
ORDER BY diagnosis_group, activations DESC;

-- 4) Activities by the override in effect at their start, by diagnosis group --
-- and by whether the activity falls on one of the user's days in the day table
SELECT
  COALESCE(diagnosis_group, 'all')                                          AS diagnosis_group,
  on_a_loop_day,
  override_at_start,
  COUNT(*)                                                                  AS activities,
  COUNT(DISTINCT _userId)                                                   AS users
FROM dev.fda_510k_rwd.pva_activity_overrides
GROUP BY GROUPING SETS ((diagnosis_group, on_a_loop_day, override_at_start), (on_a_loop_day, override_at_start))
ORDER BY diagnosis_group, on_a_loop_day DESC, activities DESC;

-- 5) Activities with a known duration, by the first override overlapping them --
SELECT
  COALESCE(diagnosis_group, 'all')                                          AS diagnosis_group,
  on_a_loop_day,
  first_override_overlapping,
  COUNT(*)                                                                  AS activities,
  COUNT(DISTINCT _userId)                                                   AS users
FROM dev.fda_510k_rwd.pva_activity_overrides
WHERE duration_seconds IS NOT NULL
GROUP BY GROUPING SETS ((diagnosis_group, on_a_loop_day, first_override_overlapping), (on_a_loop_day, first_override_overlapping))
ORDER BY diagnosis_group, on_a_loop_day DESC, activities DESC;

-- 6) Users with an activity record: preset values in effect at an activity's --
-- start against the same users' other activations
SELECT
  o.override_type,
  o.name_class,
  CASE WHEN m.override_at_start_time IS NOT NULL THEN 'in effect at an activity start'
       ELSE 'not in effect at any activity start' END                       AS activation_group,
  COUNT(*)                                                                  AS activations,
  COUNT(DISTINCT o._userId)                                                 AS users,
  ROUND(percentile_approx(o.insulin_needs_pct, 0.25), 0)                    AS insulin_needs_pct_p25,
  ROUND(percentile_approx(o.insulin_needs_pct, 0.50), 0)                    AS insulin_needs_pct_p50,
  ROUND(percentile_approx(o.insulin_needs_pct, 0.75), 0)                    AS insulin_needs_pct_p75,
  ROUND(AVG(CASE WHEN o.target_low_mgdl IS NOT NULL THEN 1.0 ELSE 0.0 END), 3) AS share_with_own_target,
  percentile_approx(o.target_low_mgdl, 0.50)                                AS target_low_mgdl_p50,
  percentile_approx(o.target_high_mgdl, 0.50)                               AS target_high_mgdl_p50,
  ROUND(percentile_approx(o.stated_duration_seconds / 3600.0, 0.50), 2)     AS stated_duration_hours_p50
FROM dev.fda_510k_rwd.pva_override_windows o
INNER JOIN (SELECT DISTINCT _userId FROM dev.fda_510k_rwd.pva_activity) a
  ON o._userId = a._userId
LEFT JOIN (SELECT DISTINCT _userId, override_at_start_time
           FROM dev.fda_510k_rwd.pva_activity_overrides
           WHERE override_at_start_time IS NOT NULL) m
  ON o._userId = m._userId AND o.override_time = m.override_at_start_time
GROUP BY 1, 2, 3
ORDER BY o.override_type, o.name_class, activation_group;

-- 7) Users by which markers of physical activity they have, by diagnosis group -
SELECT
  COALESCE(diagnosis_group, 'all')                                          AS diagnosis_group,
  COUNT(*)                                                                  AS users,
  SUM(has_activity_record)                                                  AS with_activity_record,
  SUM(has_any_override)                                                     AS with_any_override,
  SUM(has_physical_activity_override)                                       AS with_override_type_physical_activity,
  SUM(has_exercise_like_preset)                                             AS with_exercise_like_preset_name,
  SUM(CASE WHEN has_activity_record = 1 AND has_any_override = 1 THEN 1 ELSE 0 END) AS with_activity_record_and_override,
  SUM(CASE WHEN has_activity_record = 1 AND has_override_at_activity = 1 THEN 1 ELSE 0 END) AS with_override_at_an_activity_start
FROM (
  SELECT
    u._userId,
    COALESCE(d.diagnosis_group, 'no lookup row')                            AS diagnosis_group,
    CASE WHEN a._userId IS NOT NULL THEN 1 ELSE 0 END                       AS has_activity_record,
    CASE WHEN o._userId IS NOT NULL THEN 1 ELSE 0 END                       AS has_any_override,
    COALESCE(o.has_physical_activity_override, 0)                           AS has_physical_activity_override,
    COALESCE(o.has_exercise_like_preset, 0)                                 AS has_exercise_like_preset,
    COALESCE(p.has_override_at_activity, 0)                                 AS has_override_at_activity
  FROM (SELECT DISTINCT _userId FROM dev.fda_510k_rwd.loop_recommendations) u
  LEFT JOIN dev.fda_510k_rwd.user_diagnosis_type d
    ON u._userId = d._userId
  LEFT JOIN (SELECT DISTINCT _userId FROM dev.fda_510k_rwd.pva_activity) a
    ON u._userId = a._userId
  LEFT JOIN (SELECT _userId,
                    MAX(CASE WHEN override_type = 'physicalActivity' THEN 1 ELSE 0 END) AS has_physical_activity_override,
                    MAX(CASE WHEN name_class = 'exercise-like name' THEN 1 ELSE 0 END)  AS has_exercise_like_preset
             FROM dev.fda_510k_rwd.pva_override_windows
             GROUP BY _userId) o
    ON u._userId = o._userId
  LEFT JOIN (SELECT _userId,
                    MAX(CASE WHEN override_at_start_time IS NOT NULL THEN 1 ELSE 0 END) AS has_override_at_activity
             FROM dev.fda_510k_rwd.pva_activity_overrides
             GROUP BY _userId) p
    ON u._userId = p._userId
) per_user
GROUP BY GROUPING SETS ((diagnosis_group), ())
ORDER BY diagnosis_group;

-- 8) Activities by the name their record carries, a name used by at least 20 --
-- users shown as written (ACTIVITY_NAME_USER_FLOOR = 20), any other name pooled
WITH named AS (
  SELECT a._userId, a.activity_name, a.duration_seconds, p.override_at_start
  FROM dev.fda_510k_rwd.pva_activity a
  INNER JOIN dev.fda_510k_rwd.pva_activity_overrides p
    ON a._userId = p._userId AND a.activity_start = p.activity_start
),
name_users AS (
  SELECT activity_name, COUNT(DISTINCT _userId) AS name_users
  FROM named
  WHERE activity_name IS NOT NULL
  GROUP BY activity_name
)
SELECT
  CASE WHEN n.activity_name IS NULL THEN 'no name'
       WHEN u.name_users >= 20 THEN n.activity_name
       ELSE 'a name used by fewer than 20 users' END                        AS activity_name,
  COUNT(*)                                                                  AS activities,
  COUNT(DISTINCT n._userId)                                                 AS users,
  ROUND(percentile_approx(n.duration_seconds / 60.0, 0.5), 1)               AS median_duration_minutes,
  SUM(CASE WHEN n.override_at_start <> 'no override' THEN 1 ELSE 0 END)     AS with_override_at_start,
  SUM(CASE WHEN n.override_at_start = 'preset, exercise-like name' THEN 1 ELSE 0 END) AS with_exercise_like_preset_at_start
FROM named n
LEFT JOIN name_users u
  ON n.activity_name = u.activity_name
GROUP BY 1
ORDER BY activities DESC;

-- 9) Timing of Loop overrides around each workout on a Loop day: every Loop ---
-- override (preset, custom, preprandial) starting from 2 hours before the
-- workout (LEAD_WINDOW_MINUTES = 120) to its end, in one of three groups, with
-- when it started relative to the workout and its values
WITH pairs AS (
  SELECT
    a._userId,
    a.activity_start,
    a.duration_seconds,
    o.override_type,
    o.name_class,
    o.insulin_needs_pct,
    o.target_low_mgdl,
    o.target_high_mgdl,
    o.stated_duration_seconds,
    (unix_timestamp(o.override_time) - unix_timestamp(a.activity_start)) / 60.0 AS minutes_from_workout_start,
    CASE WHEN o.override_time <= a.activity_start AND o.override_end > a.activity_start THEN '1 in effect at the start'
         WHEN o.override_time <= a.activity_start THEN '2 started in the 2 hours before, ended before the start'
         ELSE '3 started during the workout' END                            AS timing
  FROM dev.fda_510k_rwd.pva_activity a
  INNER JOIN dev.fda_510k_rwd.pva_override_windows o
    ON a._userId = o._userId
   AND o.override_type IN ('preset', 'custom', 'preprandial')
   AND o.override_time >= TIMESTAMPADD(MINUTE, -120, a.activity_start)
   AND o.override_time < TIMESTAMPADD(SECOND, CAST(a.duration_seconds AS BIGINT), a.activity_start)
  WHERE a.on_a_loop_day
    AND a.duration_seconds > 0
)
SELECT
  timing,
  override_type,
  name_class,
  COUNT(*)                                                                  AS overrides,
  COUNT(DISTINCT _userId, activity_start)                                   AS workouts,
  COUNT(DISTINCT _userId)                                                   AS users,
  ROUND(percentile_approx(minutes_from_workout_start, 0.25), 1)             AS minutes_from_workout_start_p25,
  ROUND(percentile_approx(minutes_from_workout_start, 0.50), 1)             AS minutes_from_workout_start_p50,
  ROUND(percentile_approx(minutes_from_workout_start, 0.75), 1)             AS minutes_from_workout_start_p75,
  -- for an override started during the workout, the share of the workout gone by when it started
  ROUND(percentile_approx(CASE WHEN minutes_from_workout_start > 0
                               THEN minutes_from_workout_start * 60.0 / duration_seconds END, 0.50), 2) AS share_of_workout_elapsed_p50,
  ROUND(percentile_approx(duration_seconds / 60.0, 0.50), 1)                AS workout_minutes_p50,
  ROUND(percentile_approx(insulin_needs_pct, 0.25), 0)                      AS insulin_needs_pct_p25,
  ROUND(percentile_approx(insulin_needs_pct, 0.50), 0)                      AS insulin_needs_pct_p50,
  ROUND(percentile_approx(insulin_needs_pct, 0.75), 0)                      AS insulin_needs_pct_p75,
  ROUND(AVG(CASE WHEN target_low_mgdl IS NOT NULL THEN 1.0 ELSE 0.0 END), 3) AS share_with_own_target,
  percentile_approx(target_low_mgdl, 0.50)                                  AS target_low_mgdl_p50,
  percentile_approx(target_high_mgdl, 0.50)                                 AS target_high_mgdl_p50,
  ROUND(percentile_approx(stated_duration_seconds / 3600.0, 0.50), 2)       AS stated_duration_hours_p50
FROM pairs
GROUP BY timing, override_type, name_class
ORDER BY timing, overrides DESC;


-- --- Clean up the scratch tables ----------------------------------------------
DROP TABLE IF EXISTS dev.fda_510k_rwd.pva_activity_overrides;

DROP TABLE IF EXISTS dev.fda_510k_rwd.pva_override_windows;

DROP TABLE IF EXISTS dev.fda_510k_rwd.pva_activity;

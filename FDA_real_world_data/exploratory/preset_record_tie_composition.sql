-- =============================================================================
-- Preset activation records that tie with different values: what are they, and
-- what does the choice between them change?
-- =============================================================================
-- Context (MC, 2026-12-10, on the results of settings_and_preset_record_ties.sql,
-- filed on Drive 510k/claude/rebuild/data/settings_and_preset_record_ties/): the
-- staging keeps one preset activation record per user and activation time: the
-- most recently created, then the first in an order on the record's own values
-- (data_staging/export_overrides_all.py, NMA decision D28). That order keeps the
-- shortest stated duration, then the lowest scale factors, then the lowest
-- target. The first query counted the activation times at which the latest-
-- created records differ in a value, and showed that most differ in duration.
-- It did not show what the tied records are, so it cannot say whether the
-- shortest duration is the right record to keep. This query describes them.
--
-- The records are read exactly as export_overrides_all.py reads them, from the
-- same table. A tie is an activation time at which more than one record has the
-- latest creation time of that user and time and those records differ in at
-- least one of the values the export sorts on. A value "differs" when two
-- records hold two different values; it is "missing on some" when one record
-- holds a value and another holds none. Durations are in the unit the export
-- reads them in, which it compares with a gap in seconds.
--
-- The effective duration of an activation is its stated duration cut at the
-- user's next activation, as the export cuts it. The cut at the end of the
-- user's data, which the export also makes, is not made here.
--
-- Aggregates only: counts of activation times and users, and summed hours; no
-- user id and no record is listed.
--
-- Run through analysis/export_sql_results_to_csv.py (in DEFAULT_JOBS with skip
-- none; or --sql preset_record_tie_composition.sql --skip none). Outputs
-- result_1 to result_4 + manifest.csv in
-- analysis/outputs/preset_record_tie_composition/; download to Drive
-- 510k/claude/rebuild/data/. Databricks only.
--
-- EXPORT: result_1 the ties by how many records share the latest creation time;
--         result_2 the ties by which values differ and which are missing on
--         some records, one row per combination; result_3 the ties whose
--         durations differ, by the shortest duration and by how much longer
--         the longest is; result_4 one row: the ties in the staged preset
--         table and inside a window of the primary transition cohort, and the
--         ties whose effective duration depends on keeping the shortest or the
--         longest record, with the hours between the two choices.
-- =============================================================================


-- The latest-created records of every activation time, as export_overrides_all.py reads them ----
CREATE OR REPLACE TEMPORARY VIEW preset_tie_latest_records AS
WITH raw_overrides AS (
  SELECT
    _userId,
    TRY_CAST(time_string AS TIMESTAMP) AS override_time,
    overridePreset,
    TRY_CAST(basalRateScaleFactor AS DOUBLE) AS basalRateScaleFactor,
    ROUND((bgTarget:low) * 18.01559, 1) AS bg_target_low,
    ROUND((bgTarget:high) * 18.01559, 1) AS bg_target_high,
    TRY_CAST(carbRatioScaleFactor AS DOUBLE) AS carbRatioScaleFactor,
    TRY_CAST(insulinSensitivityScaleFactor AS DOUBLE) AS insulinSensitivityScaleFactor,
    TRY_CAST(duration AS BIGINT) AS duration,
    created_timestamp
  FROM dev.fda_510k_rwd.loop_user_records
  WHERE overridePreset IS NOT NULL
    AND TRY_CAST(time_string AS TIMESTAMP) IS NOT NULL
),
with_latest AS (
  SELECT
    *,
    created_timestamp <=> MAX(created_timestamp) OVER (PARTITION BY _userId, override_time) AS has_latest_creation_time
  FROM raw_overrides
)
SELECT
  *,
  COALESCE(basalRateScaleFactor, carbRatioScaleFactor, insulinSensitivityScaleFactor) IS NOT NULL AS has_scale_factors,
  COALESCE(bg_target_low, bg_target_high) IS NOT NULL AS has_target_range
FROM with_latest
WHERE has_latest_creation_time
;

-- Every activation time of a user with the seconds to the user's next one, the cut the export makes ----
CREATE OR REPLACE TEMPORARY VIEW preset_tie_seconds_to_next_activation AS
SELECT
  _userId,
  override_time,
  UNIX_TIMESTAMP(LEAD(override_time) OVER (PARTITION BY _userId ORDER BY override_time))
    - UNIX_TIMESTAMP(override_time) AS seconds_to_next_activation
FROM (SELECT DISTINCT _userId, override_time FROM preset_tie_latest_records)
;

-- One row per tie: what its records hold, and the effective duration under each choice ----
CREATE OR REPLACE TEMPORARY VIEW preset_tie_times AS
WITH per_time AS (
  SELECT
    _userId,
    override_time,
    COUNT(*) AS n_latest_records,
    COUNT(DISTINCT STRUCT(
      overridePreset, duration, basalRateScaleFactor, carbRatioScaleFactor,
      insulinSensitivityScaleFactor, bg_target_low, bg_target_high)) AS n_value_sets,
    COUNT(DISTINCT duration) AS n_durations,
    COUNT_IF(duration IS NULL) AS n_records_without_duration,
    MIN(duration) AS shortest_duration,
    MAX(duration) AS longest_duration,
    COUNT(DISTINCT CASE WHEN has_scale_factors THEN STRUCT(
      basalRateScaleFactor, carbRatioScaleFactor, insulinSensitivityScaleFactor) END) AS n_scale_factor_sets,
    COUNT_IF(NOT has_scale_factors) AS n_records_without_scale_factors,
    COUNT(DISTINCT CASE WHEN has_target_range THEN STRUCT(bg_target_low, bg_target_high) END) AS n_target_ranges,
    COUNT_IF(NOT has_target_range) AS n_records_without_target_range
  FROM preset_tie_latest_records
  GROUP BY _userId, override_time
)
SELECT
  t._userId,
  t.override_time,
  t.n_latest_records,
  t.n_durations > 1 AS durations_differ,
  t.n_durations >= 1 AND t.n_records_without_duration > 0 AS duration_missing_on_some,
  t.n_scale_factor_sets > 1 AS scale_factors_differ,
  t.n_scale_factor_sets >= 1 AND t.n_records_without_scale_factors > 0 AS scale_factors_missing_on_some,
  t.n_target_ranges > 1 AS target_ranges_differ,
  t.n_target_ranges >= 1 AND t.n_records_without_target_range > 0 AS target_range_missing_on_some,
  t.shortest_duration,
  t.longest_duration,
  n.seconds_to_next_activation,
  -- LEAST passes over a NULL, as in the export: with no next activation the stated duration stands
  LEAST(t.shortest_duration, n.seconds_to_next_activation) AS effective_duration_if_shortest_kept,
  LEAST(t.longest_duration, n.seconds_to_next_activation) AS effective_duration_if_longest_kept,
  EXISTS (
    SELECT 1 FROM dev.fda_510k_rwd.overrides_all o
    WHERE o._userId = t._userId AND o.override_time = t.override_time
  ) AS in_staged_preset_table,
  EXISTS (
    SELECT 1 FROM dev.fda_510k_rwd.transition_cohort c
    WHERE c._userId = t._userId
      AND c.in_transition_cohort
      AND CAST(t.override_time AS DATE) BETWEEN c.tb_to_ab_seg1_start AND c.tb_to_ab_seg2_end
  ) AS in_primary_transition_window
FROM per_time t
JOIN preset_tie_seconds_to_next_activation n
  ON n._userId = t._userId AND n.override_time = t.override_time
WHERE t.n_value_sets > 1
;

-- 1) The ties by how many records share the latest creation time ---------------
SELECT
  CASE
    WHEN n_latest_records = 2 THEN '2'
    WHEN n_latest_records <= 5 THEN '3 to 5'
    WHEN n_latest_records <= 10 THEN '6 to 10'
    ELSE 'more than 10'
  END AS records_in_the_tie,
  COUNT(*) AS n_times,
  COUNT(DISTINCT _userId) AS n_users
FROM preset_tie_times
GROUP BY 1
ORDER BY MIN(n_latest_records)
;

-- 2) The ties by which values differ and which are missing on some records -----
SELECT
  durations_differ,
  duration_missing_on_some,
  scale_factors_differ,
  scale_factors_missing_on_some,
  target_ranges_differ,
  target_range_missing_on_some,
  COUNT(*) AS n_times,
  COUNT(DISTINCT _userId) AS n_users
FROM preset_tie_times
GROUP BY 1, 2, 3, 4, 5, 6
ORDER BY n_times DESC, 1, 2, 3, 4, 5, 6
;

-- 3) The ties whose durations differ: the shortest, and how much longer the longest is ----
SELECT
  CASE
    WHEN shortest_duration < 60 THEN '1: under 1 minute'
    WHEN shortest_duration < 300 THEN '2: 1 to 5 minutes'
    WHEN shortest_duration < 3600 THEN '3: 5 to 60 minutes'
    ELSE '4: 60 minutes or more'
  END AS shortest_duration,
  CASE
    WHEN longest_duration - shortest_duration < 60 THEN '1: under 1 minute'
    WHEN longest_duration - shortest_duration < 300 THEN '2: 1 to 5 minutes'
    WHEN longest_duration - shortest_duration < 3600 THEN '3: 5 to 60 minutes'
    ELSE '4: 60 minutes or more'
  END AS longest_minus_shortest,
  COUNT(*) AS n_times,
  COUNT(DISTINCT _userId) AS n_users,
  COUNT_IF(effective_duration_if_shortest_kept <> effective_duration_if_longest_kept) AS n_times_effective_duration_depends_on_the_choice
FROM preset_tie_times
WHERE durations_differ
GROUP BY 1, 2
ORDER BY 1, 2
;

-- 4) Where the ties fall, and what keeping the shortest or the longest record changes ----
SELECT
  COUNT(*) AS n_times_tied_with_different_values,
  COUNT(DISTINCT _userId) AS n_users,
  COUNT_IF(in_staged_preset_table) AS n_times_in_staged_preset_table,
  COUNT_IF(in_primary_transition_window) AS n_times_in_primary_transition_window,
  COUNT(DISTINCT CASE WHEN in_primary_transition_window THEN _userId END) AS n_users_in_primary_transition_window,
  COUNT_IF(durations_differ) AS n_times_durations_differ,
  COUNT_IF(durations_differ AND effective_duration_if_shortest_kept <> effective_duration_if_longest_kept)
    AS n_times_effective_duration_depends_on_the_choice,
  COUNT_IF(durations_differ AND in_primary_transition_window
           AND effective_duration_if_shortest_kept <> effective_duration_if_longest_kept)
    AS n_times_effective_duration_depends_in_primary_transition_window,
  ROUND(SUM(CASE WHEN durations_differ
                 THEN effective_duration_if_longest_kept - effective_duration_if_shortest_kept END) / 3600.0, 1)
    AS hours_between_the_two_choices,
  ROUND(SUM(CASE WHEN durations_differ AND in_primary_transition_window
                 THEN effective_duration_if_longest_kept - effective_duration_if_shortest_kept END) / 3600.0, 1)
    AS hours_between_the_two_choices_in_primary_transition_window,
  COUNT_IF(scale_factors_differ) AS n_times_scale_factors_differ,
  COUNT_IF(scale_factors_differ AND in_primary_transition_window) AS n_times_scale_factors_differ_in_primary_transition_window,
  COUNT_IF(target_ranges_differ) AS n_times_target_ranges_differ,
  COUNT_IF(target_ranges_differ AND in_primary_transition_window) AS n_times_target_ranges_differ_in_primary_transition_window
FROM preset_tie_times
;

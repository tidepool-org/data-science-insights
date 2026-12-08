-- =============================================================================
-- Pump settings and preset activation records that tie: how many are there?
-- =============================================================================
-- Context (MC, 2026-12-08, compiled report draft 16 and draft 18): the staging
-- keeps one pump settings record per user and time, and one preset activation
-- record per user and activation time: the most recently created. Two records
-- can share the time and the creation time and still hold different values;
-- the staging then sorts them by those values and keeps the first
-- (data_staging/export_correction_range_history.py and
-- data_staging/export_overrides_all.py, NMA decision D28). The Test Methods
-- passage that described that sort was removed, and MC asked how many such
-- ties there are before deciding what the rule or the text should be.
--
-- The records are read exactly as those two exports read them, from the same
-- table. A time is "tied with different values" when more than one record has
-- the latest creation time of that user and time, and those records differ in
-- at least one of the values the export sorts on. Aggregates only: counts of
-- records, times, and users; no user id and no record is listed.
--
-- Run through analysis/export_sql_results_to_csv.py (in DEFAULT_JOBS with skip
-- none; or --sql settings_and_preset_record_ties.sql --skip none). Outputs
-- result_1 to result_4 + manifest.csv in
-- analysis/outputs/settings_and_preset_record_ties/; download to Drive
-- 510k/claude/rebuild/data/. Databricks only.
--
-- EXPORT: result_1 the scale, one row per record type: times, times with more
--         than one record, times tied on the creation time, times tied with
--         different values, and the users they touch; result_2 the tied preset
--         activations by which value differs; result_3 the tied pump settings
--         by which value differs; result_4 the times tied with different
--         values by record type and year.
-- =============================================================================


-- Preset activations, as export_overrides_all.py reads them, one row per user and time ----
CREATE OR REPLACE TEMPORARY VIEW record_ties_preset_activation_times AS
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
  _userId,
  override_time AS record_time,
  COUNT(*) AS n_records,
  COUNT_IF(has_latest_creation_time) AS n_latest_records,
  COUNT(DISTINCT CASE WHEN has_latest_creation_time THEN STRUCT(
    overridePreset, duration, basalRateScaleFactor, carbRatioScaleFactor,
    insulinSensitivityScaleFactor, bg_target_low, bg_target_high) END) AS n_latest_value_sets,
  COUNT(DISTINCT CASE WHEN has_latest_creation_time THEN STRUCT(overridePreset) END) AS n_preset_names,
  COUNT(DISTINCT CASE WHEN has_latest_creation_time THEN STRUCT(duration) END) AS n_durations,
  COUNT(DISTINCT CASE WHEN has_latest_creation_time THEN STRUCT(
    basalRateScaleFactor, carbRatioScaleFactor, insulinSensitivityScaleFactor) END) AS n_scale_factor_sets,
  COUNT(DISTINCT CASE WHEN has_latest_creation_time THEN STRUCT(bg_target_low, bg_target_high) END) AS n_target_ranges
FROM with_latest
GROUP BY _userId, override_time
;

-- Pump settings, as export_correction_range_history.py reads them, one row per user and time ----
CREATE OR REPLACE TEMPORARY VIEW record_ties_pump_settings_times AS
WITH raw_settings AS (
  SELECT
    _userId,
    TRY_CAST(time_string AS TIMESTAMP) AS settings_time,
    CAST(activeSchedule AS STRING) AS activeSchedule,
    CAST(bgTargets AS STRING) AS bgTargets,
    CAST(bgTarget AS STRING) AS bgTarget,
    created_timestamp
  FROM dev.fda_510k_rwd.loop_user_records
  WHERE type = 'pumpSettings'
    AND TRY_CAST(time_string AS TIMESTAMP) IS NOT NULL
),
with_latest AS (
  SELECT
    *,
    created_timestamp <=> MAX(created_timestamp) OVER (PARTITION BY _userId, settings_time) AS has_latest_creation_time
  FROM raw_settings
)
SELECT
  _userId,
  settings_time AS record_time,
  COUNT(*) AS n_records,
  COUNT_IF(has_latest_creation_time) AS n_latest_records,
  COUNT(DISTINCT CASE WHEN has_latest_creation_time THEN STRUCT(activeSchedule, bgTargets, bgTarget) END) AS n_latest_value_sets,
  COUNT(DISTINCT CASE WHEN has_latest_creation_time THEN STRUCT(activeSchedule) END) AS n_active_schedules,
  COUNT(DISTINCT CASE WHEN has_latest_creation_time THEN STRUCT(bgTargets) END) AS n_target_schedules,
  COUNT(DISTINCT CASE WHEN has_latest_creation_time THEN STRUCT(bgTarget) END) AS n_single_targets
FROM with_latest
GROUP BY _userId, settings_time
;

-- 1) The scale, one row per record type ---------------------------------------
SELECT
  record_type,
  SUM(n_records) AS n_records,
  COUNT(*) AS n_times,
  COUNT_IF(n_records > 1) AS n_times_with_more_than_one_record,
  COUNT_IF(n_latest_records > 1) AS n_times_tied_on_creation_time,
  COUNT_IF(n_latest_value_sets > 1) AS n_times_tied_with_different_values,
  COUNT(DISTINCT _userId) AS n_users,
  COUNT(DISTINCT CASE WHEN n_latest_records > 1 THEN _userId END) AS n_users_tied_on_creation_time,
  COUNT(DISTINCT CASE WHEN n_latest_value_sets > 1 THEN _userId END) AS n_users_tied_with_different_values
FROM (
  SELECT 'preset activations' AS record_type, _userId, n_records, n_latest_records, n_latest_value_sets
  FROM record_ties_preset_activation_times
  UNION ALL
  SELECT 'pump settings' AS record_type, _userId, n_records, n_latest_records, n_latest_value_sets
  FROM record_ties_pump_settings_times
)
GROUP BY record_type
ORDER BY record_type
;

-- 2) Preset activations tied with different values, by which value differs ----
SELECT
  COUNT(*) AS n_times_tied_with_different_values,
  COUNT_IF(n_preset_names > 1) AS n_differ_in_preset_name,
  COUNT_IF(n_durations > 1) AS n_differ_in_duration,
  COUNT_IF(n_scale_factor_sets > 1) AS n_differ_in_scale_factors,
  COUNT_IF(n_target_ranges > 1) AS n_differ_in_target_range,
  MAX(n_latest_records) AS most_records_in_one_tie
FROM record_ties_preset_activation_times
WHERE n_latest_value_sets > 1
;

-- 3) Pump settings tied with different values, by which value differs ---------
SELECT
  COUNT(*) AS n_times_tied_with_different_values,
  COUNT_IF(n_active_schedules > 1) AS n_differ_in_active_schedule,
  COUNT_IF(n_target_schedules > 1) AS n_differ_in_target_schedule,
  COUNT_IF(n_single_targets > 1) AS n_differ_in_single_target,
  MAX(n_latest_records) AS most_records_in_one_tie
FROM record_ties_pump_settings_times
WHERE n_latest_value_sets > 1
;

-- 4) Times tied with different values, by record type and year ----------------
SELECT
  record_type,
  YEAR(record_time) AS record_year,
  COUNT(*) AS n_times_tied_with_different_values,
  COUNT(DISTINCT _userId) AS n_users
FROM (
  SELECT 'preset activations' AS record_type, _userId, record_time
  FROM record_ties_preset_activation_times WHERE n_latest_value_sets > 1
  UNION ALL
  SELECT 'pump settings' AS record_type, _userId, record_time
  FROM record_ties_pump_settings_times WHERE n_latest_value_sets > 1
)
GROUP BY record_type, YEAR(record_time)
ORDER BY record_type, record_year
;

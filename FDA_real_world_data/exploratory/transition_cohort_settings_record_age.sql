-- =============================================================================
-- Transition cohort: how old the pump-settings record is at the window start
-- =============================================================================
-- Context (MC, 2026-12-10): the aim is to run as many transition users as
-- possible on the replay, which needs each user's settings. A pump-settings
-- record counts as "in effect" for a window however long before the window it
-- was written (a user's latest record has no end), so the count of users with
-- a record in effect includes records that are years old. MC asked how many
-- users remain when a record may be at most one year old. This file counts the
-- cohort users by the age of their record at the window start, at several
-- cutoffs, so that one run answers the question for any of them.
--
-- The cohort is re-selected from the staged cohort table under two rules, as
-- in transition_cohort_without_version_gate.sql: a) every criterion as staged,
-- and b) the same criteria without the Loop version gate. Each user keeps the
-- best window that passes (lowest segment rank, tie to the earliest start).
--
-- A record's day is the UTC date of its time, as export_pump_settings_in_effect.py
-- takes it. Its age is the number of days from that day to the first day of
-- the window, and a record written on the first day is 0 days old. A user's
-- record at the window start is the latest one written on or before that day.
--
-- Four readings of the records are counted side by side:
--   a: any format                  every pump-settings record
--   b: schedules the replay can read
--                                  a record that holds all four schedule
--                                  columns the LoopEval export reads
--                                  (basalSchedules, insulinSensitivities,
--                                  carbRatios, bgTargets)
--   c: the four schedules carried forward
--                                  each of the four columns taken from the
--                                  latest record that holds it, the staging's
--                                  reading of partial settings records
--                                  (export_correction_range_history.py). The
--                                  age is that of the oldest of the four.
--   d: either form carried forward as c, with the singular columns
--                                  (insulinSensitivity, carbRatio, bgTarget)
--                                  accepted where the plural one is absent
--
-- Second version (MC, 2026-12-10: "The records without all 4 schedule columns,
-- is it possible that they are only recording the values that changed?").
-- Readings c and d and result 2 were added. By the code, Loop stores and its
-- Tidepool plugin uploads a whole settings snapshot each time, with the
-- schedules under the plural columns and the schedule name Default, and the
-- Tidepool Uploader writes the singular columns for every pump but Tandem.
-- Result 2 shows which of the two wrote the cohort users' records and what
-- each kind of record holds.
--
-- Result 0 is the check: rule a must reproduce the staged cohort, and a user
-- has a record written on or before the window's last day exactly when the
-- staged column settings_records_in_effect is above 0. All three difference
-- counts must be 0.
--
-- Every count is split by diagnosis group, with one row for all groups
-- together. Aggregates only: counts of users, and no user id is listed.
--
-- Run through analysis/export_sql_results_to_csv.py (in DEFAULT_JOBS with skip
-- none, or --sql transition_cohort_settings_record_age.sql --skip none).
-- Outputs result_0 to result_2 + manifest.csv in
-- analysis/outputs/transition_cohort_settings_record_age/. Download to Drive
-- 510k/claude/rebuild/data/. Databricks only.
--
-- EXPORT: result_0 the check against the staged cohort and the staged count of
--         records in effect (three difference counts that must be 0), result_1
--         the cohort users by rule, diagnosis group, and kind of record: users
--         whose record at the window start is at most 30, 90, 180, 365, and
--         730 days old, users with a record of any age, users whose first
--         record falls inside the window, and users with no record, result_2
--         the pump-settings records of the cohort users by what wrote them
--         (origin name, the letters that open the device id, whether the
--         active schedule is named Default) and what they hold (how many of
--         the four plural columns, whether a singular column).
-- =============================================================================


-- One row per cohort user under each rule, with the window the rule chose ------------
CREATE OR REPLACE TEMPORARY VIEW tsa_cohort_users AS
WITH criteria AS (
  SELECT
    _userId,
    tb_to_ab_seg1_start,
    tb_to_ab_seg2_end,
    segment_rank,
    diagnosis_group,
    passes_loop_version_gate,
    passes_age_gate,
    has_endpoints_seg1 AND has_endpoints_seg2
      AND passes_cgm_coverage_seg1 AND passes_cgm_coverage_seg2          AS passes_glucose_criteria,
    no_guardrail_violation_in_effect,
    settings_records_in_effect,
    in_transition_cohort                                                 AS staged_in_transition_cohort
  FROM dev.fda_510k_rwd.transition_cohort
),
rules AS (
  SELECT
    *,
    passes_loop_version_gate AND passes_age_gate AND passes_glucose_criteria
      AND no_guardrail_violation_in_effect                               AS passes_with_version_gate,
    passes_age_gate AND passes_glucose_criteria
      AND no_guardrail_violation_in_effect                               AS passes_without_version_gate
  FROM criteria
),
chosen AS (
  SELECT
    *,
    passes_with_version_gate AND ROW_NUMBER() OVER (
      PARTITION BY _userId, passes_with_version_gate
      ORDER BY segment_rank, tb_to_ab_seg1_start
    ) = 1                                                                AS in_cohort_with_version_gate,
    passes_without_version_gate AND ROW_NUMBER() OVER (
      PARTITION BY _userId, passes_without_version_gate
      ORDER BY segment_rank, tb_to_ab_seg1_start
    ) = 1                                                                AS in_cohort_without_version_gate
  FROM rules
)
SELECT
  'a: with the version gate'                                             AS rule,
  _userId,
  diagnosis_group,
  tb_to_ab_seg1_start                                                    AS window_start,
  tb_to_ab_seg2_end                                                      AS window_end,
  settings_records_in_effect,
  staged_in_transition_cohort
FROM chosen
WHERE in_cohort_with_version_gate
UNION ALL
SELECT
  'b: without the version gate'                                          AS rule,
  _userId,
  diagnosis_group,
  tb_to_ab_seg1_start                                                    AS window_start,
  tb_to_ab_seg2_end                                                      AS window_end,
  settings_records_in_effect,
  staged_in_transition_cohort
FROM chosen
WHERE in_cohort_without_version_gate;


-- Every pump-settings record of a cohort user: its day and whether it holds the
-- four schedule columns the replay reads ---------------------------------------------
CREATE OR REPLACE TEMPORARY VIEW tsa_settings_records AS
SELECT
  ps._userId,
  CAST(TRY_CAST(ps.time_string AS TIMESTAMP) AS DATE)                    AS record_day,
  CASE WHEN ps.basalSchedules IS NOT NULL AND ps.insulinSensitivities IS NOT NULL
        AND ps.carbRatios IS NOT NULL AND ps.bgTargets IS NOT NULL
       THEN 1 ELSE 0 END                                                 AS holds_the_four_schedules,
  CASE WHEN ps.basalSchedules IS NOT NULL THEN 1 ELSE 0 END              AS holds_basal,
  CASE WHEN ps.insulinSensitivities IS NOT NULL THEN 1 ELSE 0 END        AS holds_sensitivity,
  CASE WHEN ps.carbRatios IS NOT NULL THEN 1 ELSE 0 END                  AS holds_carb_ratio,
  CASE WHEN ps.bgTargets IS NOT NULL THEN 1 ELSE 0 END                   AS holds_target,
  CASE WHEN ps.insulinSensitivity IS NOT NULL THEN 1 ELSE 0 END          AS holds_sensitivity_singular,
  CASE WHEN ps.carbRatio IS NOT NULL THEN 1 ELSE 0 END                   AS holds_carb_ratio_singular,
  CASE WHEN ps.bgTarget IS NOT NULL THEN 1 ELSE 0 END                    AS holds_target_singular,
  -- What wrote the record. Loop's plugin puts its own name in the origin and
  -- names the schedule Default. Only the letters that open a device id are
  -- kept (a maker and model code such as the Uploader writes before a dash),
  -- never the rest of it, and letters that could be part of a hexadecimal
  -- identifier are not shown. Result 2 shows the letters only when at least 5
  -- users share them, since a device id could open with a name.
  CASE WHEN get_json_object(ps.origin, '$.name') = 'com.loopkit.Loop' THEN 'a: com.loopkit.Loop'
       WHEN get_json_object(ps.origin, '$.name') IS NOT NULL THEN 'b: another origin name'
       ELSE 'c: no origin name' END                                      AS origin_name_class,
  CASE WHEN regexp_extract(COALESCE(ps.deviceId, ''), '^([A-Za-z]{3,})[-_]', 1) = '' THEN '(none)'
       WHEN regexp_extract(COALESCE(ps.deviceId, ''), '^([A-Za-z]{3,})[-_]', 1) RLIKE '^[A-Fa-f]+$' THEN '(hexadecimal)'
       ELSE regexp_extract(COALESCE(ps.deviceId, ''), '^([A-Za-z]{3,})[-_]', 1) END    AS device_id_letters,
  CASE WHEN ps.activeSchedule = 'Default' THEN 1 ELSE 0 END              AS active_schedule_is_default
FROM dev.fda_510k_rwd.loop_user_records ps
INNER JOIN (SELECT DISTINCT _userId FROM tsa_cohort_users) u
  ON ps._userId = u._userId
WHERE ps.type = 'pumpSettings'
  AND TRY_CAST(ps.time_string AS TIMESTAMP) IS NOT NULL;


-- One row per cohort user and rule: the day of the record at the window start and
-- whether a record falls inside the window, for each kind of record ------------------
CREATE OR REPLACE TEMPORARY VIEW tsa_user_record_days AS
SELECT
  c.rule,
  c._userId,
  c.diagnosis_group,
  c.window_start,
  c.settings_records_in_effect,
  c.staged_in_transition_cohort,
  MAX(CASE WHEN r.record_day <= c.window_start THEN r.record_day END)    AS day_at_start_any_format,
  MAX(CASE WHEN r.record_day <= c.window_start AND r.holds_the_four_schedules = 1
           THEN r.record_day END)                                        AS day_at_start_four_schedules,
  MAX(CASE WHEN r.record_day > c.window_start AND r.record_day <= c.window_end
           THEN 1 ELSE 0 END)                                            AS inside_window_any_format,
  MAX(CASE WHEN r.record_day > c.window_start AND r.record_day <= c.window_end
            AND r.holds_the_four_schedules = 1
           THEN 1 ELSE 0 END)                                            AS inside_window_four_schedules,
  -- The latest day each schedule is held on, at the window start and by the
  -- window end, in the plural column and in either form.
  MAX(CASE WHEN r.record_day <= c.window_start AND r.holds_basal = 1 THEN r.record_day END)        AS basal_day_at_start,
  MAX(CASE WHEN r.record_day <= c.window_start AND r.holds_sensitivity = 1 THEN r.record_day END)  AS sensitivity_day_at_start,
  MAX(CASE WHEN r.record_day <= c.window_start AND r.holds_carb_ratio = 1 THEN r.record_day END)   AS carb_ratio_day_at_start,
  MAX(CASE WHEN r.record_day <= c.window_start AND r.holds_target = 1 THEN r.record_day END)       AS target_day_at_start,
  MAX(CASE WHEN r.record_day <= c.window_start
            AND (r.holds_sensitivity = 1 OR r.holds_sensitivity_singular = 1) THEN r.record_day END) AS sensitivity_either_day_at_start,
  MAX(CASE WHEN r.record_day <= c.window_start
            AND (r.holds_carb_ratio = 1 OR r.holds_carb_ratio_singular = 1) THEN r.record_day END)   AS carb_ratio_either_day_at_start,
  MAX(CASE WHEN r.record_day <= c.window_start
            AND (r.holds_target = 1 OR r.holds_target_singular = 1) THEN r.record_day END)           AS target_either_day_at_start,
  MAX(CASE WHEN r.record_day <= c.window_end AND r.holds_basal = 1 THEN 1 ELSE 0 END)              AS basal_by_end,
  MAX(CASE WHEN r.record_day <= c.window_end AND r.holds_sensitivity = 1 THEN 1 ELSE 0 END)        AS sensitivity_by_end,
  MAX(CASE WHEN r.record_day <= c.window_end AND r.holds_carb_ratio = 1 THEN 1 ELSE 0 END)         AS carb_ratio_by_end,
  MAX(CASE WHEN r.record_day <= c.window_end AND r.holds_target = 1 THEN 1 ELSE 0 END)             AS target_by_end,
  MAX(CASE WHEN r.record_day <= c.window_end
            AND (r.holds_sensitivity = 1 OR r.holds_sensitivity_singular = 1) THEN 1 ELSE 0 END)   AS sensitivity_either_by_end,
  MAX(CASE WHEN r.record_day <= c.window_end
            AND (r.holds_carb_ratio = 1 OR r.holds_carb_ratio_singular = 1) THEN 1 ELSE 0 END)     AS carb_ratio_either_by_end,
  MAX(CASE WHEN r.record_day <= c.window_end
            AND (r.holds_target = 1 OR r.holds_target_singular = 1) THEN 1 ELSE 0 END)             AS target_either_by_end
FROM tsa_cohort_users c
LEFT JOIN tsa_settings_records r
  ON r._userId = c._userId
GROUP BY c.rule, c._userId, c.diagnosis_group, c.window_start,
         c.settings_records_in_effect, c.staged_in_transition_cohort;


-- The same users with the day of the oldest of the four schedules once each is
-- carried forward from the latest record that holds it (no value unless all four
-- are held at the window start) ------------------------------------------------------
CREATE OR REPLACE TEMPORARY VIEW tsa_user_carried_days AS
SELECT
  *,
  CASE WHEN basal_day_at_start IS NOT NULL AND sensitivity_day_at_start IS NOT NULL
        AND carb_ratio_day_at_start IS NOT NULL AND target_day_at_start IS NOT NULL
       THEN LEAST(basal_day_at_start, sensitivity_day_at_start,
                  carb_ratio_day_at_start, target_day_at_start) END       AS oldest_day_carried,
  CASE WHEN basal_day_at_start IS NOT NULL AND sensitivity_either_day_at_start IS NOT NULL
        AND carb_ratio_either_day_at_start IS NOT NULL AND target_either_day_at_start IS NOT NULL
       THEN LEAST(basal_day_at_start, sensitivity_either_day_at_start,
                  carb_ratio_either_day_at_start, target_either_day_at_start) END AS oldest_day_carried_either,
  basal_by_end * sensitivity_by_end * carb_ratio_by_end * target_by_end  AS all_four_by_end,
  basal_by_end * sensitivity_either_by_end * carb_ratio_either_by_end
    * target_either_by_end                                               AS all_four_either_by_end
FROM tsa_user_record_days;


-- The same users with one row per reading of the records: the age of the record at
-- the window start in days (no value with no such record) ----------------------------
CREATE OR REPLACE TEMPORARY VIEW tsa_user_record_age AS
SELECT
  rule,
  _userId,
  diagnosis_group,
  'a: any format'                                                        AS kind_of_record,
  DATEDIFF(window_start, day_at_start_any_format)                        AS age_days_at_window_start,
  inside_window_any_format                                               AS has_record_inside_window
FROM tsa_user_record_days
UNION ALL
SELECT
  rule,
  _userId,
  diagnosis_group,
  'b: schedules the replay can read'                                     AS kind_of_record,
  DATEDIFF(window_start, day_at_start_four_schedules)                    AS age_days_at_window_start,
  inside_window_four_schedules                                           AS has_record_inside_window
FROM tsa_user_record_days
UNION ALL
SELECT
  rule,
  _userId,
  diagnosis_group,
  'c: the four schedules carried forward'                                AS kind_of_record,
  DATEDIFF(window_start, oldest_day_carried)                             AS age_days_at_window_start,
  CASE WHEN oldest_day_carried IS NULL THEN all_four_by_end ELSE 0 END   AS has_record_inside_window
FROM tsa_user_carried_days
UNION ALL
SELECT
  rule,
  _userId,
  diagnosis_group,
  'd: either form carried forward'                                       AS kind_of_record,
  DATEDIFF(window_start, oldest_day_carried_either)                      AS age_days_at_window_start,
  CASE WHEN oldest_day_carried_either IS NULL THEN all_four_either_by_end ELSE 0 END AS has_record_inside_window
FROM tsa_user_carried_days;


-- 0) Check: the staged cohort and the staged count of records in effect are reproduced
SELECT
  SUM(CASE WHEN rule = 'a: with the version gate' THEN 1 ELSE 0 END)     AS users_under_rule_a,
  SUM(CASE WHEN rule = 'b: without the version gate' THEN 1 ELSE 0 END)  AS users_under_rule_b,
  SUM(CASE WHEN rule = 'a: with the version gate'
            AND NOT COALESCE(staged_in_transition_cohort, FALSE) THEN 1 ELSE 0 END)
                                                                         AS rule_a_users_not_in_the_staged_cohort,
  SUM(CASE WHEN (day_at_start_any_format IS NOT NULL OR inside_window_any_format = 1)
            AND settings_records_in_effect = 0 THEN 1 ELSE 0 END)        AS users_with_a_record_here_and_none_staged,
  SUM(CASE WHEN day_at_start_any_format IS NULL AND inside_window_any_format = 0
            AND settings_records_in_effect > 0 THEN 1 ELSE 0 END)        AS users_with_a_record_staged_and_none_here
FROM tsa_user_record_days;


-- 1) Cohort users by the age of the pump-settings record at the window start ---------
-- The age columns are cumulative: a user with a 20-day-old record is counted in every
-- one of them. The last three columns do not overlap and sum to users_in_cohort.
SELECT
  rule,
  COALESCE(diagnosis_group, 'all groups')                                AS diagnosis_group,
  kind_of_record,
  COUNT(*)                                                               AS users_in_cohort,
  SUM(CASE WHEN age_days_at_window_start <= 30 THEN 1 ELSE 0 END)        AS users_with_record_at_most_30_days_old,
  SUM(CASE WHEN age_days_at_window_start <= 90 THEN 1 ELSE 0 END)        AS users_with_record_at_most_90_days_old,
  SUM(CASE WHEN age_days_at_window_start <= 180 THEN 1 ELSE 0 END)       AS users_with_record_at_most_180_days_old,
  SUM(CASE WHEN age_days_at_window_start <= 365 THEN 1 ELSE 0 END)       AS users_with_record_at_most_365_days_old,
  SUM(CASE WHEN age_days_at_window_start <= 730 THEN 1 ELSE 0 END)       AS users_with_record_at_most_730_days_old,
  SUM(CASE WHEN age_days_at_window_start IS NOT NULL THEN 1 ELSE 0 END)  AS users_with_record_of_any_age_at_window_start,
  SUM(CASE WHEN age_days_at_window_start IS NULL
            AND has_record_inside_window = 1 THEN 1 ELSE 0 END)          AS users_whose_first_record_is_inside_the_window,
  SUM(CASE WHEN age_days_at_window_start IS NULL
            AND has_record_inside_window = 0 THEN 1 ELSE 0 END)          AS users_with_no_record_by_the_window_end
FROM tsa_user_record_age
GROUP BY GROUPING SETS ((rule, diagnosis_group, kind_of_record), (rule, kind_of_record))
ORDER BY rule, kind_of_record, diagnosis_group;


-- 2) The pump-settings records of the cohort users by what wrote them and what they hold
-- Records written on or before the last day of the window chosen without the version
-- gate (every user of the staged cohort is among those users).
SELECT
  r.origin_name_class,
  CASE WHEN shared.device_id_letters IS NOT NULL THEN r.device_id_letters
       ELSE '(letters shared by fewer than 5 users)' END                 AS device_id_letters,
  r.active_schedule_is_default,
  r.holds_basal + r.holds_sensitivity + r.holds_carb_ratio + r.holds_target AS plural_schedules_held,
  CASE WHEN r.holds_sensitivity_singular + r.holds_carb_ratio_singular
            + r.holds_target_singular > 0 THEN 1 ELSE 0 END              AS holds_a_singular_schedule,
  COUNT(*)                                                               AS records,
  COUNT(DISTINCT r._userId)                                              AS users,
  MIN(YEAR(r.record_day))                                                AS first_year,
  MAX(YEAR(r.record_day))                                                AS last_year
FROM tsa_settings_records r
INNER JOIN tsa_cohort_users c
  ON c._userId = r._userId
 AND c.rule = 'b: without the version gate'
 AND r.record_day <= c.window_end
LEFT JOIN (
  SELECT device_id_letters
  FROM tsa_settings_records
  GROUP BY device_id_letters
  HAVING COUNT(DISTINCT _userId) >= 5
) shared
  ON shared.device_id_letters = r.device_id_letters
GROUP BY 1, 2, 3, 4, 5
ORDER BY 1, 2, 3, 4, 5;

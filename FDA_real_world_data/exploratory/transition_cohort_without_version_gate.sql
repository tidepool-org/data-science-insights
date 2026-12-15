-- =============================================================================
-- Transition cohort: what the numbers look like without the Loop version gate
-- =============================================================================
-- Context (MC, 2026-12-10): "write a query to see what the numbers look like
-- if we didn't consider version". Today a transition window must have run a
-- Loop build below 3.4.0 (cohort_constants.MAX_LOOP_VERSION_INT), and a window
-- with no version on record must end before 2024-07-13
-- (cohort_constants.MAX_SEG2_END_DATE). The gate is applied in one place, the
-- column passes_loop_version_gate of the cohort table; the window search
-- carries the version and does not filter on it. So the cohort without the
-- gate can be re-selected from the cohort table as staged, with no staging
-- run: every other criterion is kept as it is (age, both periods' glucose
-- endpoints and 70% coverage, no pump-settings guardrail violation in effect),
-- and each user keeps the best window that passes, the lowest segment rank
-- with a tie to the earliest start, as export_transition_cohort.py chooses it.
--
-- Removing a criterion can only add passing windows, so no user is lost. A
-- user in the cohort today can move to a better-ranked window that only the
-- version gate had excluded, and result 1 counts those users.
--
-- Result 0 is the check that this file reproduces the staged cohort before it
-- changes the rule: both of its difference counts must be 0.
--
-- First run (2026-12-10 16:22Z): result 3 listed fewer added users than
-- result 1 counts. Its filter read NOT passes_loop_version_gate, which leaves
-- out a window whose gate column holds no value. The filter now counts such a
-- window as excluded by the gate, result 0 counts the windows with no value,
-- and result 4 tabulates the gate column against the version on record and the
-- window's end date, so the windows result 3 missed can be seen for what they are.
--
-- Every count is split by diagnosis group, with one row for all groups
-- together. The primary analysis reads the groups type1 and type1 with LADA
-- label. Aggregates only: counts of windows and users, and no user id is
-- listed. The cohort table read is the one currently staged (the 0.80 box).
--
-- Run through analysis/export_sql_results_to_csv.py (in DEFAULT_JOBS with skip
-- none; or --sql transition_cohort_without_version_gate.sql --skip none).
-- Outputs result_0 to result_4 + manifest.csv in
-- analysis/outputs/transition_cohort_without_version_gate/; download to Drive
-- 510k/claude/rebuild/data/. Databricks only.
--
-- EXPORT: result_0 the check against the staged cohort (both difference
--         counts must be 0); result_1 the cohort today and without the
--         version gate, by diagnosis group: users, users added, users who
--         move to another window, and users whose window has no pump-settings
--         record in effect; result_2 the users remaining after each
--         criterion, with and without the version gate, and the users dropped
--         at the pump-settings stage; result_3 the windows only the version
--         gate excludes, by Loop version; result_4 the windows that pass every
--         other criterion, by the value of the version gate column, whether a
--         version is on record, and whether the window ends before 2024-07-13.
-- =============================================================================


-- One row per window the search kept, with both rules applied -----------------------
CREATE OR REPLACE TEMPORARY VIEW tnv_windows AS
WITH criteria AS (
  SELECT
    _userId,
    tb_to_ab_seg1_start,
    tb_to_ab_seg2_end,
    segment_rank,
    diagnosis_group,
    tb_to_ab_max_loop_version_int                                        AS version_int,
    passes_loop_version_gate,
    passes_age_gate,
    has_endpoints_seg1 AND has_endpoints_seg2
      AND passes_cgm_coverage_seg1 AND passes_cgm_coverage_seg2          AS passes_glucose_criteria,
    no_guardrail_violation_in_effect,
    settings_records_in_effect,
    passes_window_criteria                                               AS staged_passes_window_criteria,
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
)
SELECT
  *,
  -- The best window of a user under each rule: among the windows that pass,
  -- the lowest segment rank wins and a tie goes to the earliest start.
  passes_with_version_gate AND ROW_NUMBER() OVER (
    PARTITION BY _userId, passes_with_version_gate
    ORDER BY segment_rank, tb_to_ab_seg1_start
  ) = 1                                                                  AS in_cohort_with_version_gate,
  passes_without_version_gate AND ROW_NUMBER() OVER (
    PARTITION BY _userId, passes_without_version_gate
    ORDER BY segment_rank, tb_to_ab_seg1_start
  ) = 1                                                                  AS in_cohort_without_version_gate
FROM rules;


-- One row per user: the window chosen under each rule and the criteria reached ------
CREATE OR REPLACE TEMPORARY VIEW tnv_users AS
SELECT
  _userId,
  diagnosis_group,
  MAX(CASE WHEN in_cohort_with_version_gate THEN tb_to_ab_seg1_start END)             AS window_with_version_gate,
  MAX(CASE WHEN in_cohort_without_version_gate THEN tb_to_ab_seg1_start END)          AS window_without_version_gate,
  MAX(CASE WHEN in_cohort_with_version_gate THEN settings_records_in_effect END)      AS settings_records_with_version_gate,
  MAX(CASE WHEN in_cohort_without_version_gate THEN settings_records_in_effect END)   AS settings_records_without_version_gate,
  -- Whether any window of the user passes the criteria up to each stage.
  MAX(CASE WHEN passes_age_gate AND passes_loop_version_gate THEN 1 ELSE 0 END)       AS reaches_gate_with_version_gate,
  MAX(CASE WHEN passes_age_gate THEN 1 ELSE 0 END)                                    AS reaches_gate_without_version_gate,
  MAX(CASE WHEN passes_age_gate AND passes_loop_version_gate
            AND passes_glucose_criteria THEN 1 ELSE 0 END)                            AS reaches_glucose_with_version_gate,
  MAX(CASE WHEN passes_age_gate AND passes_glucose_criteria THEN 1 ELSE 0 END)        AS reaches_glucose_without_version_gate,
  MAX(CASE WHEN passes_with_version_gate THEN 1 ELSE 0 END)                           AS reaches_cohort_with_version_gate,
  MAX(CASE WHEN passes_without_version_gate THEN 1 ELSE 0 END)                        AS reaches_cohort_without_version_gate
FROM tnv_windows
GROUP BY _userId, diagnosis_group;


-- 0) Check: this file reproduces the staged cohort (both difference counts must be 0)
SELECT
  COUNT(*)                                                                             AS windows_read,
  SUM(CASE WHEN passes_with_version_gate <> staged_passes_window_criteria THEN 1 ELSE 0 END)
                                                                                       AS windows_where_the_criteria_differ_from_the_staged,
  SUM(CASE WHEN in_cohort_with_version_gate <> staged_in_transition_cohort THEN 1 ELSE 0 END)
                                                                                       AS windows_where_the_cohort_differs_from_the_staged,
  SUM(CASE WHEN staged_in_transition_cohort THEN 1 ELSE 0 END)                         AS windows_in_the_staged_cohort,
  SUM(CASE WHEN passes_loop_version_gate IS NULL THEN 1 ELSE 0 END)                    AS windows_with_no_value_for_the_version_gate
FROM tnv_windows;


-- 1) The cohort today and without the version gate, by diagnosis group ------------------
SELECT
  COALESCE(diagnosis_group, 'all groups')                                              AS diagnosis_group,
  SUM(CASE WHEN window_with_version_gate IS NOT NULL THEN 1 ELSE 0 END)                AS users_in_cohort_today,
  SUM(CASE WHEN window_without_version_gate IS NOT NULL THEN 1 ELSE 0 END)             AS users_in_cohort_without_version_gate,
  SUM(CASE WHEN window_with_version_gate IS NULL
            AND window_without_version_gate IS NOT NULL THEN 1 ELSE 0 END)             AS users_added,
  SUM(CASE WHEN window_with_version_gate IS NOT NULL
            AND window_without_version_gate <> window_with_version_gate THEN 1 ELSE 0 END)
                                                                                       AS users_who_move_to_another_window,
  SUM(CASE WHEN settings_records_with_version_gate = 0 THEN 1 ELSE 0 END)              AS users_today_with_no_settings_record_in_effect,
  SUM(CASE WHEN settings_records_without_version_gate = 0 THEN 1 ELSE 0 END)           AS users_without_version_gate_with_no_settings_record_in_effect
FROM tnv_users
GROUP BY GROUPING SETS ((diagnosis_group), ())
ORDER BY 1;


-- 2) Users remaining after each criterion, with and without the version gate ------------
-- The gates are the version and age gates in the rows of rule a, and the age gate alone in
-- the rows of rule b.
SELECT
  'a: with the version gate'                                                           AS rule,
  COALESCE(diagnosis_group, 'all groups')                                              AS diagnosis_group,
  COUNT(*)                                                                             AS users_with_a_window_found,
  SUM(reaches_gate_with_version_gate)                                                  AS users_after_the_gates,
  SUM(reaches_glucose_with_version_gate)                                               AS users_after_the_glucose_criteria,
  SUM(reaches_cohort_with_version_gate)                                                AS users_after_the_pump_settings_criterion,
  SUM(reaches_glucose_with_version_gate) - SUM(reaches_cohort_with_version_gate)       AS users_dropped_at_the_pump_settings_criterion
FROM tnv_users
GROUP BY GROUPING SETS ((diagnosis_group), ())
UNION ALL
SELECT
  'b: without the version gate'                                                        AS rule,
  COALESCE(diagnosis_group, 'all groups')                                              AS diagnosis_group,
  COUNT(*)                                                                             AS users_with_a_window_found,
  SUM(reaches_gate_without_version_gate)                                               AS users_after_the_gates,
  SUM(reaches_glucose_without_version_gate)                                            AS users_after_the_glucose_criteria,
  SUM(reaches_cohort_without_version_gate)                                             AS users_after_the_pump_settings_criterion,
  SUM(reaches_glucose_without_version_gate) - SUM(reaches_cohort_without_version_gate) AS users_dropped_at_the_pump_settings_criterion
FROM tnv_users
GROUP BY GROUPING SETS ((diagnosis_group), ())
ORDER BY rule, diagnosis_group;


-- 3) The windows only the version gate excludes, by Loop version -------------------------
SELECT
  CASE WHEN w.version_int IS NULL OR w.version_int = 0
         THEN 'no version on record (window ends 2024-07-13 or later)'
       ELSE CONCAT(CAST(FLOOR(w.version_int / 1000000) AS INT), '.',
                   CAST(FLOOR((w.version_int % 1000000) / 1000) AS INT)) END           AS loop_version,
  COUNT(*)                                                                             AS windows,
  COUNT(DISTINCT w._userId)                                                            AS users,
  COUNT(DISTINCT CASE WHEN u.window_with_version_gate IS NULL THEN w._userId END)      AS users_with_no_window_in_cohort_today,
  COUNT(DISTINCT CASE WHEN w.diagnosis_group IN ('type1', 'type1 with LADA label')
                      THEN w._userId END)                                              AS users_of_the_primary_diagnosis_groups
FROM tnv_windows w
INNER JOIN tnv_users u
  ON u._userId = w._userId
WHERE w.passes_without_version_gate
  AND NOT COALESCE(w.passes_loop_version_gate, FALSE)
GROUP BY 1
ORDER BY MIN(COALESCE(NULLIF(w.version_int, 0), 999999999));


-- 4) The windows that pass every other criterion, by what the version gate column holds ---
SELECT
  CASE WHEN passes_loop_version_gate IS NULL THEN 'c: no value'
       WHEN passes_loop_version_gate THEN 'a: passes'
       ELSE 'b: fails' END                                                             AS version_gate,
  CASE WHEN version_int IS NULL OR version_int = 0 THEN 'no version on record'
       ELSE 'version on record' END                                                    AS loop_version,
  CASE WHEN tb_to_ab_seg2_end IS NULL THEN 'no end date'
       WHEN tb_to_ab_seg2_end < DATE '2024-07-13' THEN 'ends before 2024-07-13'
       ELSE 'ends 2024-07-13 or later' END                                             AS window_end,
  COUNT(*)                                                                             AS windows,
  COUNT(DISTINCT _userId)                                                              AS users
FROM tnv_windows
WHERE passes_without_version_gate
GROUP BY 1, 2, 3
ORDER BY 1, 2, 3;

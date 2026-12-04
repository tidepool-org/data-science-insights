-- =============================================================================
-- Transition windows: how many would drop if every day needed 70% CGM coverage?
-- =============================================================================
-- Context (MC, 2026-12-03): "write a query to see how many transition windows
-- would drop if I required each day to have 70% cgm coverage". Today a window
-- needs 70% coverage of each 14-day period as a whole (2,822 readings), so a
-- period can pass with individual days that hold few readings or none. The
-- day requirement used elsewhere is 201 plausible readings of 288
-- (cohort_constants.MIN_DAILY_CBG_COUNT). This counts what requiring it of all
-- 28 days of a window would do to the transition cohort, in three ways:
--   the windows analyzed today, and how many have all 28 days covered;
--   the same windows by how many of their days fall short, so a looser form of
--   the rule (one or two short days allowed) can be read off;
--   and the users who would remain once the cohort re-selects, since a user
--   whose best window fails falls back to the next window that passes.
--
-- Readings are the plausible readings of the cleaned glucose table, one per
-- five-minute interval, counted per UTC day. A day with no reading counts as
-- a day that falls short. The windows are those of the primary diagnosis
-- groups that pass every current criterion (transition_cohort
-- .passes_window_criteria); the cohort table read is the one currently staged.
-- Aggregates only: counts of windows and users; no user id is listed.
--
-- Run through analysis/export_sql_results_to_csv.py (in DEFAULT_JOBS with skip
-- none; or --sql transition_window_daily_coverage.sql --skip none). Outputs
-- result_0 to result_2 + manifest.csv in
-- analysis/outputs/transition_window_daily_coverage/; download to Drive
-- 510k/claude/rebuild/data/. Databricks only.
--
-- EXPORT: result_0 the windows analyzed today: how many, how many have every
--         day covered, and how many would drop; result_1 the same windows by
--         the number of days that fall short, with the split between the two
--         periods; result_2 users with a window today, users who would still
--         have one after re-selection, and users lost.
-- =============================================================================


-- One row per window that passes today's criteria: its days covered ----------------
DROP TABLE IF EXISTS dev.fda_510k_rwd.twc_window_days;

CREATE TABLE dev.fda_510k_rwd.twc_window_days AS
WITH windows AS (
  SELECT _userId, tb_to_ab_seg1_start, tb_to_ab_seg1_end, tb_to_ab_seg2_end, segment_rank, in_transition_cohort
  FROM dev.fda_510k_rwd.transition_cohort
  WHERE passes_window_criteria AND is_primary_diagnosis
),
day_readings AS (
  SELECT c._userId, CAST(c.cbg_timestamp AS DATE) AS day, COUNT(*) AS readings
  FROM dev.fda_510k_rwd.loop_cbg c
  WHERE c.is_plausible
    AND c._userId IN (SELECT DISTINCT _userId FROM windows)
  GROUP BY c._userId, CAST(c.cbg_timestamp AS DATE)
)
SELECT
  w._userId,
  w.tb_to_ab_seg1_start,
  w.segment_rank,
  w.in_transition_cohort,
  DATEDIFF(w.tb_to_ab_seg2_end, w.tb_to_ab_seg1_start) + 1                                             AS days_in_window,
  SUM(CASE WHEN d.readings >= 201 THEN 1 ELSE 0 END)                                                   AS days_covered,
  SUM(CASE WHEN d.readings >= 201 AND d.day <= w.tb_to_ab_seg1_end THEN 1 ELSE 0 END)                  AS days_covered_first_period,
  SUM(CASE WHEN d.readings >= 201 AND d.day > w.tb_to_ab_seg1_end THEN 1 ELSE 0 END)                   AS days_covered_second_period
FROM windows w
LEFT JOIN day_readings d
  ON d._userId = w._userId AND d.day BETWEEN w.tb_to_ab_seg1_start AND w.tb_to_ab_seg2_end
GROUP BY w._userId, w.tb_to_ab_seg1_start, w.tb_to_ab_seg1_end, w.tb_to_ab_seg2_end, w.segment_rank, w.in_transition_cohort;


-- 0) The windows analyzed today, and those with every day covered -----------------
SELECT
  COUNT(*)                                                                AS windows_analyzed_today,
  SUM(CASE WHEN days_covered = days_in_window THEN 1 ELSE 0 END)          AS windows_with_every_day_covered,
  SUM(CASE WHEN days_covered < days_in_window THEN 1 ELSE 0 END)          AS windows_that_would_drop
FROM dev.fda_510k_rwd.twc_window_days
WHERE in_transition_cohort;


-- 1) The same windows by the number of days that fall short -----------------------
SELECT
  CASE WHEN days_in_window - days_covered = 0 THEN 'a: none'
       WHEN days_in_window - days_covered = 1 THEN 'b: 1 day'
       WHEN days_in_window - days_covered = 2 THEN 'c: 2 days'
       WHEN days_in_window - days_covered <= 5 THEN 'd: 3 to 5 days'
       WHEN days_in_window - days_covered <= 10 THEN 'e: 6 to 10 days'
       ELSE 'f: more than 10 days' END                                    AS days_short_of_the_requirement,
  COUNT(*)                                                                AS windows,
  SUM(CASE WHEN days_covered_first_period < 14 THEN 1 ELSE 0 END)         AS windows_short_in_the_first_period,
  SUM(CASE WHEN days_covered_second_period < 14 THEN 1 ELSE 0 END)        AS windows_short_in_the_second_period
FROM dev.fda_510k_rwd.twc_window_days
WHERE in_transition_cohort
GROUP BY 1
ORDER BY 1;


-- 2) Users after re-selection: any window that passes today's criteria and the day requirement
SELECT
  COUNT(*)                                                                AS users_with_a_window_today,
  SUM(has_fully_covered_window)                                           AS users_who_would_still_have_a_window,
  COUNT(*) - SUM(has_fully_covered_window)                                AS users_who_would_be_lost,
  SUM(CASE WHEN has_fully_covered_window = 1 AND best_window_fully_covered = 0 THEN 1 ELSE 0 END) AS users_who_would_move_to_another_window
FROM (
  SELECT
    _userId,
    MAX(CASE WHEN days_covered = days_in_window THEN 1 ELSE 0 END)                              AS has_fully_covered_window,
    MAX(CASE WHEN in_transition_cohort AND days_covered = days_in_window THEN 1 ELSE 0 END)     AS best_window_fully_covered
  FROM dev.fda_510k_rwd.twc_window_days
  GROUP BY _userId
);


-- The intermediate table is not kept -------------------------------------------------
DROP TABLE IF EXISTS dev.fda_510k_rwd.twc_window_days;

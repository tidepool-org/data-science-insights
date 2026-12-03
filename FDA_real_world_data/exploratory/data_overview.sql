-- =============================================================================
-- Data overview: the dates and sizes the report states about its data
-- =============================================================================
-- Context (MC, 2026-12-03, a comment on the Test Methods draft): "add a script
-- to get some of this data level information to add to the report". The issued
-- reports state a data timeframe that no code produces or applies, so a
-- rebuilt report could not print it from a file. This writes the data-level
-- facts a report states about its sample, so that the Data Source and Sample
-- Information text can read them like any other number:
--   the days with automated dosing (the day table): users, days, first and
--   last day, and days by dosing-strategy class;
--   the same by calendar year;
--   days by Loop version, with the first and last day of each version;
--   the glucose readings: readings, users, first and last date, and how many
--   are outside the plausible range;
--   the records of the day table's users in the extract, by record type;
--   and each analysis population's users, units, and first and last date.
--
-- Dates are UTC dates, as everywhere in the pipeline (NMA decision D29).
-- Aggregates only: counts and dates; no user id and no record is listed.
-- The populations are those of the primary diagnosis groups where a
-- population's table carries the group.
--
-- Run through analysis/export_sql_results_to_csv.py (in DEFAULT_JOBS with skip
-- none; or --sql data_overview.sql --skip none) after a staging run, since it
-- reads the staged tables. Outputs result_0 to result_5 + manifest.csv in
-- analysis/outputs/data_overview/; download to Drive 510k/claude/rebuild/data/.
-- Databricks only.
--
-- EXPORT: result_0 the day table in one row: users, days, first and last day,
--         days by dosing-strategy class; result_1 the same by calendar year;
--         result_2 days by Loop version (major.minor), with users and the first
--         and last day of each; result_3 the glucose readings in one row;
--         result_4 the records of the day table's users by record type, with
--         users and first and last date; result_5 one row per analysis
--         population: users, units, first and last date.
-- =============================================================================

SET TIME ZONE 'UTC';


-- 0) The days with automated dosing ---------------------------------------------
SELECT
  COUNT(DISTINCT _userId)                                                          AS users,
  COUNT(*)                                                                         AS days,
  MIN(day)                                                                         AS first_day,
  MAX(day)                                                                         AS last_day,
  SUM(CASE WHEN is_autobolus_day = 1 THEN 1 ELSE 0 END)                            AS autobolus_days,
  SUM(CASE WHEN is_temp_basal_day = 1 THEN 1 ELSE 0 END)                           AS temp_basal_days,
  SUM(CASE WHEN is_autobolus_day = 0 AND is_temp_basal_day = 0 THEN 1 ELSE 0 END)  AS days_of_neither_strategy
FROM dev.fda_510k_rwd.loop_recommendations;


-- 1) The same by calendar year -----------------------------------------------------
SELECT
  YEAR(day)                                                                        AS calendar_year,
  COUNT(DISTINCT _userId)                                                          AS users,
  COUNT(*)                                                                         AS days,
  SUM(CASE WHEN is_autobolus_day = 1 THEN 1 ELSE 0 END)                            AS autobolus_days,
  SUM(CASE WHEN is_temp_basal_day = 1 THEN 1 ELSE 0 END)                           AS temp_basal_days,
  SUM(CASE WHEN is_autobolus_day = 0 AND is_temp_basal_day = 0 THEN 1 ELSE 0 END)  AS days_of_neither_strategy
FROM dev.fda_510k_rwd.loop_recommendations
GROUP BY YEAR(day)
ORDER BY calendar_year;


-- 2) Days by Loop version -----------------------------------------------------------
SELECT
  CASE WHEN version_int IS NULL OR version_int = 0 THEN 'no version'
       ELSE CONCAT(CAST(FLOOR(version_int / 1000000) AS INT), '.', CAST(FLOOR(version_int / 1000) % 1000 AS INT)) END AS loop_version,
  COUNT(DISTINCT _userId)  AS users,
  COUNT(*)                 AS days,
  MIN(day)                 AS first_day,
  MAX(day)                 AS last_day
FROM dev.fda_510k_rwd.loop_recommendations
GROUP BY 1
ORDER BY 1;


-- 3) The glucose readings --------------------------------------------------------------
SELECT
  COUNT(DISTINCT _userId)                                    AS users,
  COUNT(*)                                                   AS readings,
  SUM(CASE WHEN is_plausible THEN 0 ELSE 1 END)              AS readings_outside_the_plausible_range,
  MIN(CAST(cbg_timestamp AS DATE))                           AS first_date,
  MAX(CAST(cbg_timestamp AS DATE))                           AS last_date
FROM dev.fda_510k_rwd.loop_cbg;


-- 4) The records of the day table's users, by record type ------------------------------
SELECT
  s.type,
  COUNT(DISTINCT s._userId)                                  AS users,
  COUNT(*)                                                   AS records,
  MIN(CAST(TRY_CAST(s.time_string AS TIMESTAMP) AS DATE))    AS first_date,
  MAX(CAST(TRY_CAST(s.time_string AS TIMESTAMP) AS DATE))    AS last_date
FROM dev.default.bddp_sample_all_2 s
INNER JOIN (SELECT DISTINCT _userId FROM dev.fda_510k_rwd.loop_recommendations) u
  ON s._userId = u._userId
WHERE TRY_CAST(s.time_string AS TIMESTAMP) IS NOT NULL
GROUP BY s.type
ORDER BY records DESC;


-- 5) Each analysis population: users, units, first and last date ----------------------
SELECT 'transition windows' AS population, 'window' AS unit,
       COUNT(DISTINCT _userId) AS users, COUNT(*) AS units,
       MIN(tb_to_ab_seg1_start) AS first_date, MAX(tb_to_ab_seg2_end) AS last_date
FROM dev.fda_510k_rwd.transition_cohort
WHERE in_transition_cohort AND is_primary_diagnosis
UNION ALL
SELECT 'stable autobolus periods', 'period',
       COUNT(DISTINCT _userId), COUNT(*), MIN(segment_start), MAX(segment_end)
FROM dev.fda_510k_rwd.stable_cohort
WHERE in_stable_cohort AND is_primary_diagnosis
UNION ALL
SELECT 'autobolus adoption and durability', 'user',
       COUNT(DISTINCT _userId), COUNT(*), MIN(adoption_date), MAX(last_day)
FROM dev.fda_510k_rwd.autobolus_durability
WHERE in_durability_cohort AND is_primary_diagnosis
UNION ALL
SELECT 'eligible autobolus days', 'day',
       COUNT(DISTINCT _userId), COUNT(*), MIN(day), MAX(day)
FROM dev.fda_510k_rwd.ab_day_cohort
WHERE is_eligible_ab_day AND is_primary_diagnosis
UNION ALL
SELECT 'autobolus outcome days', 'day',
       COUNT(DISTINCT _userId), COUNT(*), MIN(day), MAX(day)
FROM dev.fda_510k_rwd.ab_day_cohort
WHERE is_outcome_day AND is_primary_diagnosis
UNION ALL
SELECT 'user-days with and without meal announcement', 'day',
       COUNT(DISTINCT _userId), COUNT(*), MIN(local_day), MAX(local_day)
FROM dev.fda_510k_rwd.nma_user_day_analysis_ready
WHERE in_analysis_cohort AND is_primary_diagnosis;

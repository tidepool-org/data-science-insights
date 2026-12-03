-- =============================================================================
-- Time zone offsets: how far is each analysed day from a day with an offset?
-- =============================================================================
-- Context (MC, 2026-12-03): the time zone correction needs an offset for every
-- day. time_zone_offset_coverage.sql (run 2026-12-03) showed that most records
-- carry none, so the offset of a day has to come from the records of that day
-- that do carry one, or be carried from another day of the same user. This
-- measures whether that can work for the days the analyses read:
--   how far each day is from the nearest day of the same user with an offset,
--   for every day of the day table, for the days of the PLN-1008 analysis
--   cohort, and for the days inside the transition cohort's windows;
--   the same by the Loop version of the day;
--   how many users of each population have an offset near all, some, or none
--   of their days;
--   how often a user's offset differs between two successive days that carry
--   one, by the gap between them (the error a carried offset would make);
--   and how many days carry a zone name, which settles daylight saving exactly.
--
-- "A day with an offset" is a UTC day on which at least one record of the user
-- carries `timezoneOffset`; its offset is the one most of those records carry.
-- Aggregates only: counts of days, users, and pairs of days; no user id and no
-- record is listed. The PLN-1008 cohort table holds aliases, so the day table's
-- user ids are aliased the same way for that one join
-- (data_staging/cohort_constants.alias_sql).
--
-- Run through analysis/export_sql_results_to_csv.py (in DEFAULT_JOBS with skip
-- none; or --sql time_zone_offset_by_cohort.sql --skip none). Outputs result_0
-- to result_4 + manifest.csv in analysis/outputs/time_zone_offset_by_cohort/;
-- download to Drive 510k/claude/rebuild/data/. Databricks only.
--
-- EXPORT: result_0 days and users by population and by the distance to the
--         nearest day with an offset; result_1 the same for every day of the
--         day table by the Loop version of the day; result_2 users of each
--         population by the share of their days within 7 days of an offset;
--         result_3 pairs of successive days with an offset, by the gap between
--         them and by how the offset changed; result_4 days with an offset by
--         population, by how many distinct offsets the day shows and whether a
--         zone name is recorded.
-- =============================================================================

SET TIME ZONE 'UTC';

-- One row per user and UTC day on which a record carries an offset -----------------
DROP TABLE IF EXISTS dev.fda_510k_rwd.tzo_user_day;

CREATE TABLE dev.fda_510k_rwd.tzo_user_day AS
SELECT
  _userId,
  utc_day,
  COUNT(*)                                                      AS distinct_offsets,
  -- the offset most records of the day carry; equal counts go to the larger offset
  MAX_BY(offset_minutes, STRUCT(records, offset_minutes))       AS offset_minutes,
  MAX(has_zone_name)                                            AS has_zone_name
FROM (
  SELECT
    s._userId,
    CAST(TRY_CAST(s.time_string AS TIMESTAMP) AS DATE)                    AS utc_day,
    CAST(TRY_CAST(s.timezoneOffset AS DOUBLE) AS INT)                     AS offset_minutes,
    COUNT(*)                                                              AS records,
    MAX(CASE WHEN s.timezone IS NOT NULL THEN 1 ELSE 0 END)               AS has_zone_name
  FROM dev.default.bddp_sample_all_2 s
  INNER JOIN (SELECT DISTINCT _userId FROM dev.fda_510k_rwd.loop_recommendations) u
    ON s._userId = u._userId
  WHERE TRY_CAST(s.time_string AS TIMESTAMP) IS NOT NULL
    AND TRY_CAST(s.timezoneOffset AS DOUBLE) IS NOT NULL
  GROUP BY s._userId, CAST(TRY_CAST(s.time_string AS TIMESTAMP) AS DATE), CAST(TRY_CAST(s.timezoneOffset AS DOUBLE) AS INT)
)
GROUP BY _userId, utc_day;

-- One row per day of the day table: its populations, its Loop version group, its
-- own offset if it has one, and the nearest earlier and later days with an offset
DROP TABLE IF EXISTS dev.fda_510k_rwd.tzo_days;

CREATE TABLE dev.fda_510k_rwd.tzo_days AS
WITH timeline AS (
  -- every day of the day table and every day with an offset, per user
  SELECT
    COALESCE(r._userId, o._userId)   AS _userId,
    COALESCE(r.day, o.utc_day)       AS day,
    r.day IS NOT NULL                AS in_day_table,
    r.version_int,
    o.utc_day                        AS offset_day,
    o.offset_minutes,
    o.distinct_offsets,
    o.has_zone_name
  FROM dev.fda_510k_rwd.loop_recommendations r
  FULL OUTER JOIN dev.fda_510k_rwd.tzo_user_day o
    ON o._userId = r._userId AND o.utc_day = r.day
),
nearest AS (
  SELECT
    *,
    LAST_VALUE(offset_day, TRUE) OVER (
      PARTITION BY _userId ORDER BY day ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW
    ) AS previous_offset_day,
    FIRST_VALUE(offset_day, TRUE) OVER (
      PARTITION BY _userId ORDER BY day ROWS BETWEEN CURRENT ROW AND UNBOUNDED FOLLOWING
    ) AS next_offset_day
  FROM timeline
)
SELECT
  n._userId,
  n.day,
  n.offset_day IS NOT NULL AS day_has_offset,
  n.distinct_offsets,
  n.has_zone_name,
  LEAST(COALESCE(DATEDIFF(n.day, n.previous_offset_day), 1000000),
        COALESCE(DATEDIFF(n.next_offset_day, n.day), 1000000))      AS days_to_nearest_offset,
  CASE WHEN n.version_int IS NULL OR n.version_int = 0 THEN 'version missing'
       WHEN n.version_int < 3000000 THEN 'below Loop 3'
       WHEN n.version_int < 3004000 THEN 'Loop 3 below 3.4'
       ELSE 'Loop 3.4 or later' END                                 AS loop_version_group,
  COALESCE(c.in_analysis_cohort AND c.is_primary_diagnosis, FALSE)  AS in_nma_primary_cohort,
  w._userId IS NOT NULL                                             AS in_transition_window
FROM nearest n
LEFT JOIN dev.fda_510k_rwd.nma_user_day_analysis_ready c
  ON c._userId = concat('u', substr(sha2(concat(CAST(n._userId AS STRING), 'pln1008-nma-v1'), 256), 1, 16))
 AND c.local_day = n.day
LEFT JOIN (
  SELECT _userId, tb_to_ab_seg1_start, tb_to_ab_seg2_end
  FROM dev.fda_510k_rwd.transition_cohort
  WHERE in_transition_cohort AND is_primary_diagnosis
) w
  ON w._userId = n._userId AND n.day BETWEEN w.tb_to_ab_seg1_start AND w.tb_to_ab_seg2_end
WHERE n.in_day_table;

-- The same rows once per population they belong to
CREATE OR REPLACE TEMPORARY VIEW tzo_days_by_population AS
SELECT 'every day of the day table' AS population, * FROM dev.fda_510k_rwd.tzo_days
UNION ALL
SELECT 'PLN-1008 analysis cohort, primary diagnosis' AS population, * FROM dev.fda_510k_rwd.tzo_days WHERE in_nma_primary_cohort
UNION ALL
SELECT 'transition cohort windows, primary diagnosis' AS population, * FROM dev.fda_510k_rwd.tzo_days WHERE in_transition_window;


-- 0) Days and users by population and distance to the nearest day with an offset --
SELECT
  population,
  CASE WHEN days_to_nearest_offset = 0 THEN 'a: the day itself'
       WHEN days_to_nearest_offset <= 7 THEN 'b: 1 to 7 days'
       WHEN days_to_nearest_offset <= 30 THEN 'c: 8 to 30 days'
       WHEN days_to_nearest_offset <= 90 THEN 'd: 31 to 90 days'
       WHEN days_to_nearest_offset < 1000000 THEN 'e: more than 90 days'
       ELSE 'f: the user has no offset' END AS nearest_offset,
  COUNT(*)                 AS days,
  COUNT(DISTINCT _userId)  AS users
FROM tzo_days_by_population
GROUP BY 1, 2
ORDER BY 1, 2;


-- 1) Every day of the day table, by Loop version of the day ---------------------------
SELECT
  loop_version_group,
  CASE WHEN days_to_nearest_offset = 0 THEN 'a: the day itself'
       WHEN days_to_nearest_offset <= 7 THEN 'b: 1 to 7 days'
       WHEN days_to_nearest_offset <= 30 THEN 'c: 8 to 30 days'
       WHEN days_to_nearest_offset <= 90 THEN 'd: 31 to 90 days'
       WHEN days_to_nearest_offset < 1000000 THEN 'e: more than 90 days'
       ELSE 'f: the user has no offset' END AS nearest_offset,
  COUNT(*)                 AS days,
  COUNT(DISTINCT _userId)  AS users
FROM dev.fda_510k_rwd.tzo_days
GROUP BY 1, 2
ORDER BY 1, 2;


-- 2) Users of each population by the share of their days within 7 days of an offset --
SELECT
  population,
  CASE WHEN days_near = 0 THEN 'a: none of their days'
       WHEN days_near = days THEN 'd: all of their days'
       WHEN days_near * 2 >= days THEN 'c: half or more'
       ELSE 'b: under half' END AS days_within_7_days_of_an_offset,
  COUNT(*)   AS users,
  SUM(days)  AS days
FROM (
  SELECT
    population,
    _userId,
    COUNT(*)                                                    AS days,
    SUM(CASE WHEN days_to_nearest_offset <= 7 THEN 1 ELSE 0 END) AS days_near
  FROM tzo_days_by_population
  GROUP BY population, _userId
)
GROUP BY 1, 2
ORDER BY 1, 2;


-- 3) Successive days with an offset: the gap, and how the offset changed -----------
SELECT
  CASE WHEN gap_days = 1 THEN 'a: the next day'
       WHEN gap_days <= 7 THEN 'b: 2 to 7 days'
       WHEN gap_days <= 30 THEN 'c: 8 to 30 days'
       WHEN gap_days <= 90 THEN 'd: 31 to 90 days'
       ELSE 'e: more than 90 days' END AS gap_between_the_two_days,
  CASE WHEN offset_minutes = previous_offset_minutes THEN 'a: the same offset'
       WHEN ABS(offset_minutes - previous_offset_minutes) = 60 THEN 'b: differs by one hour'
       ELSE 'c: differs by more or less than one hour' END AS change_of_offset,
  COUNT(*)                 AS pairs_of_days,
  COUNT(DISTINCT _userId)  AS users
FROM (
  SELECT
    _userId,
    offset_minutes,
    LAG(offset_minutes) OVER (PARTITION BY _userId ORDER BY utc_day)          AS previous_offset_minutes,
    DATEDIFF(utc_day, LAG(utc_day) OVER (PARTITION BY _userId ORDER BY utc_day)) AS gap_days
  FROM dev.fda_510k_rwd.tzo_user_day
)
WHERE gap_days IS NOT NULL
GROUP BY 1, 2
ORDER BY 1, 2;


-- 4) Days with an offset, by population: distinct offsets that day and zone name ----
SELECT
  population,
  CASE WHEN distinct_offsets >= 3 THEN '3 or more' ELSE CAST(distinct_offsets AS STRING) END AS distinct_offsets_that_day,
  has_zone_name,
  COUNT(*)                 AS days,
  COUNT(DISTINCT _userId)  AS users
FROM tzo_days_by_population
WHERE day_has_offset
GROUP BY 1, 2, 3
ORDER BY 1, 2, 3;


-- The intermediate tables are not kept -----------------------------------------------
DROP TABLE IF EXISTS dev.fda_510k_rwd.tzo_days;

DROP TABLE IF EXISTS dev.fda_510k_rwd.tzo_user_day;

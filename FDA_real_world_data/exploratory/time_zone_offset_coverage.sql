-- =============================================================================
-- Time zone offsets on the records of Loop users: how complete are they?
-- =============================================================================
-- Context (MC, 2026-12-03, on the Test Methods outline): "We also need to do a
-- timezone correction (both in the code and here)". Every day-level table of
-- the pipeline assigns a record to the UTC date of its time
-- (LEFT(time_string, 10) or CAST(cbg_timestamp AS DATE)), so a user's day runs
-- from UTC midnight, not from their own. A correction needs an offset for
-- every record. The extract carries one per record (`timezoneOffset`, minutes
-- from UTC, so local = UTC + offset), a zone name (`timezone`), and the
-- device's own clock reading (`deviceTime`), each filled inconsistently
-- (data_staging/export_override_guardrail_flags.py uses the user's latest
-- offset for that reason). Before a rule is written this measures what the
-- rule has to work with: how many records, days, and users carry an offset,
-- how often a user's offset changes, whether the offset agrees with the device
-- clock, and how many records would move to another date.
--
-- The records are those of the users in the day table
-- (dev.fda_510k_rwd.loop_recommendations), every record type. Aggregates only:
-- counts of records, days, and users; no user id and no record is listed.
--
-- The session time zone is set to UTC so that `deviceTime`, which carries no
-- zone, is read as written and compared with the UTC time plus the offset.
--
-- Run through analysis/export_sql_results_to_csv.py (in DEFAULT_JOBS with skip
-- none; or --sql time_zone_offset_coverage.sql --skip none). Outputs result_0
-- to result_6 + manifest.csv in analysis/outputs/time_zone_offset_coverage/;
-- download to Drive 510k/claude/rebuild/data/. Databricks only.
--
-- EXPORT: result_0 by record type: records, and how many carry an offset, a
--         zone name, a device time, and a schedule offset; result_1 users by
--         whether any of their records carries an offset, and of which types;
--         result_2 days of the day table by whether a record of that day
--         carries an offset and by how many distinct offsets the day shows;
--         result_3 users by how many distinct offsets they show in all;
--         result_4 records by offset value; result_5 by record type, whether
--         the device time equals the UTC time plus the offset; result_6 by
--         record type, records whose local date differs from their UTC date.
-- =============================================================================

SET TIME ZONE 'UTC';

-- One row per user, UTC day, record type, and offset, with the counts every
-- result below is summed from. A table, so the extract is read once (serverless
-- compute has no CACHE TABLE); it is dropped at the end.
DROP TABLE IF EXISTS dev.fda_510k_rwd.tzo_by_day;

CREATE TABLE dev.fda_510k_rwd.tzo_by_day AS
SELECT
  b._userId,
  CAST(b.record_time AS DATE)                                          AS utc_day,
  b.type,
  b.offset_minutes,
  COUNT(*)                                                             AS records,
  SUM(CASE WHEN b.zone_name IS NOT NULL THEN 1 ELSE 0 END)             AS records_with_zone_name,
  SUM(CASE WHEN b.device_time IS NOT NULL THEN 1 ELSE 0 END)           AS records_with_device_time,
  SUM(CASE WHEN b.schedule_offset_minutes IS NOT NULL THEN 1 ELSE 0 END) AS records_with_schedule_offset,
  -- the device clock against the UTC time plus the offset, to the minute
  SUM(CASE WHEN b.device_time IS NOT NULL AND b.offset_minutes IS NOT NULL THEN 1 ELSE 0 END) AS records_with_both,
  SUM(CASE WHEN b.device_time IS NOT NULL AND b.offset_minutes IS NOT NULL
            AND ABS(unix_timestamp(b.device_time) - (unix_timestamp(b.record_time) + 60 * b.offset_minutes)) <= 60
           THEN 1 ELSE 0 END)                                          AS records_device_time_agrees,
  -- the local date under the record's own offset against the UTC date
  SUM(CASE WHEN b.offset_minutes IS NOT NULL
            AND CAST(TIMESTAMPADD(MINUTE, b.offset_minutes, b.record_time) AS DATE) <> CAST(b.record_time AS DATE)
           THEN 1 ELSE 0 END)                                          AS records_on_another_local_date
FROM (
  SELECT
    s._userId,
    s.type,
    TRY_CAST(s.time_string AS TIMESTAMP)             AS record_time,
    TRY_CAST(s.timezoneOffset AS INT)                AS offset_minutes,
    s.timezone                                       AS zone_name,
    TRY_CAST(s.deviceTime AS TIMESTAMP)              AS device_time,
    TRY_CAST(s.scheduleTimeZoneOffset AS INT)        AS schedule_offset_minutes
  FROM dev.default.bddp_sample_all_2 s
  INNER JOIN (SELECT DISTINCT _userId FROM dev.fda_510k_rwd.loop_recommendations) u
    ON s._userId = u._userId
  WHERE TRY_CAST(s.time_string AS TIMESTAMP) IS NOT NULL
) b
GROUP BY b._userId, CAST(b.record_time AS DATE), b.type, b.offset_minutes;


-- 0) By record type: how many records carry each field ---------------------------
SELECT
  type,
  SUM(records)                                                         AS records,
  SUM(CASE WHEN offset_minutes IS NOT NULL THEN records ELSE 0 END)    AS records_with_offset,
  SUM(records_with_zone_name)                                          AS records_with_zone_name,
  SUM(records_with_device_time)                                        AS records_with_device_time,
  SUM(records_with_schedule_offset)                                    AS records_with_schedule_offset,
  COUNT(DISTINCT _userId)                                              AS users,
  COUNT(DISTINCT CASE WHEN offset_minutes IS NOT NULL THEN _userId END) AS users_with_offset
FROM dev.fda_510k_rwd.tzo_by_day
GROUP BY type
ORDER BY records DESC;


-- 1) Users: does any record carry an offset, and of which types -------------------
SELECT
  has_offset_on_any_record,
  has_offset_on_glucose,
  has_offset_on_dose,
  has_offset_on_other_types,
  COUNT(*) AS users
FROM (
  SELECT
    _userId,
    MAX(CASE WHEN offset_minutes IS NOT NULL THEN 1 ELSE 0 END)                                   AS has_offset_on_any_record,
    MAX(CASE WHEN offset_minutes IS NOT NULL AND type = 'cbg' THEN 1 ELSE 0 END)                  AS has_offset_on_glucose,
    MAX(CASE WHEN offset_minutes IS NOT NULL AND type IN ('bolus', 'basal') THEN 1 ELSE 0 END)    AS has_offset_on_dose,
    MAX(CASE WHEN offset_minutes IS NOT NULL AND type NOT IN ('cbg', 'bolus', 'basal') THEN 1 ELSE 0 END) AS has_offset_on_other_types
  FROM dev.fda_510k_rwd.tzo_by_day
  GROUP BY _userId
)
GROUP BY has_offset_on_any_record, has_offset_on_glucose, has_offset_on_dose, has_offset_on_other_types
ORDER BY users DESC;


-- 2) Days of the day table: does a record of the day carry an offset --------------
SELECT
  day_has_offset,
  CASE WHEN distinct_offsets >= 3 THEN '3 or more' ELSE CAST(distinct_offsets AS STRING) END AS distinct_offsets_that_day,
  COUNT(*)                 AS days,
  COUNT(DISTINCT _userId)  AS users
FROM (
  SELECT
    r._userId,
    r.day,
    MAX(CASE WHEN t.offset_minutes IS NOT NULL THEN 1 ELSE 0 END)  AS day_has_offset,
    COUNT(DISTINCT t.offset_minutes)                               AS distinct_offsets
  FROM dev.fda_510k_rwd.loop_recommendations r
  LEFT JOIN dev.fda_510k_rwd.tzo_by_day t
    ON t._userId = r._userId AND t.utc_day = r.day
  GROUP BY r._userId, r.day
)
GROUP BY day_has_offset, CASE WHEN distinct_offsets >= 3 THEN '3 or more' ELSE CAST(distinct_offsets AS STRING) END
ORDER BY day_has_offset, distinct_offsets_that_day;


-- 3) Users by how many distinct offsets they show in all --------------------------
SELECT
  CASE WHEN distinct_offsets = 0 THEN '0'
       WHEN distinct_offsets = 1 THEN '1'
       WHEN distinct_offsets = 2 THEN '2'
       WHEN distinct_offsets <= 4 THEN '3 to 4'
       ELSE '5 or more' END AS distinct_offsets_of_the_user,
  COUNT(*) AS users
FROM (
  SELECT _userId, COUNT(DISTINCT offset_minutes) AS distinct_offsets
  FROM dev.fda_510k_rwd.tzo_by_day
  GROUP BY _userId
)
GROUP BY 1
ORDER BY 1;


-- 4) Records by offset value ---------------------------------------------------------
SELECT
  offset_minutes,
  SUM(records)             AS records,
  COUNT(DISTINCT _userId)  AS users
FROM dev.fda_510k_rwd.tzo_by_day
GROUP BY offset_minutes
ORDER BY records DESC;


-- 5) By record type: the device time against the UTC time plus the offset ---------
SELECT
  type,
  SUM(records_with_both)                                  AS records_with_offset_and_device_time,
  SUM(records_device_time_agrees)                         AS records_where_they_agree,
  SUM(records_with_both) - SUM(records_device_time_agrees) AS records_where_they_differ
FROM dev.fda_510k_rwd.tzo_by_day
GROUP BY type
ORDER BY records_with_offset_and_device_time DESC;


-- 6) By record type: records whose local date differs from their UTC date ---------
SELECT
  type,
  SUM(CASE WHEN offset_minutes IS NOT NULL THEN records ELSE 0 END)  AS records_with_offset,
  SUM(records_on_another_local_date)                                 AS records_on_another_local_date
FROM dev.fda_510k_rwd.tzo_by_day
GROUP BY type
ORDER BY records_with_offset DESC;


-- The intermediate table is not kept -------------------------------------------------
DROP TABLE IF EXISTS dev.fda_510k_rwd.tzo_by_day;

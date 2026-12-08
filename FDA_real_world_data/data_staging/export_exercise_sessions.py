"""The exercise sessions of the exercise presets analysis (the exercise presets plan, §7.1 to §7.6).

One row per exercise session of a Loop user: one or more overlapping Apple Health workout
records taken together. Every criterion of the plan's population (§7.3) is a yes-or-no column
with its evidence beside it, the diagnosis group is a column and never a filter, and the
population column comes last, so the analyses select their sessions from this table and apply
no criterion of their own (STYLE.md section 5, cohort tables).

Read:
  the device records of the Loop users (cohort_constants.DEVICE_DATA_TABLE): the workout
      records (type EXERCISE_RECORD_TYPE), the carbohydrate entries (carb_entries_sql), and
      the override records of the types that are not Loop's, which are counted only
  dosing_day_insulin_cohort    the criteria of each (user, day), read and never recomputed:
                               diagnosis group, dosing strategy, the eligible dosing day
                               (dosing day, Loop version, age, pump settings), the Loop 3 day
  exercise_overrides           the Loop overrides of §7.4 (export_exercise_overrides.py)
  loop_cbg                     the plausible glucose readings, for the starting and ending glucose

Done, in order (the plan's sections):
  §7.1  workout records with a start that parses and a duration read in a known unit; one
        record per user and start, the most recently created, then the longest, then the first name
        in alphabetical order (records that agree on all three are the same for every column
        read here); the activity type from the name
  §7.2  overlapping records merged into sessions, a chain followed from record to record
        (records that only touch stay apart); the session's activity type from its longest
        record (then the earliest, then the first name); the duration criterion and band
  §7.3  the session's day, the UTC date of its start, joined to the day criteria; a session
        on a day with no row in the day table meets neither the eligible-dosing-day nor the
        Loop 3 criterion; isolation from the previous session of any duration
  §7.5  the override in effect at the start, the first started during, and the last that
        ended in the lookback before the start (preset and custom overrides), a pre-meal
        override in the lookback or the session, and any override of the three types there;
        the exposure group by the plan's order of precedence
  §7.6  whether the after window is analyzed (no session and no override starts in it); the
        starting and ending glucose; the carbohydrate from the lookback before the start to the end

Produced:
  dev.fda_510k_rwd.exercise_sessions                one row per session (columns in the final SELECT)
  dev.fda_510k_rwd.exercise_record_counts           one row per Loop user with a workout record:
                                                    the record counts at each step of §7.1 and §7.2,
                                                    for the population flow (Table 8.1a)
  dev.fda_510k_rwd.exercise_override_recording      the override records of the three types by the
                                                    Loop version of their day, and the records of the
                                                    types that are not Loop's (data check 8.4a)

Times are UTC. A time interval [a, b) holds a and not b. An override is in effect at a time t
when it started at or before t and its effective end is after t; it is in effect at some time
in [a, b) when it started before b and its effective end is after a.
"""

import argparse
import os
import sys

try:
    _HERE = os.path.dirname(os.path.abspath(__file__))
except NameError:
    # Databricks notebook-view of a .py file doesn't define __file__.
    _HERE = os.path.join(
        os.environ.get(
            "FDA_RWD_ROOT",
            "/Workspace/Users/mark.connolly@tidepool.org/data-science-insights/FDA_real_world_data",
        ),
        "data_staging",
    )
if _HERE not in sys.path:
    sys.path.insert(0, _HERE)

from cohort_constants import (  # noqa: E402
    DEVICE_DATA_TABLE,
    EXERCISE_AFTER_WINDOW_MINUTES,
    EXERCISE_CARBOHYDRATE_LOOKBACK_MINUTES,
    EXERCISE_DURATION_BAND_LONG,
    EXERCISE_DURATION_BAND_MIDDLE,
    EXERCISE_DURATION_BAND_SHORT,
    EXERCISE_VERSION_BEFORE_LOOP_3,
    EXERCISE_VERSION_LOOP_3,
    EXERCISE_VERSION_NO_DAY,
    EXERCISE_VERSION_NONE,
    EXERCISE_VERSION_NOT_LOOP_TYPE,
    EXERCISE_DURATION_BAND_LONG_FROM_MINUTES,
    EXERCISE_DURATION_BAND_SHORT_BELOW_MINUTES,
    EXERCISE_EARLY_START_MINUTES,
    EXERCISE_GLUCOSE_LOOKBACK_MINUTES,
    EXERCISE_GROUP_AT_START,
    EXERCISE_GROUP_ENDED_BEFORE,
    EXERCISE_GROUP_NONE,
    EXERCISE_GROUP_PREMEAL_ONLY,
    EXERCISE_GROUP_STARTED_DURING,
    EXERCISE_LOOKBACK_MINUTES,
    EXERCISE_MAXIMUM_MINUTES,
    EXERCISE_MINIMUM_MINUTES,
    EXERCISE_OVERRIDE_TYPES_NOT_LOOP,
    EXERCISE_PREMEAL_TYPE,
    EXERCISE_PRESET_TYPES,
    EXERCISE_RECORD_TYPE,
    LOOP_3_MIN_VERSION_INT,
    carb_entries_sql,
    exercise_activity_type_sql,
    exercise_duration_seconds_sql,
    setting_mgdl_sql,
)

CATALOG = "dev.fda_510k_rwd"
SESSIONS_TABLE = f"{CATALOG}.exercise_sessions"
RECORD_COUNTS_TABLE = f"{CATALOG}.exercise_record_counts"
OVERRIDE_RECORDING_TABLE = f"{CATALOG}.exercise_override_recording"
DAY_COHORT_TABLE = f"{CATALOG}.dosing_day_insulin_cohort"
OVERRIDES_TABLE = f"{CATALOG}.exercise_overrides"
DAY_TABLE = f"{CATALOG}.loop_recommendations"
CBG_TABLE = f"{CATALOG}.loop_cbg"



# The length of a session in seconds as a divisor, NULL for a session of no length. A record's
# end is its start plus its duration rounded to the second, so a record with a duration under
# half a second makes a session of no length; its shares of the session are NULL, and it is
# below the minimum duration, so it is in no population. The division stopped the first
# production build (2026-12-08, DIVIDE_BY_ZERO).
SESSION_SECONDS_OR_NULL = "NULLIF(UNIX_TIMESTAMP(a.session_end) - UNIX_TIMESTAMP(a.session_start), 0)"


def _quoted(names):
    return ", ".join(f"'{name}'" for name in names)


def workout_records_sql(bddp_table):
    """§7.1: one row per workout record of a Loop user, before any criterion, with the
    reasons a record is left out as columns (the flow counts them)."""
    return f"""
    CREATE OR REPLACE TEMP VIEW exs_records AS
    SELECT
      _userId,
      -- to the second: records whose starts differ by a fraction of a second are one start
      DATE_TRUNC('SECOND', TRY_CAST(time_string AS TIMESTAMP)) AS record_start,
      {exercise_duration_seconds_sql('duration')}               AS duration_seconds,
      name                                                     AS record_name,
      {exercise_activity_type_sql('name')}                     AS activity_type,
      created_timestamp
    FROM {bddp_table}
    WHERE type = '{EXERCISE_RECORD_TYPE}'
    """


def deduplicated_records_sql():
    """§7.1: the records with a start and a readable positive duration, one per user and start."""
    return """
    CREATE OR REPLACE TEMP VIEW exs_kept_records AS
    SELECT _userId, record_start, duration_seconds, record_name, activity_type,
           TIMESTAMPADD(SECOND, CAST(ROUND(duration_seconds) AS BIGINT), record_start) AS record_end
    FROM (
      SELECT r.*,
             ROW_NUMBER() OVER (
               PARTITION BY _userId, record_start
               -- the most recently created first, as for every other record type (the duplicate
               -- records rule of the Test Methods), then the longest, then the first name: records that agree on
               -- all three agree on every column this staging reads
               ORDER BY created_timestamp DESC, duration_seconds DESC, record_name ASC NULLS LAST
             ) AS record_rank
      FROM exs_records r
      WHERE record_start IS NOT NULL
        AND duration_seconds > 0
    )
    WHERE record_rank = 1
    """


def merged_sessions_sql():
    """§7.2: overlapping records merged into sessions. A record opens a new session when it
    starts at or after the latest end of the user's earlier records, so a record that only
    touches the one before stays apart, and overlap is followed along a chain."""
    return """
    CREATE OR REPLACE TEMP VIEW exs_records_in_sessions AS
    WITH flagged AS (
      SELECT k.*,
             CASE
               WHEN MAX(record_end) OVER (
                      PARTITION BY _userId ORDER BY record_start
                      ROWS BETWEEN UNBOUNDED PRECEDING AND 1 PRECEDING) > record_start
               THEN 0 ELSE 1
             END AS opens_session
      FROM exs_kept_records k
    )
    SELECT f.*,
           SUM(opens_session) OVER (
             PARTITION BY _userId ORDER BY record_start
             ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) AS session_number
    FROM flagged f
    """


def sessions_sql():
    """§7.2: one row per session, with the activity type of its longest record."""
    return """
    CREATE OR REPLACE TEMP VIEW exs_sessions AS
    WITH ranked AS (
      SELECT r.*,
             ROW_NUMBER() OVER (
               PARTITION BY _userId, session_number
               -- the longest record, then the earliest, then the first name
               ORDER BY duration_seconds DESC, record_start ASC, record_name ASC NULLS LAST
             ) AS length_rank
      FROM exs_records_in_sessions r
    )
    SELECT
      _userId,
      MIN(record_start)                                                AS session_start,
      MAX(record_end)                                                  AS session_end,
      COUNT(*)                                                         AS records,
      MAX(CASE WHEN length_rank = 1 THEN activity_type END)            AS activity_type
    FROM ranked
    GROUP BY _userId, session_number
    """


def record_counts_sql(output_table, day_cohort_table=DAY_COHORT_TABLE):
    """The record counts of the flow (Table 8.1a) for each Loop user with a workout record."""
    return f"""
    CREATE OR REPLACE TABLE {output_table} AS
    WITH users AS (SELECT DISTINCT _userId, diagnosis_group, is_primary_diagnosis FROM {day_cohort_table}),
    records AS (
      SELECT _userId,
             COUNT(*)                                                                  AS records,
             SUM(CASE WHEN record_start IS NOT NULL THEN 1 ELSE 0 END)                 AS records_with_start,
             SUM(CASE WHEN record_start IS NOT NULL AND duration_seconds IS NULL THEN 1 ELSE 0 END)
                                                                                       AS records_with_no_readable_duration,
             SUM(CASE WHEN record_start IS NOT NULL AND duration_seconds <= 0 THEN 1 ELSE 0 END)
                                                                                       AS records_with_duration_not_positive,
             SUM(CASE WHEN record_start IS NOT NULL AND duration_seconds > 0 THEN 1 ELSE 0 END)
                                                                                       AS records_with_start_and_duration
      FROM exs_records
      GROUP BY _userId
    ),
    kept AS (SELECT _userId, COUNT(*) AS records_after_duplicates FROM exs_kept_records GROUP BY _userId),
    sessions AS (
      SELECT _userId, COUNT(*) AS sessions, SUM(CASE WHEN records > 1 THEN 1 ELSE 0 END) AS sessions_of_several_records
      FROM exs_sessions GROUP BY _userId
    )
    SELECT u._userId, u.diagnosis_group, u.is_primary_diagnosis,
           r.records, r.records_with_start, r.records_with_no_readable_duration,
           r.records_with_duration_not_positive, r.records_with_start_and_duration,
           COALESCE(k.records_after_duplicates, 0)    AS records_after_duplicates,
           COALESCE(s.sessions, 0)                    AS sessions,
           COALESCE(s.sessions_of_several_records, 0) AS sessions_of_several_records
    FROM users u
    INNER JOIN records r ON u._userId = r._userId
    LEFT JOIN kept k ON u._userId = k._userId
    LEFT JOIN sessions s ON u._userId = s._userId
    """


def sessions_table_sql(output_table, bddp_table, day_cohort_table=DAY_COHORT_TABLE, overrides_table=OVERRIDES_TABLE,
                       cbg_table=CBG_TABLE):
    """§7.2 to §7.6: the cohort table."""
    preset_types = _quoted(EXERCISE_PRESET_TYPES)
    not_loop_types = _quoted(EXERCISE_OVERRIDE_TYPES_NOT_LOOP)
    lookback = EXERCISE_LOOKBACK_MINUTES
    return f"""
    CREATE OR REPLACE TABLE {output_table} AS
    WITH
    users AS (SELECT DISTINCT _userId, diagnosis_group, is_primary_diagnosis FROM {day_cohort_table}),
    sessions AS (
      SELECT s.*,
             CAST(s.session_start AS DATE)                                                AS session_day,
             (UNIX_TIMESTAMP(s.session_end) - UNIX_TIMESTAMP(s.session_start)) / 60.0      AS duration_minutes,
             LAG(s.session_end) OVER (PARTITION BY s._userId ORDER BY s.session_start)    AS previous_session_end,
             LEAD(s.session_start) OVER (PARTITION BY s._userId ORDER BY s.session_start) AS next_session_start,
             TIMESTAMPADD(MINUTE, -{lookback}, s.session_start)                           AS lookback_start,
             TIMESTAMPADD(MINUTE, {EXERCISE_AFTER_WINDOW_MINUTES}, s.session_end)         AS after_window_end
      FROM exs_sessions s
    ),
    -- §7.5: the overrides near each session; at most one preset or custom override is in effect
    -- at a time, because the next one ends the one before (export_exercise_overrides.py); a
    -- pre-meal override runs on its own track and can be in effect with one
    near AS (
      SELECT s._userId, s.session_start, s.session_end, s.lookback_start, s.after_window_end,
             o.override_time, o.effective_end, o.override_type, o.override_kind, o.insulin_needs_percent,
             o.has_own_target, o.target_low_mgdl, o.target_high_mgdl, o.stated_duration_seconds
      FROM sessions s
      INNER JOIN {overrides_table} o
        ON o._userId = s._userId
       AND o.override_time < s.after_window_end
       AND o.effective_end > s.lookback_start
       -- an override of no length (recorded after the end of the data) is never in effect
       AND o.effective_end > o.override_time
    ),
    override_summary AS (
      SELECT _userId, session_start,
        -- the preset or custom override in effect at the start
        MAX_BY(STRUCT(override_time, effective_end, override_kind, insulin_needs_percent, has_own_target,
                      target_low_mgdl, target_high_mgdl, stated_duration_seconds),
               CASE WHEN override_type IN ({preset_types}) AND override_time <= session_start
                         AND effective_end > session_start THEN override_time END)        AS at_start,
        -- the first preset or custom override to start after the start and before the end
        MIN_BY(STRUCT(override_time, effective_end, override_kind, insulin_needs_percent, has_own_target,
                      target_low_mgdl, target_high_mgdl, stated_duration_seconds),
               CASE WHEN override_type IN ({preset_types}) AND override_time > session_start
                         AND override_time < session_end THEN override_time END)         AS started_during,
        -- the last preset or custom override to end in the lookback before the start
        MAX_BY(STRUCT(override_time, effective_end, override_kind, insulin_needs_percent, has_own_target,
                      target_low_mgdl, target_high_mgdl, stated_duration_seconds),
               CASE WHEN override_type IN ({preset_types}) AND effective_end > lookback_start
                         AND effective_end <= session_start THEN effective_end END)      AS ended_before,
        MAX(CASE WHEN override_type = '{EXERCISE_PREMEAL_TYPE}' AND override_time < session_end
                 THEN 1 ELSE 0 END) = 1                                                  AS has_premeal_override,
        -- §7.9: a pre-meal override in effect at some time in the session window; while one runs,
        -- Loop uses the pre-meal range as the target in place of a preset's
        MAX(CASE WHEN override_type = '{EXERCISE_PREMEAL_TYPE}' AND override_time < session_end
                      AND effective_end > session_start
                 THEN 1 ELSE 0 END) = 1                                                  AS has_premeal_in_session,
        MAX(CASE WHEN override_time < session_end THEN 1 ELSE 0 END) = 1                  AS has_any_override,
        MAX(CASE WHEN override_time >= session_end AND override_time < after_window_end
                 THEN 1 ELSE 0 END) = 1                                                  AS has_override_start_after
      FROM near
      GROUP BY _userId, session_start
    ),
    -- data check 8.4a: records of the override types that are not from Loop, by their start
    not_loop AS (
      SELECT s._userId, s.session_start, COUNT(*) AS not_loop_override_records
      FROM sessions s
      INNER JOIN (
        SELECT _userId, TRY_CAST(time_string AS TIMESTAMP) AS record_time
        FROM {bddp_table}
        WHERE type = 'deviceEvent' AND subType = 'pumpSettingsOverride' AND overrideType IN ({not_loop_types})
      ) n
        ON n._userId = s._userId AND n.record_time >= s.lookback_start AND n.record_time < s.session_end
      GROUP BY s._userId, s.session_start
    ),
    -- §7.6: the latest plausible reading up to and including the start, and the end
    starting AS (
      SELECT s._userId, s.session_start,
             MAX_BY(c.cbg_mg_dl, c.cbg_timestamp) AS starting_glucose, MAX(c.cbg_timestamp) AS starting_glucose_time
      FROM sessions s
      INNER JOIN {cbg_table} c
        ON c._userId = s._userId AND c.is_plausible
       AND c.cbg_timestamp >= TIMESTAMPADD(MINUTE, -{EXERCISE_GLUCOSE_LOOKBACK_MINUTES}, s.session_start)
       AND c.cbg_timestamp <= s.session_start
      GROUP BY s._userId, s.session_start
    ),
    ending AS (
      SELECT s._userId, s.session_start,
             MAX_BY(c.cbg_mg_dl, c.cbg_timestamp) AS ending_glucose, MAX(c.cbg_timestamp) AS ending_glucose_time
      FROM sessions s
      INNER JOIN {cbg_table} c
        ON c._userId = s._userId AND c.is_plausible
       AND c.cbg_timestamp >= TIMESTAMPADD(MINUTE, -{EXERCISE_GLUCOSE_LOOKBACK_MINUTES}, s.session_end)
       AND c.cbg_timestamp <= s.session_end
      GROUP BY s._userId, s.session_start
    ),
    carbohydrate AS (
      SELECT s._userId, s.session_start, SUM(e.carb_grams) AS carbohydrate_grams, COUNT(*) AS carbohydrate_entries
      FROM sessions s
      INNER JOIN {carb_entries_sql(bddp_table)} e
        ON e._userId = s._userId
       AND e.carb_timestamp >= TIMESTAMPADD(MINUTE, -{EXERCISE_CARBOHYDRATE_LOOKBACK_MINUTES}, s.session_start)
       AND e.carb_timestamp < s.session_end
      GROUP BY s._userId, s.session_start
    ),
    assembled AS (
      SELECT
        s._userId,
        u.diagnosis_group,
        u.is_primary_diagnosis,
        s.session_start,
        s.session_end,
        s.session_day,
        s.duration_minutes,
        s.records,
        s.activity_type,
        CASE WHEN s.duration_minutes < {EXERCISE_DURATION_BAND_SHORT_BELOW_MINUTES} THEN '{EXERCISE_DURATION_BAND_SHORT}'
             WHEN s.duration_minutes < {EXERCISE_DURATION_BAND_LONG_FROM_MINUTES} THEN '{EXERCISE_DURATION_BAND_MIDDLE}'
             ELSE '{EXERCISE_DURATION_BAND_LONG}' END                                               AS duration_band,
        -- §7.3 criteria, with their evidence
        d.dosing_strategy,
        d.loop_version_int,
        d._userId IS NOT NULL                                                             AS is_day_in_day_table,
        COALESCE(d.is_eligible_dosing_day, FALSE)                                         AS is_eligible_dosing_day,
        COALESCE(d.is_loop_3_day, FALSE)                                                  AS is_override_recording_day,
        s.duration_minutes >= {EXERCISE_MINIMUM_MINUTES}
          AND s.duration_minutes <= {EXERCISE_MAXIMUM_MINUTES}                            AS passes_duration,
        s.previous_session_end,
        (s.previous_session_end IS NULL OR s.previous_session_end <= s.lookback_start)    AS is_isolated,
        -- §7.5 the overrides
        o.at_start, o.started_during, o.ended_before,
        COALESCE(o.has_premeal_override, FALSE)                                           AS has_premeal_override,
        COALESCE(o.has_premeal_in_session, FALSE)                                         AS has_premeal_in_session,
        COALESCE(o.has_any_override, FALSE)                                               AS has_any_override,
        COALESCE(o.has_override_start_after, FALSE)                                       AS has_override_start_after,
        COALESCE(n.not_loop_override_records, 0)                                          AS not_loop_override_records,
        -- §7.6 the after window and the glucose and carbohydrate measures
        s.next_session_start,
        (s.next_session_start IS NULL OR s.next_session_start >= s.after_window_end)      AS has_no_session_after,
        g.starting_glucose,
        e.ending_glucose,
        e.ending_glucose_time > g.starting_glucose_time                                   AS has_distinct_ending_reading,
        COALESCE(c.carbohydrate_grams, 0)                                                 AS carbohydrate_grams,
        COALESCE(c.carbohydrate_entries, 0)                                               AS carbohydrate_entries
      FROM sessions s
      INNER JOIN users u ON u._userId = s._userId
      LEFT JOIN {day_cohort_table} d ON d._userId = s._userId AND d.day = s.session_day
      LEFT JOIN override_summary o ON o._userId = s._userId AND o.session_start = s.session_start
      LEFT JOIN not_loop n ON n._userId = s._userId AND n.session_start = s.session_start
      LEFT JOIN starting g ON g._userId = s._userId AND g.session_start = s.session_start
      LEFT JOIN ending e ON e._userId = s._userId AND e.session_start = s.session_start
      LEFT JOIN carbohydrate c ON c._userId = s._userId AND c.session_start = s.session_start
    )
    SELECT
      a._userId, a.diagnosis_group, a.is_primary_diagnosis,
      a.session_start, a.session_end, a.session_day, a.duration_minutes, a.duration_band, a.records, a.activity_type,
      a.dosing_strategy, a.loop_version_int, a.is_day_in_day_table,
      a.is_eligible_dosing_day, a.is_override_recording_day, a.passes_duration, a.previous_session_end, a.is_isolated,
      -- §7.5 the exposure group, by the order of precedence
      CASE
        WHEN a.at_start IS NOT NULL       THEN '{EXERCISE_GROUP_AT_START}'
        WHEN a.started_during IS NOT NULL THEN '{EXERCISE_GROUP_STARTED_DURING}'
        WHEN a.ended_before IS NOT NULL   THEN '{EXERCISE_GROUP_ENDED_BEFORE}'
        WHEN a.has_premeal_override       THEN '{EXERCISE_GROUP_PREMEAL_ONLY}'
        WHEN NOT a.has_any_override       THEN '{EXERCISE_GROUP_NONE}'
      END                                                                                 AS exposure_group,
      -- the preset in effect at the start
      a.at_start.override_kind                                                            AS at_start_kind,
      a.at_start.insulin_needs_percent                                                    AS at_start_insulin_needs_percent,
      a.at_start.has_own_target                                                           AS at_start_has_own_target,
      a.at_start.target_low_mgdl                                                          AS at_start_target_low_mgdl,
      a.at_start.target_high_mgdl                                                         AS at_start_target_high_mgdl,
      a.at_start.stated_duration_seconds / 3600.0                                         AS at_start_programmed_hours,
      (UNIX_TIMESTAMP(a.session_start) - UNIX_TIMESTAMP(a.at_start.override_time)) / 60.0 AS at_start_lead_minutes,
      (UNIX_TIMESTAMP(LEAST(a.at_start.effective_end, a.session_end)) - UNIX_TIMESTAMP(a.session_start))
        / {SESSION_SECONDS_OR_NULL}               AS at_start_share_of_session,
      -- the first preset started during
      a.started_during.override_kind                                                      AS during_kind,
      a.started_during.insulin_needs_percent                                              AS during_insulin_needs_percent,
      a.started_during.has_own_target                                                     AS during_has_own_target,
      a.started_during.target_low_mgdl                                                    AS during_target_low_mgdl,
      a.started_during.target_high_mgdl                                                   AS during_target_high_mgdl,
      a.started_during.stated_duration_seconds / 3600.0                                   AS during_programmed_hours,
      (UNIX_TIMESTAMP(a.started_during.override_time) - UNIX_TIMESTAMP(a.session_start)) / 60.0
                                                                                          AS during_minutes_from_start,
      (UNIX_TIMESTAMP(a.started_during.override_time) - UNIX_TIMESTAMP(a.session_start))
        / {SESSION_SECONDS_OR_NULL}               AS during_share_elapsed,
      (UNIX_TIMESTAMP(a.started_during.override_time) - UNIX_TIMESTAMP(a.session_start))
        <= {EXERCISE_EARLY_START_MINUTES} * 60                                            AS during_started_early,
      (UNIX_TIMESTAMP(LEAST(a.started_during.effective_end, a.session_end)) - UNIX_TIMESTAMP(a.started_during.override_time))
        / {SESSION_SECONDS_OR_NULL}               AS during_share_of_session,
      -- the last preset that ended before the start
      a.ended_before.override_kind                                                        AS before_kind,
      a.ended_before.insulin_needs_percent                                                AS before_insulin_needs_percent,
      a.ended_before.has_own_target                                                       AS before_has_own_target,
      a.ended_before.target_low_mgdl                                                      AS before_target_low_mgdl,
      a.ended_before.target_high_mgdl                                                     AS before_target_high_mgdl,
      a.ended_before.stated_duration_seconds / 3600.0                                     AS before_programmed_hours,
      (UNIX_TIMESTAMP(a.session_start) - UNIX_TIMESTAMP(a.ended_before.effective_end)) / 60.0
                                                                                          AS before_minutes_ended_before_start,
      (UNIX_TIMESTAMP(a.session_start) - UNIX_TIMESTAMP(a.ended_before.override_time)) / 60.0
                                                                                          AS before_minutes_started_before_start,
      a.has_premeal_override, a.has_premeal_in_session, a.has_any_override, a.not_loop_override_records,
      a.has_no_session_after, a.has_override_start_after,
      (a.has_no_session_after AND NOT a.has_override_start_after)                        AS is_after_window_analyzed,
      a.starting_glucose,
      CASE WHEN a.has_distinct_ending_reading THEN a.ending_glucose END                  AS ending_glucose,
      a.carbohydrate_grams, a.carbohydrate_entries,
      -- the population (§7.3); the diagnosis group is not a criterion
      (a.is_eligible_dosing_day AND a.is_override_recording_day AND a.passes_duration AND a.is_isolated)
                                                                                          AS in_exercise_population
    FROM assembled a
    """


def override_recording_sql(output_table, bddp_table, overrides_table=OVERRIDES_TABLE, day_table=DAY_TABLE,
                           day_cohort_table=DAY_COHORT_TABLE):
    """Data check 8.4a: the override records of the three types by the Loop version of their
    day, and the records of the types that are not from Loop, with their users. Each group also
    counts its records with no duration (Loop writes none for an override set to run until it is
    turned off; such a record runs to the next override of its track or the end of the data) and
    its records that carry insulin needs or an own target (above zero for a type not from Loop is
    reviewed, because the records of those types are left out as carrying no settings)."""
    not_loop_types = _quoted(EXERCISE_OVERRIDE_TYPES_NOT_LOOP)
    return f"""
    CREATE OR REPLACE TABLE {output_table} AS
    WITH loop_types AS (
      SELECT o._userId, o.override_type AS record_type,
             CASE WHEN r._userId IS NULL THEN '{EXERCISE_VERSION_NO_DAY}'
                  WHEN r.version_int IS NULL OR r.version_int = 0 THEN '{EXERCISE_VERSION_NONE}'
                  WHEN r.version_int < {LOOP_3_MIN_VERSION_INT} THEN '{EXERCISE_VERSION_BEFORE_LOOP_3}'
                  ELSE '{EXERCISE_VERSION_LOOP_3}' END AS version_class,
             o.stated_duration_seconds IS NULL                                AS has_no_duration,
             (o.has_needs_factor OR o.has_own_target)                         AS has_settings
      FROM {overrides_table} o
      LEFT JOIN {day_table} r ON r._userId = o._userId AND r.day = o.override_day
    ),
    other_types AS (
      SELECT b._userId, b.overrideType AS record_type, '{EXERCISE_VERSION_NOT_LOOP_TYPE}' AS version_class,
             TRY_CAST(b.duration AS BIGINT) IS NULL                           AS has_no_duration,
             (COALESCE(TRY_CAST(b.basalRateScaleFactor AS DOUBLE) > 0, FALSE)
              OR {setting_mgdl_sql('bgTarget:low')} IS NOT NULL
              OR {setting_mgdl_sql('bgTarget:high')} IS NOT NULL)              AS has_settings
      FROM {bddp_table} b
      WHERE b.type = 'deviceEvent' AND b.subType = 'pumpSettingsOverride' AND b.overrideType IN ({not_loop_types})
    ),
    every_record AS (SELECT * FROM loop_types UNION ALL SELECT * FROM other_types),
    users AS (SELECT DISTINCT _userId, diagnosis_group FROM {day_cohort_table})
    SELECT u.diagnosis_group, e.record_type, e.version_class, COUNT(*) AS records, COUNT(DISTINCT e._userId) AS users,
           SUM(CASE WHEN e.has_no_duration THEN 1 ELSE 0 END)               AS records_with_no_duration,
           SUM(CASE WHEN e.has_settings THEN 1 ELSE 0 END)                  AS records_with_settings
    FROM every_record e
    INNER JOIN users u ON u._userId = e._userId
    GROUP BY u.diagnosis_group, e.record_type, e.version_class
    """


def run(spark, sessions_table=SESSIONS_TABLE, record_counts_table=RECORD_COUNTS_TABLE,
        override_recording_table=OVERRIDE_RECORDING_TABLE, bddp_table=DEVICE_DATA_TABLE,
        day_cohort_table=DAY_COHORT_TABLE, overrides_table=OVERRIDES_TABLE, day_table=DAY_TABLE, cbg_table=CBG_TABLE):
    for statement in (workout_records_sql(bddp_table), deduplicated_records_sql(), merged_sessions_sql(),
                      sessions_sql(), record_counts_sql(record_counts_table, day_cohort_table),
                      sessions_table_sql(sessions_table, bddp_table, day_cohort_table, overrides_table, cbg_table),
                      override_recording_sql(override_recording_table, bddp_table, overrides_table, day_table,
                                             day_cohort_table)):
        spark.sql(statement)
    return spark.table(sessions_table)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--sessions-table", default=SESSIONS_TABLE)
    parser.add_argument("--record-counts-table", default=RECORD_COUNTS_TABLE)
    parser.add_argument("--override-recording-table", default=OVERRIDE_RECORDING_TABLE)
    parser.add_argument("--bddp-table", default=DEVICE_DATA_TABLE)
    arguments, _ = parser.parse_known_args()
    run(spark, arguments.sessions_table, arguments.record_counts_table,  # type: ignore[name-defined]  # noqa: F821
        arguments.override_recording_table, arguments.bddp_table)

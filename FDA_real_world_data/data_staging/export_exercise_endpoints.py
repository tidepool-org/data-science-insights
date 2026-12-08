"""The glycemic endpoints of the exercise sessions (the exercise presets plan, §7.6 and §7.7).

Read:
  exercise_sessions   the sessions of the population (in_exercise_population), every diagnosis
                      group (export_exercise_sessions.py)
  loop_cbg            the glucose readings; only plausible readings are used

Done:
  1. Two windows per session (§7.6): the session window [start, end) and the after window
     [end, end + EXERCISE_AFTER_WINDOW_MINUTES). The after window is computed for every session
     and carries the session's is_after_window_analyzed, which the analyses select on.
  2. The plausible readings of each window, joined day by day as the dose-response episodes
     join theirs (export_dose_response_episodes.py), so a window crossing midnight is whole.
  3. The endpoints of the shared function compute_glycemic_endpoints over each window's
     readings, events detected within the window (§7.7); the lowest reading; whether any
     reading is below range, which is a time below range above zero; and the coverage
     criterion: at least MIN_CGM_COVERAGE of the whole CGM_SAMPLE_SECONDS intervals in the
     window's length. A window with no reading has a row with zero readings and is not covered.
  4. The glucose trace of Figure 8.2c: for each user and exposure group, the mean of the
     plausible readings in each step of CGM_SAMPLE_SECONDS from EXERCISE_GLUCOSE_LOOKBACK_MINUTES
     before a session's start to EXERCISE_AFTER_WINDOW_MINUTES after it, over the user's sessions
     of the group whose session window is covered.

Produced:
  dev.fda_510k_rwd.glycemic_endpoints_exercise_sessions   one row per session and window:
      _userId, session_start, window_name, window_minutes, expected_readings, cbg_count, is_covered,
      tbr_very_low, tbr, tir, tar, tar_very_high, mean_glucose, cv, hypo_events, lowest_glucose,
      has_reading_below_range
  dev.fda_510k_rwd.exercise_glucose_trace                 one row per user, exposure group, and
      step: _userId, diagnosis_group, exposure_group, minutes_from_start, mean_glucose, readings, sessions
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
    CGM_SAMPLE_SECONDS,
    EXERCISE_AFTER_WINDOW_MINUTES,
    EXERCISE_GLUCOSE_LOOKBACK_MINUTES,
    EXERCISE_WINDOW_AFTER,
    EXERCISE_WINDOW_SESSION,
    MIN_CGM_COVERAGE,
)
from compute_glycemic_endpoints import compute_glycemic_endpoints  # noqa: E402

CATALOG = "dev.fda_510k_rwd"
SESSIONS_TABLE = f"{CATALOG}.exercise_sessions"
CBG_TABLE = f"{CATALOG}.loop_cbg"
ENDPOINTS_TABLE = f"{CATALOG}.glycemic_endpoints_exercise_sessions"
TRACE_TABLE = f"{CATALOG}.exercise_glucose_trace"



def windows_sql(sessions_table):
    return f"""
    CREATE OR REPLACE TEMP VIEW exe_windows AS
    SELECT _userId, session_start, '{EXERCISE_WINDOW_SESSION}' AS window_name, session_start AS window_start, session_end AS window_end
    FROM {sessions_table} WHERE in_exercise_population
    UNION ALL
    SELECT _userId, session_start, '{EXERCISE_WINDOW_AFTER}' AS window_name, session_end AS window_start,
           TIMESTAMPADD(MINUTE, {EXERCISE_AFTER_WINDOW_MINUTES}, session_end) AS window_end
    FROM {sessions_table} WHERE in_exercise_population
    """


def window_readings_sql(cbg_table):
    return f"""
    CREATE OR REPLACE TEMP VIEW exe_window_readings AS
    WITH window_days AS (
      SELECT w.*, EXPLODE(SEQUENCE(CAST(window_start AS DATE),
                                   CAST(window_end - INTERVAL '1' SECOND AS DATE))) AS window_day
      FROM exe_windows w
    )
    SELECT w._userId, w.session_start, w.window_name, c.cbg_mg_dl, c.cbg_timestamp
    FROM window_days w
    INNER JOIN {cbg_table} c
      ON c._userId = w._userId
     AND CAST(c.cbg_timestamp AS DATE) = w.window_day
     AND c.is_plausible
     AND c.cbg_timestamp >= w.window_start
     AND c.cbg_timestamp <  w.window_end
    """


def endpoints_table_sql(output_table):
    return f"""
    CREATE OR REPLACE TABLE {output_table} AS
    WITH lowest AS (
      SELECT _userId, session_start, window_name, MIN(cbg_mg_dl) AS lowest_glucose
      FROM exe_window_readings GROUP BY _userId, session_start, window_name
    )
    SELECT
      w._userId, w.session_start, w.window_name,
      (UNIX_TIMESTAMP(w.window_end) - UNIX_TIMESTAMP(w.window_start)) / 60.0                 AS window_minutes,
      FLOOR((UNIX_TIMESTAMP(w.window_end) - UNIX_TIMESTAMP(w.window_start)) / {CGM_SAMPLE_SECONDS}) AS expected_readings,
      COALESCE(e.cbg_count, 0)                                                                AS cbg_count,
      COALESCE(e.cbg_count, 0) >= {MIN_CGM_COVERAGE}
        * FLOOR((UNIX_TIMESTAMP(w.window_end) - UNIX_TIMESTAMP(w.window_start)) / {CGM_SAMPLE_SECONDS})
        AND COALESCE(e.cbg_count, 0) > 0                                                     AS is_covered,
      e.tbr_very_low, e.tbr, e.tir, e.tar, e.tar_very_high, e.mean_glucose, e.cv,
      COALESCE(e.hypo_events, 0)                                                              AS hypo_events,
      l.lowest_glucose,
      CASE WHEN e.cbg_count > 0 THEN e.tbr > 0 END                                            AS has_reading_below_range
    FROM exe_windows w
    LEFT JOIN exe_endpoints e ON e._userId = w._userId AND e.session_start = w.session_start AND e.window_name = w.window_name
    LEFT JOIN lowest l ON l._userId = w._userId AND l.session_start = w.session_start AND l.window_name = w.window_name
    """


def trace_table_sql(output_table, sessions_table, cbg_table, endpoints_table):
    step = CGM_SAMPLE_SECONDS
    return f"""
    CREATE OR REPLACE TABLE {output_table} AS
    WITH traced AS (
      SELECT s._userId, s.diagnosis_group, s.exposure_group, s.session_start,
             TIMESTAMPADD(MINUTE, -{EXERCISE_GLUCOSE_LOOKBACK_MINUTES}, s.session_start) AS trace_start,
             TIMESTAMPADD(MINUTE, {EXERCISE_AFTER_WINDOW_MINUTES}, s.session_start)       AS trace_end
      FROM {sessions_table} s
      INNER JOIN {endpoints_table} e
        ON e._userId = s._userId AND e.session_start = s.session_start AND e.window_name = '{EXERCISE_WINDOW_SESSION}'
      WHERE s.in_exercise_population AND e.is_covered
    ),
    trace_days AS (
      SELECT t.*, EXPLODE(SEQUENCE(CAST(trace_start AS DATE), CAST(trace_end - INTERVAL '1' SECOND AS DATE))) AS trace_day
      FROM traced t
    ),
    readings AS (
      SELECT t._userId, t.diagnosis_group, t.exposure_group, t.session_start, c.cbg_mg_dl,
             -- the step of the reading, in minutes from the start: the floor of its offset to the step
             CAST(FLOOR((UNIX_TIMESTAMP(c.cbg_timestamp) - UNIX_TIMESTAMP(t.session_start)) / {step}) * {step} / 60 AS INT)
               AS minutes_from_start
      FROM trace_days t
      INNER JOIN {cbg_table} c
        ON c._userId = t._userId AND CAST(c.cbg_timestamp AS DATE) = t.trace_day AND c.is_plausible
       AND c.cbg_timestamp >= t.trace_start AND c.cbg_timestamp < t.trace_end
    )
    SELECT _userId, diagnosis_group, exposure_group, minutes_from_start,
           AVG(cbg_mg_dl) AS mean_glucose, COUNT(*) AS readings, COUNT(DISTINCT session_start) AS sessions
    FROM readings
    GROUP BY _userId, diagnosis_group, exposure_group, minutes_from_start
    """


def run(spark, sessions_table=SESSIONS_TABLE, cbg_table=CBG_TABLE, endpoints_table=ENDPOINTS_TABLE,
        trace_table=TRACE_TABLE):
    spark.sql(windows_sql(sessions_table))
    spark.sql(window_readings_sql(cbg_table))
    readings = spark.table("exe_window_readings")
    compute_glycemic_endpoints(spark, readings.select("_userId", "session_start", "window_name", "cbg_mg_dl", "cbg_timestamp"),
                               group_cols=["_userId", "session_start", "window_name"]).createOrReplaceTempView("exe_endpoints")
    spark.sql(endpoints_table_sql(endpoints_table))
    spark.sql(trace_table_sql(trace_table, sessions_table, cbg_table, endpoints_table))
    return spark.table(endpoints_table)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--sessions-table", default=SESSIONS_TABLE)
    parser.add_argument("--cbg-table", default=CBG_TABLE)
    parser.add_argument("--endpoints-table", default=ENDPOINTS_TABLE)
    parser.add_argument("--trace-table", default=TRACE_TABLE)
    arguments, _ = parser.parse_known_args()
    run(spark, arguments.sessions_table, arguments.cbg_table, arguments.endpoints_table,  # type: ignore[name-defined]  # noqa: F821
        arguments.trace_table)

import os
import sys

try:
    _HERE = os.path.dirname(os.path.abspath(__file__))
except NameError:
    _HERE = "/Workspace/Users/mark.connolly@tidepool.org/data-science-insights/FDA_real_world_data/data_staging"
if _HERE not in sys.path:
    sys.path.insert(0, _HERE)

from cohort_constants import (  # noqa: E402
    MIN_CBG_COUNT,
    age_gate_sql,
    age_years_sql,
    loop_version_gate_sql,
    years_with_diabetes_sql,
)
from export_pump_settings_in_effect import PUMP_SETTINGS_IN_EFFECT_TABLE, violations_in_effect_sql  # noqa: E402

CATALOG = "dev.fda_510k_rwd"

# PLN-1001 Analysis 6 (RPT-1001 Rev 02 §4.4): a 14-day segment of 100%
# autobolus use beginning at least 30 days after the user's first autobolus
# day. Every one of the 14 calendar days must be an autobolus day, so a day
# with no Loop dosing data fails the window (MC, 2026-10-30). Until then a
# window passed when every day that had dosing data was an autobolus day,
# however few such days there were, and it could start 28 days after the
# first autobolus day.
#
# The segment carries the highest Loop version of its 14 days
# (max_loop_version_int; NULL when no day's version parses), which
# export_stable_cohort.py judges with the Loop version gate (2026-12-03;
# until then this population had no version criterion). Until 2026-12-04 the
# earliest segment was the one kept whatever it passed: a later segment of the same user cannot be on a
# lower version or an earlier date.
SEGMENT_DAYS = 14
MIN_DAYS_AFTER_FIRST_AUTOBOLUS = 30


# The period kept for a user (2026-12-04, NMA decision D40; MC: "give a
# fallback for the stable"): the earliest candidate period that passes every
# criterion of the stable cohort (Loop version, age, glucose coverage, pump
# settings in effect), and the user's earliest candidate when none passes, so
# that the cohort flow still shows where such a user leaves. The criteria are
# judged here on every candidate with the expressions export_stable_cohort.py
# applies to the period kept, and that table remains the one the analyses
# read. Three columns record the choice:
#   candidate_periods       the user's candidate periods
#   period_number           the kept period's place among them by start date
#                           (1 = the earliest, the period kept before this rule)
#   passes_period_criteria  whether the kept period passes every criterion


def run(
    spark,
    output_table=f"{CATALOG}.stable_autobolus_segments",
    loop_recommendations_table=f"{CATALOG}.loop_recommendations",
    user_dates_table="dev.default.bddp_user_dates",
    user_gender_table="dev.default.user_gender",
    loop_cbg_table=f"{CATALOG}.loop_cbg",
    settings_table=PUMP_SETTINGS_IN_EFFECT_TABLE,
):
    age_years = age_years_sql("sc.segment_start", "d.dob")
    version_gate = loop_version_gate_sql("c.max_loop_version_int", "c.segment_end")
    age_gate = age_gate_sql("c.age_years")
    # The pump-settings guardrail violations in effect on any day of each candidate period.
    candidate_settings = violations_in_effect_sql(
        "SELECT _userId, segment_start AS unit_start, segment_end AS unit_end FROM candidates",
        settings_table)
    spark.sql(f"""
    --begin-sql
    CREATE OR REPLACE TABLE {output_table} AS

    WITH daily_flags AS (
      SELECT
        _userId,
        day,
        -- the day class of export_loop_recommendations.py
        is_autobolus_day AS is_autobolus,
        version_int
      FROM {loop_recommendations_table}
    ),

    first_autobolus AS (
      SELECT
        _userId,
        MIN(day) AS first_ab_day
      FROM daily_flags
      WHERE is_autobolus = 1
      GROUP BY _userId
    ),

    sliding_window AS (
      SELECT
        df._userId,
        df.day AS segment_end,
        DATE_SUB(df.day, {SEGMENT_DAYS - 1}) AS segment_start,
        fa.first_ab_day,

        SUM(df.is_autobolus) OVER w AS autobolus_days,
        COUNT(*) OVER w AS days_with_data,
        MAX(df.version_int) OVER w AS max_loop_version_int

      FROM daily_flags df
      LEFT JOIN first_autobolus fa ON df._userId = fa._userId
      WINDOW w AS (
        PARTITION BY df._userId
        ORDER BY df.day
        RANGE BETWEEN INTERVAL {SEGMENT_DAYS - 1} DAYS PRECEDING AND CURRENT ROW
      )
    ),

    scored AS (
      SELECT
        s._userId,
        s.segment_start,
        s.segment_end,
        s.first_ab_day,
        s.autobolus_days,
        s.days_with_data,
        s.max_loop_version_int,
        ROUND(s.days_with_data * 1.0 / {SEGMENT_DAYS}, 3) AS coverage,
        ROUND(s.autobolus_days * 1.0 / s.days_with_data, 4) AS autobolus_pct,
        DATEDIFF(s.segment_start, s.first_ab_day) AS days_since_first_ab

      FROM sliding_window s
    ),

    -- Every candidate period of every user: all 14 calendar days are autobolus
    -- days (loop_recommendations holds one row per user-day, so 14 autobolus
    -- rows in a 14-day range are 14 days), and the period starts at least 30
    -- days after the first autobolus day.
    candidates AS (
    SELECT
      sc._userId,
      sc.segment_start,
      sc.segment_end,
      sc.first_ab_day,
      sc.days_since_first_ab,
      sc.coverage,
      sc.autobolus_pct,
      sc.days_with_data,
      sc.max_loop_version_int,

      d.dob,
      d.diagnosis_date,
      g.gender,
      {age_years} AS age_years,
      {years_with_diabetes_sql("sc.segment_start", "d.diagnosis_date")} AS years_lwd

    FROM scored sc
    LEFT JOIN {user_dates_table} d ON sc._userId = d.userid
    LEFT JOIN {user_gender_table} g ON sc._userId = g.userid
    WHERE sc.autobolus_days = {SEGMENT_DAYS}
      AND sc.days_since_first_ab >= {MIN_DAYS_AFTER_FIRST_AUTOBOLUS}
    ),

    -- The plausible glucose readings of each candidate period, counted as
    -- export_cbg_from_stable.py and the endpoints count them for the period
    -- kept: every plausible reading dated from the period's first day to its
    -- last. Counted per day first, for the users with a candidate.
    day_readings AS (
      SELECT g._userId, CAST(g.cbg_timestamp AS DATE) AS day, COUNT(*) AS readings
      FROM {loop_cbg_table} g
      WHERE g.is_plausible
        AND g._userId IN (SELECT DISTINCT _userId FROM candidates)
      GROUP BY g._userId, CAST(g.cbg_timestamp AS DATE)
    ),

    candidate_readings AS (
      SELECT c._userId, c.segment_start, SUM(r.readings) AS cbg_count
      FROM candidates c
      INNER JOIN day_readings r
        ON r._userId = c._userId
       AND r.day BETWEEN c.segment_start AND c.segment_end
      GROUP BY c._userId, c.segment_start
    ),

    candidate_settings AS ({candidate_settings}),

    -- Each candidate judged on the criteria of the stable cohort.
    judged AS (
      SELECT
        c.*,
        ({version_gate})
          AND ({age_gate})
          AND COALESCE(r.cbg_count, 0) >= {MIN_CBG_COUNT}
          AND COALESCE(st.guardrail_violations_in_effect, 0) = 0 AS passes_period_criteria,
        ROW_NUMBER() OVER (PARTITION BY c._userId ORDER BY c.segment_start ASC) AS period_number,
        COUNT(*) OVER (PARTITION BY c._userId) AS candidate_periods
      FROM candidates c
      LEFT JOIN candidate_readings r
        ON c._userId = r._userId AND c.segment_start = r.segment_start
      LEFT JOIN candidate_settings st
        ON c._userId = st._userId AND c.segment_start = st.unit_start
    )

    -- The earliest candidate that passes, and the earliest candidate when none does.
    SELECT *
    FROM judged
    QUALIFY ROW_NUMBER() OVER (
      PARTITION BY _userId ORDER BY passes_period_criteria DESC, segment_start ASC
    ) = 1
    ORDER BY _userId, segment_start
    ;
    """)


if __name__ == "__main__":
    spark = spark  # type: ignore[name-defined]  # noqa: F841
    run(spark)

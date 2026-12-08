"""The glucose readings of the insulin class analysis's outcome days
(PLN-RFAI-0001 §7 and Appendix C; Test Methods, "Confirmed Insulin Class").

One row per plausible glucose reading of loop_cbg that falls on a day of
dosing_day_insulin_cohort with in_dosing_day_insulin_cohort (an eligible dosing
day with enough glucose coverage and one insulin brand):

    _userId, day, cbg_timestamp, cbg_mg_dl   the reading and its day
    dosing_strategy                          the day's dosing strategy
    insulin_class, insulin_type              the day's insulin class and brand
    age_band                                 the user's age band on the day

The reading's day is taken as export_ab_day_cohort.py takes it when it counts
a day's readings (cohort_constants.day_of_time_sql on cbg_timestamp), so the
readings kept here are the readings the coverage criterion counted. Implausible
readings (flagged upstream in loop_cbg) are dropped, as they are from that
count. A day-shifted build passes the same shift here as to the day cohort.

No criterion is applied here beyond the population column: the diagnosis group
is not read, and an analysis that selects by it joins the cohort table.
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

from cohort_constants import day_of_time_sql  # noqa: E402

CATALOG = "dev.fda_510k_rwd"

# The table written, and the two tables read (staging contract of 2026-12-05).
DOSING_DAY_INSULIN_CBG_TABLE = f"{CATALOG}.dosing_day_insulin_cbg"
LOOP_CBG_TABLE = f"{CATALOG}.loop_cbg"
DOSING_DAY_INSULIN_COHORT_TABLE = f"{CATALOG}.dosing_day_insulin_cohort"


def run(
    spark,
    output_table=DOSING_DAY_INSULIN_CBG_TABLE,
    loop_cbg_table=LOOP_CBG_TABLE,
    dosing_day_insulin_cohort_table=DOSING_DAY_INSULIN_COHORT_TABLE,
    day_shift_hours=0,
):
    # The day a glucose reading falls on, as the day cohort's coverage count
    # takes it.
    reading_day = day_of_time_sql("c.cbg_timestamp", day_shift_hours)

    # Read: the glucose readings and the dosing-day cohort table.
    # Do: keep the plausible readings whose day is in the population, and put
    # the day's dosing strategy, insulin class, insulin type, and age band on
    # each reading.
    # Produce: one row per reading kept.
    spark.sql(f"""
    --begin-sql
    CREATE OR REPLACE TABLE {output_table} AS

    WITH

    -- The days of the population, one row per (user, day).
    outcome_days AS (
      SELECT
        _userId,
        day,
        dosing_strategy,
        insulin_class,
        insulin_type,
        age_band
      FROM {dosing_day_insulin_cohort_table}
      WHERE in_dosing_day_insulin_cohort
    )

    SELECT
      c._userId,
      o.day,
      c.cbg_timestamp,
      c.cbg_mg_dl,
      o.dosing_strategy,
      o.insulin_class,
      o.insulin_type,
      o.age_band
    FROM {loop_cbg_table} c
    INNER JOIN outcome_days o
      ON o._userId = c._userId
     AND o.day = {reading_day}
    WHERE c.is_plausible
    ;
    """)


if __name__ == "__main__":
    spark = spark  # type: ignore[name-defined]  # noqa: F841

    _parser = argparse.ArgumentParser()
    _parser.add_argument("--output_table", default=DOSING_DAY_INSULIN_CBG_TABLE)
    _parser.add_argument("--loop_cbg_table", default=LOOP_CBG_TABLE)
    _parser.add_argument("--dosing_day_insulin_cohort_table", default=DOSING_DAY_INSULIN_COHORT_TABLE)
    _args, _ = _parser.parse_known_args()

    run(
        spark,
        output_table=_args.output_table,
        loop_cbg_table=_args.loop_cbg_table,
        dosing_day_insulin_cohort_table=_args.dosing_day_insulin_cohort_table,
    )

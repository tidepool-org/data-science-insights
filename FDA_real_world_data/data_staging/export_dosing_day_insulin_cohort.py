"""The dosing-day cohort table of the insulin class analysis (PLN-RFAI-0001 §7
and Appendix C; Test Methods, "Confirmed Insulin Class").

One row per row of ab_day_cohort, which is one row per (Loop user, observed
day) of the day table. No row is added and none is dropped. Every criterion is
a yes-or-no column, the diagnosis group is a column and never a filter, and the
population column comes last, so the analysis selects its days from this table
and applies no criterion of its own.

Read, never recomputed, from ab_day_cohort (export_ab_day_cohort.py):

    diagnosis_group, is_primary_diagnosis   the user's diagnosis group
    is_ab_day                               the day table's autobolus day
    is_version_eligible                     the Loop version criterion
    is_age_eligible                         the age criterion (a day with the
                                            date of birth unknown passes)
    is_settings_within_guardrails           the pump settings in effect
    cbg_day_count, is_coverage_ok           the day's plausible glucose
                                            readings and the coverage criterion

Read from the day table (export_loop_recommendations.py):

    is_temp_basal_day    the day table's temporary-basal day, as a boolean
    loop_version_int     the day's Loop version (version_int: the highest on a
                         plugin copy of a dose or on a Loop dosing decision
                         that day), NULL when the day has no version record

Read from insulin_type_by_day (export_insulin_type_by_day.py), which has a row
for a day with at least one branded dose:

    has_branded_dose     the day has a row there
    brand_count          distinct brands among the day's branded doses (0 for
                         a day with no row)
    branded_doses        the day's branded doses (0 for a day with no row)
    insulin_type         the day's brand (NULL for a day with no row)
    insulin_class        the class of that brand (NULL for a day with no row)
    is_single_brand_day  the day's branded doses carry one brand (FALSE for a
                         day with no row)
    inhaled_doses        the day's doses of an inhaled insulin (0 for a day
                         with no row)

Computed here:

    dosing_strategy      DOSING_STRATEGY_AUTOBOLUS on an autobolus day,
                         DOSING_STRATEGY_TEMP_BASAL on a temporary-basal day,
                         and NULL on a day of neither
    is_dosing_day        dosing_strategy IS NOT NULL
    is_eligible_dosing_day
                         is_dosing_day AND is_version_eligible AND
                         is_age_eligible AND is_settings_within_guardrails
    age_years            the age on the day (cohort_constants.age_years_sql on
                         the date of birth of dev.default.bddp_user_dates);
                         ab_day_cohort carries the age criterion and not the age
    age_band             cohort_constants.age_band_sql of that age;
                         AGE_BAND_UNKNOWN when the date of birth is unknown
    is_loop_3_day        loop_version_int is at least LOOP_3_MIN_VERSION_INT;
                         FALSE for a day with no version record. The days with
                         no branded dose are reported among these days, and
                         the days with no version record on their own line
                         (MC, 2026-12-07)
    has_inhaled_dose     inhaled_doses > 0. Such a day is not an outcome day:
                         insulin delivered outside the pump would enter the
                         day's outcomes (MC, 2026-12-07: "Should just exclude,
                         no? Like the whole day")
    in_dosing_day_insulin_cohort
                         is_eligible_dosing_day AND is_coverage_ok AND
                         is_single_brand_day AND NOT has_inhaled_dose (the
                         outcome day of the Test Methods)

After the table is written the script checks it and raises when:

    - the table does not have exactly the rows of ab_day_cohort (a join found
      more than one row for a day in the day table, in insulin_type_by_day, or
      in the dates of birth);
    - a day of ab_day_cohort has no row in the day table (the two tables were
      not built from the same day table, so the temporary-basal flag is
      missing);
    - a day is flagged both an autobolus day and a temporary-basal day.

The table stays written when a check raises, so the failing rows can be read.
It must not be used until the check passes.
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
    DOSING_STRATEGY_AUTOBOLUS,
    DOSING_STRATEGY_TEMP_BASAL,
    LOOP_3_MIN_VERSION_INT,
    age_band_sql,
    age_years_sql,
)

CATALOG = "dev.fda_510k_rwd"

# The table written, and the four tables read (staging contract of 2026-12-05).
DOSING_DAY_INSULIN_COHORT_TABLE = f"{CATALOG}.dosing_day_insulin_cohort"
AB_DAY_COHORT_TABLE = f"{CATALOG}.ab_day_cohort"
LOOP_RECOMMENDATIONS_TABLE = f"{CATALOG}.loop_recommendations"
INSULIN_TYPE_BY_DAY_TABLE = f"{CATALOG}.insulin_type_by_day"
# One row per user with the date of birth (`userid`, `dob`), the table
# export_ab_day_cohort.py reads for the age criterion.
USER_DATES_TABLE = "dev.default.bddp_user_dates"


def _row_count(spark, query):
    """The single count a `SELECT COUNT(*) AS row_count ...` query returns."""
    return int(spark.sql(query).collect()[0]["row_count"])


def check_dosing_day_insulin_cohort(spark, output_table, ab_day_cohort_table, loop_recommendations_table):
    """Read the written table and raise on a broken row count, a day with no
    row in the day table, or a day flagged with both dosing strategies."""
    cohort_rows = _row_count(spark, f"SELECT COUNT(*) AS row_count FROM {ab_day_cohort_table}")
    output_rows = _row_count(spark, f"SELECT COUNT(*) AS row_count FROM {output_table}")
    if output_rows != cohort_rows:
        raise ValueError(
            f"Row count check failed: {output_table} has {output_rows} rows and {ab_day_cohort_table} has "
            f"{cohort_rows}. The table must have one row per row of the day cohort. A join found more than "
            f"one row for a day in the day table, in the insulin type table, or in the dates of birth."
        )

    days_without_day_table_row = _row_count(spark, f"""
        SELECT COUNT(*) AS row_count
        FROM {ab_day_cohort_table} a
        LEFT JOIN {loop_recommendations_table} r
          ON r._userId = a._userId AND r.day = a.day
        WHERE r._userId IS NULL
    """)
    if days_without_day_table_row > 0:
        raise ValueError(
            f"Day table check failed: {days_without_day_table_row} day(s) of {ab_day_cohort_table} have no row "
            f"in {loop_recommendations_table}, so their temporary-basal flag is missing. The two tables must "
            f"come from the same build of the day table."
        )

    days_of_both_strategies = _row_count(spark, f"""
        SELECT COUNT(*) AS row_count
        FROM {output_table}
        WHERE is_ab_day AND is_temp_basal_day
    """)
    if days_of_both_strategies > 0:
        raise ValueError(
            f"Dosing strategy check failed: {days_of_both_strategies} day(s) of {output_table} are flagged both "
            f"an autobolus day and a temporary-basal day. A day has one dosing strategy or none."
        )


def run(
    spark,
    output_table=DOSING_DAY_INSULIN_COHORT_TABLE,
    ab_day_cohort_table=AB_DAY_COHORT_TABLE,
    loop_recommendations_table=LOOP_RECOMMENDATIONS_TABLE,
    insulin_type_by_day_table=INSULIN_TYPE_BY_DAY_TABLE,
    user_dates_table=USER_DATES_TABLE,
):
    # The age on the day is the one value this table computes from raw data:
    # the day cohort carries the age criterion and not the age.
    age_years = age_years_sql("a.day", "d.dob")
    age_band = age_band_sql("age_years")

    # Read: the day cohort (every Loop user-day, with its criteria), the day
    # table (the temporary-basal flag), the insulin type of each day with a
    # branded dose, and the dates of birth.
    # Do: left-join the three to the day cohort, name the day's dosing
    # strategy, and combine the carried criteria into the population column.
    # Produce: one row per row of the day cohort.
    spark.sql(f"""
    --begin-sql
    CREATE OR REPLACE TABLE {output_table} AS

    WITH

    -- The day cohort row for row, with the day table's temporary-basal flag,
    -- the day's insulin type, and the age on the day beside it. Each of the
    -- three tables joined has at most one row per key; the check after the
    -- table is written raises when one does not.
    joined AS (
      SELECT
        a._userId,
        a.day,
        a.diagnosis_group,
        a.is_primary_diagnosis,
        a.is_ab_day,
        COALESCE(r.is_temp_basal_day, 0) = 1 AS is_temp_basal_day,
        r.version_int AS loop_version_int,
        a.is_version_eligible,
        a.is_age_eligible,
        a.is_settings_within_guardrails,
        a.cbg_day_count,
        a.is_coverage_ok,
        t._userId IS NOT NULL AS has_branded_dose,
        COALESCE(t.brand_count, 0) AS brand_count,
        COALESCE(t.branded_doses, 0) AS branded_doses,
        t.insulin_type,
        t.insulin_class,
        COALESCE(t.is_single_brand_day, FALSE) AS is_single_brand_day,
        COALESCE(t.inhaled_doses, 0) AS inhaled_doses,
        {age_years} AS age_years
      FROM {ab_day_cohort_table} a
      LEFT JOIN {loop_recommendations_table} r
        ON r._userId = a._userId AND r.day = a.day
      LEFT JOIN {insulin_type_by_day_table} t
        ON t._userId = a._userId AND t.day = a.day
      LEFT JOIN {user_dates_table} d
        ON d.userid = a._userId
    ),

    -- The day's dosing strategy (NULL on a day of neither) and its age band.
    -- A day flagged with both strategies stops the script after the write.
    classified AS (
      SELECT
        *,
        CASE
          WHEN is_ab_day THEN '{DOSING_STRATEGY_AUTOBOLUS}'
          WHEN is_temp_basal_day THEN '{DOSING_STRATEGY_TEMP_BASAL}'
        END AS dosing_strategy,
        {age_band} AS age_band,
        COALESCE(loop_version_int >= {LOOP_3_MIN_VERSION_INT}, FALSE) AS is_loop_3_day,
        inhaled_doses > 0 AS has_inhaled_dose
      FROM joined
    ),

    -- The dosing day, and the dosing day that meets the version, age, and
    -- settings criteria the day cohort carries.
    eligible AS (
      SELECT
        *,
        dosing_strategy IS NOT NULL AS is_dosing_day,
        (dosing_strategy IS NOT NULL AND is_version_eligible AND is_age_eligible
          AND is_settings_within_guardrails) AS is_eligible_dosing_day
      FROM classified
    )

    SELECT
      _userId,
      day,
      diagnosis_group,
      is_primary_diagnosis,
      is_ab_day,
      is_temp_basal_day,
      dosing_strategy,
      is_dosing_day,
      is_version_eligible,
      loop_version_int,
      is_loop_3_day,
      is_age_eligible,
      is_settings_within_guardrails,
      is_eligible_dosing_day,
      cbg_day_count,
      is_coverage_ok,
      has_branded_dose,
      brand_count,
      branded_doses,
      insulin_type,
      insulin_class,
      is_single_brand_day,
      inhaled_doses,
      has_inhaled_dose,
      age_years,
      age_band,
      (is_eligible_dosing_day AND is_coverage_ok AND is_single_brand_day AND NOT has_inhaled_dose)
        AS in_dosing_day_insulin_cohort
    FROM eligible
    ;
    """)

    check_dosing_day_insulin_cohort(spark, output_table, ab_day_cohort_table, loop_recommendations_table)


if __name__ == "__main__":
    spark = spark  # type: ignore[name-defined]  # noqa: F841

    _parser = argparse.ArgumentParser()
    _parser.add_argument("--output_table", default=DOSING_DAY_INSULIN_COHORT_TABLE)
    _parser.add_argument("--ab_day_cohort_table", default=AB_DAY_COHORT_TABLE)
    _parser.add_argument("--loop_recommendations_table", default=LOOP_RECOMMENDATIONS_TABLE)
    _parser.add_argument("--insulin_type_by_day_table", default=INSULIN_TYPE_BY_DAY_TABLE)
    _parser.add_argument("--user_dates_table", default=USER_DATES_TABLE)
    _args, _ = _parser.parse_known_args()

    run(
        spark,
        output_table=_args.output_table,
        ab_day_cohort_table=_args.ab_day_cohort_table,
        loop_recommendations_table=_args.loop_recommendations_table,
        insulin_type_by_day_table=_args.insulin_type_by_day_table,
        user_dates_table=_args.user_dates_table,
    )

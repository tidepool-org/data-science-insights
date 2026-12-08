"""
Unit test for export_dosing_day_insulin_cohort.py.

Every input table is built by hand with the columns its own script writes.
The day cohort's criteria are typed as flags, because this staging reads them
and does not recompute them. Each case pins one thing:

  user_main, eight days from 2024-03-01, every day an adult's:
    day 0  an autobolus day, one brand, every criterion met: an outcome day
           with the autobolus strategy and the rapid-acting class
    day 1  a day of neither strategy: the strategy is NULL, the day is not a
           dosing day, and it is out of the population with every other
           criterion met
    day 2  an autobolus day failing the version criterion: the flag is
           carried and the day is out
    day 3  an autobolus day failing the settings criterion: carried, out
    day 4  an autobolus day failing coverage: an eligible dosing day, out
    day 5  an autobolus day with no row in the insulin type table: no branded
           dose, counts 0, type and class NULL, not single-brand, out
    day 6  an autobolus day with two brands: not single-brand, out, and the
           day's type and class still shown
    day 7  a temporary-basal day failing the version criterion: a dosing day,
           not an eligible one
  user_basal    a temporary-basal day, one ultra-rapid brand: an outcome day
                with the temporary-basal strategy
  user_apidra   an autobolus day of the brand not on the label: in the
                population, with its own class
  user_type2    a user of the type 2 group: the row is kept, the group is
                carried, the primary flag is false, and the day is in the
                population (the diagnosis group is a column, not a criterion)
  user_inhaled  an autobolus day of one brand that also has inhaled doses:
                every other criterion met, has_inhaled_dose, out (2026-12-07)
  user_no_version
                a temporary-basal day with no version record and no branded
                dose, as a day of Loop 2 is: not a Loop 3 day, out
  user_loop_2_version
                an autobolus day whose version is a Loop 2 build: not a Loop 3
                day, and its other columns as any day's
  Every other day carries a Loop 3 version and is a Loop 3 day.
  the ages, each an autobolus day on 2024-03-01 with the date of birth a
  counted number of days before it (the age is the days over 365.25, cut to
  one decimal):
    user_age_5_9   2191 days: 5.9, excluded by the age flag the day cohort
                   carries, and labelled below the first band
    user_age_6     2192 days: 6.0, the first band
    user_age_11_9  4382 days: 11.9, the first band
    user_age_12    4383 days: 12.0, the second band
    user_age_17_9  6574 days: 17.9, the second band
    user_age_18    6575 days: 18.0, the adult band
    user_no_dob    no row in the dates of birth: age NULL, the unknown band,
                   in the population (the age criterion passes upstream)
    user_null_dob  a row with a NULL date of birth: the same

The four raise conditions are each built from the same inputs with one table
replaced: a day flagged both autobolus and temporary basal; a day with two
rows in the day table; a user with two dates of birth; and a day of the day
cohort with no row in the day table.

Run on Databricks.
"""

import sys
from datetime import date, timedelta

import pandas as pd
from pyspark.sql import SparkSession  # type: ignore

import os
try:
    _here = os.path.dirname(os.path.abspath(__file__))
except NameError:
    # Databricks notebook-view of a .py file doesn't define __file__.
    _here = "/Workspace/Users/mark.connolly@tidepool.org/data-science-insights/FDA_real_world_data/testing/data_staging"
sys.path.insert(0, os.path.join(_here, "..", "..", "data_staging"))
sys.path.insert(0, os.path.join(_here, ".."))
from export_dosing_day_insulin_cohort import run  # type: ignore # noqa: E402
from staging_test_helpers import (  # noqa: E402
    TEST_SCHEMA,
    assert_row_count,
    read_test_output,
    teardown_test_tables,
)

spark = SparkSession.builder.getOrCreate()

# --- Table names ---
AB_DAY_COHORT_TABLE = f"{TEST_SCHEMA}._test_ddic_ab_day_cohort"
DAY_TABLE = f"{TEST_SCHEMA}._test_ddic_loop_recs"
INSULIN_TABLE = f"{TEST_SCHEMA}._test_ddic_insulin_type_by_day"
USER_DATES_TABLE = f"{TEST_SCHEMA}._test_ddic_user_dates"
OUTPUT_TABLE = f"{TEST_SCHEMA}._test_ddic_output"
# The replaced inputs of the raise cases.
DAY_TABLE_BOTH_STRATEGIES = f"{TEST_SCHEMA}._test_ddic_loop_recs_both"
DAY_TABLE_DUPLICATE_DAY = f"{TEST_SCHEMA}._test_ddic_loop_recs_duplicate"
DAY_TABLE_MISSING_DAY = f"{TEST_SCHEMA}._test_ddic_loop_recs_missing"
USER_DATES_TABLE_DUPLICATE = f"{TEST_SCHEMA}._test_ddic_user_dates_duplicate"

ALL_TABLES = [
    AB_DAY_COHORT_TABLE, DAY_TABLE, INSULIN_TABLE, USER_DATES_TABLE, OUTPUT_TABLE,
    DAY_TABLE_BOTH_STRATEGIES, DAY_TABLE_DUPLICATE_DAY, DAY_TABLE_MISSING_DAY, USER_DATES_TABLE_DUPLICATE,
]

# --- Schemas (explicit, so a NULL stays a NULL of the right type) ---
# The columns of ab_day_cohort this staging reads.
AB_DAY_COHORT_SCHEMA = (
    "_userId STRING, day DATE, diagnosis_group STRING, is_primary_diagnosis BOOLEAN, is_ab_day BOOLEAN, "
    "is_version_eligible BOOLEAN, is_age_eligible BOOLEAN, is_settings_within_guardrails BOOLEAN, "
    "cbg_day_count BIGINT, is_coverage_ok BOOLEAN"
)
# The day flags and the day's version of the day table, as export_loop_recommendations.py writes them.
DAY_TABLE_SCHEMA = "_userId STRING, day DATE, is_autobolus_day INT, is_temp_basal_day INT, version_int INT"
# Every column of insulin_type_by_day (staging contract of 2026-12-05).
INSULIN_SCHEMA = (
    "_userId STRING, day DATE, branded_doses BIGINT, inhaled_doses BIGINT, brand_count BIGINT, brands STRING, "
    "insulin_type STRING, insulin_class STRING, is_single_brand_day BOOLEAN, branded_doses_plugin BIGINT, "
    "branded_doses_apple_health BIGINT, route_disagreement_doses BIGINT, has_route_disagreement BOOLEAN"
)
USER_DATES_SCHEMA = "userid STRING, dob DATE"

# --- Test data ---
FIRST_DAY = date(2024, 3, 1)
# Readings on a day that passes coverage and on one that does not (the
# criterion itself is the day cohort's and is typed as a flag here).
READINGS_COVERED = 250
READINGS_NOT_COVERED = 150
PRIMARY_GROUPS = ("type1", "type1 with LADA label")
LOOP_3_VERSION = 3_002_000          # Loop 3.2.0
LOOP_2_VERSION = 2_002_009          # Loop 2.2.9


def day_number(offset):
    return FIRST_DAY + timedelta(days=offset)


def cohort_day(user, day, strategy, group="type1", version=True, age=True, settings=True, coverage=True,
               version_int=LOOP_3_VERSION):
    """One day as ab_day_cohort and the day table carry it.

    `strategy` is "autobolus", "temp_basal", or None for a day of neither; `version_int` is the
    day's version in the day table (None for a day with no version record).
    Returns the day cohort's row and the day table's row."""
    is_autobolus = strategy == "autobolus"
    is_temp_basal = strategy == "temp_basal"
    cohort_row = (user, day, group, group in PRIMARY_GROUPS, is_autobolus, version, age, settings,
                  READINGS_COVERED if coverage else READINGS_NOT_COVERED, coverage)
    day_table_row = (user, day, int(is_autobolus), int(is_temp_basal), version_int)
    return cohort_row, day_table_row


def insulin_day(user, day, doses_by_brand, insulin_type, insulin_class, inhaled_doses=0):
    """One row of insulin_type_by_day; `doses_by_brand` maps a brand to its branded doses that day.
    Every dose carries a plugin copy and none an Apple Health copy."""
    branded_doses = sum(doses_by_brand.values())
    return (user, day, branded_doses, inhaled_doses, len(doses_by_brand), "+".join(sorted(doses_by_brand)),
            insulin_type, insulin_class, len(doses_by_brand) == 1, branded_doses, 0, 0, False)


# (user, days from the date of birth to FIRST_DAY, the age flag the day cohort carries)
AGE_USERS = [
    ("user_age_5_9", 2191, False),
    ("user_age_6", 2192, True),
    ("user_age_11_9", 4382, True),
    ("user_age_12", 4383, True),
    ("user_age_17_9", 6574, True),
    ("user_age_18", 6575, True),
]
# An adult: 14610 days is 40 years of 365.25 days.
ADULT_DAYS_FROM_BIRTH = 14610

days = [
    cohort_day("user_main", day_number(0), "autobolus"),
    cohort_day("user_main", day_number(1), None),
    cohort_day("user_main", day_number(2), "autobolus", version=False),
    cohort_day("user_main", day_number(3), "autobolus", settings=False),
    cohort_day("user_main", day_number(4), "autobolus", coverage=False),
    cohort_day("user_main", day_number(5), "autobolus"),
    cohort_day("user_main", day_number(6), "autobolus"),
    cohort_day("user_main", day_number(7), "temp_basal", version=False),
    cohort_day("user_basal", FIRST_DAY, "temp_basal"),
    cohort_day("user_apidra", FIRST_DAY, "autobolus"),
    cohort_day("user_type2", FIRST_DAY, "autobolus", group="type2"),
    cohort_day("user_no_dob", FIRST_DAY, "autobolus"),
    cohort_day("user_null_dob", FIRST_DAY, "autobolus"),
    cohort_day("user_inhaled", FIRST_DAY, "autobolus"),
    cohort_day("user_no_version", FIRST_DAY, "temp_basal", version_int=None),
    cohort_day("user_loop_2_version", FIRST_DAY, "autobolus", version_int=LOOP_2_VERSION),
] + [cohort_day(user, FIRST_DAY, "autobolus", age=age_flag) for user, _, age_flag in AGE_USERS]

cohort_rows = [cohort_row for cohort_row, _ in days]
day_table_rows = [day_table_row for _, day_table_row in days]

insulin_rows = [
    insulin_day("user_main", day_number(0), {"Novolog": 12}, "Novolog", "RAI"),
    insulin_day("user_main", day_number(1), {"Novolog": 4}, "Novolog", "RAI"),
    insulin_day("user_main", day_number(2), {"Novolog": 12}, "Novolog", "RAI"),
    insulin_day("user_main", day_number(3), {"Novolog": 12}, "Novolog", "RAI"),
    insulin_day("user_main", day_number(4), {"Novolog": 12}, "Novolog", "RAI"),
    # day 5: no row (no branded dose that day)
    insulin_day("user_main", day_number(6), {"Humalog": 5, "Novolog": 3}, "Humalog", "RAI"),
    insulin_day("user_main", day_number(7), {"Novolog": 9}, "Novolog", "RAI"),
    insulin_day("user_basal", FIRST_DAY, {"Fiasp": 20}, "Fiasp", "URAI"),
    insulin_day("user_apidra", FIRST_DAY, {"Apidra": 10}, "Apidra", "not on label"),
    insulin_day("user_type2", FIRST_DAY, {"Lyumjev": 7}, "Lyumjev", "URAI"),
    insulin_day("user_no_dob", FIRST_DAY, {"Humalog": 6}, "Humalog", "RAI"),
    insulin_day("user_null_dob", FIRST_DAY, {"Humalog": 6}, "Humalog", "RAI"),
    insulin_day("user_inhaled", FIRST_DAY, {"Novolog": 10}, "Novolog", "RAI", inhaled_doses=2),
    # user_no_version: no row (no branded dose that day)
    insulin_day("user_loop_2_version", FIRST_DAY, {"Novolog": 10}, "Novolog", "RAI"),
    # A day of the insulin type table that is not in the day cohort adds no row.
    insulin_day("user_main", day_number(30), {"Novolog": 2}, "Novolog", "RAI"),
] + [insulin_day(user, FIRST_DAY, {"Novolog": 8}, "Novolog", "RAI") for user, _, _ in AGE_USERS]

user_dates_rows = [
    ("user_main", FIRST_DAY - timedelta(days=ADULT_DAYS_FROM_BIRTH)),
    ("user_basal", FIRST_DAY - timedelta(days=ADULT_DAYS_FROM_BIRTH)),
    ("user_apidra", FIRST_DAY - timedelta(days=ADULT_DAYS_FROM_BIRTH)),
    ("user_type2", FIRST_DAY - timedelta(days=ADULT_DAYS_FROM_BIRTH)),
    ("user_null_dob", None),
    ("user_inhaled", FIRST_DAY - timedelta(days=ADULT_DAYS_FROM_BIRTH)),
    ("user_no_version", FIRST_DAY - timedelta(days=ADULT_DAYS_FROM_BIRTH)),
    ("user_loop_2_version", FIRST_DAY - timedelta(days=ADULT_DAYS_FROM_BIRTH)),
    # user_no_dob has no row.
] + [(user, FIRST_DAY - timedelta(days=days_from_birth)) for user, days_from_birth, _ in AGE_USERS]

EXPECTED_ROWS = 22  # user_main 8, eight single-day users, and the six users of the age edges

# The replaced inputs of the raise cases.
# user_main's first day is an autobolus day in the day cohort; here the day table also flags it temporary basal.
day_table_rows_both_strategies = [
    (user, day, is_autobolus, 1 if (user, day) == ("user_main", FIRST_DAY) else is_temp_basal, version_int)
    for user, day, is_autobolus, is_temp_basal, version_int in day_table_rows
]
# user_basal's day appears twice in the day table.
day_table_rows_duplicate_day = day_table_rows + [("user_basal", FIRST_DAY, 0, 1, LOOP_3_VERSION)]
# user_basal's day is absent from the day table.
day_table_rows_missing_day = [row for row in day_table_rows if row[0] != "user_basal"]
# user_apidra has two dates of birth.
user_dates_rows_duplicate = user_dates_rows + [("user_apidra", date(1990, 1, 1))]


def write_table(table, rows, schema):
    spark.createDataFrame(rows, schema=schema).write.mode("overwrite").saveAsTable(table)
    print(f"Setup: wrote {len(rows)} rows to {table}")


def assert_run_raises(label, message_part, **replaced_tables):
    """Run the staging with one input replaced and assert it raises a ValueError naming what failed."""
    tables = dict(
        ab_day_cohort_table=AB_DAY_COHORT_TABLE,
        loop_recommendations_table=DAY_TABLE,
        insulin_type_by_day_table=INSULIN_TABLE,
        user_dates_table=USER_DATES_TABLE,
    )
    tables.update(replaced_tables)
    try:
        run(spark, output_table=OUTPUT_TABLE, **tables)
    except ValueError as error:
        assert message_part in str(error), f"{label}: the message does not name the failure: {error}"
        print(f"PASS: the script raises on {label}")
        return
    raise AssertionError(f"{label}: the script did not raise")


# --- Run test ---
try:
    write_table(AB_DAY_COHORT_TABLE, cohort_rows, AB_DAY_COHORT_SCHEMA)
    write_table(DAY_TABLE, day_table_rows, DAY_TABLE_SCHEMA)
    write_table(INSULIN_TABLE, insulin_rows, INSULIN_SCHEMA)
    write_table(USER_DATES_TABLE, user_dates_rows, USER_DATES_SCHEMA)
    write_table(DAY_TABLE_BOTH_STRATEGIES, day_table_rows_both_strategies, DAY_TABLE_SCHEMA)
    write_table(DAY_TABLE_DUPLICATE_DAY, day_table_rows_duplicate_day, DAY_TABLE_SCHEMA)
    write_table(DAY_TABLE_MISSING_DAY, day_table_rows_missing_day, DAY_TABLE_SCHEMA)
    write_table(USER_DATES_TABLE_DUPLICATE, user_dates_rows_duplicate, USER_DATES_SCHEMA)

    # The raise cases run first, so the last table written to OUTPUT_TABLE is the clean run's.
    assert_run_raises("a day flagged both autobolus and temporary basal", "Dosing strategy check failed",
                      loop_recommendations_table=DAY_TABLE_BOTH_STRATEGIES)
    assert_run_raises("a day with two rows in the day table", "Row count check failed",
                      loop_recommendations_table=DAY_TABLE_DUPLICATE_DAY)
    assert_run_raises("a user with two dates of birth", "Row count check failed",
                      user_dates_table=USER_DATES_TABLE_DUPLICATE)
    assert_run_raises("a day with no row in the day table", "Day table check failed",
                      loop_recommendations_table=DAY_TABLE_MISSING_DAY)

    run(
        spark,
        output_table=OUTPUT_TABLE,
        ab_day_cohort_table=AB_DAY_COHORT_TABLE,
        loop_recommendations_table=DAY_TABLE,
        insulin_type_by_day_table=INSULIN_TABLE,
        user_dates_table=USER_DATES_TABLE,
    )

    result = read_test_output(spark, OUTPUT_TABLE)
    by_key = {(r["_userId"], r["day"]): r for _, r in result.iterrows()}

    def main_day(offset):
        return by_key[("user_main", day_number(offset))]

    def first_day_of(user):
        return by_key[(user, FIRST_DAY)]

    # 1. One row per row of the day cohort, on the same keys, in the contract's column order.
    assert_row_count(result, EXPECTED_ROWS, "dosing_day_insulin_cohort rows")
    assert set(by_key) == {(row[0], row[1]) for row in cohort_rows}, "the keys differ from the day cohort's"
    assert list(result.columns) == [
        "_userId", "day", "diagnosis_group", "is_primary_diagnosis", "is_ab_day", "is_temp_basal_day",
        "dosing_strategy", "is_dosing_day", "is_version_eligible", "loop_version_int", "is_loop_3_day",
        "is_age_eligible", "is_settings_within_guardrails", "is_eligible_dosing_day", "cbg_day_count",
        "is_coverage_ok", "has_branded_dose", "brand_count", "branded_doses", "insulin_type", "insulin_class",
        "is_single_brand_day", "inhaled_doses", "has_inhaled_dose", "age_years", "age_band",
        "in_dosing_day_insulin_cohort",
    ], list(result.columns)
    print("PASS: one row per row of the day cohort, and the contract's columns")

    # 2. An autobolus day and a temporary-basal day that are outcome days.
    autobolus_day = main_day(0)
    assert bool(autobolus_day["is_ab_day"]) and not bool(autobolus_day["is_temp_basal_day"])
    assert autobolus_day["dosing_strategy"] == "autobolus" and bool(autobolus_day["is_dosing_day"])
    assert bool(autobolus_day["is_eligible_dosing_day"]) and bool(autobolus_day["in_dosing_day_insulin_cohort"])
    assert autobolus_day["insulin_type"] == "Novolog" and autobolus_day["insulin_class"] == "RAI"
    assert int(autobolus_day["brand_count"]) == 1 and int(autobolus_day["branded_doses"]) == 12
    assert bool(autobolus_day["has_branded_dose"]) and bool(autobolus_day["is_single_brand_day"])
    assert int(autobolus_day["cbg_day_count"]) == READINGS_COVERED and bool(autobolus_day["is_coverage_ok"])
    basal_day = first_day_of("user_basal")
    assert not bool(basal_day["is_ab_day"]) and bool(basal_day["is_temp_basal_day"])
    assert basal_day["dosing_strategy"] == "temp_basal" and bool(basal_day["is_dosing_day"])
    assert bool(basal_day["in_dosing_day_insulin_cohort"])
    assert basal_day["insulin_type"] == "Fiasp" and basal_day["insulin_class"] == "URAI"
    print("PASS: an autobolus day and a temporary-basal day are outcome days with their strategy and class")

    # 3. A day of neither strategy: NULL strategy, not a dosing day, out with every other criterion met.
    neither_day = main_day(1)
    assert pd.isna(neither_day["dosing_strategy"]), neither_day["dosing_strategy"]
    assert not bool(neither_day["is_ab_day"]) and not bool(neither_day["is_temp_basal_day"])
    assert not bool(neither_day["is_dosing_day"]) and not bool(neither_day["is_eligible_dosing_day"])
    assert bool(neither_day["is_version_eligible"]) and bool(neither_day["is_coverage_ok"])
    assert bool(neither_day["is_single_brand_day"]) and not bool(neither_day["in_dosing_day_insulin_cohort"])
    print("PASS: a day of neither strategy is not a dosing day")

    # 4. A dosing day failing version, settings, and coverage in turn: the flag carried, the day out.
    #    (The age failure is user_age_5_9, in step 8.)
    version_day, settings_day, coverage_day = main_day(2), main_day(3), main_day(4)
    assert not bool(version_day["is_version_eligible"]) and bool(version_day["is_dosing_day"])
    assert not bool(version_day["is_eligible_dosing_day"]) and not bool(version_day["in_dosing_day_insulin_cohort"])
    assert not bool(settings_day["is_settings_within_guardrails"]) and bool(settings_day["is_dosing_day"])
    assert not bool(settings_day["is_eligible_dosing_day"]) and not bool(settings_day["in_dosing_day_insulin_cohort"])
    assert not bool(coverage_day["is_coverage_ok"]) and int(coverage_day["cbg_day_count"]) == READINGS_NOT_COVERED
    assert bool(coverage_day["is_eligible_dosing_day"]), "coverage is not a term of the eligible dosing day"
    assert not bool(coverage_day["in_dosing_day_insulin_cohort"])
    basal_version_day = main_day(7)
    assert basal_version_day["dosing_strategy"] == "temp_basal" and bool(basal_version_day["is_dosing_day"])
    assert not bool(basal_version_day["is_eligible_dosing_day"])
    assert not bool(basal_version_day["in_dosing_day_insulin_cohort"])
    print("PASS: the version, settings, and coverage flags are carried and each takes the day out")

    # 5. A day with no row in the insulin type table.
    unbranded_day = main_day(5)
    assert not bool(unbranded_day["has_branded_dose"]) and not bool(unbranded_day["is_single_brand_day"])
    assert int(unbranded_day["brand_count"]) == 0 and int(unbranded_day["branded_doses"]) == 0
    assert pd.isna(unbranded_day["insulin_type"]) and pd.isna(unbranded_day["insulin_class"])
    assert bool(unbranded_day["is_eligible_dosing_day"]) and bool(unbranded_day["is_coverage_ok"])
    assert not bool(unbranded_day["in_dosing_day_insulin_cohort"])
    print("PASS: a day with no branded dose has zero counts, no type, and is out")

    # 6. A two-brand day: out of the population, its type and class still shown.
    two_brand_day = main_day(6)
    assert int(two_brand_day["brand_count"]) == 2 and int(two_brand_day["branded_doses"]) == 8
    assert bool(two_brand_day["has_branded_dose"]) and not bool(two_brand_day["is_single_brand_day"])
    assert two_brand_day["insulin_type"] == "Humalog" and two_brand_day["insulin_class"] == "RAI"
    assert bool(two_brand_day["is_eligible_dosing_day"]) and not bool(two_brand_day["in_dosing_day_insulin_cohort"])
    print("PASS: a two-brand day is out of the population and keeps its type")

    # 7. The brand not on the label: in the population, with its own class.
    apidra_day = first_day_of("user_apidra")
    assert apidra_day["insulin_type"] == "Apidra" and apidra_day["insulin_class"] == "not on label"
    assert bool(apidra_day["in_dosing_day_insulin_cohort"])
    print("PASS: a day of the brand not on the label is in the population with its own class")

    # 8. The age on the day and its band at the edges; the age flag is the day cohort's.
    expected_ages = {
        "user_age_5_9": (5.9, "under 6"),
        "user_age_6": (6.0, "6-11"),
        "user_age_11_9": (11.9, "6-11"),
        "user_age_12": (12.0, "12-17"),
        "user_age_17_9": (17.9, "12-17"),
        "user_age_18": (18.0, "18+"),
        "user_main": (40.0, "18+"),
    }
    for user, (age_years, age_band) in expected_ages.items():
        row = first_day_of(user)
        assert abs(float(row["age_years"]) - age_years) < 1e-9, (user, row["age_years"])
        assert row["age_band"] == age_band, (user, row["age_band"])
    too_young_day = first_day_of("user_age_5_9")
    assert not bool(too_young_day["is_age_eligible"]) and bool(too_young_day["is_dosing_day"])
    assert not bool(too_young_day["is_eligible_dosing_day"]) and not bool(too_young_day["in_dosing_day_insulin_cohort"])
    for user in ("user_age_6", "user_age_11_9", "user_age_12", "user_age_17_9", "user_age_18"):
        assert bool(first_day_of(user)["in_dosing_day_insulin_cohort"]), user
    print("PASS: the age bands at 5.9, 6, 11.9, 12, 17.9, and 18")

    # 9. A date of birth unknown (no row, or a NULL): no age, the unknown band, in the population.
    for user in ("user_no_dob", "user_null_dob"):
        row = first_day_of(user)
        assert pd.isna(row["age_years"]), (user, row["age_years"])
        assert row["age_band"] == "unknown", (user, row["age_band"])
        assert bool(row["is_age_eligible"]) and bool(row["in_dosing_day_insulin_cohort"]), user
    print("PASS: a day with the date of birth unknown has the unknown band and stays in the population")

    # 10. A user of another diagnosis group keeps its row and its place in the population.
    type2_day = first_day_of("user_type2")
    assert type2_day["diagnosis_group"] == "type2" and not bool(type2_day["is_primary_diagnosis"])
    assert bool(type2_day["in_dosing_day_insulin_cohort"]) and type2_day["insulin_class"] == "URAI"
    assert autobolus_day["diagnosis_group"] == "type1" and bool(autobolus_day["is_primary_diagnosis"])
    print("PASS: the diagnosis group is carried as a column and filters nothing")

    # 11. The population is 12 days: user_main's day 0, user_basal, user_apidra, user_type2, the two users
    #     with the date of birth unknown, the five age users of 6 and over, and user_loop_2_version (the
    #     Loop 3 flag is reported and is not a criterion). Hand-counted above.
    in_population = {key for key, row in by_key.items() if bool(row["in_dosing_day_insulin_cohort"])}
    assert in_population == {
        ("user_main", FIRST_DAY), ("user_basal", FIRST_DAY), ("user_apidra", FIRST_DAY),
        ("user_type2", FIRST_DAY), ("user_no_dob", FIRST_DAY), ("user_null_dob", FIRST_DAY),
        ("user_age_6", FIRST_DAY), ("user_age_11_9", FIRST_DAY), ("user_age_12", FIRST_DAY),
        ("user_age_17_9", FIRST_DAY), ("user_age_18", FIRST_DAY), ("user_loop_2_version", FIRST_DAY),
    }, sorted(in_population)
    print("PASS: the population is the hand-counted set of days")

    # 12. The combined columns equal the flags they combine, on every row.
    for key, row in by_key.items():
        is_dosing_day = bool(row["is_ab_day"]) or bool(row["is_temp_basal_day"])
        is_eligible = (is_dosing_day and bool(row["is_version_eligible"]) and bool(row["is_age_eligible"])
                       and bool(row["is_settings_within_guardrails"]))
        assert bool(row["is_dosing_day"]) == is_dosing_day, key
        assert bool(row["is_eligible_dosing_day"]) == is_eligible, key
        assert bool(row["in_dosing_day_insulin_cohort"]) == (
            is_eligible and bool(row["is_coverage_ok"]) and bool(row["is_single_brand_day"])
            and not bool(row["has_inhaled_dose"])), key
        assert bool(row["has_inhaled_dose"]) == (int(row["inhaled_doses"]) > 0), key
    print("PASS: the dosing-day, eligible, and population columns equal their flags")

    # 13. A day with an inhaled dose is out of the population with every other criterion met (2026-12-07).
    inhaled_day = first_day_of("user_inhaled")
    assert int(inhaled_day["inhaled_doses"]) == 2 and bool(inhaled_day["has_inhaled_dose"])
    assert bool(inhaled_day["is_eligible_dosing_day"]) and bool(inhaled_day["is_coverage_ok"])
    assert bool(inhaled_day["is_single_brand_day"]) and not bool(inhaled_day["in_dosing_day_insulin_cohort"])
    assert int(autobolus_day["inhaled_doses"]) == 0 and not bool(autobolus_day["has_inhaled_dose"])
    assert int(main_day(5)["inhaled_doses"]) == 0, "a day with no row in the insulin type table has no inhaled dose"
    print("PASS: a day with an inhaled dose is not an outcome day")

    # 14. The Loop 3 flag: a Loop 3 version is a Loop 3 day; no version record, or a Loop 2 build, is not.
    assert int(autobolus_day["loop_version_int"]) == LOOP_3_VERSION and bool(autobolus_day["is_loop_3_day"])
    no_version_day = first_day_of("user_no_version")
    assert pd.isna(no_version_day["loop_version_int"]) and not bool(no_version_day["is_loop_3_day"])
    assert not bool(no_version_day["has_branded_dose"]) and not bool(no_version_day["in_dosing_day_insulin_cohort"])
    loop_2_day = first_day_of("user_loop_2_version")
    assert int(loop_2_day["loop_version_int"]) == LOOP_2_VERSION and not bool(loop_2_day["is_loop_3_day"])
    assert sum(bool(row["is_loop_3_day"]) for row in by_key.values()) == EXPECTED_ROWS - 2
    print("PASS: a day is a Loop 3 day by its version; no version record or a Loop 2 build is not")

    print("\nAll tests passed.")

finally:
    teardown_test_tables(spark, *ALL_TABLES)

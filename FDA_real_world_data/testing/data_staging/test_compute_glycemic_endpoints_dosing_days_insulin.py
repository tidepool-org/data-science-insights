"""
Unit test for compute_glycemic_endpoints.py mode=dosing_days_insulin (the
outcomes on dosing days by insulin type, PLN-RFAI-0001 section 7.5; Test
Methods, "Dosing Days by Insulin Type").

Tests: one row per user and subgroup, a subgroup being a dosing strategy, an
insulin group (a class or a brand), and an age group (one band, the pediatric
bands together, or every age); the level columns; the range metrics computed
over the readings of all the user's days in the subgroup; the number of days
behind each row; and the hypoglycemic events detected over the days of the
subgroup:
  - user_switch has a Novolog day at age 11 and, the next day, a Humalog day
    at age 12. A run below 54 begins on the first day (two readings) and
    ends on the second (one reading). Neither brand and neither age band
    holds three readings of the run, so they count no event. The class of
    both brands holds the run under the pediatric group and under every age,
    and counts one event there. The class under each single band counts none.
  - user_adult has one Fiasp temporary-basal day at an adult age with one
    event inside the day. The user has no pediatric row.

Run on Databricks.
"""

import os
import sys
from datetime import date, datetime, timedelta

from pyspark.sql import SparkSession  # type: ignore

try:
    _here = os.path.dirname(os.path.abspath(__file__))
except NameError:
    # Databricks notebook-view of a .py file doesn't define __file__.
    _here = "/Workspace/Users/mark.connolly@tidepool.org/data-science-insights/FDA_real_world_data/testing/data_staging"
sys.path.insert(0, os.path.join(_here, "..", "..", "data_staging"))
sys.path.insert(0, os.path.join(_here, ".."))
from compute_glycemic_endpoints import run  # type: ignore # noqa: E402
from staging_test_helpers import (  # noqa: E402
    TEST_SCHEMA,
    assert_row_count,
    read_test_output,
    setup_test_table,
    teardown_test_tables,
)

spark = SparkSession.builder.getOrCreate()

# --- Table names ---
INPUT_TABLE = f"{TEST_SCHEMA}._test_ge_ddi_input"
OUTPUT_TABLE = f"{TEST_SCHEMA}._test_ge_ddi_output"

ALL_TABLES = [INPUT_TABLE, OUTPUT_TABLE]

# --- Test data ---


def readings(user, day, strategy, insulin_class, insulin_type, age_band, values, start_hour, start_minute):
    """The readings of one day as export_cbg_from_dosing_days.py writes them, at 5-minute cadence."""
    base = datetime(day.year, day.month, day.day, start_hour, start_minute)
    return [
        {"_userId": user, "day": day, "cbg_timestamp": base + timedelta(minutes=5 * index),
         "cbg_mg_dl": float(value), "dosing_strategy": strategy, "insulin_class": insulin_class,
         "insulin_type": insulin_type, "age_band": age_band}
        for index, value in enumerate(values)
    ]


input_rows = (
    # user_switch, day one: Novolog at age 11; ends with two readings of 50 at 23:50 and 23:55.
    readings("user_switch", date(2024, 1, 1), "autobolus", "RAI", "Novolog", "6-11",
             [100] * 8 + [50, 50], start_hour=23, start_minute=10)
    # user_switch, day two: Humalog at age 12; begins with one reading of 50 at 00:00.
    + readings("user_switch", date(2024, 1, 2), "autobolus", "RAI", "Humalog", "12-17",
               [50] + [100] * 9, start_hour=0, start_minute=0)
    # user_adult: one Fiasp temporary-basal day, one event inside it.
    # 9 readings: time in range 66.67%, below 54 33.33%.
    + readings("user_adult", date(2024, 1, 1), "temp_basal", "URAI", "Fiasp", "18+",
               [100, 100, 100, 50, 50, 50, 100, 100, 100], start_hour=10, start_minute=0)
)

# --- Run test ---
try:
    setup_test_table(spark, INPUT_TABLE, input_rows)

    run(spark, mode="dosing_days_insulin", input_table=INPUT_TABLE, output_table=OUTPUT_TABLE)

    result = read_test_output(spark, OUTPUT_TABLE)
    rows = {
        (r["_userId"], r["dosing_strategy"], r["insulin_group_level"], r["insulin_group"],
         r["age_group_level"], r["age_group"]): r
        for _, r in result.iterrows()
    }

    # 1. One row per user and subgroup. user_switch: each brand under its band,
    #    the pediatric group, and every age (3 + 3), and the class under both
    #    bands, the pediatric group, and every age (4). user_adult: the class
    #    and the brand, each under the band and every age (4).
    assert_row_count(result, 14, "one row per user and subgroup")
    assert len(rows) == 14, "the six subgroup columns are the key"
    assert "day" not in result.columns, f"day should not survive pooling: {list(result.columns)}"
    assert not any(key[0] == "user_adult" and key[4] == "pediatric" for key in rows), "an adult day has no pediatric row"
    print("PASS: one row per user and subgroup, an adult without a pediatric row")

    def row(user, strategy, insulin_level, insulin_group, age_level, age_group):
        return rows[(user, strategy, insulin_level, insulin_group, age_level, age_group)]

    # 2. The days and readings behind a row.
    novolog_all = row("user_switch", "autobolus", "brand", "Novolog", "all", "all ages")
    humalog_band = row("user_switch", "autobolus", "brand", "Humalog", "band", "12-17")
    class_all = row("user_switch", "autobolus", "class", "RAI", "all", "all ages")
    class_pediatric = row("user_switch", "autobolus", "class", "RAI", "pediatric", "6-17")
    class_younger = row("user_switch", "autobolus", "class", "RAI", "band", "6-11")
    class_older = row("user_switch", "autobolus", "class", "RAI", "band", "12-17")
    assert int(novolog_all["outcome_days"]) == 1 and int(novolog_all["cbg_count"]) == 10
    assert int(humalog_band["outcome_days"]) == 1 and int(humalog_band["cbg_count"]) == 10
    assert int(class_all["outcome_days"]) == 2 and int(class_all["cbg_count"]) == 20
    assert int(class_pediatric["outcome_days"]) == 2 and int(class_pediatric["cbg_count"]) == 20
    assert int(class_younger["outcome_days"]) == 1 and int(class_older["outcome_days"]) == 1
    print("PASS: days and readings behind each subgroup")

    # 3. Range metrics over the readings of the subgroup: 2 of 10 below 54 on
    #    the Novolog day, 3 of 20 in the class.
    assert abs(float(novolog_all["tbr_very_low"]) - 20.0) < 0.01, novolog_all["tbr_very_low"]
    assert abs(float(class_all["tbr_very_low"]) - 15.0) < 0.01, class_all["tbr_very_low"]
    assert abs(float(class_all["tir"]) - 85.0) < 0.01, class_all["tir"]
    print("PASS: range metrics over the subgroup's readings")

    # 4. The run across midnight is an event of the subgroups that hold both
    #    days, and of no other.
    assert int(class_all["hypo_events"]) == 1, class_all["hypo_events"]
    assert int(class_pediatric["hypo_events"]) == 1, class_pediatric["hypo_events"]
    for label, finer in (("Novolog", novolog_all), ("Humalog", humalog_band),
                         ("class, 6-11", class_younger), ("class, 12-17", class_older)):
        assert int(finer["hypo_events"]) == 0, f"{label} holds only part of the run: {finer['hypo_events']}"
    print("PASS: events detected over the days of each subgroup")

    # 5. The adult day: one event, in each of its four rows.
    for insulin_level, insulin_group in (("class", "URAI"), ("brand", "Fiasp")):
        for age_level, age_group in (("band", "18+"), ("all", "all ages")):
            adult = row("user_adult", "temp_basal", insulin_level, insulin_group, age_level, age_group)
            assert int(adult["hypo_events"]) == 1 and int(adult["outcome_days"]) == 1, (insulin_group, age_group)
            assert abs(float(adult["tir"]) - 200.0 / 3.0) < 0.01, adult["tir"]
    print("PASS: the adult temporary-basal day")

    print("\nAll tests passed.")

finally:
    teardown_test_tables(spark, *ALL_TABLES)

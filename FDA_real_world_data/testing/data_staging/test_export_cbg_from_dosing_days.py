"""
Unit test for export_cbg_from_dosing_days.py.

The cohort table is built by hand with the columns this staging reads. Each
case pins one thing:

  user_a 2024-01-01  in the population (autobolus, a rapid-acting brand, the
                     adult band): its plausible readings are kept with the
                     day's strategy, class, type, and age band; its implausible
                     reading is dropped; the reading one second before midnight
                     stays on this day
  user_a 2024-01-02  in the population with a different strategy, brand, and
                     class: the reading at midnight lands here and carries this
                     day's values, not the day before's
  user_a 2024-01-03  out of the population (a two-brand day, so it has a
                     strategy and a type): its readings are dropped, the one at
                     midnight included
  user_b 2024-01-01  in the population (the brand not on the label, the first
                     age band): kept with its own values; the reading one second
                     before this day belongs to a day with no cohort row and is
                     dropped
  user_c 2024-01-01  out of the population, with no strategy and no type (a day
                     of neither strategy and no branded dose): dropped
  user_d             no cohort row at all: dropped

Run on Databricks.
"""

import sys
from datetime import date, datetime

from pyspark.sql import SparkSession  # type: ignore

import os
try:
    _here = os.path.dirname(os.path.abspath(__file__))
except NameError:
    # Databricks notebook-view of a .py file doesn't define __file__.
    _here = "/Workspace/Users/mark.connolly@tidepool.org/data-science-insights/FDA_real_world_data/testing/data_staging"
sys.path.insert(0, os.path.join(_here, "..", "..", "data_staging"))
sys.path.insert(0, os.path.join(_here, ".."))
from export_cbg_from_dosing_days import run  # type: ignore # noqa: E402
from staging_test_helpers import (  # noqa: E402
    TEST_SCHEMA,
    assert_row_count,
    read_test_output,
    teardown_test_tables,
)

spark = SparkSession.builder.getOrCreate()

# --- Table names ---
LOOP_CBG_TABLE = f"{TEST_SCHEMA}._test_ddcbg_cbg"
COHORT_TABLE = f"{TEST_SCHEMA}._test_ddcbg_cohort"
OUTPUT_TABLE = f"{TEST_SCHEMA}._test_ddcbg_output"

ALL_TABLES = [LOOP_CBG_TABLE, COHORT_TABLE, OUTPUT_TABLE]

# --- Schemas (explicit, so a NULL strategy or type is a NULL string) ---
COHORT_SCHEMA = ("_userId STRING, day DATE, dosing_strategy STRING, insulin_type STRING, insulin_class STRING, "
                 "age_band STRING, in_dosing_day_insulin_cohort BOOLEAN")
LOOP_CBG_SCHEMA = "_userId STRING, cbg_timestamp TIMESTAMP, cbg_mg_dl DOUBLE, is_plausible BOOLEAN"

# --- Test data ---
cohort_rows = [
    ("user_a", date(2024, 1, 1), "autobolus", "Novolog", "RAI", "18+", True),
    ("user_a", date(2024, 1, 2), "temp_basal", "Fiasp", "URAI", "18+", True),
    ("user_a", date(2024, 1, 3), "autobolus", "Humalog", "RAI", "18+", False),
    ("user_b", date(2024, 1, 1), "autobolus", "Apidra", "not on label", "6-11", True),
    ("user_c", date(2024, 1, 1), None, None, None, "unknown", False),
]

loop_cbg_rows = [
    # user_a, 2024-01-01: two plausible readings kept, the second one second before midnight; one implausible dropped.
    ("user_a", datetime(2024, 1, 1, 10, 0, 0), 100.0, True),
    ("user_a", datetime(2024, 1, 1, 11, 0, 0), 600.0, False),
    ("user_a", datetime(2024, 1, 1, 23, 59, 59), 110.0, True),
    # user_a, 2024-01-02: the reading at midnight and one late in the day, both kept on this day.
    ("user_a", datetime(2024, 1, 2, 0, 0, 0), 120.0, True),
    ("user_a", datetime(2024, 1, 2, 23, 55, 0), 130.0, True),
    # user_a, 2024-01-03 (out of the population): both dropped.
    ("user_a", datetime(2024, 1, 3, 0, 0, 0), 150.0, True),
    ("user_a", datetime(2024, 1, 3, 10, 0, 0), 160.0, True),
    # user_b: the reading one second before its day has no cohort row and is dropped; the one on the day is kept.
    ("user_b", datetime(2023, 12, 31, 23, 59, 59), 170.0, True),
    ("user_b", datetime(2024, 1, 1, 12, 0, 0), 140.0, True),
    # user_c (out of the population) and user_d (no cohort row): dropped.
    ("user_c", datetime(2024, 1, 1, 10, 0, 0), 180.0, True),
    ("user_d", datetime(2024, 1, 1, 10, 0, 0), 190.0, True),
]

# The rows expected, keyed by the reading's value (each value is used once):
# (user, day, dosing_strategy, insulin_class, insulin_type, age_band).
EXPECTED_BY_VALUE = {
    100.0: ("user_a", date(2024, 1, 1), "autobolus", "RAI", "Novolog", "18+"),
    110.0: ("user_a", date(2024, 1, 1), "autobolus", "RAI", "Novolog", "18+"),
    120.0: ("user_a", date(2024, 1, 2), "temp_basal", "URAI", "Fiasp", "18+"),
    130.0: ("user_a", date(2024, 1, 2), "temp_basal", "URAI", "Fiasp", "18+"),
    140.0: ("user_b", date(2024, 1, 1), "autobolus", "not on label", "Apidra", "6-11"),
}

# --- Run test ---
try:
    spark.createDataFrame(cohort_rows, schema=COHORT_SCHEMA).write.mode("overwrite").saveAsTable(COHORT_TABLE)
    spark.createDataFrame(loop_cbg_rows, schema=LOOP_CBG_SCHEMA).write.mode("overwrite").saveAsTable(LOOP_CBG_TABLE)

    run(
        spark,
        output_table=OUTPUT_TABLE,
        loop_cbg_table=LOOP_CBG_TABLE,
        dosing_day_insulin_cohort_table=COHORT_TABLE,
    )

    result = read_test_output(spark, OUTPUT_TABLE)

    # 1. The contract's columns, and the five readings expected.
    assert list(result.columns) == ["_userId", "day", "cbg_timestamp", "cbg_mg_dl", "dosing_strategy",
                                    "insulin_class", "insulin_type", "age_band"], list(result.columns)
    assert_row_count(result, 5, "dosing_day_insulin_cbg rows")
    values = sorted(float(value) for value in result["cbg_mg_dl"])
    assert values == sorted(EXPECTED_BY_VALUE), f"values kept: {values}"
    print("PASS: readings on days out of the population, on days with no cohort row, and implausible readings are dropped")

    # 2. Each reading carries its own day's strategy, class, type, and age band.
    for _, row in result.iterrows():
        expected = EXPECTED_BY_VALUE[float(row["cbg_mg_dl"])]
        actual = (row["_userId"], row["day"], row["dosing_strategy"], row["insulin_class"],
                  row["insulin_type"], row["age_band"])
        assert actual == expected, f"reading {row['cbg_mg_dl']}: expected {expected}, got {actual}"
    print("PASS: a kept reading carries the day's strategy, class, type, and age band")

    # 3. Midnight: 23:59:59 stays on 2024-01-01 and 00:00:00 lands on 2024-01-02 (pinned by the values 110 and
    #    120 in step 2); the reading's own time is unchanged.
    by_value = {float(row["cbg_mg_dl"]): row for _, row in result.iterrows()}
    assert by_value[110.0]["cbg_timestamp"] == datetime(2024, 1, 1, 23, 59, 59), by_value[110.0]["cbg_timestamp"]
    assert by_value[120.0]["cbg_timestamp"] == datetime(2024, 1, 2, 0, 0, 0), by_value[120.0]["cbg_timestamp"]
    assert by_value[110.0]["day"] == date(2024, 1, 1) and by_value[120.0]["day"] == date(2024, 1, 2)
    print("PASS: a reading just before midnight and one at midnight land on their own days")

    print("\nAll tests passed.")

finally:
    teardown_test_tables(spark, *ALL_TABLES)

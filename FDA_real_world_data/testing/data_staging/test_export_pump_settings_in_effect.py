"""
Unit test for export_pump_settings_in_effect.py (Databricks).

Tests: every pump-settings record of a Loop user is checked and kept, a user
outside the day table is left out, each record's days in effect run to the
date of the next record, and violations_in_effect_sql returns the records in
effect during a unit and their violations, with zero for a unit that has none.
"""

import json
import os
import sys
from datetime import date

from pyspark.sql import SparkSession  # type: ignore

try:
    _here = os.path.dirname(os.path.abspath(__file__))
except NameError:
    # Databricks notebook-view of a .py file doesn't define __file__.
    _here = "/Workspace/Users/mark.connolly@tidepool.org/data-science-insights/FDA_real_world_data/testing/data_staging"
sys.path.insert(0, os.path.join(_here, "..", "..", "data_staging"))
sys.path.insert(0, os.path.join(_here, ".."))
from export_pump_settings_in_effect import OPEN_ENDED_EFFECT_END, run, violations_in_effect_sql  # type: ignore # noqa: E402
from staging_test_helpers import (  # noqa: E402
    TEST_SCHEMA,
    assert_row_count,
    read_test_output,
    setup_test_table,
    teardown_test_tables,
)

spark = SparkSession.builder.getOrCreate()

INPUT_TABLE = f"{TEST_SCHEMA}._test_pse_input"
DAY_TABLE = f"{TEST_SCHEMA}._test_pse_days"
OUTPUT_TABLE = f"{TEST_SCHEMA}._test_pse_output"
UNITS_TABLE = f"{TEST_SCHEMA}._test_pse_units"
ALL_TABLES = [INPUT_TABLE, DAY_TABLE, OUTPUT_TABLE, UNITS_TABLE]

VALID_SETTINGS = {
    "basal": json.dumps({"rateMaximum": {"value": 5.0}}),
    "basalSchedules": json.dumps({"default": [{"rate": 1.0, "start": 0}]}),
    "bgTargets": json.dumps({"default": [{"low": 5.0, "high": 6.1, "start": 0}]}),
    "bgTargetPreprandial": "{}",
    "bgTargetPhysicalActivity": "{}",
    "bgSafetyLimit": 4.2,
    "insulinSensitivities": json.dumps({"default": [{"amount": 2.8, "start": 0}]}),
    "bolus": json.dumps({"amountMaximum": {"value": 10.0}}),
    "carbRatios": json.dumps({"default": [{"amount": 15.0, "start": 0}]}),
}
BASAL_LIMIT_ABOVE_GUARDRAIL = {**VALID_SETTINGS, "basal": json.dumps({"rateMaximum": {"value": 35.0}})}

input_rows = [
    # user_a: settings within the guardrails from 2024-12-20, a maximum basal rate above the
    # guardrail from 2025-01-10, and settings within the guardrails again from 2025-01-20.
    {"_userId": "user_a", "time_string": "2024-12-20 08:00:00", "type": "pumpSettings", **VALID_SETTINGS},
    {"_userId": "user_a", "time_string": "2025-01-10 08:00:00", "type": "pumpSettings", **BASAL_LIMIT_ABOVE_GUARDRAIL},
    {"_userId": "user_a", "time_string": "2025-01-20 08:00:00", "type": "pumpSettings", **VALID_SETTINGS},
    # a record of another type, and a record with no readable time: both left out
    {"_userId": "user_a", "time_string": "2025-01-12 08:00:00", "type": "cbg", **VALID_SETTINGS},
    {"_userId": "user_a", "time_string": "not a time", "type": "pumpSettings", **BASAL_LIMIT_ABOVE_GUARDRAIL},
    # user_c is not a Loop user (absent from the day table): left out
    {"_userId": "user_c", "time_string": "2025-01-10 08:00:00", "type": "pumpSettings", **BASAL_LIMIT_ABOVE_GUARDRAIL},
]
# user_b is a Loop user with no pump-settings record.
day_rows = [{"_userId": "user_a", "day": date(2025, 1, 1)}, {"_userId": "user_b", "day": date(2025, 1, 1)}]

# Units to ask about: (label, user, first day, last day, records in effect, violations).
UNITS = [
    ("before any record", "user_a", date(2024, 12, 1), date(2024, 12, 10), 0, 0),
    ("first record only", "user_a", date(2025, 1, 1), date(2025, 1, 5), 1, 0),
    ("spans the change to violating settings", "user_a", date(2025, 1, 5), date(2025, 1, 12), 2, 1),
    ("a day with the violating settings in effect, written five days earlier", "user_a",
     date(2025, 1, 15), date(2025, 1, 15), 1, 1),
    ("the day the settings are corrected: both records count", "user_a", date(2025, 1, 20), date(2025, 1, 20), 2, 1),
    ("after the correction", "user_a", date(2025, 1, 21), date(2025, 3, 1), 1, 0),
    ("a user with no record", "user_b", date(2025, 1, 1), date(2025, 1, 28), 0, 0),
]

try:
    setup_test_table(spark, INPUT_TABLE, input_rows)
    setup_test_table(spark, DAY_TABLE, day_rows)

    run(spark, output_table=OUTPUT_TABLE, input_table=INPUT_TABLE, loop_recommendations_table=DAY_TABLE)
    result = read_test_output(spark, OUTPUT_TABLE).sort_values("settings_time").reset_index(drop=True)

    assert_row_count(result, 3, "the three pump-settings records of the Loop user")
    assert set(result["_userId"]) == {"user_a"}
    assert [str(d) for d in result["effect_start"]] == ["2024-12-20", "2025-01-10", "2025-01-20"]
    assert [str(d) for d in result["effect_end"]] == ["2025-01-10", "2025-01-20", OPEN_ENDED_EFFECT_END], \
        "a record is in effect to the date of the next record; the latest has no end"
    assert result["violation_count"].tolist() == [0, 1, 0]
    print("PASS: every record checked once, with its days in effect")

    spark.createDataFrame([(u, s, e) for _, u, s, e, _, _ in UNITS], "_userId STRING, unit_start DATE, unit_end DATE") \
        .write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(UNITS_TABLE)
    in_effect = spark.sql(violations_in_effect_sql(f"SELECT * FROM {UNITS_TABLE}", OUTPUT_TABLE)).toPandas()
    assert len(in_effect) == len(UNITS), "one row per unit, units with no record included"
    by_unit = {(r["_userId"], str(r["unit_start"]), str(r["unit_end"])): r for _, r in in_effect.iterrows()}
    for label, user, start, end, records, violations in UNITS:
        row = by_unit[(user, str(start), str(end))]
        assert int(row["settings_records_in_effect"]) == records, (label, row["settings_records_in_effect"])
        assert int(row["guardrail_violations_in_effect"]) == violations, (label, row["guardrail_violations_in_effect"])
    print("PASS: the violations in effect during a unit, and zero for a unit with no record")

    print("\nAll export_pump_settings_in_effect tests passed.")
finally:
    teardown_test_tables(spark, *ALL_TABLES)

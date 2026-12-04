"""
Spark test of the day boundary sensitivity (NMA decision D45): the day a record falls on when
a day begins some hours after midnight UTC.

Four parts:
  1. cohort_constants.day_of_time_sql and day_of_time_string_sql, run as SQL: a time before
     the shifted boundary belongs to the previous day, a time at it to the day itself; no
     shift gives the UTC date; a time string that does not parse gives NULL either way.
  2. export_loop_recommendations.py: three automated boluses that straddle midnight UTC are
     two days with no shift (neither an autobolus day) and one autobolus day with a shift of
     3 hours; a Loop decision at 01:00 gives its version to the previous day under the shift.
  3. export_nma_user_day_bolus_classification.py: a user-initiated bolus at 01:00 is counted
     on the previous day under the shift, against an anchor of shifted days.
  4. export_nma_user_day_tdd.py: a bolus at 01:00 is credited to the previous day under the
     shift and to its UTC date without it.

The other scripts that take the shift (the settings in effect, the day cohort table, the day
endpoints, the carbohydrate entries) assign the day with the same expression as part 1.

Run on Databricks.
"""

import json
import os
import sys
from datetime import date, datetime

try:
    _here = os.path.dirname(os.path.abspath(__file__))
except NameError:
    _here = ("/Workspace/Users/mark.connolly@tidepool.org/data-science-insights/"
             "FDA_real_world_data/testing/data_staging")
sys.path.insert(0, os.path.join(_here, "..", "..", "data_staging"))
sys.path.insert(0, os.path.join(_here, ".."))

from pyspark.sql import SparkSession  # type: ignore

spark = SparkSession.builder.getOrCreate()

import pandas as pd  # noqa: E402

import export_loop_recommendations  # type: ignore # noqa: E402
import export_nma_user_day_bolus_classification  # type: ignore # noqa: E402
import export_nma_user_day_tdd  # type: ignore # noqa: E402
from cohort_constants import day_of_time_sql, day_of_time_string_sql  # type: ignore # noqa: E402
from export_loop_dose_classification import TAGS  # type: ignore # noqa: E402
from nma_test_helpers import (  # type: ignore # noqa: E402
    make_basal_row,
    make_bolus_events,
    make_loop_direct_basal_row,
    make_loop_recs,
    read_test_output,
    setup_test_table,
)
from staging_test_helpers import TEST_SCHEMA, teardown_test_tables  # type: ignore # noqa: E402

SHIFT_HOURS = 3
DOSE_TABLE = f"{TEST_SCHEMA}._test_dayshift_doses"
DECISION_TABLE = f"{TEST_SCHEMA}._test_dayshift_decisions"
DAY_TABLE = f"{TEST_SCHEMA}._test_dayshift_days"
DAY_TABLE_SHIFTED = f"{TEST_SCHEMA}._test_dayshift_days_shifted"
BOLUS_DOSE_TABLE = f"{TEST_SCHEMA}._test_dayshift_bolus_doses"
ANCHOR_TABLE = f"{TEST_SCHEMA}._test_dayshift_anchor"
BOLUS_COUNT_TABLE = f"{TEST_SCHEMA}._test_dayshift_bolus_counts"
INSULIN_INPUT_TABLE = f"{TEST_SCHEMA}._test_dayshift_insulin_input"
INSULIN_TABLE = f"{TEST_SCHEMA}._test_dayshift_insulin"
ALL_TABLES = [DOSE_TABLE, DECISION_TABLE, DAY_TABLE, DAY_TABLE_SHIFTED, BOLUS_DOSE_TABLE, ANCHOR_TABLE,
              BOLUS_COUNT_TABLE, INSULIN_INPUT_TABLE, INSULIN_TABLE]

D1, D2 = date(2025, 3, 1), date(2025, 3, 2)


def _one(sql):
    return spark.sql(f"SELECT {sql} AS value").collect()[0]["value"]


try:
    # ---- 1. the two expressions
    assert _one(day_of_time_sql("TIMESTAMP'2025-03-02 02:59:59'", SHIFT_HOURS)) == D1, "before the boundary: the previous day"
    assert _one(day_of_time_sql("TIMESTAMP'2025-03-02 03:00:00'", SHIFT_HOURS)) == D2, "at the boundary: the day itself"
    assert _one(day_of_time_sql("TIMESTAMP'2025-03-02 02:59:59'")) == D2, "no shift: the UTC date"
    assert _one(day_of_time_string_sql("'2025-03-02T02:30:00Z'", 6)) == D1
    assert _one(day_of_time_string_sql("'2025-03-02T06:00:00Z'", 6)) == D2
    assert _one(day_of_time_string_sql("'2025-03-02T02:30:00Z'")) == D2
    for shift in (0, SHIFT_HOURS):
        assert _one(day_of_time_string_sql("'{\"$numberLong\": \"1740880800000\"}'", shift)) is None, \
            "a time string in another format gives no day"
    print("PASS: the day a time falls on, with and without a shift")

    # ---- 2. the day table
    dose_schema = ("_userId STRING, type STRING, day DATE, dose_time TIMESTAMP, loop_version STRING, version_int INT, "
                   "is_automated INT, " + ", ".join(f"{tag} INT" for tag in TAGS) + ", units DOUBLE, records INT")

    def automated_bolus(time):
        flags = [1 if tag == "plugin_automated_id" else 0 for tag in TAGS]
        return ("u1", "bolus", time.date(), time, None, None, 1, *flags, 0.3, 1)

    doses = [automated_bolus(datetime(2025, 3, 1, 22, 0)), automated_bolus(datetime(2025, 3, 1, 23, 0)),
             automated_bolus(datetime(2025, 3, 2, 1, 0))]
    decisions = [("u1", "2025-03-02T01:00:00Z", "dosingDecision", "loop", json.dumps({"version": "3.2.0"}))]
    spark.createDataFrame(doses, schema=dose_schema).write.mode("overwrite").saveAsTable(DOSE_TABLE)
    spark.createDataFrame(decisions, schema="_userId STRING, time_string STRING, type STRING, reason STRING, origin STRING") \
        .write.mode("overwrite").saveAsTable(DECISION_TABLE)

    export_loop_recommendations.run(spark, output_table=DAY_TABLE, dose_table=DOSE_TABLE, input_table=DECISION_TABLE)
    unshifted = read_test_output(spark, DAY_TABLE).set_index("day")
    assert set(unshifted.index) == {D1, D2}, sorted(unshifted.index)
    assert int(unshifted.loc[D1, "automated_boluses"]) == 2 and int(unshifted.loc[D2, "automated_boluses"]) == 1
    assert int(unshifted.loc[D1, "is_autobolus_day"]) == 0 and int(unshifted.loc[D2, "is_autobolus_day"]) == 0
    assert pd.isna(unshifted.loc[D1, "version_int"]) and int(unshifted.loc[D2, "version_int"]) == 3002000

    export_loop_recommendations.run(spark, output_table=DAY_TABLE_SHIFTED, dose_table=DOSE_TABLE,
                                    input_table=DECISION_TABLE, day_shift_hours=SHIFT_HOURS)
    shifted = read_test_output(spark, DAY_TABLE_SHIFTED).set_index("day")
    assert set(shifted.index) == {D1}, f"under the shift all three boluses fall on one day, got {sorted(shifted.index)}"
    assert int(shifted.loc[D1, "automated_boluses"]) == 3 and int(shifted.loc[D1, "is_autobolus_day"]) == 1
    assert int(shifted.loc[D1, "version_int"]) == 3002000, "the decision at 01:00 belongs to the previous day"
    print("PASS: the day table: three boluses across midnight UTC are one autobolus day when the day begins at 03:00")

    # ---- 3. bolus counts
    bolus_schema = ("_userId STRING, type STRING, day DATE, dose_time TIMESTAMP, units DOUBLE, "
                    "has_normal_subtype INT, is_automated INT")
    boluses = [("user_x", "bolus", D1, datetime(2025, 3, 1, 12, 0), 2.0, 1, 0),
               ("user_x", "bolus", D2, datetime(2025, 3, 2, 1, 0), 1.0, 1, 0),
               ("user_x", "bolus", D2, datetime(2025, 3, 2, 9, 0), 1.0, 1, 0)]
    spark.createDataFrame(boluses, bolus_schema).write.mode("overwrite").saveAsTable(BOLUS_DOSE_TABLE)
    setup_test_table(spark, ANCHOR_TABLE, make_loop_recs("user_x", D1, 2, "autobolus"))

    def manual_boluses_by_day(day_shift_hours):
        export_nma_user_day_bolus_classification.run(
            spark, dose_table=BOLUS_DOSE_TABLE, anchor_table=ANCHOR_TABLE, output_table=BOLUS_COUNT_TABLE,
            day_shift_hours=day_shift_hours)
        result = read_test_output(spark, BOLUS_COUNT_TABLE)
        return {pd.Timestamp(row["local_day"]).date(): int(row["manual_normal_bolus_count"]) for _, row in result.iterrows()}

    assert manual_boluses_by_day(0) == {D1: 1, D2: 2}, manual_boluses_by_day(0)
    assert manual_boluses_by_day(SHIFT_HOURS) == {D1: 2, D2: 1}, manual_boluses_by_day(SHIFT_HOURS)
    print("PASS: bolus counts: a bolus at 01:00 UTC is counted on the previous day when the day begins at 03:00")

    # ---- 4. total daily insulin
    bolus = make_bolus_events("user_t", D2, n_non_meal=1, non_meal_units=2.0)[0]
    # The bolus at 01:00, and one basal record by each upload route at midday so that the input
    # holds every column the script reads (the builders leave unused fields empty, and a column
    # that is empty in every row has no type).
    rows = [{**bolus, "time_string": "2025-03-02T01:00:00Z", "created_timestamp": "2025-03-02T01:00:00Z"},
            make_basal_row("user_t", D2, hour=12, duration_hours=1, rate_u_per_hr=1.0),
            make_loop_direct_basal_row("user_other", D2, hour=12, duration_hours=1, delivered_units=1.0)]
    keep = {key for row in rows for key in row if row[key] is not None}
    setup_test_table(spark, INSULIN_INPUT_TABLE, [{key: value for key, value in row.items() if key in keep} for row in rows])

    def bolus_units_by_day(day_shift_hours):
        export_nma_user_day_tdd.run(spark, input_table=INSULIN_INPUT_TABLE, output_table=INSULIN_TABLE,
                                    day_shift_hours=day_shift_hours)
        result = read_test_output(spark, INSULIN_TABLE)
        of_user = result[result["_userId"] == "user_t"]
        return {pd.Timestamp(row["local_day"]).date(): float(row["bolus_units"]) for _, row in of_user.iterrows()}

    # the midday basal keeps a row for the UTC date under the shift, with no bolus on it
    assert bolus_units_by_day(0) == {D2: 2.0}, bolus_units_by_day(0)
    assert bolus_units_by_day(SHIFT_HOURS) == {D1: 2.0, D2: 0.0}, bolus_units_by_day(SHIFT_HOURS)
    print("PASS: total daily insulin: a bolus at 01:00 UTC is credited to the previous day when the day begins at 03:00")

    print("\nAll tests passed.")

finally:
    teardown_test_tables(spark, *ALL_TABLES)

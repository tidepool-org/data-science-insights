"""
Unit test for export_cbg_from_overrides.py.

Tests: CBG readings are matched to all overrides within the time window
(override duration + 2-hour buffer). Both valid and invalid overrides
appear with is_valid_name_only_seg{2,3} and is_starting_glucose_in_range
columns for downstream filtering, and override_time + duration carry
through for the per-activation grain in compute_glycemic_endpoints.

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
from export_cbg_from_overrides import run  # type: ignore # noqa: E402
from staging_test_helpers import (  # noqa: E402
    TEST_SCHEMA,
    assert_row_count,
    read_test_output,
    setup_test_table,
    teardown_test_tables,
)

spark = SparkSession.builder.getOrCreate()

# --- Table names ---
OVERRIDES_TABLE = f"{TEST_SCHEMA}._test_or_cbg_overrides"
CBG_TABLE = f"{TEST_SCHEMA}._test_or_cbg_input"
OUTPUT_TABLE = f"{TEST_SCHEMA}._test_or_cbg_output"

ALL_TABLES = [OVERRIDES_TABLE, CBG_TABLE, OUTPUT_TABLE]

# --- Test data ---
# Override 1: valid, Exercise, 1-hour duration starting 10:00 Jan 5
#   Window: 10:00 to 13:00 (10:00 + 1hr + 2hr buffer)
#   Starting glucose 120 mg/dL → is_starting_glucose_in_range=True
# Override 2: invalid (is_valid_name_only_seg2=False), Sleep, 8-hour duration starting 10:00 Jan 6
#   Starting glucose 200 mg/dL → is_starting_glucose_in_range=False
overrides_rows = [
    {
        "_userId": "user_a",
        "override_time": datetime(2025, 1, 5, 10, 0, 0),
        "overridePreset": "Exercise",
        "basalRateScaleFactor": 0.5,
        "bg_target_low": 150.0,
        "bg_target_high": 160.0,
        "carbRatioScaleFactor": 1.0,
        "insulinSensitivityScaleFactor": 1.5,
        "duration": 3600,
        "outcome_window_seconds": 10800,
        "period_end": date(2025, 1, 28),
        "dosing_mode": "autobolus",
        "segment": "tb_to_ab_seg2",
        "is_valid_name_only_seg2": True,
        "is_valid_name_only_seg3": True,
        "is_starting_glucose_in_range": True,
        "passes_outcome_window_coverage": True,
    },
    {
        "_userId": "user_a",
        "override_time": datetime(2025, 1, 6, 10, 0, 0),
        "overridePreset": "Sleep",
        "basalRateScaleFactor": 0.8,
        "bg_target_low": 100.0,
        "bg_target_high": 110.0,
        "carbRatioScaleFactor": 1.0,
        "insulinSensitivityScaleFactor": 1.0,
        "duration": 28800,
        "outcome_window_seconds": 36000,
        "period_end": date(2025, 1, 14),
        "dosing_mode": "temp_basal",
        "segment": "tb_to_ab_seg1",
        "is_valid_name_only_seg2": False,
        "is_valid_name_only_seg3": False,
        "is_starting_glucose_in_range": False,
        "passes_outcome_window_coverage": False,
    },
]

cbg_rows = [
    {  # Row 1: within override window (11:00, between 10:00–13:00) — included
        "_userId": "user_a",
        "cbg_timestamp": datetime(2025, 1, 5, 11, 0),
        "cbg_mg_dl": 140.0,
    },
    {  # Row 2: within 2h buffer (12:30, after 1hr override but before 13:00) — included
        "_userId": "user_a",
        "cbg_timestamp": datetime(2025, 1, 5, 12, 30),
        "cbg_mg_dl": 135.0,
    },
    {  # Row 3: before override start — excluded
        "_userId": "user_a",
        "cbg_timestamp": datetime(2025, 1, 5, 9, 0),
        "cbg_mg_dl": 130.0,
    },
    {  # Row 4: after override + buffer (13:05 > 13:00) — excluded
        "_userId": "user_a",
        "cbg_timestamp": datetime(2025, 1, 5, 13, 5),
        "cbg_mg_dl": 145.0,
    },
    {  # Row 5: matches invalid override time window — included with is_valid_name_only_seg2=False
        "_userId": "user_a",
        "cbg_timestamp": datetime(2025, 1, 6, 12, 0),
        "cbg_mg_dl": 150.0,
    },
    {  # Row 6: different user — excluded
        "_userId": "user_b",
        "cbg_timestamp": datetime(2025, 1, 5, 11, 0),
        "cbg_mg_dl": 120.0,
    },
]

# Every reading above is plausible; the staging reads plausible readings only (2026-12-03).
for _row in cbg_rows:
    _row["is_plausible"] = True
# Row 7: within the Exercise window (11:30) but outside the plausible range — excluded
cbg_rows.append({"_userId": "user_a", "cbg_timestamp": datetime(2025, 1, 5, 11, 30), "cbg_mg_dl": 600.0, "is_plausible": False})

# --- Run test ---
try:
    setup_test_table(spark, OVERRIDES_TABLE, overrides_rows)
    setup_test_table(spark, CBG_TABLE, cbg_rows)

    run(
        spark,
        output_table=OUTPUT_TABLE,
        overrides_table=OVERRIDES_TABLE,
        loop_cbg_table=CBG_TABLE,
    )

    result = read_test_output(spark, OUTPUT_TABLE)

    # 1. 3 rows: 2 from valid Exercise override + 1 from invalid Sleep override
    assert_row_count(result, 3, "CBG readings within all override windows")

    # 2. Both valid and invalid overrides present
    presets = sorted(result["overridePreset"].unique().tolist())
    assert presets == ["Exercise", "Sleep"], f"expected [Exercise, Sleep], got {presets}"
    print("PASS: both valid and invalid overrides included")

    # 3. is_valid_name_only_seg2 flag distinguishes valid Exercise from invalid Sleep.
    valid_mask = result["is_valid_name_only_seg2"].astype(bool)
    valid_rows = result[valid_mask]
    invalid_rows = result[~valid_mask]
    assert len(valid_rows) == 2, f"expected 2 valid rows, got {len(valid_rows)}"
    assert len(invalid_rows) == 1, f"expected 1 invalid row, got {len(invalid_rows)}"
    assert invalid_rows.iloc[0]["overridePreset"] == "Sleep", "invalid row should be Sleep"
    print("PASS: is_valid_name_only_seg2 correctly flags valid/invalid overrides")

    # 4. Correct CBG values
    cbg_values = sorted(result["cbg_mg_dl"].astype(float).tolist())
    assert cbg_values == [135.0, 140.0, 150.0], f"expected [135.0, 140.0, 150.0], got {cbg_values}"
    print("PASS: correct CBG values, the reading outside the plausible range left out")

    # 5. is_starting_glucose_in_range carried through from the overrides table.
    exercise_rows = result[result["overridePreset"] == "Exercise"]
    sleep_rows = result[result["overridePreset"] == "Sleep"]
    assert all(exercise_rows["is_starting_glucose_in_range"].astype(bool)), \
        "Exercise rows should carry is_starting_glucose_in_range=True"
    assert not any(sleep_rows["is_starting_glucose_in_range"].astype(bool)), \
        "Sleep rows should carry is_starting_glucose_in_range=False"
    print("PASS: is_starting_glucose_in_range carried from overrides")
    assert all(exercise_rows["passes_outcome_window_coverage"].astype(bool)) \
        and not any(sleep_rows["passes_outcome_window_coverage"].astype(bool)), \
        "passes_outcome_window_coverage is carried from the overrides table"
    print("PASS: passes_outcome_window_coverage carried from overrides")

    # 6. override_time and duration carried through (per-activation grain for
    #    downstream compute_glycemic_endpoints).
    assert "override_time" in result.columns, "override_time should be carried into valid_override_cbg"
    assert "duration" in result.columns, "duration should be carried into valid_override_cbg"
    assert all(exercise_rows["duration"].astype(int) == 3600), "Exercise duration should be 3600"
    print("PASS: override_time + duration carried from overrides")

    print("\nAll tests passed.")

finally:
    teardown_test_tables(spark, *ALL_TABLES)

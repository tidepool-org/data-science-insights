"""
Unit test for export_overrides_from_transitions.py.

Tests: override extraction, segment assignment, dosing_mode classification,
name-only and full-config validity checks, exclusion of out-of-range and
null-preset rows, and starting-glucose attachment + in-range flag.

Run on Databricks.
"""

import sys
from datetime import date, datetime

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
from export_overrides_from_transitions import run  # type: ignore # noqa: E402
from staging_test_helpers import (  # noqa: E402
    TEST_SCHEMA,
    assert_row_count,
    read_test_output,
    setup_test_table,
    teardown_test_tables,
)

spark = SparkSession.builder.getOrCreate()

# --- Table names ---
BDDP_TABLE = f"{TEST_SCHEMA}._test_or_trans_bddp"
SEGMENTS_TABLE = f"{TEST_SCHEMA}._test_or_trans_segments"
LOOP_CBG_TABLE = f"{TEST_SCHEMA}._test_or_trans_loop_cbg"
COHORT_TABLE = f"{TEST_SCHEMA}._test_or_trans_cohort"
OUTPUT_TABLE = f"{TEST_SCHEMA}._test_or_trans_output"

ALL_TABLES = [BDDP_TABLE, SEGMENTS_TABLE, LOOP_CBG_TABLE, COHORT_TABLE, OUTPUT_TABLE]

# --- Test data ---
segments_rows = [
    {
        "_userId": "user_a",
        "tb_to_ab_seg1_start": date(2025, 1, 1),
        "tb_to_ab_seg1_end": date(2025, 1, 14),
        "tb_to_ab_seg2_start": date(2025, 1, 15),
        "tb_to_ab_seg2_end": date(2025, 1, 28),
        "tb_to_ab_seg3_start": date(2025, 1, 29),
        "tb_to_ab_seg3_end": date(2025, 2, 11),
        "segment_rank": 1,
    },
    # user_b: the rank-1 window (December) is not the window the comparison analyzes; the
    # rank-2 window (January) is. The activations staged are those of the January window.
    {
        "_userId": "user_b",
        "tb_to_ab_seg1_start": date(2024, 12, 1),
        "tb_to_ab_seg1_end": date(2024, 12, 14),
        "tb_to_ab_seg2_start": date(2024, 12, 15),
        "tb_to_ab_seg2_end": date(2024, 12, 28),
        "tb_to_ab_seg3_start": date(2024, 12, 29),
        "tb_to_ab_seg3_end": date(2025, 1, 11),
        "segment_rank": 1,
    },
    {
        "_userId": "user_b",
        "tb_to_ab_seg1_start": date(2025, 1, 1),
        "tb_to_ab_seg1_end": date(2025, 1, 14),
        "tb_to_ab_seg2_start": date(2025, 1, 15),
        "tb_to_ab_seg2_end": date(2025, 1, 28),
        "tb_to_ab_seg3_start": date(2025, 1, 29),
        "tb_to_ab_seg3_end": date(2025, 2, 11),
        "segment_rank": 2,
    },
    # user_c: a rank-1 window that is in no cohort, so no activation of this user is staged.
    {
        "_userId": "user_c",
        "tb_to_ab_seg1_start": date(2025, 1, 1),
        "tb_to_ab_seg1_end": date(2025, 1, 14),
        "tb_to_ab_seg2_start": date(2025, 1, 15),
        "tb_to_ab_seg2_end": date(2025, 1, 28),
        "tb_to_ab_seg3_start": date(2025, 1, 29),
        "tb_to_ab_seg3_end": date(2025, 2, 11),
        "segment_rank": 1,
    },
]

# The cohort table's two columns the staging reads: which window of a user is analyzed.
cohort_rows = [
    {"_userId": "user_a", "tb_to_ab_seg1_start": date(2025, 1, 1), "in_transition_cohort": True},
    {"_userId": "user_b", "tb_to_ab_seg1_start": date(2024, 12, 1), "in_transition_cohort": False},
    {"_userId": "user_b", "tb_to_ab_seg1_start": date(2025, 1, 1), "in_transition_cohort": True},
    {"_userId": "user_c", "tb_to_ab_seg1_start": date(2025, 1, 1), "in_transition_cohort": False},
]

# Exercise preset: 3 in seg1 + 2 in seg2 + 3 in seg3, same params → valid for
# both seg2 and seg3 pairings (name + full). Includes a NULL-programmed-duration
# row (seg1, Jan 7 — effective duration falls back to the segment-end clip since
# LEAST skips NULLs) and a segment-end-clipped row (seg3, Feb 11 20:00 — stated
# 28800 s crosses the Feb 11 seg3 end, clipped to 14400 s).
# Sleep preset: 1 in seg1 + 2 in seg2 + 0 in seg3 → invalid for both pairings
# (needs ≥2 in seg1 too); the two seg2 activations sit 2 h apart so the first
# one's 8-h stated duration is gap-truncated to 7200 s.
EXERCISE = {
    "overridePreset": "Exercise",
    "basalRateScaleFactor": "0.5",
    "bgTarget": '{"low": 8.3, "high": 8.9}',
    "carbRatioScaleFactor": "1.0",
    "insulinSensitivityScaleFactor": "1.5",
    "duration": "3600",
}

SLEEP = {
    "overridePreset": "Sleep",
    "basalRateScaleFactor": "0.8",
    "bgTarget": '{"low": 5.6, "high": 6.1}',
    "carbRatioScaleFactor": "1.0",
    "insulinSensitivityScaleFactor": "1.0",
    "duration": "28800",
}

bddp_rows = [
    # Exercise in seg1 (×2)
    # Jan 3 10:00: starting glucose 120 (in range)
    # Jan 5 10:00: starting glucose 200 (out of range)
    {"_userId": "user_a", "time_string": "2025-01-03 10:00:00", "created_timestamp": "2025-01-03 10:00:01", **EXERCISE},
    {"_userId": "user_a", "time_string": "2025-01-05 10:00:00", "created_timestamp": "2025-01-05 10:00:01", **EXERCISE},
    # Exercise in seg1 with NULL programmed duration (indefinite override):
    # effective duration = clip to seg1 end (Jan 15 00:00 − Jan 7 10:00 = 655200 s).
    {"_userId": "user_a", "time_string": "2025-01-07 10:00:00", "created_timestamp": "2025-01-07 10:00:01", **{**EXERCISE, "duration": None}},
    # Exercise in seg2 (×2)
    # Jan 17 10:00: starting glucose 90 (in range)
    # Jan 19 10:00: no CBG within 30 min (NULL starting glucose, not in range)
    {"_userId": "user_a", "time_string": "2025-01-17 10:00:00", "created_timestamp": "2025-01-17 10:00:01", **EXERCISE},
    {"_userId": "user_a", "time_string": "2025-01-19 10:00:00", "created_timestamp": "2025-01-19 10:00:01", **EXERCISE},
    # Exercise in seg3 (×3): first two with in-range starting glucose; the
    # Feb 11 20:00 activation states 28800 s but seg3 ends Feb 11, so the
    # segment clip cuts the effective duration to 14400 s (Feb 12 00:00).
    {"_userId": "user_a", "time_string": "2025-01-31 10:00:00", "created_timestamp": "2025-01-31 10:00:01", **EXERCISE},
    {"_userId": "user_a", "time_string": "2025-02-02 10:00:00", "created_timestamp": "2025-02-02 10:00:01", **EXERCISE},
    {"_userId": "user_a", "time_string": "2025-02-11 20:00:00", "created_timestamp": "2025-02-11 20:00:01", **{**EXERCISE, "duration": "28800"}},
    # Sleep in seg1 (×1)
    {"_userId": "user_a", "time_string": "2025-01-04 22:00:00", "created_timestamp": "2025-01-04 22:00:01", **SLEEP},
    # Sleep in seg2 (×2). The 20:00 activation's stated 28800 s (8 h) is
    # gap-truncated to 7200 s by the 22:00 activation that follows it.
    {"_userId": "user_a", "time_string": "2025-01-16 20:00:00", "created_timestamp": "2025-01-16 20:00:01", **SLEEP},
    {"_userId": "user_a", "time_string": "2025-01-16 22:00:00", "created_timestamp": "2025-01-16 22:00:01", **SLEEP},
    # Outside segments — excluded (Feb 12 is past seg3 end Feb 11)
    {"_userId": "user_a", "time_string": "2025-02-12 10:00:00", "created_timestamp": "2025-02-12 10:00:01", **EXERCISE},
    # user_b, preset "Walk": Dec 20 lies in the rank-1 window only and is not staged; Jan 10
    # lies in both windows (the third period of rank 1, the first period of rank 2) and is
    # staged once, in the first period of the analyzed window.
    {"_userId": "user_b", "time_string": "2024-12-20 10:00:00", "created_timestamp": "2024-12-20 10:00:01", **{**EXERCISE, "overridePreset": "Walk"}},
    {"_userId": "user_b", "time_string": "2025-01-10 10:00:00", "created_timestamp": "2025-01-10 10:00:01", **{**EXERCISE, "overridePreset": "Walk"}},
    # user_c: no window in the cohort, so this activation is not staged.
    {"_userId": "user_c", "time_string": "2025-01-05 10:00:00", "created_timestamp": "2025-01-05 10:00:01", **{**EXERCISE, "overridePreset": "Walk"}},
    # Null preset — excluded by WHERE overridePreset IS NOT NULL
    {
        "_userId": "user_a",
        "time_string": "2025-01-05 14:00:00",
        "created_timestamp": "2025-01-05 14:00:01",
        "overridePreset": None,
        "basalRateScaleFactor": None,
        "bgTarget": None,
        "carbRatioScaleFactor": None,
        "insulinSensitivityScaleFactor": None,
        "duration": None,
    },
]

# Loop CBG: covers some but not all overrides; stays well within the 30-min
# lookback window for the activations we want to test, and is intentionally
# absent for Jan 19 (the "no CBG in window" case).
loop_cbg_rows = [
    # Jan 3 10:00 Exercise activation — CBG at 09:55, 120 mg/dL (in range)
    {"_userId": "user_a", "cbg_timestamp": datetime(2025, 1, 3, 9, 55), "cbg_mg_dl": 120.0},
    # Jan 5 10:00 Exercise activation — CBG at 09:50, 200 mg/dL (out of range)
    {"_userId": "user_a", "cbg_timestamp": datetime(2025, 1, 5, 9, 50), "cbg_mg_dl": 200.0},
    # Jan 4 22:00 Sleep activation — CBG at 21:45, 110 mg/dL (in range)
    {"_userId": "user_a", "cbg_timestamp": datetime(2025, 1, 4, 21, 45), "cbg_mg_dl": 110.0},
    # Jan 16 22:00 Sleep activation — CBG at 21:50, 95 mg/dL (in range)
    {"_userId": "user_a", "cbg_timestamp": datetime(2025, 1, 16, 21, 50), "cbg_mg_dl": 95.0},
    # Jan 17 10:00 Exercise activation — CBG at 09:45, 90 mg/dL (in range)
    {"_userId": "user_a", "cbg_timestamp": datetime(2025, 1, 17, 9, 45), "cbg_mg_dl": 90.0},
    # Stray reading just outside the 30-min window for Jan 19 10:00 (at 09:25,
    # 35 minutes earlier) — should NOT be picked up as starting glucose.
    {"_userId": "user_a", "cbg_timestamp": datetime(2025, 1, 19, 9, 25), "cbg_mg_dl": 130.0},
    # Jan 31 10:00 Exercise activation — CBG at 09:50, 130 mg/dL (in range)
    {"_userId": "user_a", "cbg_timestamp": datetime(2025, 1, 31, 9, 50), "cbg_mg_dl": 130.0},
    # Feb 2 10:00 Exercise activation — CBG at 09:50, 100 mg/dL (in range)
    {"_userId": "user_a", "cbg_timestamp": datetime(2025, 2, 2, 9, 50), "cbg_mg_dl": 100.0},
]

# Every reading above is plausible; the staging reads plausible readings only (2026-12-03).
for _row in loop_cbg_rows:
    _row["is_plausible"] = True
# Jan 3 10:00 Exercise activation — a later reading at 09:58 outside the plausible range: the
# starting glucose stays the plausible 09:55 reading (120 mg/dL).
loop_cbg_rows.append({"_userId": "user_a", "cbg_timestamp": datetime(2025, 1, 3, 9, 58), "cbg_mg_dl": 600.0,
                      "is_plausible": False})

# Jan 3 10:00 Exercise activation (one hour): its outcome window runs to 13:00, three hours, which
# would hold 36 readings. 26 plausible readings from 10:05 put it over 70% (25.2); a 27th outside the
# plausible range is not counted. The Jan 5 10:00 activation has no reading in its window.
from datetime import timedelta  # noqa: E402

for _step in range(26):
    loop_cbg_rows.append({"_userId": "user_a", "cbg_timestamp": datetime(2025, 1, 3, 10, 5) + timedelta(minutes=5 * _step),
                          "cbg_mg_dl": 110.0, "is_plausible": True})
loop_cbg_rows.append({"_userId": "user_a", "cbg_timestamp": datetime(2025, 1, 3, 12, 15), "cbg_mg_dl": 20.0,
                      "is_plausible": False})

# A preset is matched on its covered activations. Four more Exercise activations get the same 26
# readings from five minutes after activation (so no starting glucose moves): Jan 5 in the first
# period, Jan 17 in the second, Jan 31 and Feb 2 in the third. Exercise then has two covered
# activations in the first period (Jan 3, Jan 5), one in the second (Jan 17; Jan 19 has no reading
# in its window), and two in the third. It is matched for the third-period pairing and not for the
# second, though it has two activations by name in every period.
for _day in (datetime(2025, 1, 5, 10, 5), datetime(2025, 1, 17, 10, 5), datetime(2025, 1, 31, 10, 5), datetime(2025, 2, 2, 10, 5)):
    for _step in range(26):
        loop_cbg_rows.append({"_userId": "user_a", "cbg_timestamp": _day + timedelta(minutes=5 * _step),
                              "cbg_mg_dl": 110.0, "is_plausible": True})

# --- Run test ---
try:
    setup_test_table(spark, SEGMENTS_TABLE, segments_rows)
    setup_test_table(spark, BDDP_TABLE, bddp_rows)
    setup_test_table(spark, LOOP_CBG_TABLE, loop_cbg_rows)
    setup_test_table(spark, COHORT_TABLE, cohort_rows)

    run(
        spark,
        output_table=OUTPUT_TABLE,
        bddp_table=BDDP_TABLE,
        transition_segments_table=SEGMENTS_TABLE,
        transition_cohort_table=COHORT_TABLE,
        loop_cbg_table=LOOP_CBG_TABLE,
    )

    result = read_test_output(spark, OUTPUT_TABLE)

    # 1. 12 rows: 8 Exercise (3 seg1 + 2 seg2 + 3 seg3) + 3 Sleep (1 seg1 + 2 seg2) of user_a,
    #    and 1 Walk of user_b; outside-segments and null-preset excluded.
    assert_row_count(result, 12, "overrides within the analyzed transition windows")

    # 1b. The window is the one the comparison analyzes, not the rank-1 window.
    walk = result[result["overridePreset"] == "Walk"]
    assert set(walk["_userId"]) == {"user_b"}, "a user with no window in the cohort has no activation staged"
    assert len(walk) == 1 and str(walk.iloc[0]["override_time"])[:10] == "2025-01-10", walk
    assert walk.iloc[0]["segment"] == "tb_to_ab_seg1" and str(walk.iloc[0]["tb_to_ab_seg1_start"])[:10] == "2025-01-01", \
        "the activation is placed in the analyzed window (rank 2), where it falls in the first period"

    # 2. Exercise: at least 2 activations by name in every period, and matched on the covered ones:
    #    2 covered in seg1, 1 in seg2, 2 in seg3, so matched for the seg3 pairing only.
    exercise = result[result["overridePreset"] == "Exercise"]
    assert len(exercise) == 8, f"expected 8 Exercise rows, got {len(exercise)}"
    assert set(exercise["n_seg1_name"]) == {3} and set(exercise["n_seg2_name"]) == {2} and set(exercise["n_seg3_name"]) == {3}
    assert set(exercise["n_seg1_name_covered"]) == {2}, set(exercise["n_seg1_name_covered"])
    assert set(exercise["n_seg2_name_covered"]) == {1}, set(exercise["n_seg2_name_covered"])
    assert set(exercise["n_seg3_name_covered"]) == {2}, set(exercise["n_seg3_name_covered"])
    assert not any(exercise["is_valid_name_only_seg2"]), "one covered activation in seg2: not matched"
    assert all(exercise["is_valid_name_only_seg3"]), "Exercise should be valid_name_only_seg3"
    assert all(exercise["is_valid_full_seg2"]), "Exercise should be valid_full_seg2"
    assert all(exercise["is_valid_full_seg3"]), "Exercise should be valid_full_seg3"
    print("PASS: Exercise preset matched on its covered activations (seg3 pairing only)")

    # 3. Sleep: 1 in seg1 + 2 in seg2 + 0 in seg3 → invalid for both pairings
    #    (name-only validity needs ≥2 in seg1 as well).
    sleep = result[result["overridePreset"] == "Sleep"]
    assert len(sleep) == 3, f"expected 3 Sleep rows, got {len(sleep)}"
    assert not any(sleep["is_valid_name_only_seg2"]), "Sleep should be invalid (seg2)"
    assert not any(sleep["is_valid_name_only_seg3"]), "Sleep should be invalid (seg3)"
    print("PASS: Sleep preset invalid for both pairings")

    # 4. Correct dosing_mode: seg1 = temp_basal, seg2 + seg3 = autobolus.
    seg1 = result[result["segment"] == "tb_to_ab_seg1"]
    seg2 = result[result["segment"] == "tb_to_ab_seg2"]
    seg3 = result[result["segment"] == "tb_to_ab_seg3"]
    assert all(seg1["dosing_mode"] == "temp_basal"), "seg1 dosing_mode should be temp_basal"
    assert all(seg2["dosing_mode"] == "autobolus"), "seg2 dosing_mode should be autobolus"
    assert all(seg3["dosing_mode"] == "autobolus"), "seg3 dosing_mode should be autobolus"
    assert len(seg3) == 3, f"expected 3 seg3 rows, got {len(seg3)}"
    print("PASS: correct dosing_mode per segment (seg1 / seg2 / seg3)")

    # 5. bg_target values converted to mg/dL (deterministic mmol → mg/dL conversion).
    ex_row = exercise.iloc[0]
    btl = float(ex_row["bg_target_low"])
    expected_btl = round(8.3 * 18.01559, 1)
    assert abs(btl - expected_btl) < 0.001, f"bg_target_low: expected {expected_btl}, got {btl}"
    print(f"PASS: bg_target_low converted to mg/dL ({btl:.4f})")

    # 6. Starting glucose attached + in-range flag works for all four cases.
    by_time = {r["override_time"]: r for _, r in result.iterrows()}

    jan3 = by_time[pd.Timestamp(2025, 1, 3, 10, 0)]
    assert float(jan3["starting_glucose"]) == 120.0, (
        f"Jan 3 starting_glucose is the latest plausible reading, got {jan3['starting_glucose']}"
    )
    assert bool(jan3["is_starting_glucose_in_range"]), "Jan 3 should be in-range (120)"

    jan5 = by_time[pd.Timestamp(2025, 1, 5, 10, 0)]
    assert float(jan5["starting_glucose"]) == 200.0, f"Jan 5 starting_glucose: {jan5['starting_glucose']}"
    assert not bool(jan5["is_starting_glucose_in_range"]), "Jan 5 should be out-of-range (200)"

    jan17 = by_time[pd.Timestamp(2025, 1, 17, 10, 0)]
    assert float(jan17["starting_glucose"]) == 90.0, f"Jan 17 starting_glucose: {jan17['starting_glucose']}"
    assert bool(jan17["is_starting_glucose_in_range"]), "Jan 17 should be in-range (90)"

    jan19 = by_time[pd.Timestamp(2025, 1, 19, 10, 0)]
    # 35-minute-earlier reading is outside the 30-min lookback window, so NULL.
    assert pd.isna(jan19["starting_glucose"]), (
        f"Jan 19 starting_glucose should be NULL, got {jan19['starting_glucose']}"
    )
    assert not bool(jan19["is_starting_glucose_in_range"]), "Jan 19 should be out-of-range (NULL)"
    print("PASS: starting_glucose + is_starting_glucose_in_range correctly attached")

    # 6b. Glucose coverage of the outcome window (activation to two hours after its end).
    assert int(jan3["outcome_window_expected_readings"]) == 36, jan3["outcome_window_expected_readings"]
    assert int(jan3["outcome_window_readings"]) == 26, "the implausible reading is not counted"
    assert bool(jan3["passes_outcome_window_coverage"]), "26 of 36 is over 70%"
    assert int(jan5["outcome_window_readings"]) == 26 and bool(jan5["passes_outcome_window_coverage"])
    assert int(jan19["outcome_window_readings"]) == 0 and not bool(jan19["passes_outcome_window_coverage"])
    for _, r in result.iterrows():
        expected = float(r["outcome_window_seconds"]) // 300
        assert int(r["outcome_window_expected_readings"]) == expected, r["override_time"]
        assert float(r["outcome_window_seconds"]) <= float(r["duration"]) + 7200, r["override_time"]
    # The outcome window is the effective duration plus two hours, cut at the end of the period.
    assert float(jan3["outcome_window_seconds"]) == 3600.0 + 7200.0, "an activation well inside its period keeps the two hours"
    cut = result[result["override_time"].astype(str).str.startswith("2025-02-11 20:00")].iloc[0]
    assert float(cut["outcome_window_seconds"]) == 14400.0, (
        f"an activation that runs to the end of its period has no time after it, got {cut['outcome_window_seconds']}")
    assert str(cut["period_end"])[:10] == "2025-02-11"
    for _, r in result.iterrows():
        expected = float(r["outcome_window_seconds"]) // 300
        assert bool(r["passes_outcome_window_coverage"]) == (int(r["outcome_window_readings"]) >= 0.70 * expected)
    print("PASS: outcome window coverage counted and judged per activation")

    # 7. stated_duration carries the as-programmed value; duration is the
    #    effective (gap-truncated) value. Jan 16 20:00 Sleep states 28800 s but
    #    is cut to 7200 s by the 22:00 activation; untruncated rows are equal.
    jan16_20 = by_time[pd.Timestamp(2025, 1, 16, 20, 0)]
    assert float(jan16_20["stated_duration"]) == 28800.0, (
        f"Jan 16 20:00 stated_duration: {jan16_20['stated_duration']}"
    )
    assert float(jan16_20["duration"]) == 7200.0, (
        f"Jan 16 20:00 effective duration: {jan16_20['duration']}"
    )
    assert float(jan3["stated_duration"]) == 3600.0, (
        f"Jan 3 stated_duration: {jan3['stated_duration']}"
    )
    assert float(jan3["duration"]) == 3600.0, f"Jan 3 duration: {jan3['duration']}"
    print("PASS: stated_duration preserved; effective duration gap-truncated")

    # 8. NULL programmed duration: stated stays NULL, but effective falls back
    #    (LEAST skips NULLs) — here to the seg1-end clip, Jan 15 00:00 −
    #    Jan 7 10:00 = 655200 s (the next override, Jan 16 20:00, is after the
    #    clip point, so the clip wins).
    jan7 = by_time[pd.Timestamp(2025, 1, 7, 10, 0)]
    assert pd.isna(jan7["stated_duration"]), (
        f"Jan 7 stated_duration should be NULL, got {jan7['stated_duration']}"
    )
    assert float(jan7["duration"]) == 655200.0, f"Jan 7 duration: {jan7['duration']}"
    print("PASS: NULL programmed duration → effective falls back to segment clip")

    # 9. Segment-end clip with stated preserved: Feb 11 20:00 states 28800 s but
    #    seg3 ends Feb 11 → effective = Feb 12 00:00 − Feb 11 20:00 = 14400 s.
    feb11 = by_time[pd.Timestamp(2025, 2, 11, 20, 0)]
    assert float(feb11["stated_duration"]) == 28800.0, (
        f"Feb 11 stated_duration: {feb11['stated_duration']}"
    )
    assert float(feb11["duration"]) == 14400.0, f"Feb 11 duration: {feb11['duration']}"
    print("PASS: segment-end clip cuts effective duration, stated preserved")

    print("\nAll tests passed.")

finally:
    teardown_test_tables(spark, *ALL_TABLES)

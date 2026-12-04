"""
Local test of analysis/analysis_nma_11-6_day_boundary_sensitivity.py, the day boundary
sensitivity of the user-days with and without meal announcement (NMA decision D45). Pure
pandas and scipy, no Spark.

The cohort tables of the three builds are small designed frames. Checked:
  - the primary build's paired rows are analysis 8-1's own, value for value
  - a build's rows carry its shift and its label
  - the comparison table sets the builds side by side and each shift's change from the
    primary is that build's mean difference less the primary's, computed here by hand
  - the day counts are those of the frame
  - a missing snapshot of a shifted build is refused by name
"""

import importlib.util
import os
import sys

import pandas as pd

_here = os.path.dirname(os.path.abspath(__file__))
_ANALYSIS = os.path.normpath(os.path.join(_here, "..", "..", "analysis"))
sys.path.insert(0, _ANALYSIS)
sys.path.insert(0, os.path.normpath(os.path.join(_here, "..")))
from offline_test_helpers import raises, run_tests  # noqa: E402

from utils import statistics  # type: ignore # noqa: E402
from utils.data_loading import NMA_ENDPOINTS  # type: ignore # noqa: E402

_spec = importlib.util.spec_from_file_location(
    "day_boundary", os.path.join(_ANALYSIS, "analysis_nma_11-6_day_boundary_sensitivity.py"))
day_boundary = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(day_boundary)

USERS = ["u1", "u2", "u3", "u4", "u5"]


def cohort_frame(time_in_range_without_entries):
    """Five adult users with type 1 diabetes, each with one day with no carbohydrate and no
    bolus entry and one day with a carbohydrate entry. Time in range on the day with an entry
    is 60 + the user's number; on the day without, the value given for that user. Every other
    endpoint is the same on both days, so only time in range differs between builds."""
    rows = []
    for number, user in enumerate(USERS, 1):
        for without_entries in (True, False):
            row = {"_userId": user, "is_pediatric": False, "diagnosis_group": "type1",
                   "in_ce0_be0": without_entries, "in_ce0_be_le1": without_entries, "in_ce0_be_inf": without_entries,
                   "in_ce_gt0": not without_entries}
            for endpoint, _ in NMA_ENDPOINTS:
                row[endpoint] = 10.0 + number + (0.5 if without_entries else 0.0) * number
            row["tir"] = time_in_range_without_entries[number - 1] if without_entries else 60.0 + number
            rows.append(row)
    return pd.DataFrame(rows)


# Time in range on the days without entries, by build: the paired differences from the days
# with an entry (61..65) are 4,5,6,7,8 (mean 6), then 5,6,7,8,10 (mean 7.2), then 2,5,6,7,8 (mean 5.6).
FRAMES = {
    0: cohort_frame([65.0, 67.0, 69.0, 71.0, 73.0]),
    3: cohort_frame([66.0, 68.0, 70.0, 72.0, 75.0]),
    6: cohort_frame([63.0, 67.0, 69.0, 71.0, 73.0]),
}
CONTRASTS = day_boundary.load_paired_analysis().contrasts_table


def _paired():
    return pd.concat([day_boundary.paired_rows(day_boundary.select_days(FRAMES[hours], "adult"), hours, CONTRASTS)
                      for hours in day_boundary.BUILDS], ignore_index=True)


def test_builds_are_the_primary_then_each_shift():
    assert day_boundary.BUILDS == (0, 3, 6), day_boundary.BUILDS
    assert day_boundary.cohort_table_name(0) == "nma_user_day_analysis_ready"
    assert day_boundary.cohort_table_name(3) == "nma_user_day_analysis_ready_dayshift3h"
    assert day_boundary.build_label(0).startswith("primary") and day_boundary.build_label(6) == "day begins 06:00 UTC"


def test_primary_rows_are_those_of_analysis_8_1():
    paired = _paired()
    primary = paired[paired["day_shift_hours"] == 0].drop(columns=["day_shift_hours", "build"]).reset_index(drop=True)
    expected = CONTRASTS(day_boundary.select_days(FRAMES[0], "adult"), statistics)
    pd.testing.assert_frame_equal(primary, expected)
    assert len(paired) == 3 * 3 * len(NMA_ENDPOINTS), len(paired)


def test_comparison_sets_the_builds_side_by_side():
    comparison = day_boundary.compare_builds(_paired())
    assert len(comparison) == 3 * len(NMA_ENDPOINTS), len(comparison)
    row = comparison[(comparison["classification"] == "CE=0/BE=0") & (comparison["endpoint"] == "tir")].iloc[0]
    assert abs(row["diff_mean_shift_0h"] - 6.0) < 1e-9 and abs(row["diff_mean_shift_3h"] - 7.2) < 1e-9 \
        and abs(row["diff_mean_shift_6h"] - 5.6) < 1e-9, row.to_dict()
    assert abs(row["diff_mean_change_shift_3h"] - 1.2) < 1e-9 and abs(row["diff_mean_change_shift_6h"] + 0.4) < 1e-9, row.to_dict()
    assert int(row["n_pairs_shift_0h"]) == int(row["n_pairs_shift_3h"]) == int(row["n_pairs_shift_6h"]) == 5
    assert row["diff_ci_low_shift_0h"] < 6.0 < row["diff_ci_hi_shift_0h"]
    other = comparison[(comparison["classification"] == "CE=0/BE=0") & (comparison["endpoint"] == "cv")].iloc[0]
    assert abs(other["diff_mean_change_shift_3h"]) < 1e-9, "an endpoint that is the same in every build does not move"


def test_day_counts():
    counts = day_boundary.day_counts(day_boundary.select_days(FRAMES[3], "adult"), 3).set_index("days_of")
    assert list(counts.index) == ["analyzed days", "CE=0/BE=0", "CE=0/BE<=1", "CE=0/BE<=inf", "CE>0"], list(counts.index)
    assert int(counts.loc["analyzed days", "n_days"]) == 10 and int(counts.loc["analyzed days", "n_users"]) == 5
    assert int(counts.loc["CE=0/BE=0", "n_days"]) == 5 and int(counts.loc["CE>0", "n_users"]) == 5
    assert set(counts["day_shift_hours"]) == {3}
    assert len(day_boundary.day_counts(day_boundary.select_days(FRAMES[3], "pediatric"), 3).query("n_days > 0")) == 0


def test_a_missing_shifted_snapshot_is_refused_by_name():
    original = day_boundary.nma_snapshot_csv
    day_boundary.nma_snapshot_csv = lambda table: os.path.join(_here, "no_such_folder", table + ".csv.gz")
    try:
        raises(FileNotFoundError, "nma_user_day_analysis_ready_dayshift3h", lambda: day_boundary.read_build(3))
    finally:
        day_boundary.nma_snapshot_csv = original


if __name__ == "__main__":
    run_tests([
        test_builds_are_the_primary_then_each_shift,
        test_primary_rows_are_those_of_analysis_8_1,
        test_comparison_sets_the_builds_side_by_side,
        test_day_counts,
        test_a_missing_shifted_snapshot_is_refused_by_name,
    ], "test_analysis_nma_11_6_day_boundary")

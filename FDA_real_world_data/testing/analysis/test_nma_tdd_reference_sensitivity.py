"""
Local test of the two alternative references for the strata of total daily insulin (TDD) in
analysis/analysis_nma_8-3_tdd_stratified.py: the ratio of the day's TDD to the user's median
TDD (tables 12_3a and 12_3b) and the ratio to a rolling mean (tables 12_3c and 12_3d). Pure
pandas, no Spark. Every frame is invented.

What the code does, as asserted here:
  - Median reference: the analysis divides the day's TDD by the staged column
    `median_tdd_user` and labels the day with `utils.strata._ce0_strata`. A ratio below
    R_CUT is "Low"; a ratio equal to R_CUT is "High".
  - Rolling reference (`_add_rolling_ref`): the window is trailing and counts calendar days,
    not rows. It holds the current day and the 29 calendar days before it; the day exactly
    ROLL_WINDOW_DAYS earlier is outside. It is not centred: later days never enter.
  - Minimum-days rule: the ratio is missing until the window holds ROLL_MIN_DAYS days with a
    TDD value, and the current day counts towards that minimum (six earlier days and the
    current day are enough). The rolling mean column itself is filled from the first day;
    only the ratio is withheld. A day whose TDD is missing is not counted and gets no ratio.
  - Both alternative ratios pass through the same `_ce0_strata` as the primary ratio to the
    mean, so the cut-off (R_CUT) and the floor on a user's eligible days (MIN_REF_DAYS) are
    the same constants. The floor applies to the rolling reference as well.

Checked:
  - the median ratio and stratum for chosen days of a user with an odd number of days and a
    user with an even number of days (median = mean of the two middle values)
  - a day can change stratum between the mean reference and the median reference
  - for the user with an even number of days, the stratum of the lower middle day depends on
    whether the staged median is the midpoint or the lower middle value
  - the rolling window: current day included, trailing, calendar days, 30-day edge
  - the minimum-days rule and a missing TDD day
  - hand-computed rolling means and ratios
  - the rows stay attached to their user and day when the input rows are shuffled
  - the strata constants and function are those of utils.strata, and `run` passes both
    alternative ratios to `_ce0_strata`

Not reached: the value of `median_tdd_user` itself. It is computed in Spark SQL by
data_staging/export_nma_user_day_analysis_ready.py (`percentile_approx(..., 0.5)`), and the
division that forms `tdd_ratio_median` is written inline in `run`, which reads the snapshot
and fits the models. The test repeats that one-line division on its own frame.
"""

import importlib.util
import inspect
import os
import sys

import numpy as np
import pandas as pd

_here = os.path.dirname(os.path.abspath(__file__))
_ANALYSIS = os.path.normpath(os.path.join(_here, "..", "..", "analysis"))
sys.path.insert(0, _ANALYSIS)
sys.path.insert(0, os.path.normpath(os.path.join(_here, "..")))
from offline_test_helpers import run_tests  # noqa: E402

from utils import strata  # type: ignore # noqa: E402

_spec = importlib.util.spec_from_file_location(
    "tdd_stratified", os.path.join(_ANALYSIS, "analysis_nma_8-3_tdd_stratified.py"))
tdd_stratified = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(tdd_stratified)

TOLERANCE = 1e-9
ARM_FLAG = "in_ce0_be0"
# The floor on a user's eligible days is read from the staged column, not counted from the
# rows, so the small frames below state a value that passes it.
ELIGIBLE_DAYS_PASSING = 30
ELIGIBLE_DAYS_FAILING = 29

# Median frame. u1 has five days (odd), u2 has four (even).
ODD_USER_TDD = [10.0, 20.0, 30.0, 40.0, 100.0]
ODD_USER_MEDIAN = 30.0            # middle of 10, 20, 30, 40, 100
ODD_USER_MEAN = 40.0              # (10 + 20 + 30 + 40 + 100) / 5 = 200 / 5
EVEN_USER_TDD = [10.0, 20.0, 30.0, 40.0]
EVEN_USER_MEDIAN = 25.0           # (20 + 30) / 2
EVEN_USER_LOWER_MIDDLE = 20.0     # the lower of the two middle values

# Rolling frame.
RAMP_USER_TDD = [10.0, 20.0, 30.0, 40.0, 50.0, 60.0, 70.0, 80.0, 90.0, 100.0]   # 2025-01-01 .. 2025-01-10
EDGE_USER_DAYS = ["2025-01-01"] + [f"2025-01-{day:02d}" for day in range(25, 32)]
EDGE_USER_TDD = [100.0, 20.0, 20.0, 20.0, 20.0, 20.0, 20.0, 34.0]               # 01-01, then 01-25 .. 01-31
GAP_USER_TDD = [10.0, 10.0, 10.0, np.nan, 10.0, 10.0, 10.0, 40.0]               # 2025-03-01 .. 2025-03-08


def median_frame(even_user_median):
    """Two users, every day in the arm, with the staged per-user median and mean columns."""
    rows = []
    for user, values, median, mean in [("u1", ODD_USER_TDD, ODD_USER_MEDIAN, ODD_USER_MEAN),
                                       ("u2", EVEN_USER_TDD, even_user_median, 25.0)]:   # (10+20+30+40)/4 = 25
        for tdd in values:
            rows.append({"_userId": user, ARM_FLAG: True, "tdd_units": tdd,
                         "n_eligible_days_for_tdd": ELIGIBLE_DAYS_PASSING,
                         "median_tdd_user": median, "mean_tdd_user": mean,
                         "tdd_ratio": tdd / mean})
    frame = pd.DataFrame(rows)
    # The same division as in `run` of the analysis file.
    frame["tdd_ratio_median"] = frame["tdd_units"] / frame["median_tdd_user"]
    return frame


def stratum_by_user_and_tdd(strata_frame):
    return {(row["_userId"], row["tdd_units"]): row["tdd_stratum"] for _, row in strata_frame.iterrows()}


def rolling_frame(eligible_days=ELIGIBLE_DAYS_PASSING):
    """Three users: u1 ten consecutive days, u2 one early day and seven days 24 to 30 days
    later, u3 eight consecutive days of which the fourth has no TDD."""
    rows = []
    for offset, tdd in enumerate(RAMP_USER_TDD):
        rows.append({"_userId": "u1", "local_day": f"2025-01-{offset + 1:02d}", "tdd_units": tdd})
    for day, tdd in zip(EDGE_USER_DAYS, EDGE_USER_TDD):
        rows.append({"_userId": "u2", "local_day": day, "tdd_units": tdd})
    for offset, tdd in enumerate(GAP_USER_TDD):
        rows.append({"_userId": "u3", "local_day": f"2025-03-{offset + 1:02d}", "tdd_units": tdd})
    frame = pd.DataFrame(rows)
    frame[ARM_FLAG] = True
    frame["n_eligible_days_for_tdd"] = eligible_days
    return frame


def rolling_row(rolled, user, day):
    match = rolled[(rolled["_userId"] == user) & (rolled["local_day"] == day)]
    assert len(match) == 1, (user, day, len(match))
    return match.iloc[0]


# ---------------------------------------------------------------------------
# Median reference
# ---------------------------------------------------------------------------

def test_median_ratio_and_stratum_for_an_odd_number_of_days():
    frame = median_frame(EVEN_USER_MEDIAN)
    odd = frame[frame["_userId"] == "u1"].set_index("tdd_units")
    assert abs(odd.loc[10.0, "tdd_ratio_median"] - 1 / 3) < TOLERANCE      # 10 / 30
    assert abs(odd.loc[30.0, "tdd_ratio_median"] - 1.0) < TOLERANCE        # 30 / 30
    assert abs(odd.loc[100.0, "tdd_ratio_median"] - 10 / 3) < TOLERANCE    # 100 / 30
    labels = stratum_by_user_and_tdd(strata._ce0_strata(frame, ARM_FLAG, ratio_col="tdd_ratio_median"))
    # Ratios 10/30, 20/30 are below 1 (Low); 30/30 equals the cut-off (High); 40/30, 100/30 are above (High).
    assert [labels[("u1", tdd)] for tdd in ODD_USER_TDD] == ["Low", "Low", "High", "High", "High"], labels


def test_median_ratio_and_stratum_for_an_even_number_of_days():
    frame = median_frame(EVEN_USER_MEDIAN)
    even = frame[frame["_userId"] == "u2"].set_index("tdd_units")
    assert abs(even.loc[20.0, "tdd_ratio_median"] - 0.8) < TOLERANCE       # 20 / 25
    assert abs(even.loc[30.0, "tdd_ratio_median"] - 1.2) < TOLERANCE       # 30 / 25
    labels = stratum_by_user_and_tdd(strata._ce0_strata(frame, ARM_FLAG, ratio_col="tdd_ratio_median"))
    # Ratios 10/25 = 0.4 and 20/25 = 0.8 are Low; 30/25 = 1.2 and 40/25 = 1.6 are High.
    assert [labels[("u2", tdd)] for tdd in EVEN_USER_TDD] == ["Low", "Low", "High", "High"], labels


def test_a_day_can_change_stratum_between_the_mean_and_the_median_reference():
    frame = median_frame(EVEN_USER_MEDIAN)
    by_mean = stratum_by_user_and_tdd(strata._ce0_strata(frame, ARM_FLAG))
    by_median = stratum_by_user_and_tdd(strata._ce0_strata(frame, ARM_FLAG, ratio_col="tdd_ratio_median"))
    # u1's day of 30: against the mean 30 / 40 = 0.75 (Low); against the median 30 / 30 = 1.0 (High).
    assert by_mean[("u1", 30.0)] == "Low" and by_median[("u1", 30.0)] == "High"
    # u1's day of 10 is Low against both: 10 / 40 = 0.25 and 10 / 30 = 0.33.
    assert by_mean[("u1", 10.0)] == by_median[("u1", 10.0)] == "Low"


def test_even_day_count_stratum_depends_on_which_middle_value_is_staged():
    """The staged median comes from Spark's percentile_approx, which this test cannot run. If it
    stages the lower middle value (20) and not the midpoint (25), u2's day of 20 has a ratio
    of exactly 1 and is High; with the midpoint it is Low."""
    with_midpoint = stratum_by_user_and_tdd(strata._ce0_strata(
        median_frame(EVEN_USER_MEDIAN), ARM_FLAG, ratio_col="tdd_ratio_median"))
    with_lower_middle = stratum_by_user_and_tdd(strata._ce0_strata(
        median_frame(EVEN_USER_LOWER_MIDDLE), ARM_FLAG, ratio_col="tdd_ratio_median"))
    assert with_midpoint[("u2", 20.0)] == "Low"            # 20 / 25 = 0.8
    assert with_lower_middle[("u2", 20.0)] == "High"       # 20 / 20 = 1.0, not below the cut-off
    # The other three days keep their stratum: 10/20 = 0.5 Low, 30/20 = 1.5 High, 40/20 = 2 High.
    for tdd in (10.0, 30.0, 40.0):
        assert with_midpoint[("u2", tdd)] == with_lower_middle[("u2", tdd)]


# ---------------------------------------------------------------------------
# Rolling reference
# ---------------------------------------------------------------------------

def test_rolling_window_includes_the_current_day_and_is_trailing():
    rolled = tdd_stratified._add_rolling_ref(rolling_frame())
    seventh = rolling_row(rolled, "u1", "2025-01-07")
    # Days 1 to 7, the current day included: (10+20+30+40+50+60+70) / 7 = 280 / 7 = 40.
    # Without the current day the mean would be 210 / 6 = 35; a centred window would hold later days.
    assert int(seventh["rolling_tdd_count"]) == 7
    assert abs(seventh["rolling_tdd_mean"] - 40.0) < TOLERANCE
    assert abs(seventh["tdd_ratio_rolling"] - 1.75) < TOLERANCE            # 70 / 40
    tenth = rolling_row(rolled, "u1", "2025-01-10")
    # Days 1 to 10: (10+20+...+100) / 10 = 550 / 10 = 55; ratio 100 / 55 = 20 / 11.
    assert int(tenth["rolling_tdd_count"]) == 10
    assert abs(tenth["rolling_tdd_mean"] - 55.0) < TOLERANCE
    assert abs(tenth["tdd_ratio_rolling"] - 20 / 11) < TOLERANCE
    first = rolling_row(rolled, "u1", "2025-01-01")
    # The first day sees only itself: no later day enters.
    assert int(first["rolling_tdd_count"]) == 1 and abs(first["rolling_tdd_mean"] - 10.0) < TOLERANCE


def test_rolling_minimum_days_rule_counts_the_current_day():
    rolled = tdd_stratified._add_rolling_ref(rolling_frame())
    assert tdd_stratified.ROLL_MIN_DAYS == 7, tdd_stratified.ROLL_MIN_DAYS
    sixth = rolling_row(rolled, "u1", "2025-01-06")
    # Five earlier days and the current day: 6 values, below the minimum of 7. The mean column
    # is still filled, (10+20+30+40+50+60) / 6 = 35, and only the ratio is withheld.
    assert int(sixth["rolling_tdd_count"]) == 6
    assert abs(sixth["rolling_tdd_mean"] - 35.0) < TOLERANCE
    assert pd.isna(sixth["tdd_ratio_rolling"])
    # Six earlier days and the current day reach the minimum.
    assert pd.notna(rolling_row(rolled, "u1", "2025-01-07")["tdd_ratio_rolling"])
    # Days 1 to 6 have no ratio; days 7 to 10 have one.
    ramp = rolled[rolled["_userId"] == "u1"].sort_values("local_day")
    assert ramp["tdd_ratio_rolling"].notna().tolist() == [False] * 6 + [True] * 4


def test_day_below_the_minimum_gets_no_stratum():
    rolled = tdd_stratified._add_rolling_ref(rolling_frame())
    labelled = strata._ce0_strata(rolled, ARM_FLAG, ratio_col="tdd_ratio_rolling")
    ramp_days = sorted(labelled.loc[labelled["_userId"] == "u1", "local_day"])
    assert ramp_days == ["2025-01-07", "2025-01-08", "2025-01-09", "2025-01-10"], ramp_days
    ramp = labelled[labelled["_userId"] == "u1"].set_index("local_day")["tdd_stratum"]
    # Day 7: 70 / 40 = 1.75. Day 8: 80 / ((10+...+80)/8 = 45) = 1.78. Both High, as are days 9 and 10.
    assert set(ramp) == {"High"}


def test_rolling_window_counts_calendar_days_and_drops_the_day_thirty_days_earlier():
    rolled = tdd_stratified._add_rolling_ref(rolling_frame())
    assert tdd_stratified.ROLL_WINDOW_DAYS == 30, tdd_stratified.ROLL_WINDOW_DAYS
    on_the_thirtieth = rolling_row(rolled, "u2", "2025-01-30")
    # 2025-01-01 is 29 days earlier and inside: it and 01-25 .. 01-30 make 7 values,
    # (100 + 6 * 20) / 7 = 220 / 7; ratio 20 / (220 / 7) = 140 / 220 = 7 / 11.
    assert int(on_the_thirtieth["rolling_tdd_count"]) == 7
    assert abs(on_the_thirtieth["rolling_tdd_mean"] - 220 / 7) < TOLERANCE
    assert abs(on_the_thirtieth["tdd_ratio_rolling"] - 7 / 11) < TOLERANCE
    on_the_thirty_first = rolling_row(rolled, "u2", "2025-01-31")
    # 2025-01-01 is exactly 30 days earlier and outside: 01-25 .. 01-31 make 7 values,
    # (6 * 20 + 34) / 7 = 154 / 7 = 22; ratio 34 / 22 = 17 / 11.
    assert int(on_the_thirty_first["rolling_tdd_count"]) == 7
    assert abs(on_the_thirty_first["rolling_tdd_mean"] - 22.0) < TOLERANCE
    assert abs(on_the_thirty_first["tdd_ratio_rolling"] - 17 / 11) < TOLERANCE
    # 2025-01-29 holds 01-01 and 01-25 .. 01-29: 6 values, so no ratio although the record
    # spans 29 calendar days.
    assert pd.isna(rolling_row(rolled, "u2", "2025-01-29")["tdd_ratio_rolling"])
    labelled = strata._ce0_strata(rolled, ARM_FLAG, ratio_col="tdd_ratio_rolling")
    edge = labelled[labelled["_userId"] == "u2"].set_index("local_day")["tdd_stratum"]
    assert edge.to_dict() == {"2025-01-30": "Low", "2025-01-31": "High"}, edge.to_dict()   # 7/11 < 1 <= 17/11


def test_a_day_without_tdd_is_not_counted_and_gets_no_ratio():
    rolled = tdd_stratified._add_rolling_ref(rolling_frame())
    missing_day = rolling_row(rolled, "u3", "2025-03-04")
    assert pd.isna(missing_day["tdd_ratio_rolling"])
    # 2025-03-07 is the seventh calendar day but holds six values (03-04 has none): no ratio.
    seventh = rolling_row(rolled, "u3", "2025-03-07")
    assert int(seventh["rolling_tdd_count"]) == 6 and pd.isna(seventh["tdd_ratio_rolling"])
    # 2025-03-08 holds seven values: (6 * 10 + 40) / 7 = 100 / 7; ratio 40 / (100 / 7) = 2.8.
    eighth = rolling_row(rolled, "u3", "2025-03-08")
    assert int(eighth["rolling_tdd_count"]) == 7
    assert abs(eighth["rolling_tdd_mean"] - 100 / 7) < TOLERANCE
    assert abs(eighth["tdd_ratio_rolling"] - 2.8) < TOLERANCE


def test_rolling_values_stay_with_their_user_and_day_when_rows_are_shuffled():
    frame = rolling_frame()
    ordered = tdd_stratified._add_rolling_ref(frame)
    shuffled = tdd_stratified._add_rolling_ref(frame.iloc[::-1].reset_index(drop=True))
    keys = ["_userId", "local_day"]
    columns = keys + ["tdd_units", "rolling_tdd_mean", "rolling_tdd_count", "tdd_ratio_rolling"]
    pd.testing.assert_frame_equal(ordered[columns].sort_values(keys).reset_index(drop=True),
                                  shuffled[columns].sort_values(keys).reset_index(drop=True))
    assert len(ordered) == len(frame) and "_d" not in ordered.columns


# ---------------------------------------------------------------------------
# The cut-offs are those of the primary strata
# ---------------------------------------------------------------------------

def test_alternative_references_use_the_primary_strata_constants():
    assert tdd_stratified._ce0_strata is strata._ce0_strata
    assert tdd_stratified.R_CUT is strata.R_CUT and strata.R_CUT == 1.0
    assert tdd_stratified.MIN_REF_DAYS is strata.MIN_REF_DAYS and strata.MIN_REF_DAYS == 30
    # `run` forms both alternative ratios and passes each to `_ce0_strata` by column name.
    run_source = inspect.getsource(tdd_stratified.run)
    assert 'pdf_med["tdd_ratio_median"] = pdf_med["tdd_units"] / pdf_med["median_tdd_user"]' in run_source
    assert '_ce0_strata(pdf_med, flag, ratio_col="tdd_ratio_median")' in run_source
    assert "pdf_roll = _add_rolling_ref(pdf)" in run_source
    assert '_ce0_strata(pdf_roll, flag, ratio_col="tdd_ratio_rolling")' in run_source


def test_one_cut_off_labels_all_three_ratios():
    just_below = strata.R_CUT - 0.01
    frame = pd.DataFrame({
        "_userId": ["u1", "u1"], ARM_FLAG: [True, True],
        "n_eligible_days_for_tdd": [ELIGIBLE_DAYS_PASSING] * 2,
        "tdd_ratio": [just_below, strata.R_CUT],
        "tdd_ratio_median": [just_below, strata.R_CUT],
        "tdd_ratio_rolling": [just_below, strata.R_CUT],
    })
    for ratio_column in ("tdd_ratio", "tdd_ratio_median", "tdd_ratio_rolling"):
        labels = strata._ce0_strata(frame, ARM_FLAG, ratio_col=ratio_column)["tdd_stratum"].tolist()
        assert labels == ["Low", "High"], (ratio_column, labels)   # 0.99 < 1.0; 1.0 is not below 1.0


def test_eligible_days_floor_applies_to_the_rolling_reference():
    """A user below MIN_REF_DAYS eligible days gets no stratum, although the rolling ratio needs
    only ROLL_MIN_DAYS days in the window and is present."""
    rolled = tdd_stratified._add_rolling_ref(rolling_frame(eligible_days=ELIGIBLE_DAYS_FAILING))   # 29 < 30
    assert rolled["tdd_ratio_rolling"].notna().sum() == 4 + 2 + 1   # u1 days 7-10, u2 01-30 and 01-31, u3 03-08
    assert len(strata._ce0_strata(rolled, ARM_FLAG, ratio_col="tdd_ratio_rolling")) == 0


if __name__ == "__main__":
    run_tests([
        test_median_ratio_and_stratum_for_an_odd_number_of_days,
        test_median_ratio_and_stratum_for_an_even_number_of_days,
        test_a_day_can_change_stratum_between_the_mean_and_the_median_reference,
        test_even_day_count_stratum_depends_on_which_middle_value_is_staged,
        test_rolling_window_includes_the_current_day_and_is_trailing,
        test_rolling_minimum_days_rule_counts_the_current_day,
        test_day_below_the_minimum_gets_no_stratum,
        test_rolling_window_counts_calendar_days_and_drops_the_day_thirty_days_earlier,
        test_a_day_without_tdd_is_not_counted_and_gets_no_ratio,
        test_rolling_values_stay_with_their_user_and_day_when_rows_are_shuffled,
        test_alternative_references_use_the_primary_strata_constants,
        test_one_cut_off_labels_all_three_ratios,
        test_eligible_days_floor_applies_to_the_rolling_reference,
    ], "test_nma_tdd_reference_sensitivity")

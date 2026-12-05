"""
Local test of the two comparisons of users with and without a recorded biological sex:
`run_sensitivity_gender_missing` in analysis/analysis_8-5_demographic_subgroup_analysis.py
(one row per user) and `create_sex_missingness_sensitivity` in
analysis/analysis_nma_8-1_glycemic_outcomes_vs_carb_entry.py (one row per user-day, reduced
to one row per user inside the function). Pure pandas and scipy, no Spark, no files written
(both functions return a frame). Every frame is invented.

What the code does, as asserted here:
  - "Missing" is a null or blank raw `gender` (NaN, None, "", spaces only). Any other text
    counts as recorded, including "Other" and "unknown".
  - In the user-day function a user's sex is the first non-null `gender` in day order, so a
    user whose first day has no value and a later day has one counts as recorded.
  - The test is Welch's (unequal variances) in both functions. The p-value is compared with
    scipy.stats.ttest_ind(..., equal_var=False) after the function's own formatting, and
    differs from the equal-variance p-value.
  - The group sizes in the column headers are the users in each group, not the users with a
    value for the variable.
  - The minimum for a p-value is three users with a value in each group, not two. Below it
    the p-value is "N/A". The summary of a group differs between the two functions: the
    transition function shows "N/A" below three values; the user-day function shows the
    mean and SD from two values and "N/A" only for fewer than two.
  - The transition function needs text in `gender`: a column with no text at all (all NaN,
    numeric type) raises AttributeError.
  - The user-day function returns a single note row when `gender` is not in the frame.

Checked, for each function: the group membership, the Welch p-value, the group sizes, the
hand-computed means and SDs of one or more variables, and the behaviour of a small group.
"""

import importlib.util
import os
import sys

os.environ.setdefault("MPLBACKEND", "Agg")

import numpy as np  # noqa: E402
import pandas as pd  # noqa: E402
from scipy import stats  # noqa: E402

_here = os.path.dirname(os.path.abspath(__file__))
_ANALYSIS = os.path.normpath(os.path.join(_here, "..", "..", "analysis"))
sys.path.insert(0, _ANALYSIS)
sys.path.insert(0, os.path.normpath(os.path.join(_here, "..")))
from offline_test_helpers import raises, run_tests  # noqa: E402

from utils.statistics import format_p  # type: ignore # noqa: E402


def _load(module_name, file_name):
    spec = importlib.util.spec_from_file_location(module_name, os.path.join(_ANALYSIS, file_name))
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


transition_subgroups = _load("transition_subgroups", "analysis_8-5_demographic_subgroup_analysis.py")
meal_announcement = _load("meal_announcement", "analysis_nma_8-1_glycemic_outcomes_vs_carb_entry.py")

# Six users with a recorded sex and four without. The time in range of the two groups has
# strongly different variances, so Welch's test and the equal-variance test disagree.
RECORDED_GENDER = ["Male", "F", "Other", "unknown", "female", " M "]
MISSING_GENDER = [np.nan, None, "", "   "]
RECORDED_TIME_IN_RANGE = [60.0, 61.0, 62.0, 63.0, 64.0, 65.0]
# mean (60+61+62+63+64+65) / 6 = 375 / 6 = 62.5
# SD: squared deviations 6.25 + 2.25 + 0.25 + 0.25 + 2.25 + 6.25 = 17.5; 17.5 / 5 = 3.5; sqrt = 1.871
MISSING_TIME_IN_RANGE = [40.0, 60.0, 80.0, 100.0]
# mean (40+60+80+100) / 4 = 280 / 4 = 70
# SD: squared deviations 900 + 100 + 100 + 900 = 2000; 2000 / 3 = 666.67; sqrt = 25.820
RECORDED_AGE = [30.0, 32.0, 34.0, 36.0, 38.0, 40.0]
# mean 210 / 6 = 35; squared deviations 25 + 9 + 1 + 1 + 9 + 25 = 70; 70 / 5 = 14; sqrt = 3.742
MISSING_AGE = [20.0, 30.0, 40.0, 50.0]
# mean 140 / 4 = 35; squared deviations 225 + 25 + 25 + 225 = 500; 500 / 3 = 166.67; sqrt = 12.910
MISSING_DAY_COUNTS = [1, 2, 3, 4]
# mean 10 / 4 = 2.5; squared deviations 2.25 + 0.25 + 0.25 + 2.25 = 5; 5 / 3 = 1.667; sqrt = 1.291
DAYS_PER_RECORDED_USER = 2

WELCH_P = stats.ttest_ind(RECORDED_TIME_IN_RANGE, MISSING_TIME_IN_RANGE, equal_var=False).pvalue
EQUAL_VARIANCE_P = stats.ttest_ind(RECORDED_TIME_IN_RANGE, MISSING_TIME_IN_RANGE, equal_var=True).pvalue


# ---------------------------------------------------------------------------
# analysis 8-5: run_sensitivity_gender_missing (one row per user)
# ---------------------------------------------------------------------------

def transition_frame(missing_gender=MISSING_GENDER):
    """One row per user: the six users with a recorded sex, then the users without."""
    count_missing = len(missing_gender)
    return pd.DataFrame({
        "_userId": [f"u{number}" for number in range(1, 6 + count_missing + 1)],
        "gender": RECORDED_GENDER + list(missing_gender),
        "tir_seg1": RECORDED_TIME_IN_RANGE + MISSING_TIME_IN_RANGE[:count_missing],
        "tb_to_ab_age_years": RECORDED_AGE + MISSING_AGE[:count_missing],
    })


def transition_row(table, variable):
    match = table[table["Variable"] == variable]
    assert len(match) == 1, (variable, table["Variable"].tolist())
    return match.iloc[0]


def test_transition_groups_are_recorded_text_against_null_or_blank():
    table = transition_subgroups.run_sensitivity_gender_missing(transition_frame())
    # Recorded: Male, F, Other, unknown, female, " M " = 6. Missing: NaN, None, "", spaces = 4.
    assert list(table.columns) == ["Variable", "Gender Known (n=6)", "Gender Missing (n=4)",
                                   "p (independent t-test)"], list(table.columns)
    # Only the variables present in the frame are compared.
    assert table["Variable"].tolist() == ["Baseline TIR (seg1, %)", "Age (years)"], table["Variable"].tolist()


def test_transition_means_and_standard_deviations():
    table = transition_subgroups.run_sensitivity_gender_missing(transition_frame())
    time_in_range = transition_row(table, "Baseline TIR (seg1, %)")
    assert time_in_range["Gender Known (n=6)"] == "62.50 ± 1.87", time_in_range.to_dict()      # 375/6; sqrt(17.5/5)
    assert time_in_range["Gender Missing (n=4)"] == "70.00 ± 25.82", time_in_range.to_dict()   # 280/4; sqrt(2000/3)
    age = transition_row(table, "Age (years)")
    assert age["Gender Known (n=6)"] == "35.00 ± 3.74", age.to_dict()        # 210/6; sqrt(70/5)
    assert age["Gender Missing (n=4)"] == "35.00 ± 12.91", age.to_dict()     # 140/4; sqrt(500/3)


def test_transition_p_value_is_welch():
    table = transition_subgroups.run_sensitivity_gender_missing(transition_frame())
    reported = transition_row(table, "Baseline TIR (seg1, %)")["p (independent t-test)"]
    assert reported == format_p(WELCH_P), (reported, WELCH_P)
    assert reported != format_p(EQUAL_VARIANCE_P), (reported, EQUAL_VARIANCE_P)
    assert abs(WELCH_P - EQUAL_VARIANCE_P) > 0.05, (WELCH_P, EQUAL_VARIANCE_P)


def test_transition_header_counts_users_not_values():
    frame = transition_frame()
    frame.loc[0, "tb_to_ab_age_years"] = np.nan      # u1, a user with a recorded sex, has no age
    table = transition_subgroups.run_sensitivity_gender_missing(frame)
    age = transition_row(table, "Age (years)")
    # The header still says 6; the mean is over the five ages left: (32+34+36+38+40) / 5 = 36;
    # squared deviations 16 + 4 + 0 + 4 + 16 = 40; 40 / 4 = 10; sqrt = 3.16.
    assert age["Gender Known (n=6)"] == "36.00 ± 3.16", age.to_dict()


def test_transition_group_below_three_users_gets_no_summary_and_no_p_value():
    table = transition_subgroups.run_sensitivity_gender_missing(transition_frame(missing_gender=[np.nan, ""]))
    time_in_range = transition_row(table, "Baseline TIR (seg1, %)")
    # Two users without a recorded sex: below the minimum of three.
    assert time_in_range["Gender Missing (n=2)"] == "N/A", time_in_range.to_dict()
    assert time_in_range["p (independent t-test)"] == "N/A", time_in_range.to_dict()
    assert time_in_range["Gender Known (n=6)"] == "62.50 ± 1.87", time_in_range.to_dict()


def test_transition_three_users_in_a_group_are_enough():
    table = transition_subgroups.run_sensitivity_gender_missing(transition_frame(missing_gender=[np.nan, "", None]))
    time_in_range = transition_row(table, "Baseline TIR (seg1, %)")
    # Missing group 40, 60, 80: mean 180 / 3 = 60; squared deviations 400 + 0 + 400 = 800; 800 / 2 = 400; sqrt = 20.
    assert time_in_range["Gender Missing (n=3)"] == "60.00 ± 20.00", time_in_range.to_dict()
    expected = stats.ttest_ind(RECORDED_TIME_IN_RANGE, MISSING_TIME_IN_RANGE[:3], equal_var=False).pvalue
    assert time_in_range["p (independent t-test)"] == format_p(expected), time_in_range.to_dict()


def test_transition_gender_column_without_any_text_raises():
    frame = transition_frame()
    frame["gender"] = np.nan      # numeric type: no user has a recorded sex
    raises(AttributeError, ".str accessor", lambda: transition_subgroups.run_sensitivity_gender_missing(frame))


# ---------------------------------------------------------------------------
# analysis NMA 8-1: create_sex_missingness_sensitivity (one row per user-day)
# ---------------------------------------------------------------------------

def user_day_frame(count_missing_users=4, include_gender=True):
    """Users k1..k6 have a recorded sex and two days each: time in range one point below and
    one point above the user's value, so the user's mean is the value. Their age rises by
    one on the second day and the rows are given latest day first, so the age kept is the
    first day's. k6 has no value on the first day and "F" on the second. Users m1..m4 have no
    recorded sex and 1, 2, 3, and 4 days at a constant time in range. Time below range varies
    between users only so that its test is not run on constant values."""
    rows = []
    for number, (gender, time_in_range, age) in enumerate(
            zip(RECORDED_GENDER, RECORDED_TIME_IN_RANGE, RECORDED_AGE), 1):
        for day in (2, 1):
            first_day = day == 1
            rows.append({
                "_userId": f"k{number}", "local_day": f"2025-02-{day:02d}",
                "gender": (np.nan if first_day else "F") if number == 6 else gender,
                "age_years": age if first_day else age + 1.0,
                "tir": time_in_range - 1.0 if first_day else time_in_range + 1.0,
                "tbr": 1.0 + 0.5 * number,
            })
    for number in range(1, count_missing_users + 1):
        for day in range(1, MISSING_DAY_COUNTS[number - 1] + 1):
            rows.append({
                "_userId": f"m{number}", "local_day": f"2025-02-{day:02d}",
                "gender": MISSING_GENDER[number - 1], "age_years": MISSING_AGE[number - 1],
                "tir": MISSING_TIME_IN_RANGE[number - 1], "tbr": 2.0 + 1.0 * number,
            })
    frame = pd.DataFrame(rows)
    return frame if include_gender else frame.drop(columns="gender")


def user_day_row(table, variable):
    match = table[table["variable"] == variable]
    assert len(match) == 1, (variable, table["variable"].tolist())
    return match.iloc[0]


def test_user_day_groups_are_recorded_text_against_null_or_blank():
    table = meal_announcement.create_sex_missingness_sensitivity(user_day_frame())
    # Recorded: k1..k6 (k6 by its second day) = 6. Missing: m1..m4 (NaN, None, "", spaces) = 4.
    assert list(table.columns) == ["variable", "Sex recorded (n=6)", "Sex missing (n=4)",
                                   "p (Welch t)"], list(table.columns)
    users = user_day_row(table, "Users, n (% of cohort)")
    assert users["Sex recorded (n=6)"] == "6 (60.0%)", users.to_dict()     # 6 / 10
    assert users["Sex missing (n=4)"] == "4 (40.0%)", users.to_dict()      # 4 / 10
    assert users["p (Welch t)"] == ""
    assert table["variable"].tolist() == ["Users, n (% of cohort)", "Age (years)", "Mean TIR 70-180 (%)",
                                          "Mean time <70 (%)", "Eligible days, n"], table["variable"].tolist()


def test_user_day_means_and_standard_deviations():
    table = meal_announcement.create_sex_missingness_sensitivity(user_day_frame())
    time_in_range = user_day_row(table, "Mean TIR 70-180 (%)")
    assert time_in_range["Sex recorded (n=6)"] == "62.5 ± 1.9", time_in_range.to_dict()     # 375/6; sqrt(17.5/5) = 1.87
    assert time_in_range["Sex missing (n=4)"] == "70.0 ± 25.8", time_in_range.to_dict()     # 280/4; sqrt(2000/3) = 25.82
    age = user_day_row(table, "Age (years)")
    # The age of the first day in date order, although the rows give the second day first.
    assert age["Sex recorded (n=6)"] == "35.0 ± 3.7", age.to_dict()        # 210/6; sqrt(70/5) = 3.74
    assert age["Sex missing (n=4)"] == "35.0 ± 12.9", age.to_dict()        # 140/4; sqrt(500/3) = 12.91
    days = user_day_row(table, "Eligible days, n")
    assert days["Sex recorded (n=6)"] == "2.0 ± 0.0", days.to_dict()       # two days each
    assert days["Sex missing (n=4)"] == "2.5 ± 1.3", days.to_dict()        # 10/4; sqrt(5/3) = 1.29


def test_user_day_p_value_is_welch():
    table = meal_announcement.create_sex_missingness_sensitivity(user_day_frame())
    reported = user_day_row(table, "Mean TIR 70-180 (%)")["p (Welch t)"]
    assert reported == f"{WELCH_P:.3g}", (reported, WELCH_P)
    assert reported != f"{EQUAL_VARIANCE_P:.3g}", (reported, EQUAL_VARIANCE_P)


def test_user_day_group_of_two_users_gets_a_summary_but_no_p_value():
    table = meal_announcement.create_sex_missingness_sensitivity(user_day_frame(count_missing_users=2))
    time_in_range = user_day_row(table, "Mean TIR 70-180 (%)")
    # Missing group 40, 60: mean 100 / 2 = 50; squared deviations 100 + 100 = 200; 200 / 1; sqrt = 14.14.
    assert time_in_range["Sex missing (n=2)"] == "50.0 ± 14.1", time_in_range.to_dict()
    assert time_in_range["p (Welch t)"] == "N/A", time_in_range.to_dict()   # below three users


def test_user_day_group_of_one_user_gets_no_summary_and_no_p_value():
    table = meal_announcement.create_sex_missingness_sensitivity(user_day_frame(count_missing_users=1))
    time_in_range = user_day_row(table, "Mean TIR 70-180 (%)")
    assert time_in_range["Sex missing (n=1)"] == "N/A", time_in_range.to_dict()
    assert time_in_range["p (Welch t)"] == "N/A", time_in_range.to_dict()
    assert time_in_range["Sex recorded (n=6)"] == "62.5 ± 1.9", time_in_range.to_dict()


def test_user_day_three_users_in_a_group_are_enough():
    table = meal_announcement.create_sex_missingness_sensitivity(user_day_frame(count_missing_users=3))
    reported = user_day_row(table, "Mean TIR 70-180 (%)")["p (Welch t)"]
    expected = stats.ttest_ind(RECORDED_TIME_IN_RANGE, MISSING_TIME_IN_RANGE[:3], equal_var=False).pvalue
    assert reported == f"{expected:.3g}", (reported, expected)


def test_user_day_frame_without_gender_returns_one_note_row():
    table = meal_announcement.create_sex_missingness_sensitivity(user_day_frame(include_gender=False))
    assert len(table) == 1 and list(table.columns) == ["variable"], table.to_dict()
    assert table["variable"].iloc[0].startswith("gender not in snapshot"), table["variable"].iloc[0]


if __name__ == "__main__":
    run_tests([
        test_transition_groups_are_recorded_text_against_null_or_blank,
        test_transition_means_and_standard_deviations,
        test_transition_p_value_is_welch,
        test_transition_header_counts_users_not_values,
        test_transition_group_below_three_users_gets_no_summary_and_no_p_value,
        test_transition_three_users_in_a_group_are_enough,
        test_transition_gender_column_without_any_text_raises,
        test_user_day_groups_are_recorded_text_against_null_or_blank,
        test_user_day_means_and_standard_deviations,
        test_user_day_p_value_is_welch,
        test_user_day_group_of_two_users_gets_a_summary_but_no_p_value,
        test_user_day_group_of_one_user_gets_no_summary_and_no_p_value,
        test_user_day_three_users_in_a_group_are_enough,
        test_user_day_frame_without_gender_returns_one_note_row,
    ], "test_sex_missingness_sensitivity")

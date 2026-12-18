"""Tests of scoring.py against answers worked out by hand, and a smoke test of plots.py.

Run this file directly: it calls each test and prints "passed: <name>". Every table
here is invented in the test; no person's data is read.
"""

import math
import os
import sys
import tempfile

import numpy as np
import pandas as pd

# Make the package importable when this file is run from anywhere.
PACKAGE_FOLDER = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
if PACKAGE_FOLDER not in sys.path:
    sys.path.insert(0, PACKAGE_FOLDER)

from pyloopeval import plots
from pyloopeval import scoring
from pyloopeval.records import STEP, TRACE_COLUMNS

# ---------------------------------------------------------------------------
# Constants
# ---------------------------------------------------------------------------

# Two numbers that should be equal may differ by this much after floating-point sums.
TOLERANCE = 1e-9

STEPS_PER_DAY = 288  # 24 hours of 5-minute steps
TRACE_START_TIME = pd.Timestamp("2025-01-01 00:00", tz="UTC")


# ---------------------------------------------------------------------------
# Helpers that invent the test tables
# ---------------------------------------------------------------------------

def is_close(value, expected):
    """Say whether two numbers agree within the tolerance."""
    return abs(value - expected) <= TOLERANCE


def invent_trace(number_of_steps, glucose_shift_mgdl=0.0, automatic_bolus_units=0.5):
    """Invent a trace with known insulin and a smooth glucose wave.

    Each step has 0.1 units of basal and 0.125 units of recorded insulin. Every 72nd
    step (4 a day) has an automatic bolus, and steps 96 and 192 of each day have a
    3-unit manual bolus and a 45-gram carb entry. The arm's glucose is the recorded
    glucose plus `glucose_shift_mgdl`. Steps 10 and 11 are a CGM gap.
    """
    step_numbers = np.arange(number_of_steps)
    recorded_glucose_mgdl = 130.0 + 50.0 * np.sin(2.0 * np.pi * step_numbers / STEPS_PER_DAY)
    recorded_glucose_mgdl[10:12] = np.nan

    automatic_bolus = np.zeros(number_of_steps)
    automatic_bolus[step_numbers % 72 == 0] = automatic_bolus_units
    manual_bolus = np.zeros(number_of_steps)
    carbs_entered = np.zeros(number_of_steps)
    is_meal_step = (step_numbers % STEPS_PER_DAY == 96) | (step_numbers % STEPS_PER_DAY == 192)
    manual_bolus[is_meal_step] = 3.0
    carbs_entered[is_meal_step] = 45.0

    temp_basal_rate = np.full(number_of_steps, 1.2)
    temp_basal_rate[step_numbers % 24 < 6] = 0.0  # the arm suspends for part of each 2 hours

    trace = pd.DataFrame(
        {
            "time": [TRACE_START_TIME + STEP * int(step_number) for step_number in step_numbers],
            "recorded_glucose_mgdl": recorded_glucose_mgdl,
            "glucose_mgdl": recorded_glucose_mgdl + glucose_shift_mgdl,
            "recorded_insulin_units": np.full(number_of_steps, 0.125),
            "basal_units": np.full(number_of_steps, 0.1),
            "automatic_bolus_units": automatic_bolus,
            "manual_bolus_units": manual_bolus,
            "temp_basal_units_per_hour": temp_basal_rate,
            "scheduled_basal_units_per_hour": np.full(number_of_steps, 1.2),
            "carbs_entered_grams": carbs_entered,
        }
    )
    return trace[TRACE_COLUMNS]


def invent_outcome_row(alias, arm_name, percent_time_in_range, total_daily_insulin_units):
    """Invent one row of an outcomes table; the outcomes not named are the same for all."""
    return {
        "alias": alias,
        "arm": arm_name,
        "percent_time_in_range_70_180": percent_time_in_range,
        "percent_time_below_70": 2.0,
        "percent_time_below_54": 0.5,
        "percent_time_above_180": 100.0 - percent_time_in_range - 2.0,
        "percent_time_above_250": 5.0,
        "mean_glucose_mgdl": 150.0,
        "coefficient_of_variation_percent": 33.0,
        "number_of_glucose_steps": 288,
        "total_daily_insulin_units": total_daily_insulin_units,
        "automatic_bolus_units_per_day": 4.0,
        "basal_units_per_day": 20.0,
        "manual_bolus_units_per_day": total_daily_insulin_units - 24.0,
    }


def invent_three_person_outcomes():
    """Invent the outcomes of three people in the arms "new" and "reference".

    Time in range, new minus reference: 70 - 65 = 5, 60 - 62 = -2, 80 - 70 = 10.
    Total daily insulin, new minus reference: 40 - 38 = 2, 30 - 30 = 0, 51 - 50 = 1.
    """
    rows = [
        invent_outcome_row("person_a", "new", 70.0, 40.0),
        invent_outcome_row("person_b", "new", 60.0, 30.0),
        invent_outcome_row("person_c", "new", 80.0, 51.0),
        invent_outcome_row("person_a", "reference", 65.0, 38.0),
        invent_outcome_row("person_b", "reference", 62.0, 30.0),
        invent_outcome_row("person_c", "reference", 70.0, 50.0),
    ]
    return pd.DataFrame(rows)


# ---------------------------------------------------------------------------
# Glucose outcomes
# ---------------------------------------------------------------------------

def test_glucose_outcomes_counts_each_range():
    # Ten values placed on and beside each threshold:
    #   below 54:   40, 53                 -> 2 of 10
    #   below 70:   40, 53, 54, 69         -> 4 of 10
    #   in range:   70, 100, 180           -> 3 of 10
    #   above 180:  181, 250, 251          -> 3 of 10
    #   above 250:  251                    -> 1 of 10
    #   sum 1248, mean 124.8
    values = [40, 53, 54, 69, 70, 100, 180, 181, 250, 251]
    outcomes = scoring.glucose_outcomes(values)
    assert outcomes["number_of_glucose_steps"] == 10
    assert is_close(outcomes["percent_time_below_54"], 20.0)
    assert is_close(outcomes["percent_time_below_70"], 40.0)
    assert is_close(outcomes["percent_time_in_range_70_180"], 30.0)
    assert is_close(outcomes["percent_time_above_180"], 30.0)
    assert is_close(outcomes["percent_time_above_250"], 10.0)
    assert is_close(outcomes["mean_glucose_mgdl"], 124.8)
    # Below 70, in range, and above 180 together cover every value.
    assert is_close(
        outcomes["percent_time_below_70"]
        + outcomes["percent_time_in_range_70_180"]
        + outcomes["percent_time_above_180"],
        100.0,
    )


def test_glucose_outcomes_coefficient_of_variation():
    # 90, 100, 110: mean 100, sample standard deviation sqrt((100 + 0 + 100) / 2) = 10,
    # so the coefficient of variation is 10 percent.
    outcomes = scoring.glucose_outcomes([90.0, 100.0, 110.0])
    assert is_close(outcomes["mean_glucose_mgdl"], 100.0)
    assert is_close(outcomes["coefficient_of_variation_percent"], 10.0)


def test_glucose_outcomes_leaves_out_missing_steps():
    values = [40, 53, 54, 69, 70, 100, 180, 181, 250, 251]
    values_with_gaps = [np.nan, 40, 53, 54, np.nan, 69, 70, 100, 180, 181, 250, 251, np.nan]
    outcomes = scoring.glucose_outcomes(values)
    outcomes_with_gaps = scoring.glucose_outcomes(values_with_gaps)
    assert outcomes_with_gaps["number_of_glucose_steps"] == 10
    for outcome_name in scoring.GLUCOSE_OUTCOME_NAMES:
        assert is_close(outcomes_with_gaps[outcome_name], outcomes[outcome_name])


def test_glucose_outcomes_without_any_glucose():
    outcomes = scoring.glucose_outcomes([np.nan, np.nan])
    assert outcomes["number_of_glucose_steps"] == 0
    for outcome_name in scoring.GLUCOSE_OUTCOME_NAMES:
        assert math.isnan(outcomes[outcome_name])
    # One value has a mean and no spread.
    outcomes_of_one_value = scoring.glucose_outcomes([120.0])
    assert is_close(outcomes_of_one_value["mean_glucose_mgdl"], 120.0)
    assert math.isnan(outcomes_of_one_value["coefficient_of_variation_percent"])


# ---------------------------------------------------------------------------
# Insulin outcomes and the scores of an arm
# ---------------------------------------------------------------------------

def test_insulin_outcomes_of_exactly_one_day():
    # 288 steps is one day. Basal: 288 x 0.1 = 28.8 units. Automatic boluses: steps
    # 0, 72, 144, 216, each 0.5 -> 2.0 units. Manual boluses: steps 96 and 192, each
    # 3.0 -> 6.0 units. Total 36.8 units.
    trace = invent_trace(STEPS_PER_DAY)
    outcomes = scoring.insulin_outcomes(trace)
    assert is_close(outcomes["basal_units_per_day"], 28.8)
    assert is_close(outcomes["automatic_bolus_units_per_day"], 2.0)
    assert is_close(outcomes["manual_bolus_units_per_day"], 6.0)
    assert is_close(outcomes["total_daily_insulin_units"], 36.8)


def test_insulin_outcomes_are_per_day_of_trace():
    # Two days of the same pattern deliver twice the insulin, and the same per day.
    two_day_trace = invent_trace(2 * STEPS_PER_DAY)
    outcomes = scoring.insulin_outcomes(two_day_trace)
    assert is_close(outcomes["total_daily_insulin_units"], 36.8)
    # Half a day (144 steps): basal 14.4, automatic boluses at steps 0 and 72 -> 1.0,
    # manual bolus at step 96 -> 3.0; total 18.4 in half a day is 36.8 per day.
    half_day_trace = invent_trace(STEPS_PER_DAY // 2)
    half_day_outcomes = scoring.insulin_outcomes(half_day_trace)
    assert is_close(half_day_outcomes["total_daily_insulin_units"], 36.8)
    assert is_close(half_day_outcomes["manual_bolus_units_per_day"], 6.0)


def test_score_arm_joins_glucose_and_insulin():
    trace = invent_trace(STEPS_PER_DAY, glucose_shift_mgdl=10.0)
    score = scoring.score_arm(trace, "person_a", "shifted")
    assert score["alias"] == "person_a"
    assert score["arm"] == "shifted"
    # Two steps are a CGM gap, so 286 steps have glucose.
    assert score["number_of_glucose_steps"] == STEPS_PER_DAY - 2
    assert is_close(score["total_daily_insulin_units"], 36.8)
    expected_glucose = scoring.glucose_outcomes(trace["glucose_mgdl"].to_numpy())
    assert is_close(score["mean_glucose_mgdl"], expected_glucose["mean_glucose_mgdl"])
    for outcome_name in scoring.COMPARED_OUTCOME_NAMES:
        assert outcome_name in score


def test_score_recorded_uses_the_recorded_columns():
    # The arm's glucose is 10 mg/dL above the record; the recorded score must not see it.
    trace = invent_trace(STEPS_PER_DAY, glucose_shift_mgdl=10.0)
    recorded_score = scoring.score_recorded(trace, "person_a")
    arm_score = scoring.score_arm(trace, "person_a", "shifted")
    assert recorded_score["arm"] == "recorded"
    assert recorded_score["alias"] == "person_a"
    assert is_close(arm_score["mean_glucose_mgdl"] - recorded_score["mean_glucose_mgdl"], 10.0)
    # Recorded insulin: 288 x 0.125 = 36.0 units in the day; its split is not known.
    assert is_close(recorded_score["total_daily_insulin_units"], 36.0)
    assert math.isnan(recorded_score["automatic_bolus_units_per_day"])
    assert math.isnan(recorded_score["basal_units_per_day"])
    assert math.isnan(recorded_score["manual_bolus_units_per_day"])
    # The two scores have the same fields, so they stack into one table.
    assert set(recorded_score.keys()) == set(arm_score.keys())


# ---------------------------------------------------------------------------
# Paired differences
# ---------------------------------------------------------------------------

def test_paired_differences_of_three_people():
    outcomes = invent_three_person_outcomes()
    differences = scoring.paired_differences(outcomes, "new", "reference")
    assert len(differences) == 3
    differences = differences.set_index("alias")
    assert is_close(differences.loc["person_a", "difference_percent_time_in_range_70_180"], 5.0)
    assert is_close(differences.loc["person_b", "difference_percent_time_in_range_70_180"], -2.0)
    assert is_close(differences.loc["person_c", "difference_percent_time_in_range_70_180"], 10.0)
    assert is_close(differences.loc["person_a", "difference_total_daily_insulin_units"], 2.0)
    assert is_close(differences.loc["person_b", "difference_total_daily_insulin_units"], 0.0)
    assert is_close(differences.loc["person_c", "difference_total_daily_insulin_units"], 1.0)
    # An outcome that is the same in both arms differs by zero.
    assert is_close(differences.loc["person_a", "difference_mean_glucose_mgdl"], 0.0)
    assert list(differences["arm"].unique()) == ["new"]
    assert list(differences["reference_arm"].unique()) == ["reference"]
    # Swapping the arms flips the sign.
    swapped = scoring.paired_differences(outcomes, "reference", "new").set_index("alias")
    assert is_close(swapped.loc["person_c", "difference_percent_time_in_range_70_180"], -10.0)


def test_paired_differences_leaves_out_a_person_without_both_arms():
    outcomes = invent_three_person_outcomes()
    is_person_b_reference = (outcomes["alias"] == "person_b") & (outcomes["arm"] == "reference")
    differences = scoring.paired_differences(outcomes[~is_person_b_reference], "new", "reference")
    assert sorted(differences["alias"]) == ["person_a", "person_c"]


def test_paired_differences_refuses_a_person_twice_in_an_arm():
    outcomes = invent_three_person_outcomes()
    doubled = pd.concat([outcomes, outcomes.iloc[[0]]], ignore_index=True)
    was_refused = False
    try:
        scoring.paired_differences(doubled, "new", "reference")
    except ValueError:
        was_refused = True
    assert was_refused


def test_summary_of_three_people():
    # Time in range differences 5, -2, 10: mean 13 / 3, median 5.
    # Total daily insulin differences 2, 0, 1: mean 1, median 1.
    differences = scoring.paired_differences(invent_three_person_outcomes(), "new", "reference")
    summary = scoring.summarize_paired_differences(differences).set_index("outcome")
    assert len(summary) == len(scoring.COMPARED_OUTCOME_NAMES)
    time_in_range = summary.loc["percent_time_in_range_70_180"]
    assert time_in_range["number_of_people"] == 3
    assert is_close(time_in_range["mean_difference"], 13.0 / 3.0)
    assert is_close(time_in_range["median_difference"], 5.0)
    total_insulin = summary.loc["total_daily_insulin_units"]
    assert is_close(total_insulin["mean_difference"], 1.0)
    assert is_close(total_insulin["median_difference"], 1.0)
    # Every resampled mean lies between the smallest and the largest difference.
    assert time_in_range["mean_difference_interval_lower_95"] >= -2.0
    assert time_in_range["mean_difference_interval_upper_95"] <= 10.0
    # Differences that are all zero give an interval of exactly zero.
    mean_glucose = summary.loc["mean_glucose_mgdl"]
    assert is_close(mean_glucose["mean_difference_interval_lower_95"], 0.0)
    assert is_close(mean_glucose["mean_difference_interval_upper_95"], 0.0)


def test_bootstrap_interval_contains_the_mean_and_is_reproducible():
    # Twenty invented people with differences 1, 2, ..., 20 (mean 10.5).
    differences = pd.DataFrame(
        {
            "alias": [f"person_{number}" for number in range(1, 21)],
            "difference_percent_time_in_range_70_180": np.arange(1.0, 21.0),
        }
    )
    summary = scoring.summarize_paired_differences(differences, random_seed=7)
    row = summary.iloc[0]
    assert row["number_of_people"] == 20
    assert is_close(row["mean_difference"], 10.5)
    assert row["mean_difference_interval_lower_95"] < 10.5
    assert row["mean_difference_interval_upper_95"] > 10.5
    # The standard error of the mean is about 1.3, so the interval is a few units wide.
    interval_width = row["mean_difference_interval_upper_95"] - row["mean_difference_interval_lower_95"]
    assert 3.0 < interval_width < 7.0

    # The same seed gives the same interval, and another seed a different one.
    summary_again = scoring.summarize_paired_differences(differences, random_seed=7)
    assert summary_again.equals(summary)
    summary_other_seed = scoring.summarize_paired_differences(differences, random_seed=8)
    assert (
        summary_other_seed.iloc[0]["mean_difference_interval_lower_95"]
        != row["mean_difference_interval_lower_95"]
    )


def test_one_person_gives_no_interval():
    differences = pd.DataFrame(
        {"alias": ["person_a"], "difference_percent_time_in_range_70_180": [4.0]}
    )
    summary = scoring.summarize_paired_differences(differences)
    row = summary.iloc[0]
    assert row["number_of_people"] == 1
    assert is_close(row["mean_difference"], 4.0)
    assert is_close(row["median_difference"], 4.0)
    assert math.isnan(row["mean_difference_interval_lower_95"])
    assert math.isnan(row["mean_difference_interval_upper_95"])


def test_summary_leaves_out_people_without_a_difference():
    # Against the recorded arm the insulin split is NaN for everyone, and one person
    # here has no time-in-range difference: 3 and 5 remain, mean 4.
    differences = pd.DataFrame(
        {
            "alias": ["person_a", "person_b", "person_c"],
            "difference_percent_time_in_range_70_180": [3.0, np.nan, 5.0],
            "difference_basal_units_per_day": [np.nan, np.nan, np.nan],
        }
    )
    summary = scoring.summarize_paired_differences(differences).set_index("outcome")
    assert summary.loc["percent_time_in_range_70_180", "number_of_people"] == 2
    assert is_close(summary.loc["percent_time_in_range_70_180", "mean_difference"], 4.0)
    assert summary.loc["basal_units_per_day", "number_of_people"] == 0
    assert math.isnan(summary.loc["basal_units_per_day", "mean_difference"])
    assert math.isnan(summary.loc["basal_units_per_day", "mean_difference_interval_lower_95"])


# ---------------------------------------------------------------------------
# Smoke test of the figures
# ---------------------------------------------------------------------------

def test_plots_write_non_empty_png_files():
    # Two invented arms of one person over a day and a half.
    traces_by_arm = {
        "temporary basal": invent_trace(432, glucose_shift_mgdl=15.0, automatic_bolus_units=0.0),
        "automatic bolus": invent_trace(432, glucose_shift_mgdl=-10.0, automatic_bolus_units=0.5),
    }
    differences = scoring.paired_differences(invent_three_person_outcomes(), "new", "reference")

    with tempfile.TemporaryDirectory() as temporary_folder:
        person_figure_path = os.path.join(temporary_folder, "person_arms.png")
        plots.plot_person_arms(
            traces_by_arm,
            TRACE_START_TIME,
            TRACE_START_TIME + pd.Timedelta(hours=30),
            "Invented person: two arms",
            person_figure_path,
        )
        assert os.path.getsize(person_figure_path) > 0

        differences_figure_path = os.path.join(temporary_folder, "paired_differences.png")
        plots.plot_paired_differences(
            differences,
            "difference_percent_time_in_range_70_180",
            "new minus reference",
            differences_figure_path,
        )
        assert os.path.getsize(differences_figure_path) > 0

        # Both files are PNG images: a PNG file starts with these eight bytes.
        png_signature = b"\x89PNG\r\n\x1a\n"
        for figure_path in (person_figure_path, differences_figure_path):
            with open(figure_path, "rb") as figure_file:
                assert figure_file.read(8) == png_signature


if __name__ == "__main__":
    tests = [
        test_glucose_outcomes_counts_each_range,
        test_glucose_outcomes_coefficient_of_variation,
        test_glucose_outcomes_leaves_out_missing_steps,
        test_glucose_outcomes_without_any_glucose,
        test_insulin_outcomes_of_exactly_one_day,
        test_insulin_outcomes_are_per_day_of_trace,
        test_score_arm_joins_glucose_and_insulin,
        test_score_recorded_uses_the_recorded_columns,
        test_paired_differences_of_three_people,
        test_paired_differences_leaves_out_a_person_without_both_arms,
        test_paired_differences_refuses_a_person_twice_in_an_arm,
        test_summary_of_three_people,
        test_bootstrap_interval_contains_the_mean_and_is_reproducible,
        test_one_person_gives_no_interval,
        test_summary_leaves_out_people_without_a_difference,
        test_plots_write_non_empty_png_files,
    ]
    for test in tests:
        test()
        print(f"passed: {test.__name__}")

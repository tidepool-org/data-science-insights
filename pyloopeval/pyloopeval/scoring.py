"""Outcomes of a simulated arm, and the paired comparison of two arms.

An "arm" is one controller replayed on one person's record. This file reads the trace
of an arm (records.TRACE_COLUMNS, one row per 5-minute step) and produces:

  1. the glucose outcomes and the insulin outcomes of one arm of one person,
  2. the same outcomes for the record itself, so a replay can be set beside what happened,
  3. for a group of people, each person's outcome in one arm minus the same person's
     outcome in a reference arm, and a summary of those paired differences.
"""

import numpy as np
import pandas as pd

from pyloopeval.records import STEP_MINUTES

# ---------------------------------------------------------------------------
# Constants
# ---------------------------------------------------------------------------

# Glucose thresholds in mg/dL, the consensus ranges for CGM reporting.
# "Below" is strictly less than the threshold, "above" is strictly greater, and
# "in range" includes both of its ends (70 <= glucose <= 180).
VERY_LOW_GLUCOSE_THRESHOLD_MGDL = 54.0
LOW_GLUCOSE_THRESHOLD_MGDL = 70.0
HIGH_GLUCOSE_THRESHOLD_MGDL = 180.0
VERY_HIGH_GLUCOSE_THRESHOLD_MGDL = 250.0

# Insulin is reported per 24 hours of trace.
MINUTES_PER_DAY = 24 * 60

# The name of the arm that holds the record itself (see score_recorded).
RECORDED_ARM_NAME = "recorded"

# The outcomes that are compared between arms, in the order they are reported.
# number_of_glucose_steps is left out: it counts the data behind the outcomes and is
# not an outcome itself.
GLUCOSE_OUTCOME_NAMES = [
    "percent_time_in_range_70_180",
    "percent_time_below_70",
    "percent_time_below_54",
    "percent_time_above_180",
    "percent_time_above_250",
    "mean_glucose_mgdl",
    "coefficient_of_variation_percent",
]
INSULIN_OUTCOME_NAMES = [
    "total_daily_insulin_units",
    "automatic_bolus_units_per_day",
    "basal_units_per_day",
    "manual_bolus_units_per_day",
]
COMPARED_OUTCOME_NAMES = GLUCOSE_OUTCOME_NAMES + INSULIN_OUTCOME_NAMES

# A paired-difference column is this prefix followed by the outcome name.
DIFFERENCE_COLUMN_PREFIX = "difference_"

# The bootstrap interval of the mean difference: the middle 95% of the resampled means.
BOOTSTRAP_LOWER_PERCENTILE = 2.5
BOOTSTRAP_UPPER_PERCENTILE = 97.5

# An interval needs at least this many people; with one person there is nothing to resample.
MINIMUM_PEOPLE_FOR_INTERVAL = 2


# ---------------------------------------------------------------------------
# Outcomes of one arm
# ---------------------------------------------------------------------------

def glucose_outcomes(glucose_mgdl) -> dict:
    """Return the glucose outcomes of an array of 5-minute glucose values.

    Steps without a value (NaN, a CGM gap) are left out, so every percentage is a
    percentage of the steps that have a glucose value.
    """
    # Read the values and leave out the steps without one.
    all_values = np.asarray(glucose_mgdl, dtype=float)
    values = all_values[~np.isnan(all_values)]
    number_of_glucose_steps = len(values)

    # With no glucose at all, every outcome is unknown.
    if number_of_glucose_steps == 0:
        outcomes = {}
        for outcome_name in GLUCOSE_OUTCOME_NAMES:
            outcomes[outcome_name] = np.nan
        outcomes["number_of_glucose_steps"] = 0
        return outcomes

    # Count the steps in each range.
    number_in_range = np.sum(
        (values >= LOW_GLUCOSE_THRESHOLD_MGDL) & (values <= HIGH_GLUCOSE_THRESHOLD_MGDL)
    )
    number_below_70 = np.sum(values < LOW_GLUCOSE_THRESHOLD_MGDL)
    number_below_54 = np.sum(values < VERY_LOW_GLUCOSE_THRESHOLD_MGDL)
    number_above_180 = np.sum(values > HIGH_GLUCOSE_THRESHOLD_MGDL)
    number_above_250 = np.sum(values > VERY_HIGH_GLUCOSE_THRESHOLD_MGDL)

    # The mean, and the coefficient of variation (standard deviation as a percentage of
    # the mean). The standard deviation is the sample one, which needs two values.
    mean_glucose_mgdl = float(np.mean(values))
    if number_of_glucose_steps >= 2 and mean_glucose_mgdl != 0.0:
        standard_deviation_mgdl = float(np.std(values, ddof=1))
        coefficient_of_variation_percent = 100.0 * standard_deviation_mgdl / mean_glucose_mgdl
    else:
        coefficient_of_variation_percent = np.nan

    return {
        "percent_time_in_range_70_180": 100.0 * number_in_range / number_of_glucose_steps,
        "percent_time_below_70": 100.0 * number_below_70 / number_of_glucose_steps,
        "percent_time_below_54": 100.0 * number_below_54 / number_of_glucose_steps,
        "percent_time_above_180": 100.0 * number_above_180 / number_of_glucose_steps,
        "percent_time_above_250": 100.0 * number_above_250 / number_of_glucose_steps,
        "mean_glucose_mgdl": mean_glucose_mgdl,
        "coefficient_of_variation_percent": coefficient_of_variation_percent,
        "number_of_glucose_steps": number_of_glucose_steps,
    }


def trace_length_days(trace: pd.DataFrame) -> float:
    """Return the length of a trace in days: its number of steps times the step length."""
    return len(trace) * STEP_MINUTES / MINUTES_PER_DAY


def insulin_outcomes(trace: pd.DataFrame) -> dict:
    """Return the insulin an arm delivered, per 24 hours of trace.

    The total is basal plus automatic bolus plus manual bolus. Every step of the trace
    counts toward its length, including the steps without a glucose value.
    """
    # With an empty trace there is no length to divide by.
    number_of_days = trace_length_days(trace)
    if number_of_days == 0:
        outcomes = {}
        for outcome_name in INSULIN_OUTCOME_NAMES:
            outcomes[outcome_name] = np.nan
        return outcomes

    # Add up each kind of insulin over the trace, then divide by its length in days.
    basal_units_per_day = float(trace["basal_units"].sum()) / number_of_days
    automatic_bolus_units_per_day = float(trace["automatic_bolus_units"].sum()) / number_of_days
    manual_bolus_units_per_day = float(trace["manual_bolus_units"].sum()) / number_of_days
    total_daily_insulin_units = (
        basal_units_per_day + automatic_bolus_units_per_day + manual_bolus_units_per_day
    )

    return {
        "total_daily_insulin_units": total_daily_insulin_units,
        "automatic_bolus_units_per_day": automatic_bolus_units_per_day,
        "basal_units_per_day": basal_units_per_day,
        "manual_bolus_units_per_day": manual_bolus_units_per_day,
    }


def score_arm(trace: pd.DataFrame, alias: str, arm_name: str) -> dict:
    """Return every outcome of one arm of one person, with the alias and the arm name."""
    outcomes = {"alias": alias, "arm": arm_name}
    outcomes.update(glucose_outcomes(trace["glucose_mgdl"].to_numpy()))
    outcomes.update(insulin_outcomes(trace))
    return outcomes


def score_recorded(trace: pd.DataFrame, alias: str) -> dict:
    """Return the outcomes of the record itself, as an arm named "recorded".

    The glucose is the recorded glucose and the total insulin is the recorded insulin.
    The trace does not say how the recorded insulin splits into basal, automatic bolus,
    and manual bolus, so those three outcomes are NaN. Any arm's trace of the person
    serves, because every arm carries the same recorded columns.
    """
    outcomes = {"alias": alias, "arm": RECORDED_ARM_NAME}
    outcomes.update(glucose_outcomes(trace["recorded_glucose_mgdl"].to_numpy()))

    # The total recorded insulin per day; the split is not known.
    number_of_days = trace_length_days(trace)
    if number_of_days == 0:
        total_daily_insulin_units = np.nan
    else:
        total_daily_insulin_units = float(trace["recorded_insulin_units"].sum()) / number_of_days
    outcomes["total_daily_insulin_units"] = total_daily_insulin_units
    outcomes["automatic_bolus_units_per_day"] = np.nan
    outcomes["basal_units_per_day"] = np.nan
    outcomes["manual_bolus_units_per_day"] = np.nan
    return outcomes


# ---------------------------------------------------------------------------
# Paired comparison of two arms
# ---------------------------------------------------------------------------

def paired_differences(
    outcomes: pd.DataFrame, arm_name: str, reference_arm_name: str
) -> pd.DataFrame:
    """Return, for each person, each outcome of an arm minus the reference arm's.

    `outcomes` has one row per person and arm (the dictionaries of score_arm and
    score_recorded). The result has one row per person who has both arms, with the
    columns alias, arm, reference_arm, and one "difference_<outcome>" column for each
    outcome in COMPARED_OUTCOME_NAMES. A positive difference means the arm is higher
    than the reference. A person who lacks either arm is left out.
    """
    # Read the rows of each arm, and refuse a table that holds a person twice in an arm.
    arm_rows = outcomes[outcomes["arm"] == arm_name]
    reference_rows = outcomes[outcomes["arm"] == reference_arm_name]
    if arm_rows["alias"].duplicated().any():
        raise ValueError(f"A person has more than one row in the arm '{arm_name}'.")
    if reference_rows["alias"].duplicated().any():
        raise ValueError(f"A person has more than one row in the arm '{reference_arm_name}'.")
    arm_rows = arm_rows.set_index("alias")
    reference_rows = reference_rows.set_index("alias")

    # Take each person of the arm in turn, find the same person in the reference arm,
    # and subtract outcome by outcome.
    difference_rows = []
    for alias in arm_rows.index:
        if alias not in reference_rows.index:
            continue
        difference_row = {
            "alias": alias,
            "arm": arm_name,
            "reference_arm": reference_arm_name,
        }
        for outcome_name in COMPARED_OUTCOME_NAMES:
            arm_value = float(arm_rows.loc[alias, outcome_name])
            reference_value = float(reference_rows.loc[alias, outcome_name])
            difference_row[DIFFERENCE_COLUMN_PREFIX + outcome_name] = arm_value - reference_value
        difference_rows.append(difference_row)

    # Produce the table with its columns in a fixed order, also when no person is paired.
    difference_columns = ["alias", "arm", "reference_arm"]
    for outcome_name in COMPARED_OUTCOME_NAMES:
        difference_columns.append(DIFFERENCE_COLUMN_PREFIX + outcome_name)
    return pd.DataFrame(difference_rows, columns=difference_columns)


def summarize_paired_differences(
    differences: pd.DataFrame,
    number_of_bootstrap_samples: int = 2000,
    random_seed: int = 0,
) -> pd.DataFrame:
    """Summarize the paired differences of a group of people, one row per outcome.

    Each row has the outcome name, the number of people with a difference, the mean and
    the median difference, and a 95% percentile bootstrap interval of the mean. The
    bootstrap resamples PEOPLE with replacement: each sample draws as many people as
    there are, takes the mean of their differences, and the interval is the 2.5th to
    97.5th percentile of those means. With one person the interval is NaN.

    The random generator starts from the same seed for every outcome, so outcomes with
    the same people are resampled with the same draws of people.
    """
    # Find the difference columns of the table.
    difference_columns = []
    for column_name in differences.columns:
        if column_name.startswith(DIFFERENCE_COLUMN_PREFIX):
            difference_columns.append(column_name)

    summary_rows = []
    for difference_column in difference_columns:
        # Read one outcome's differences, leaving out the people without one (for
        # example the insulin split against the recorded arm, which is not known).
        all_values = differences[difference_column].to_numpy(dtype=float)
        values = all_values[~np.isnan(all_values)]
        number_of_people = len(values)

        # The mean and the median of the people's differences.
        if number_of_people == 0:
            mean_difference = np.nan
            median_difference = np.nan
        else:
            mean_difference = float(np.mean(values))
            median_difference = float(np.median(values))

        # The bootstrap interval of the mean: resample the people, take each sample's
        # mean, and read off the percentiles of those means.
        if number_of_people < MINIMUM_PEOPLE_FOR_INTERVAL:
            interval_lower = np.nan
            interval_upper = np.nan
        else:
            random_generator = np.random.default_rng(random_seed)
            bootstrap_means = np.empty(number_of_bootstrap_samples)
            for sample_number in range(number_of_bootstrap_samples):
                drawn_positions = random_generator.integers(
                    0, number_of_people, size=number_of_people
                )
                bootstrap_means[sample_number] = np.mean(values[drawn_positions])
            interval_lower = float(np.percentile(bootstrap_means, BOOTSTRAP_LOWER_PERCENTILE))
            interval_upper = float(np.percentile(bootstrap_means, BOOTSTRAP_UPPER_PERCENTILE))

        summary_rows.append(
            {
                "outcome": difference_column[len(DIFFERENCE_COLUMN_PREFIX):],
                "number_of_people": number_of_people,
                "mean_difference": mean_difference,
                "median_difference": median_difference,
                "mean_difference_interval_lower_95": interval_lower,
                "mean_difference_interval_upper_95": interval_upper,
            }
        )

    summary_columns = [
        "outcome",
        "number_of_people",
        "mean_difference",
        "median_difference",
        "mean_difference_interval_lower_95",
        "mean_difference_interval_upper_95",
    ]
    return pd.DataFrame(summary_rows, columns=summary_columns)

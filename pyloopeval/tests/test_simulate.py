"""Tests of the simulation loop on an invented person, with controllers that need no Loop."""

import os
import sys

import numpy as np

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), ".."))

from pyloopeval import body
from pyloopeval import insulin_action
from pyloopeval.records import STEP, TRACE_COLUMNS, DoseDecision
from pyloopeval.simulate import simulate_arm
from pyloopeval.synthetic_person import make_synthetic_person


def scheduled_basal_controller(state):
    """Runs the person's scheduled basal rate and never boluses."""
    return DoseDecision(automatic_bolus_units=0.0, temp_basal_units_per_hour=None)


def zero_basal_controller(state):
    """Delivers no basal insulin at all."""
    return DoseDecision(automatic_bolus_units=0.0, temp_basal_units_per_hour=0.0)


def double_basal_controller(state):
    """Runs twice the scheduled basal rate."""
    scheduled_rate = float(state.settings.basal_rate["units_per_hour"].iloc[0])
    return DoseDecision(automatic_bolus_units=0.0, temp_basal_units_per_hour=2.0 * scheduled_rate)


def test_trace_has_one_row_per_step_of_the_window():
    person = make_synthetic_person()
    trace = simulate_arm(person, scheduled_basal_controller)
    assert list(trace.columns) == TRACE_COLUMNS
    assert trace["time"].iloc[0] == person.window_start
    step_lengths = trace["time"].diff().dropna().unique()
    assert len(step_lengths) == 1 and step_lengths[0] == STEP
    assert trace["time"].iloc[-1] <= person.window_end


def test_arm_enters_the_window_on_the_recorded_glucose():
    # The warm-up repeats the record, so nothing has moved the arm's glucose at the first step.
    person = make_synthetic_person()
    trace = simulate_arm(person, double_basal_controller)
    first_row = trace.iloc[0]
    assert first_row["glucose_mgdl"] == body.clip_to_sensor_range(first_row["recorded_glucose_mgdl"])


def test_more_insulin_gives_lower_glucose():
    person = make_synthetic_person()
    mean_with_zero_basal = simulate_arm(person, zero_basal_controller)["glucose_mgdl"].mean()
    mean_with_scheduled_basal = simulate_arm(person, scheduled_basal_controller)["glucose_mgdl"].mean()
    mean_with_double_basal = simulate_arm(person, double_basal_controller)["glucose_mgdl"].mean()
    assert mean_with_zero_basal > mean_with_scheduled_basal > mean_with_double_basal


def test_manual_boluses_and_carbs_are_the_same_in_every_arm():
    person = make_synthetic_person()
    trace_zero = simulate_arm(person, zero_basal_controller)
    trace_double = simulate_arm(person, double_basal_controller)
    assert trace_zero["manual_bolus_units"].sum() > 0
    assert np.array_equal(trace_zero["manual_bolus_units"].values, trace_double["manual_bolus_units"].values)
    assert np.array_equal(trace_zero["carbs_entered_grams"].values, trace_double["carbs_entered_grams"].values)


def test_step_by_step_glucose_equals_the_whole_run_calculation():
    # The loop moves glucose one delivery at a time. Recomputing the whole run from the
    # trace's insulin columns must give the same glucose.
    person = make_synthetic_person()
    trace = simulate_arm(person, double_basal_controller)

    arm_units = (trace["basal_units"] + trace["automatic_bolus_units"] + trace["manual_bolus_units"]).values
    recorded_units = trace["recorded_insulin_units"].values
    step_times = body.make_step_times(trace["time"].iloc[0], trace["time"].iloc[-1])
    sensitivity = body.sensitivity_per_step(person.settings, step_times)[: len(trace)]
    absorbed_fraction = insulin_action.absorbed_fraction_by_step(person.settings.insulin_type)

    insulin_effect = body.insulin_effect_from_insulin_difference(arm_units, recorded_units, sensitivity, absorbed_fraction)
    glucose_offset = body.glucose_offset_from_insulin_effect(insulin_effect)
    expected_glucose = body.clip_to_sensor_range(trace["recorded_glucose_mgdl"].values + glucose_offset)

    has_glucose = ~np.isnan(trace["glucose_mgdl"].values)
    assert np.allclose(trace["glucose_mgdl"].values[has_glucose], expected_glucose[has_glucose], atol=1e-9)


if __name__ == "__main__":
    for test_function in [
        test_trace_has_one_row_per_step_of_the_window,
        test_arm_enters_the_window_on_the_recorded_glucose,
        test_more_insulin_gives_lower_glucose,
        test_manual_boluses_and_carbs_are_the_same_in_every_arm,
        test_step_by_step_glucose_equals_the_whole_run_calculation,
    ]:
        test_function()
        print(f"passed: {test_function.__name__}")

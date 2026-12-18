"""Three worked examples of changing the dosing algorithm.

Each function returns a controller: a function that takes a DecisionState and returns a
DoseDecision. The three show the three places a change can go:

1. the INPUT of stock Loop (what Loop is told about the person),
2. the OUTPUT of stock Loop (what is done with its recommendation),
3. no Loop at all (any Python function can be a controller).

To try an idea of your own, copy the closest example and change its marked line.
"""

import dataclasses

from pyloopeval.loop_controller import make_loop_controller
from pyloopeval.records import (
    Controller,
    DecisionState,
    DoseDecision,
    timeline_row_at,
    timeline_value_at,
)


def make_loop_controller_with_scaled_sensitivity(dosing_strategy: str, sensitivity_multiplier: float) -> Controller:
    """Stock Loop, told an insulin sensitivity multiplied by `sensitivity_multiplier`.

    This changes the algorithm's INPUT. Loop is shown a sensitivity schedule in which
    every value is multiplied, and decides as if it were the person's own. Only what the
    controller believes changes: the simulated body keeps the person's real sensitivity.

    A multiplier below 1 tells Loop that a unit of insulin lowers glucose less than the
    settings say, so Loop gives more insulin for the same high glucose. A multiplier
    above 1 does the opposite.
    """
    stock_loop_controller = make_loop_controller(dosing_strategy)

    def controller(state: DecisionState) -> DoseDecision:
        # Copy the sensitivity schedule and multiply its values. THE CHANGE IS THIS LINE.
        scaled_sensitivity = state.settings.insulin_sensitivity.copy()
        scaled_sensitivity["mgdl_per_unit"] = scaled_sensitivity["mgdl_per_unit"] * sensitivity_multiplier

        # Show stock Loop the same state with the scaled schedule in place of the real one.
        believed_settings = dataclasses.replace(state.settings, insulin_sensitivity=scaled_sensitivity)
        believed_state = dataclasses.replace(state, settings=believed_settings)
        return stock_loop_controller(believed_state)

    return controller


def make_loop_controller_with_scaled_automatic_bolus(dosing_strategy: str, bolus_multiplier: float) -> Controller:
    """Stock Loop, whose automatic bolus is multiplied by `bolus_multiplier`.

    This changes the algorithm's OUTPUT. Loop sees the person's real settings and makes
    its usual recommendation. The automatic bolus it recommends is then multiplied before
    it goes to the pump, and the basal rate it recommends is passed on unchanged.

    The multiplied bolus is not checked again against the person's maximum bolus. Under
    the temp basal strategy Loop recommends no bolus, so this changes nothing there.
    """
    stock_loop_controller = make_loop_controller(dosing_strategy)

    def controller(state: DecisionState) -> DoseDecision:
        # Ask stock Loop for its recommendation.
        stock_decision = stock_loop_controller(state)

        # Multiply the bolus and keep the basal rate. THE CHANGE IS THIS LINE.
        scaled_bolus_units = stock_decision.automatic_bolus_units * bolus_multiplier
        return DoseDecision(scaled_bolus_units, stock_decision.temp_basal_units_per_hour)

    return controller


def make_proportional_basal_controller(gain_per_mgdl: float) -> Controller:
    """No Loop at all: a basal rate that rises and falls with the latest glucose.

    The rate is the scheduled rate multiplied by

        1 + gain_per_mgdl x (latest glucose - midpoint of the target range)

    and never below zero. With a gain of 0.01, glucose 50 mg/dL above the midpoint runs
    1.5 times the scheduled rate, and glucose 100 mg/dL below it stops delivery. The
    controller never boluses, makes no forecast, and ignores insulin already given, so it
    is a bad controller. It is here to show that any Python function can be one.

    When there is no glucose value to read, it runs the scheduled rate.
    """

    def controller(state: DecisionState) -> DoseDecision:
        # Read the latest glucose value the arm has, skipping samples with no value.
        glucose_values = state.glucose["glucose_mgdl"].dropna()
        if len(glucose_values) == 0:
            return DoseDecision(0.0, None)
        latest_glucose_mgdl = float(glucose_values.iloc[-1])

        # Read the scheduled basal rate and the target range in force now.
        scheduled_units_per_hour = timeline_value_at(state.settings.basal_rate, state.time, "units_per_hour")
        target_range = timeline_row_at(state.settings.target_range, state.time)
        target_midpoint_mgdl = (float(target_range["lower_mgdl"]) + float(target_range["upper_mgdl"])) / 2

        # Scale the scheduled rate by the distance from the target, never below zero.
        rate_multiplier = 1 + gain_per_mgdl * (latest_glucose_mgdl - target_midpoint_mgdl)
        temp_basal_units_per_hour = max(0.0, scheduled_units_per_hour * rate_multiplier)
        return DoseDecision(0.0, temp_basal_units_per_hour)

    return controller

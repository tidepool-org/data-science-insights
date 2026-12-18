"""Tests of insulin_action: Loop's exponential insulin model.

Run:  python tests/test_insulin_action.py
"""

import math
import os
import sys

import numpy as np

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), ".."))

from pyloopeval import insulin_action
from pyloopeval.insulin_action import absorbed_fraction_by_step, fraction_of_insulin_absorbed

ALL_INSULIN_TYPES = ["novolog", "humalog", "apidra", "fiasp", "lyumjev", "afrezza"]


def activity_per_minute(minutes_after_delay, duration, peak):
    """Loop's insulin activity curve, written here independently of the module.

    The fraction of a dose acting per minute, `minutes_after_delay` after the delay.
    """
    tau = peak * (1 - peak / duration) / (1 - 2 * peak / duration)
    a = 2 * tau / duration
    S = 1 / (1 - a + (1 + a) * math.exp(-duration / tau))
    t = minutes_after_delay
    return (S / tau ** 2) * t * (1 - t / duration) * math.exp(-t / tau)


def area_under_activity_curve(minutes_after_delay, duration, peak):
    """Add up the activity curve from 0 to `minutes_after_delay` in small slices."""
    slice_minutes = 0.01
    number_of_slices = int(round(minutes_after_delay / slice_minutes))
    area = 0.0
    for slice_index in range(number_of_slices):
        middle_of_slice = (slice_index + 0.5) * slice_minutes
        area += activity_per_minute(middle_of_slice, duration, peak) * slice_minutes
    return area


def test_nothing_is_absorbed_at_delivery_or_during_the_delay():
    for insulin_type in ALL_INSULIN_TYPES:
        assert fraction_of_insulin_absorbed(0, insulin_type) == 0.0
        assert fraction_of_insulin_absorbed(5, insulin_type) == 0.0
        assert fraction_of_insulin_absorbed(10, insulin_type) == 0.0
        assert fraction_of_insulin_absorbed(-30, insulin_type) == 0.0


def test_everything_is_absorbed_at_the_end_of_action():
    # The action ends after the delay plus the action duration: 370 minutes, and 310
    # minutes for Afrezza.
    for insulin_type in ALL_INSULIN_TYPES:
        parameters = insulin_action.PARAMETERS_BY_INSULIN_TYPE[insulin_type]
        end_of_action = parameters.delay_minutes + parameters.action_duration_minutes
        assert fraction_of_insulin_absorbed(end_of_action, insulin_type) == 1.0
        assert fraction_of_insulin_absorbed(end_of_action + 600, insulin_type) == 1.0
        # Just before the end the curve has all but arrived at 1, with no jump.
        assert abs(fraction_of_insulin_absorbed(end_of_action - 0.001, insulin_type) - 1.0) < 1e-6
    assert fraction_of_insulin_absorbed(370, "novolog") == 1.0
    assert fraction_of_insulin_absorbed(310, "afrezza") == 1.0
    assert fraction_of_insulin_absorbed(309, "novolog") < 1.0


def test_absorbed_fraction_never_decreases():
    for insulin_type in ALL_INSULIN_TYPES:
        previous_fraction = 0.0
        for minutes_since_delivery in range(0, 400):
            fraction = fraction_of_insulin_absorbed(minutes_since_delivery, insulin_type)
            assert 0.0 <= fraction <= 1.0
            assert fraction >= previous_fraction
            previous_fraction = fraction


def test_half_is_absorbed_at_a_plausible_time():
    # A rapid-acting insulin has done half its work some two hours after delivery, and
    # the faster insulins get there sooner.
    def minutes_until_half_absorbed(insulin_type):
        for minutes_since_delivery in range(0, 400):
            if fraction_of_insulin_absorbed(minutes_since_delivery, insulin_type) >= 0.5:
                return minutes_since_delivery
        raise AssertionError("half was never absorbed")

    novolog_half_time = minutes_until_half_absorbed("novolog")
    fiasp_half_time = minutes_until_half_absorbed("fiasp")
    afrezza_half_time = minutes_until_half_absorbed("afrezza")
    assert 90 <= novolog_half_time <= 150
    assert 60 <= fiasp_half_time < novolog_half_time
    assert 30 <= afrezza_half_time < fiasp_half_time


def test_values_match_the_area_under_the_activity_curve():
    # The absorbed fraction is the area under Loop's activity curve. Adding that area up
    # numerically, without the closed form, must give the same values.
    cases = [
        ("novolog", 360.0, 75.0, 10.0),
        ("fiasp", 360.0, 55.0, 10.0),
        ("afrezza", 300.0, 29.0, 10.0),
    ]
    for insulin_type, duration, peak, delay in cases:
        for minutes_since_delivery in [15, 60, 85, 180, 300]:
            expected = area_under_activity_curve(minutes_since_delivery - delay, duration, peak)
            actual = fraction_of_insulin_absorbed(minutes_since_delivery, insulin_type)
            assert abs(actual - expected) < 1e-6, (insulin_type, minutes_since_delivery, actual, expected)


def test_absorption_is_fastest_at_the_peak_activity_time():
    # Novolog's activity peaks 75 minutes after the 10-minute delay, so the absorbed
    # fraction rises fastest in the minute around 85 minutes after delivery.
    steepest_minute = None
    steepest_rise = 0.0
    for minute in range(0, 370):
        rise = (
            fraction_of_insulin_absorbed(minute + 0.5, "novolog")
            - fraction_of_insulin_absorbed(minute - 0.5, "novolog")
        )
        if rise > steepest_rise:
            steepest_rise = rise
            steepest_minute = minute
    assert steepest_minute == 85


def test_insulin_types_that_share_a_preset_share_a_curve():
    for minutes_since_delivery in [30, 90, 240]:
        novolog = fraction_of_insulin_absorbed(minutes_since_delivery, "novolog")
        assert fraction_of_insulin_absorbed(minutes_since_delivery, "humalog") == novolog
        assert fraction_of_insulin_absorbed(minutes_since_delivery, "apidra") == novolog
        assert fraction_of_insulin_absorbed(minutes_since_delivery, "fiasp") > novolog


def test_unknown_insulin_type_is_refused():
    try:
        fraction_of_insulin_absorbed(60, "water")
    except ValueError as error:
        assert "water" in str(error)
        return
    raise AssertionError("an unknown insulin type was accepted")


def test_absorbed_fraction_by_step():
    novolog_by_step = absorbed_fraction_by_step("novolog")
    # 370 minutes of delay and action is 74 steps, plus the delivery step itself.
    assert len(novolog_by_step) == 75
    assert novolog_by_step[0] == 0.0
    assert novolog_by_step[2] == 0.0          # 10 minutes: the delay has only just passed
    assert novolog_by_step[3] > 0.0
    assert novolog_by_step[-1] == 1.0
    assert np.all(np.diff(novolog_by_step) >= 0)
    assert novolog_by_step[12] == fraction_of_insulin_absorbed(60, "novolog")

    afrezza_by_step = absorbed_fraction_by_step("afrezza")
    assert len(afrezza_by_step) == 63         # 310 minutes is 62 steps
    assert afrezza_by_step[-1] == 1.0
    assert afrezza_by_step[-2] < 1.0


if __name__ == "__main__":
    for test_function in [
        test_nothing_is_absorbed_at_delivery_or_during_the_delay,
        test_everything_is_absorbed_at_the_end_of_action,
        test_absorbed_fraction_never_decreases,
        test_half_is_absorbed_at_a_plausible_time,
        test_values_match_the_area_under_the_activity_curve,
        test_absorption_is_fastest_at_the_peak_activity_time,
        test_insulin_types_that_share_a_preset_share_a_curve,
        test_unknown_insulin_type_is_refused,
        test_absorbed_fraction_by_step,
    ]:
        test_function()
        print(f"passed: {test_function.__name__}")

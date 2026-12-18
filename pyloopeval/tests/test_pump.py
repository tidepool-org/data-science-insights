"""Tests of pump: limits, rounding down, and the life of a temporary basal rate.

Run:  python tests/test_pump.py
"""

import os
import sys

import pandas as pd

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), ".."))

from pyloopeval.pump import PumpState, apply_decision, basal_delivery_for_step
from pyloopeval.records import DoseDecision, TherapySettings

START = pd.Timestamp("2025-03-01 12:00", tz="UTC")
SCHEDULED_RATE = 0.8


def minutes_after_start(minutes):
    return START + pd.Timedelta(minutes=minutes)


def make_settings():
    """Invented settings. The pump reads only the two maximums."""
    empty_timeline = pd.DataFrame()
    return TherapySettings(
        basal_rate=empty_timeline,
        insulin_sensitivity=empty_timeline,
        carb_ratio=empty_timeline,
        target_range=empty_timeline,
        suspend_threshold_mgdl=70.0,
        maximum_bolus_units=5.0,
        maximum_basal_rate_units_per_hour=3.0,
        insulin_type="novolog",
    )


def test_bolus_is_limited_to_the_maximum_and_never_negative():
    settings = make_settings()
    too_large = DoseDecision(automatic_bolus_units=7.3, temp_basal_units_per_hour=None)
    negative = DoseDecision(automatic_bolus_units=-1.0, temp_basal_units_per_hour=None)
    ordinary = DoseDecision(automatic_bolus_units=1.25, temp_basal_units_per_hour=None)
    assert apply_decision(PumpState(), too_large, START, settings)[1] == 5.0
    assert apply_decision(PumpState(), negative, START, settings)[1] == 0.0
    assert apply_decision(PumpState(), ordinary, START, settings)[1] == 1.25


def test_bolus_is_rounded_down_to_the_pump_increment():
    settings = make_settings()
    cases = [
        (0.04, 0.0),
        (0.05, 0.05),
        (0.09, 0.05),
        (0.15, 0.15),    # 0.15 / 0.05 falls just short of 3 in floating point
        (0.3, 0.3),
        (1.234, 1.2),
        (1.299, 1.25),
    ]
    for requested_units, expected_units in cases:
        decision = DoseDecision(automatic_bolus_units=requested_units, temp_basal_units_per_hour=None)
        delivered_units = apply_decision(PumpState(), decision, START, settings)[1]
        assert delivered_units == expected_units, (requested_units, delivered_units)


def test_temp_basal_rate_is_limited_and_rounded_down():
    settings = make_settings()
    cases = [
        (10.0, 3.0),     # above the maximum basal rate
        (-0.5, 0.0),     # a negative rate
        (0.0, 0.0),
        (1.37, 1.35),
        (0.55, 0.55),
    ]
    for requested_rate, expected_rate in cases:
        decision = DoseDecision(automatic_bolus_units=0.0, temp_basal_units_per_hour=requested_rate)
        pump_state, bolus_units = apply_decision(PumpState(), decision, START, settings)
        assert pump_state.temp_basal_units_per_hour == expected_rate, (requested_rate, pump_state)
        assert pump_state.temp_basal_end_time == minutes_after_start(30)
        assert bolus_units == 0.0


def test_with_no_temp_basal_the_schedule_is_delivered():
    basal_units, rate = basal_delivery_for_step(PumpState(), START, SCHEDULED_RATE)
    assert rate == SCHEDULED_RATE
    assert abs(basal_units - SCHEDULED_RATE * 5 / 60) < 1e-12


def test_temp_basal_runs_for_30_minutes_then_the_schedule_resumes():
    # One decision at the start, then a CGM gap: the caller only asks for the delivery.
    settings = make_settings()
    decision = DoseDecision(automatic_bolus_units=0.0, temp_basal_units_per_hour=2.0)
    pump_state, _ = apply_decision(PumpState(), decision, START, settings)

    # The six steps starting 0, 5, ..., 25 minutes in run the temporary rate.
    for minutes in [0, 5, 10, 15, 20, 25]:
        basal_units, rate = basal_delivery_for_step(pump_state, minutes_after_start(minutes), SCHEDULED_RATE)
        assert rate == 2.0, minutes
        assert abs(basal_units - 2.0 * 5 / 60) < 1e-12

    # From 30 minutes on the temporary rate has run out.
    for minutes in [30, 35, 120]:
        basal_units, rate = basal_delivery_for_step(pump_state, minutes_after_start(minutes), SCHEDULED_RATE)
        assert rate == SCHEDULED_RATE, minutes
        assert abs(basal_units - SCHEDULED_RATE * 5 / 60) < 1e-12


def test_a_zero_temp_basal_delivers_nothing():
    settings = make_settings()
    decision = DoseDecision(automatic_bolus_units=0.0, temp_basal_units_per_hour=0.0)
    pump_state, _ = apply_decision(PumpState(), decision, START, settings)
    basal_units, rate = basal_delivery_for_step(pump_state, minutes_after_start(5), SCHEDULED_RATE)
    assert rate == 0.0
    assert basal_units == 0.0


def test_a_new_decision_restarts_the_30_minutes():
    settings = make_settings()
    first_decision = DoseDecision(automatic_bolus_units=0.0, temp_basal_units_per_hour=2.0)
    second_decision = DoseDecision(automatic_bolus_units=0.0, temp_basal_units_per_hour=1.5)
    pump_state, _ = apply_decision(PumpState(), first_decision, START, settings)
    pump_state, _ = apply_decision(pump_state, second_decision, minutes_after_start(20), settings)
    assert pump_state.temp_basal_end_time == minutes_after_start(50)
    _, rate = basal_delivery_for_step(pump_state, minutes_after_start(45), SCHEDULED_RATE)
    assert rate == 1.5


def test_a_decision_with_no_temp_rate_cancels_the_running_one():
    settings = make_settings()
    start_temp_basal = DoseDecision(automatic_bolus_units=0.0, temp_basal_units_per_hour=2.0)
    back_to_schedule = DoseDecision(automatic_bolus_units=0.4, temp_basal_units_per_hour=None)
    pump_state, _ = apply_decision(PumpState(), start_temp_basal, START, settings)
    pump_state, bolus_units = apply_decision(pump_state, back_to_schedule, minutes_after_start(5), settings)
    assert pump_state.temp_basal_units_per_hour is None
    assert pump_state.temp_basal_end_time is None
    assert bolus_units == 0.4
    _, rate = basal_delivery_for_step(pump_state, minutes_after_start(5), SCHEDULED_RATE)
    assert rate == SCHEDULED_RATE


if __name__ == "__main__":
    for test_function in [
        test_bolus_is_limited_to_the_maximum_and_never_negative,
        test_bolus_is_rounded_down_to_the_pump_increment,
        test_temp_basal_rate_is_limited_and_rounded_down,
        test_with_no_temp_basal_the_schedule_is_delivered,
        test_temp_basal_runs_for_30_minutes_then_the_schedule_resumes,
        test_a_zero_temp_basal_delivers_nothing,
        test_a_new_decision_restarts_the_30_minutes,
        test_a_decision_with_no_temp_rate_cancels_the_running_one,
    ]:
        test_function()
        print(f"passed: {test_function.__name__}")

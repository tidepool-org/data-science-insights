"""Tests of the stock Loop controller and the three toy controllers, on invented data.

Run:  python tests/test_loop_controller.py
"""

import math
import os
import sys
import time as clock

import numpy as np
import pandas as pd

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), ".."))

from pyloopeval import loop_controller
from pyloopeval import toy_controllers
from pyloopeval.records import (
    BASAL_RATE_COLUMNS,
    CARB_ENTRY_COLUMNS,
    CARB_RATIO_COLUMNS,
    DELIVERY_TYPE_BASAL,
    DELIVERY_TYPE_BOLUS,
    DOSE_COLUMNS,
    GLUCOSE_COLUMNS,
    INSULIN_SENSITIVITY_COLUMNS,
    STEP,
    TARGET_RANGE_COLUMNS,
    DecisionState,
    DoseDecision,
    TherapySettings,
)

# ---------------------------------------------------------------------------
# The invented person. Every value here is made up for the tests.
# ---------------------------------------------------------------------------

DECISION_TIME = pd.Timestamp("2026-01-02 12:00:00", tz="UTC")
HISTORY_LENGTH = pd.Timedelta(hours=12)
NUMBER_OF_HISTORY_STEPS = int(HISTORY_LENGTH / STEP)

SCHEDULED_BASAL_UNITS_PER_HOUR = 1.0
INSULIN_SENSITIVITY_MGDL_PER_UNIT = 50.0
CARB_RATIO_GRAMS_PER_UNIT = 10.0
TARGET_LOWER_MGDL = 100.0
TARGET_UPPER_MGDL = 110.0
SUSPEND_THRESHOLD_MGDL = 70.0
MAXIMUM_BOLUS_UNITS = 10.0
MAXIMUM_BASAL_RATE_UNITS_PER_HOUR = 5.0

# One bolus and one carb entry, three hours before the decision.
MEAL_TIME = DECISION_TIME - pd.Timedelta(hours=3)
MEAL_BOLUS_UNITS = 2.0
MEAL_GRAMS = 30.0
MEAL_ABSORPTION_HOURS = 3.0

# The settings timelines cover one day on each side of the decision.
SETTINGS_START = DECISION_TIME - pd.Timedelta(days=1)
SETTINGS_END = DECISION_TIME + pd.Timedelta(days=1)

NUMBER_OF_TIMED_CALLS = 100


def make_flat_settings() -> TherapySettings:
    """Settings that hold one value all day."""
    return TherapySettings(
        basal_rate=pd.DataFrame(
            [[SETTINGS_START, SETTINGS_END, SCHEDULED_BASAL_UNITS_PER_HOUR]], columns=BASAL_RATE_COLUMNS),
        insulin_sensitivity=pd.DataFrame(
            [[SETTINGS_START, SETTINGS_END, INSULIN_SENSITIVITY_MGDL_PER_UNIT]], columns=INSULIN_SENSITIVITY_COLUMNS),
        carb_ratio=pd.DataFrame(
            [[SETTINGS_START, SETTINGS_END, CARB_RATIO_GRAMS_PER_UNIT]], columns=CARB_RATIO_COLUMNS),
        target_range=pd.DataFrame(
            [[SETTINGS_START, SETTINGS_END, TARGET_LOWER_MGDL, TARGET_UPPER_MGDL]], columns=TARGET_RANGE_COLUMNS),
        suspend_threshold_mgdl=SUSPEND_THRESHOLD_MGDL,
        maximum_bolus_units=MAXIMUM_BOLUS_UNITS,
        maximum_basal_rate_units_per_hour=MAXIMUM_BASAL_RATE_UNITS_PER_HOUR,
        insulin_type="novolog",
    )


def make_state(glucose_values: np.ndarray) -> DecisionState:
    """A DecisionState with 12 hours of history ending at DECISION_TIME.

    `glucose_values` holds one value per 5-minute step, the last one at the decision time.
    The doses are the scheduled basal rate as one row per step, plus the meal bolus.
    """
    # Glucose: one sample per step, the last one at the decision time.
    glucose_times = [DECISION_TIME - STEP * steps_back for steps_back in range(len(glucose_values) - 1, -1, -1)]
    glucose = pd.DataFrame({"time": glucose_times, "glucose_mgdl": glucose_values}, columns=GLUCOSE_COLUMNS)

    # Doses: the scheduled basal as 5-minute rows, and the meal bolus.
    units_per_step = SCHEDULED_BASAL_UNITS_PER_HOUR * (STEP / pd.Timedelta(hours=1))
    dose_rows = []
    for steps_back in range(NUMBER_OF_HISTORY_STEPS, 0, -1):
        start_time = DECISION_TIME - STEP * steps_back
        dose_rows.append([DELIVERY_TYPE_BASAL, start_time, start_time + STEP, units_per_step, True])
    dose_rows.append([DELIVERY_TYPE_BOLUS, MEAL_TIME, MEAL_TIME, MEAL_BOLUS_UNITS, False])
    doses = pd.DataFrame(dose_rows, columns=DOSE_COLUMNS).sort_values("start_time").reset_index(drop=True)

    # Carb entries: the meal, logged when it was eaten.
    carb_entries = pd.DataFrame(
        [[MEAL_TIME, MEAL_TIME, MEAL_GRAMS, MEAL_ABSORPTION_HOURS]], columns=CARB_ENTRY_COLUMNS)

    return DecisionState(
        time=DECISION_TIME, glucose=glucose, doses=doses, carb_entries=carb_entries, settings=make_flat_settings())


def make_rising_high_state() -> DecisionState:
    """Glucose steady at 160 mg/dL, then rising 2 mg/dL per step over the last hour to 184."""
    glucose_values = np.full(NUMBER_OF_HISTORY_STEPS + 1, 160.0)
    glucose_values[-13:] = 160.0 + 2.0 * np.arange(13)
    return make_state(glucose_values)


def make_low_falling_state() -> DecisionState:
    """Glucose steady at 110 mg/dL, then falling 3 mg/dL per step over the last hour to 74."""
    glucose_values = np.full(NUMBER_OF_HISTORY_STEPS + 1, 110.0)
    glucose_values[-13:] = 110.0 - 3.0 * np.arange(13)
    return make_state(glucose_values)


# ---------------------------------------------------------------------------
# The bridge input
# ---------------------------------------------------------------------------

def test_input_has_every_table_cut_to_its_look_back():
    state = make_rising_high_state()
    loop_input = loop_controller.build_loop_algorithm_input(state, loop_controller.DOSING_STRATEGY_AUTOMATIC_BOLUS)

    assert loop_input["predictionStart"] == "2026-01-02T12:00:00Z"
    assert loop_input["recommendationType"] == "automaticBolus"
    assert loop_input["recommendationInsulinType"] == "novolog"
    assert loop_input["suspendThreshold"] == SUSPEND_THRESHOLD_MGDL
    assert loop_input["maxBolus"] == MAXIMUM_BOLUS_UNITS
    assert loop_input["maxBasalRate"] == MAXIMUM_BASAL_RATE_UNITS_PER_HOUR

    # Glucose is cut to 10 hours: 120 samples, the last at the decision time.
    assert len(loop_input["glucoseHistory"]) == 120
    assert loop_input["glucoseHistory"][-1] == {"date": "2026-01-02T12:00:00Z", "value": 184.0}
    assert loop_input["glucoseHistory"][0]["date"] == "2026-01-02T02:05:00Z"

    # All 12 hours of doses are inside the 16 hour 10 minute look-back: 144 basal rows and the bolus.
    assert len(loop_input["doses"]) == 145
    bolus_entries = [entry for entry in loop_input["doses"] if entry["type"] == "bolus"]
    assert bolus_entries == [{
        "type": "bolus", "startDate": "2026-01-02T09:00:00Z", "endDate": "2026-01-02T09:00:00Z",
        "volume": MEAL_BOLUS_UNITS, "insulinType": "novolog"}]

    # The carb entry carries its absorption time in seconds.
    assert loop_input["carbEntries"] == [{"date": "2026-01-02T09:00:00Z", "grams": 30.0, "absorptionTime": 10800.0}]


def test_settings_timelines_cover_the_span_the_algorithm_reads():
    state = make_rising_high_state()

    # Settings that start only two hours before the decision and end one hour after it:
    # the first and last periods must be stretched to cover the look-back and the forecast.
    short_start = DECISION_TIME - pd.Timedelta(hours=2)
    short_end = DECISION_TIME + pd.Timedelta(hours=1)
    for timeline in [state.settings.basal_rate, state.settings.insulin_sensitivity,
                     state.settings.carb_ratio, state.settings.target_range]:
        timeline.loc[0, "start_time"] = short_start
        timeline.loc[0, "end_time"] = short_end

    loop_input = loop_controller.build_loop_algorithm_input(state, loop_controller.DOSING_STRATEGY_TEMP_BASAL)
    earliest_dose_time = pd.Timestamp(loop_input["doses"][0]["startDate"])
    forecast_end = DECISION_TIME + loop_controller.INSULIN_EFFECT_DURATION
    for name in ["basal", "sensitivity", "carbRatio", "target"]:
        entries = loop_input[name]
        assert len(entries) == 1
        assert pd.Timestamp(entries[0]["startDate"]) <= earliest_dose_time
        assert pd.Timestamp(entries[-1]["endDate"]) >= forecast_end

    # The stretched timelines are enough for the algorithm to run.
    decision = loop_controller.make_loop_controller(loop_controller.DOSING_STRATEGY_TEMP_BASAL)(state)
    assert decision.temp_basal_units_per_hour is not None

    # The stretching did not change the caller's own tables.
    assert state.settings.insulin_sensitivity.loc[0, "start_time"] == short_start


def test_settings_timeline_with_several_periods_keeps_the_ones_in_the_span():
    span_start = DECISION_TIME - pd.Timedelta(hours=4)
    span_end = DECISION_TIME + pd.Timedelta(hours=4)
    period_starts = [DECISION_TIME + pd.Timedelta(hours=hours) for hours in [-12, -6, 0, 6]]
    timeline = pd.DataFrame({
        "start_time": period_starts,
        "end_time": [start + pd.Timedelta(hours=6) for start in period_starts],
        "units_per_hour": [0.5, 0.6, 0.7, 0.8],
    })
    entries = loop_controller.build_single_value_timeline_entries(timeline, "units_per_hour", span_start, span_end)
    assert [entry["value"] for entry in entries] == [0.6, 0.7]
    assert entries[0]["startDate"] == "2026-01-02T06:00:00Z"
    assert entries[1]["endDate"] == "2026-01-02T18:00:00Z"


def test_basal_dose_still_running_is_cut_off_at_the_decision_time():
    state = make_rising_high_state()
    # A 30-minute basal row that started 10 minutes before the decision.
    start_time = DECISION_TIME - pd.Timedelta(minutes=10)
    state.doses.loc[len(state.doses)] = [DELIVERY_TYPE_BASAL, start_time, start_time + pd.Timedelta(minutes=30), 0.6, True]
    loop_input = loop_controller.build_loop_algorithm_input(state, loop_controller.DOSING_STRATEGY_TEMP_BASAL)
    # Find it among the 5-minute rows: the only entry that runs from 11:50 to the decision time.
    running_entries = []
    for entry in loop_input["doses"]:
        if entry["startDate"] == "2026-01-02T11:50:00Z" and entry["endDate"] == "2026-01-02T12:00:00Z":
            running_entries.append(entry)
    assert len(running_entries) == 1
    # 10 of its 30 minutes are delivered, so a third of its 0.6 units.
    assert math.isclose(running_entries[0]["volume"], 0.2)
    # No basal entry ends after the decision time.
    for entry in loop_input["doses"]:
        assert pd.Timestamp(entry["endDate"]) <= DECISION_TIME


# ---------------------------------------------------------------------------
# The stock controller
# ---------------------------------------------------------------------------

def test_stock_controller_returns_a_dose_decision_in_both_strategies():
    state = make_rising_high_state()
    for dosing_strategy in loop_controller.DOSING_STRATEGIES:
        decision = loop_controller.make_loop_controller(dosing_strategy)(state)
        assert isinstance(decision, DoseDecision)
        assert isinstance(decision.automatic_bolus_units, float)
        assert decision.automatic_bolus_units >= 0.0
        assert decision.temp_basal_units_per_hour is None or decision.temp_basal_units_per_hour >= 0.0


def test_rising_high_glucose_gives_an_automatic_bolus():
    decision = loop_controller.make_loop_controller(loop_controller.DOSING_STRATEGY_AUTOMATIC_BOLUS)(make_rising_high_state())
    assert decision.automatic_bolus_units > 0.0
    assert decision.automatic_bolus_units <= MAXIMUM_BOLUS_UNITS
    # Under this strategy the bolus corrects and the basal rate stays at the schedule.
    assert math.isclose(decision.temp_basal_units_per_hour, SCHEDULED_BASAL_UNITS_PER_HOUR)


def test_rising_high_glucose_gives_a_temp_basal_above_the_schedule():
    decision = loop_controller.make_loop_controller(loop_controller.DOSING_STRATEGY_TEMP_BASAL)(make_rising_high_state())
    assert decision.automatic_bolus_units == 0.0
    assert decision.temp_basal_units_per_hour > SCHEDULED_BASAL_UNITS_PER_HOUR
    assert decision.temp_basal_units_per_hour <= MAXIMUM_BASAL_RATE_UNITS_PER_HOUR


def test_low_falling_glucose_gives_no_bolus_and_a_reduced_rate():
    for dosing_strategy in loop_controller.DOSING_STRATEGIES:
        decision = loop_controller.make_loop_controller(dosing_strategy)(make_low_falling_state())
        assert decision.automatic_bolus_units == 0.0
        assert decision.temp_basal_units_per_hour is not None
        assert decision.temp_basal_units_per_hour < SCHEDULED_BASAL_UNITS_PER_HOUR


def test_old_or_missing_glucose_gives_no_dose():
    controller = loop_controller.make_loop_controller(loop_controller.DOSING_STRATEGY_AUTOMATIC_BOLUS)

    # The latest sample is 15 minutes old: the algorithm refuses to dose.
    stale_state = make_rising_high_state()
    stale_state.glucose = stale_state.glucose.iloc[:-3]
    assert controller(stale_state) == DoseDecision(0.0, None)

    # No glucose at all.
    empty_state = make_rising_high_state()
    empty_state.glucose = empty_state.glucose.iloc[:0]
    assert controller(empty_state) == DoseDecision(0.0, None)

    # Samples with no value are left out, so a record that ends in a gap is also too old.
    gap_state = make_rising_high_state()
    gap_state.glucose.loc[gap_state.glucose.index[-3:], "glucose_mgdl"] = np.nan
    assert controller(gap_state) == DoseDecision(0.0, None)


def test_failure_reply_and_missing_fields_are_read_as_no_dose():
    assert loop_controller.read_dose_decision("null") == DoseDecision(0.0, None)
    assert loop_controller.read_dose_decision("{}") == DoseDecision(0.0, None)
    assert loop_controller.read_dose_decision('{"automatic": {"bolusUnits": 0.5}}') == DoseDecision(0.5, None)
    reply = '{"automatic": {"basalAdjustment": {"unitsPerHour": 1.25, "duration": 1800}}}'
    assert loop_controller.read_dose_decision(reply) == DoseDecision(0.0, 1.25)


def test_insulin_and_carbs_on_board():
    state = make_rising_high_state()
    insulin_on_board = loop_controller.loop_insulin_on_board(state)
    carbs_on_board = loop_controller.loop_carbs_on_board(state)
    # Three hours after a 2 unit bolus, with basal at the schedule, some of the bolus is left.
    assert 0.0 < insulin_on_board < MEAL_BOLUS_UNITS
    # The carbohydrate still counted cannot be more than was eaten.
    assert 0.0 <= carbs_on_board <= MEAL_GRAMS

    empty_state = make_rising_high_state()
    empty_state.glucose = empty_state.glucose.iloc[:0]
    assert math.isnan(loop_controller.loop_insulin_on_board(empty_state))
    assert math.isnan(loop_controller.loop_carbs_on_board(empty_state))


# ---------------------------------------------------------------------------
# The toy controllers
# ---------------------------------------------------------------------------

def test_scaled_sensitivity_moves_the_dose_the_expected_way():
    state = make_rising_high_state()
    strategy = loop_controller.DOSING_STRATEGY_AUTOMATIC_BOLUS
    stock_bolus = loop_controller.make_loop_controller(strategy)(state).automatic_bolus_units
    halved_sensitivity_bolus = toy_controllers.make_loop_controller_with_scaled_sensitivity(
        strategy, 0.5)(state).automatic_bolus_units
    doubled_sensitivity_bolus = toy_controllers.make_loop_controller_with_scaled_sensitivity(
        strategy, 2.0)(state).automatic_bolus_units

    # Told that insulin does less, Loop gives more. Told that it does more, Loop gives less.
    assert halved_sensitivity_bolus > stock_bolus
    assert doubled_sensitivity_bolus < stock_bolus

    # A multiplier of 1 is stock Loop, and the person's own settings are left as they were.
    unchanged_bolus = toy_controllers.make_loop_controller_with_scaled_sensitivity(strategy, 1.0)(state).automatic_bolus_units
    assert unchanged_bolus == stock_bolus
    assert state.settings.insulin_sensitivity.loc[0, "mgdl_per_unit"] == INSULIN_SENSITIVITY_MGDL_PER_UNIT

    # The same direction under the temp basal strategy.
    strategy = loop_controller.DOSING_STRATEGY_TEMP_BASAL
    stock_rate = loop_controller.make_loop_controller(strategy)(state).temp_basal_units_per_hour
    halved_sensitivity_rate = toy_controllers.make_loop_controller_with_scaled_sensitivity(
        strategy, 0.5)(state).temp_basal_units_per_hour
    assert halved_sensitivity_rate > stock_rate


def test_scaled_automatic_bolus_multiplies_only_the_bolus():
    state = make_rising_high_state()
    strategy = loop_controller.DOSING_STRATEGY_AUTOMATIC_BOLUS
    stock_decision = loop_controller.make_loop_controller(strategy)(state)
    halved_decision = toy_controllers.make_loop_controller_with_scaled_automatic_bolus(strategy, 0.5)(state)
    assert stock_decision.automatic_bolus_units > 0.0
    assert math.isclose(halved_decision.automatic_bolus_units, 0.5 * stock_decision.automatic_bolus_units)
    assert halved_decision.temp_basal_units_per_hour == stock_decision.temp_basal_units_per_hour


def test_proportional_basal_controller_arithmetic():
    controller = toy_controllers.make_proportional_basal_controller(0.01)
    target_midpoint = (TARGET_LOWER_MGDL + TARGET_UPPER_MGDL) / 2

    # Latest glucose 184: 1.0 U/h x (1 + 0.01 x (184 - 105)) = 1.79 U/h.
    decision = controller(make_rising_high_state())
    assert decision.automatic_bolus_units == 0.0
    assert math.isclose(decision.temp_basal_units_per_hour, 1.0 * (1 + 0.01 * (184.0 - target_midpoint)))
    assert math.isclose(decision.temp_basal_units_per_hour, 1.79)

    # Latest glucose 74: 1.0 U/h x (1 + 0.01 x (74 - 105)) = 0.69 U/h.
    decision = controller(make_low_falling_state())
    assert math.isclose(decision.temp_basal_units_per_hour, 0.69)

    # A large gain would give a negative rate, which is held at zero.
    decision = toy_controllers.make_proportional_basal_controller(0.05)(make_low_falling_state())
    assert decision == DoseDecision(0.0, 0.0)

    # No glucose: the scheduled rate.
    empty_state = make_rising_high_state()
    empty_state.glucose = empty_state.glucose.iloc[:0]
    assert controller(empty_state) == DoseDecision(0.0, None)


# ---------------------------------------------------------------------------
# Timing
# ---------------------------------------------------------------------------

def test_time_of_one_stock_controller_call():
    """Times the stock controller and prints seconds per call (one simulated day is 288 calls)."""
    state = make_rising_high_state()
    controller = loop_controller.make_loop_controller(loop_controller.DOSING_STRATEGY_AUTOMATIC_BOLUS)

    # The whole call.
    started = clock.perf_counter()
    for _ in range(NUMBER_OF_TIMED_CALLS):
        controller(state)
    seconds_per_call = (clock.perf_counter() - started) / NUMBER_OF_TIMED_CALLS

    # The part spent in Python building the input.
    started = clock.perf_counter()
    for _ in range(NUMBER_OF_TIMED_CALLS):
        loop_controller.build_loop_algorithm_input(state, loop_controller.DOSING_STRATEGY_AUTOMATIC_BOLUS)
    seconds_per_build = (clock.perf_counter() - started) / NUMBER_OF_TIMED_CALLS

    print(f"stock controller: {seconds_per_call:.4f} seconds per call "
          f"({seconds_per_build:.4f} building the input, {seconds_per_call - seconds_per_build:.4f} in the bridge); "
          f"one simulated day of 288 calls takes about {288 * seconds_per_call:.1f} seconds")
    assert seconds_per_call < 1.0


if __name__ == "__main__":
    tests = [
        test_input_has_every_table_cut_to_its_look_back,
        test_settings_timelines_cover_the_span_the_algorithm_reads,
        test_settings_timeline_with_several_periods_keeps_the_ones_in_the_span,
        test_basal_dose_still_running_is_cut_off_at_the_decision_time,
        test_stock_controller_returns_a_dose_decision_in_both_strategies,
        test_rising_high_glucose_gives_an_automatic_bolus,
        test_rising_high_glucose_gives_a_temp_basal_above_the_schedule,
        test_low_falling_glucose_gives_no_bolus_and_a_reduced_rate,
        test_old_or_missing_glucose_gives_no_dose,
        test_failure_reply_and_missing_fields_are_read_as_no_dose,
        test_insulin_and_carbs_on_board,
        test_scaled_sensitivity_moves_the_dose_the_expected_way,
        test_scaled_automatic_bolus_multiplies_only_the_bolus,
        test_proportional_basal_controller_arithmetic,
        test_time_of_one_stock_controller_call,
    ]
    for test in tests:
        test()
        print(f"passed: {test.__name__}", flush=True)

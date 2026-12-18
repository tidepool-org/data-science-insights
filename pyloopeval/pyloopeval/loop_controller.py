"""The stock controller: Tidepool's Swift LoopAlgorithm, called through its Python bridge.

LoopAlgorithm is never rewritten here. This file does three things:

1. `build_loop_algorithm_input` turns a DecisionState into the JSON input the bridge
   takes (the Swift type `AlgorithmInputFixture`).
2. `make_loop_controller` returns a controller that sends that input to the bridge and
   turns the reply (the Swift type `LoopAlgorithmDoseRecommendation`) into a DoseDecision.
3. `loop_insulin_on_board` and `loop_carbs_on_board` ask the same algorithm for the
   insulin and the carbohydrate it counts as still active, for traces and plots.

The bridge is the package `loop_to_python_api` (repository LoopAlgorithmToPython). The
Swift it wraps stops the whole Python process, with no Python error, when an input breaks
one of its preconditions. The rules that keep it from doing so are written next to the
code that follows them, and listed together in `build_loop_algorithm_input`.
"""

import json
import math

import pandas as pd
from loop_to_python_api import api

from pyloopeval.records import (
    DELIVERY_TYPE_BASAL,
    DELIVERY_TYPE_BOLUS,
    STEP,
    Controller,
    DecisionState,
    DoseDecision,
)

# ---------------------------------------------------------------------------
# Constants
# ---------------------------------------------------------------------------

# The two ways Loop can dose automatically. The values are the names the Swift enum
# DoseRecommendationType uses, so they go into the bridge input unchanged.
DOSING_STRATEGY_AUTOMATIC_BOLUS = "automaticBolus"
DOSING_STRATEGY_TEMP_BASAL = "tempBasal"
DOSING_STRATEGIES = [DOSING_STRATEGY_AUTOMATIC_BOLUS, DOSING_STRATEGY_TEMP_BASAL]

# The insulin names the Swift enum FixtureInsulinType accepts. Any other name makes the
# bridge's decoder stop the process, so the name is checked here first.
LOOP_INSULIN_TYPES = ["novolog", "humalog", "apidra", "fiasp", "lyumjev", "afrezza"]

# How long one dose keeps acting in the algorithm's insulin model: 360 minutes of action
# plus a 10 minute delay (ExponentialInsulinModelPreset; afrezza is shorter, none is longer).
INSULIN_EFFECT_DURATION = pd.Timedelta(minutes=370)

# How far back the algorithm reads carb entries: the longest time one entry can take to
# absorb (CarbMath.maximumAbsorptionTimeInterval, 10 hours).
CARB_ENTRY_LOOK_BACK = pd.Timedelta(hours=10)

# How far back the algorithm reads glucose: as far back as the carb entries, because it
# measures how each entry was absorbed from the glucose that followed it (the comment on
# LoopAlgorithm.generatePrediction asks for glucose from 10 hours before).
GLUCOSE_LOOK_BACK = pd.Timedelta(hours=10)

# How far back the algorithm reads doses: a dose given up to one insulin effect duration
# before the earliest glucose sample is still acting on that sample (the same comment asks
# for doses from 16 hours before; this is 16 hours and 10 minutes).
DOSE_LOOK_BACK = GLUCOSE_LOOK_BACK + INSULIN_EFFECT_DURATION

# The settings timelines must cover everything the algorithm reads: from the earliest dose
# through the end of the forecast, which is one insulin effect duration after the decision
# time. The algorithm rounds both ends outward to its 5-minute grid, so one step is added
# to each end (LoopAlgorithm.timelineIntervalForSensitivity).
SETTINGS_LOOK_BACK = DOSE_LOOK_BACK + STEP
SETTINGS_LOOK_AHEAD = INSULIN_EFFECT_DURATION + STEP

# The algorithm refuses to dose when the latest glucose sample is this old or older
# (LoopAlgorithm.inputDataRecencyInterval).
GLUCOSE_MAXIMUM_AGE = pd.Timedelta(minutes=15)

# The share of the needed correction that one automatic bolus gives
# (LoopAlgorithm.defaultBolusPartialApplicationFactor).
AUTOMATIC_BOLUS_APPLICATION_FACTOR = 0.4

# Options of the algorithm, set as the Swift tool LoopEval sets them: glucose that is
# rising faster than the model expects raises the forecast, and each dose's effect follows
# the sensitivity schedule while the dose is being absorbed.
INCLUDE_POSITIVE_VELOCITY_AND_RETROSPECTIVE_CORRECTION = True
USE_MID_ABSORPTION_SENSITIVITY = True
USE_INTEGRAL_RETROSPECTIVE_CORRECTION = False

# The only time format the bridge's decoder accepts: ISO 8601 in UTC, whole seconds.
BRIDGE_TIME_FORMAT = "%Y-%m-%dT%H:%M:%SZ"

SECONDS_PER_HOUR = 3600


# ---------------------------------------------------------------------------
# Building the bridge input
# ---------------------------------------------------------------------------

def format_time_for_bridge(time: pd.Timestamp) -> str:
    """Write a UTC time as the text the bridge's decoder accepts."""
    return time.strftime(BRIDGE_TIME_FORMAT)


def build_glucose_entries(state: DecisionState) -> list:
    """Return the recent glucose samples as bridge entries, oldest first.

    Samples with no value (a CGM gap) are left out: the bridge cannot read a missing number.
    """
    glucose = state.glucose
    is_recent = (glucose["time"] > state.time - GLUCOSE_LOOK_BACK) & (glucose["time"] <= state.time)
    has_value = glucose["glucose_mgdl"].notna()
    recent_glucose = glucose[is_recent & has_value].sort_values("time")
    if len(recent_glucose) == 0:
        return []

    time_texts = recent_glucose["time"].dt.strftime(BRIDGE_TIME_FORMAT).tolist()
    values = recent_glucose["glucose_mgdl"].tolist()

    entries = []
    for time_text, value in zip(time_texts, values):
        entries.append({"date": time_text, "value": float(value)})
    return entries


def build_dose_entries(state: DecisionState) -> list:
    """Return the recent deliveries as bridge entries, oldest first.

    A bridge dose carries the insulin it delivered in `volume` (units), whether it is a
    bolus or a basal segment. The algorithm itself subtracts the scheduled basal rate.
    A basal segment still running at the decision time is cut off there, with its units
    scaled down to the part already delivered, because the algorithm refuses an automatic
    recommendation when a basal dose ends in the future (futureBasalNotAllowed).
    """
    doses = state.doses
    is_recent = (doses["start_time"] > state.time - DOSE_LOOK_BACK) & (doses["start_time"] <= state.time)
    recent_doses = doses[is_recent].sort_values("start_time")

    delivery_types = recent_doses["delivery_type"].tolist()
    start_times = recent_doses["start_time"].tolist()
    end_times = recent_doses["end_time"].tolist()
    units_delivered = recent_doses["units"].tolist()

    entries = []
    for delivery_type, start_time, end_time, units in zip(delivery_types, start_times, end_times, units_delivered):
        if delivery_type == DELIVERY_TYPE_BASAL:
            if end_time <= start_time:
                continue
            if end_time > state.time:
                fraction_delivered = (state.time - start_time) / (end_time - start_time)
                units = units * fraction_delivered
                end_time = state.time
            if end_time <= start_time:
                continue
        elif delivery_type != DELIVERY_TYPE_BOLUS:
            raise ValueError(f"Unknown delivery type in the dose table: {delivery_type}")

        entries.append({
            "type": delivery_type,
            "startDate": format_time_for_bridge(start_time),
            "endDate": format_time_for_bridge(end_time),
            "volume": float(units),
            "insulinType": state.settings.insulin_type,
        })
    return entries


def build_carb_entries(state: DecisionState) -> list:
    """Return the recent carb entries as bridge entries, oldest first.

    The algorithm places an entry at the time the food was eaten. Its absorption time is
    in seconds.
    """
    carb_entries = state.carb_entries
    is_recent = carb_entries["eaten_time"] > state.time - CARB_ENTRY_LOOK_BACK
    is_logged = carb_entries["entered_time"] <= state.time
    recent_entries = carb_entries[is_recent & is_logged].sort_values("eaten_time")

    eaten_times = recent_entries["eaten_time"].tolist()
    grams = recent_entries["grams"].tolist()
    absorption_hours = recent_entries["absorption_hours"].tolist()

    entries = []
    for eaten_time, entry_grams, entry_absorption_hours in zip(eaten_times, grams, absorption_hours):
        entries.append({
            "date": format_time_for_bridge(eaten_time),
            "grams": float(entry_grams),
            "absorptionTime": float(entry_absorption_hours) * SECONDS_PER_HOUR,
        })
    return entries


def cut_timeline_to_span(timeline: pd.DataFrame, span_start: pd.Timestamp, span_end: pd.Timestamp) -> pd.DataFrame:
    """Return the periods of a settings timeline that cover the span, and all of it.

    The periods that overlap the span are kept. If the first one starts after the span
    does, it is stretched back to the start of the span, and if the last one ends before
    the span does, it is stretched forward to the end: the same rule as
    records.timeline_row_at, where the first and last periods stand in at the edges of
    the record.
    """
    if len(timeline) == 0:
        raise ValueError("The settings timeline is empty.")

    overlaps_span = (timeline["end_time"] > span_start) & (timeline["start_time"] < span_end)
    periods = timeline[overlaps_span].sort_values("start_time").reset_index(drop=True)

    # The whole span lies before the first period or after the last one.
    if len(periods) == 0:
        if span_end <= timeline["start_time"].iloc[0]:
            periods = timeline.iloc[[0]].reset_index(drop=True)
        else:
            periods = timeline.iloc[[-1]].reset_index(drop=True)

    first_row = 0
    last_row = len(periods) - 1
    if periods.loc[first_row, "start_time"] > span_start:
        periods.loc[first_row, "start_time"] = span_start
    if periods.loc[last_row, "end_time"] < span_end:
        periods.loc[last_row, "end_time"] = span_end
    return periods


def build_single_value_timeline_entries(timeline: pd.DataFrame, value_column: str,
                                        span_start: pd.Timestamp, span_end: pd.Timestamp) -> list:
    """Return a basal rate, sensitivity, or carb ratio timeline as bridge entries."""
    periods = cut_timeline_to_span(timeline, span_start, span_end)
    entries = []
    for row_number in range(len(periods)):
        entries.append({
            "startDate": format_time_for_bridge(periods.loc[row_number, "start_time"]),
            "endDate": format_time_for_bridge(periods.loc[row_number, "end_time"]),
            "value": float(periods.loc[row_number, value_column]),
        })
    return entries


def build_target_range_entries(timeline: pd.DataFrame, span_start: pd.Timestamp, span_end: pd.Timestamp) -> list:
    """Return the target range timeline as bridge entries."""
    periods = cut_timeline_to_span(timeline, span_start, span_end)
    entries = []
    for row_number in range(len(periods)):
        entries.append({
            "startDate": format_time_for_bridge(periods.loc[row_number, "start_time"]),
            "endDate": format_time_for_bridge(periods.loc[row_number, "end_time"]),
            "lowerBound": float(periods.loc[row_number, "lower_mgdl"]),
            "upperBound": float(periods.loc[row_number, "upper_mgdl"]),
        })
    return entries


def build_loop_algorithm_input(state: DecisionState, dosing_strategy: str) -> dict:
    """Turn a DecisionState into the input the bridge takes (Swift: AlgorithmInputFixture).

    Reads the state's glucose, doses, carb entries, and settings. Cuts each table to the
    look-back the algorithm needs and each settings timeline to the span it reads.
    Produces a dictionary that `json.dumps` can write.

    The rules the input follows, each of which stops the process or fails the run when broken:
    - every time is whole-second ISO 8601 UTC text, and no number is missing (NaN);
    - the sensitivity timeline starts at or before the earliest dose and glucose sample,
      and ends at or after the end of the forecast (otherwise the run fails with
      sensitivityTimelineStartsTooLate or sensitivityTimelineEndsTooEarly);
    - the basal rate timeline starts at or before the earliest dose (otherwise the
      algorithm silently counts no insulin on board);
    - the sensitivity and carb ratio timelines start at or before every carb entry, and
      the target timeline starts at or before the decision time;
    - no basal dose ends after the decision time.
    """
    if dosing_strategy not in DOSING_STRATEGIES:
        raise ValueError(f"Unknown dosing strategy: {dosing_strategy}")
    settings = state.settings
    if settings.insulin_type not in LOOP_INSULIN_TYPES:
        raise ValueError(f"Unknown insulin type for LoopAlgorithm: {settings.insulin_type}")

    # The span the settings timelines must cover, from the earliest dose the algorithm
    # may read through the end of its forecast.
    span_start = state.time - SETTINGS_LOOK_BACK
    span_end = state.time + SETTINGS_LOOK_AHEAD

    return {
        "predictionStart": format_time_for_bridge(state.time),
        "glucoseHistory": build_glucose_entries(state),
        "doses": build_dose_entries(state),
        "carbEntries": build_carb_entries(state),
        "basal": build_single_value_timeline_entries(settings.basal_rate, "units_per_hour", span_start, span_end),
        "sensitivity": build_single_value_timeline_entries(
            settings.insulin_sensitivity, "mgdl_per_unit", span_start, span_end),
        "carbRatio": build_single_value_timeline_entries(settings.carb_ratio, "grams_per_unit", span_start, span_end),
        "target": build_target_range_entries(settings.target_range, span_start, span_end),
        "suspendThreshold": float(settings.suspend_threshold_mgdl),
        "maxBolus": float(settings.maximum_bolus_units),
        "maxBasalRate": float(settings.maximum_basal_rate_units_per_hour),
        "recommendationInsulinType": settings.insulin_type,
        "recommendationType": dosing_strategy,
        "automaticBolusApplicationFactor": AUTOMATIC_BOLUS_APPLICATION_FACTOR,
        "includePositiveVelocityAndRC": INCLUDE_POSITIVE_VELOCITY_AND_RETROSPECTIVE_CORRECTION,
        "useMidAbsorptionISF": USE_MID_ABSORPTION_SENSITIVITY,
        "useIntegralRetrospectiveCorrection": USE_INTEGRAL_RETROSPECTIVE_CORRECTION,
    }


def has_recent_glucose(loop_algorithm_input: dict, time: pd.Timestamp) -> bool:
    """Say whether the input holds a glucose sample recent enough for the algorithm.

    The algorithm fails with missingGlucose when there is no sample and with glucoseTooOld
    when the latest one is 15 minutes old or older. Checking here saves the call, and keeps
    the bridge from printing "FAIL" for every step of a CGM gap.
    """
    glucose_entries = loop_algorithm_input["glucoseHistory"]
    if len(glucose_entries) == 0:
        return False
    latest_glucose_time = pd.Timestamp(glucose_entries[-1]["date"])
    return time - latest_glucose_time < GLUCOSE_MAXIMUM_AGE


# ---------------------------------------------------------------------------
# The controller
# ---------------------------------------------------------------------------

def read_dose_decision(reply_text: str) -> DoseDecision:
    """Turn the bridge's reply into a DoseDecision.

    The reply is the JSON of the Swift type LoopAlgorithmDoseRecommendation:

        {"automatic": {"bolusUnits": 0.35,
                       "basalAdjustment": {"unitsPerHour": 0.8, "duration": 1800}}}

    - The reply is `null` when the algorithm failed (for example the glucose is too old).
      Nothing is dosed: no bolus, and the scheduled basal rate.
    - `bolusUnits` is the automatic bolus to give now, in units. It is absent under the
      temp basal strategy.
    - `basalAdjustment.unitsPerHour` is the absolute basal rate to run (not a difference
      from the schedule). Under the automatic bolus strategy it is never above the
      scheduled rate: the bolus does the correcting, and the rate only drops, to zero
      when glucose is forecast below the suspend threshold.
    - `basalAdjustment.duration` is 1800 seconds. Loop asks for 30 minutes and renews the
      request every cycle, so the replay runs the rate for one step and asks again.
    - A missing `basalAdjustment` cannot come from the pinned LoopAlgorithm, which always
      names a rate when it succeeds. If one ever does, it is read as "run the scheduled
      rate", the neutral choice: this algorithm is not told what rate is running, so it
      cannot mean "keep what is running".
    """
    reply = json.loads(reply_text)
    if reply is None:
        return DoseDecision(0.0, None)

    automatic_recommendation = reply.get("automatic")
    if automatic_recommendation is None:
        return DoseDecision(0.0, None)

    bolus_units = automatic_recommendation.get("bolusUnits")
    if bolus_units is None:
        bolus_units = 0.0

    basal_adjustment = automatic_recommendation.get("basalAdjustment")
    if basal_adjustment is None:
        temp_basal_units_per_hour = None
    else:
        temp_basal_units_per_hour = float(basal_adjustment["unitsPerHour"])

    return DoseDecision(float(bolus_units), temp_basal_units_per_hour)


def make_loop_controller(dosing_strategy: str) -> Controller:
    """Return the stock Loop controller for one dosing strategy.

    `dosing_strategy` is DOSING_STRATEGY_AUTOMATIC_BOLUS or DOSING_STRATEGY_TEMP_BASAL.
    """
    if dosing_strategy not in DOSING_STRATEGIES:
        raise ValueError(f"Unknown dosing strategy: {dosing_strategy}")

    def loop_controller(state: DecisionState) -> DoseDecision:
        # Build the input, and dose nothing when there is no recent glucose to act on.
        loop_algorithm_input = build_loop_algorithm_input(state, dosing_strategy)
        if not has_recent_glucose(loop_algorithm_input, state.time):
            return DoseDecision(0.0, None)

        # Run LoopAlgorithm and read its recommendation.
        reply_bytes = api.get_loop_recommendations(loop_algorithm_input)
        return read_dose_decision(reply_bytes.decode("utf-8"))

    return loop_controller


# ---------------------------------------------------------------------------
# Insulin and carbohydrate on board, for traces and plots
# ---------------------------------------------------------------------------

def loop_insulin_on_board(state: DecisionState) -> float:
    """Return the insulin on board LoopAlgorithm counts at the decision time, in units.

    This is insulin relative to the scheduled basal rate, so it can be negative. It is
    NaN when there is no recent glucose, because the bridge only reports it for a run
    that succeeds. Each call runs the whole algorithm once.
    """
    loop_algorithm_input = build_loop_algorithm_input(state, DOSING_STRATEGY_TEMP_BASAL)
    if not has_recent_glucose(loop_algorithm_input, state.time):
        return math.nan
    return float(api.get_active_insulin(loop_algorithm_input))


def loop_carbs_on_board(state: DecisionState) -> float:
    """Return the carbohydrate on board LoopAlgorithm counts at the decision time, in grams.

    It is NaN when there is no recent glucose, because the bridge only reports it for a
    run that succeeds. Each call runs the whole algorithm once.
    """
    loop_algorithm_input = build_loop_algorithm_input(state, DOSING_STRATEGY_TEMP_BASAL)
    if not has_recent_glucose(loop_algorithm_input, state.time):
        return math.nan
    return float(api.get_active_carbs(loop_algorithm_input))

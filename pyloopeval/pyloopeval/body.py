"""The body: how an arm's glucose follows from the record (measured replay).

An "arm" is one controller replayed on a person's record. The arm's glucose is

    arm glucose = recorded glucose + glucose offset

and the glucose offset is driven by the DIFFERENCE in delivered insulin between the arm
and the record. The scheduled basal rate, the meals, and everything else the record
already contains cancel out. If the arm delivers exactly what the record delivered, the
offset is zero and its glucose equals the record.

Two things shape the offset.

1. The insulin effect. One unit of extra insulin delivered in step k lowers glucose at a
   later step j by

       sensitivity at step k (mg/dL per unit) x fraction of that insulin absorbed by step j

   The fraction absorbed stays at 1 after the insulin's action has ended, so on its own
   this lowering would last for good.

2. Glucose effectiveness. The body pulls glucose back toward where it would have been:
   each minute the offset shrinks by GLUCOSE_EFFECTIVENESS_PER_MINUTE of itself. The record
   already contains this pull at the record's own glucose; the term adds it for the
   distance the arm has moved away. Without it, a small lasting difference in insulin
   would carry the arm's glucose away from the record without limit.

So from one step to the next

    offset[j] = offset[j - 1] x (fraction kept over one step) + (insulin effect[j] - insulin effect[j - 1])

Everything here works on the 5-minute grid of steps. Step i covers the period from
step_times[i] up to, but not including, step_times[i] + 5 minutes. All insulin delivered
during a step is treated as delivered at the start of the step.
"""

import math

import numpy as np
import pandas as pd

from pyloopeval.records import (
    DELIVERY_TYPE_BASAL,
    DELIVERY_TYPE_BOLUS,
    STEP,
    STEP_MINUTES,
    TherapySettings,
    timeline_value_at,
)

# ---------------------------------------------------------------------------
# Constants
# ---------------------------------------------------------------------------

# The range of glucose values a CGM reports, in mg/dL: a Dexcom sensor shows "LOW" below
# 40 and "HIGH" above 400. The values are set by the PyLoopEval design.
SENSOR_MINIMUM_MGDL = 40.0
SENSOR_MAXIMUM_MGDL = 400.0

# Glucose effectiveness: the share of the arm's distance from the record that the body
# removes each minute. 0.008 per minute is LoopEval's default (its --glucose-effectiveness
# option, the default body since 2026-12-08); a distance falls to about a third in two hours.
# Set it to 0 for a body that keeps every difference for good.
GLUCOSE_EFFECTIVENESS_PER_MINUTE = 0.008

# The share of the distance that is left after one 5-minute step.
FRACTION_OF_OFFSET_KEPT_PER_STEP = math.exp(-GLUCOSE_EFFECTIVENESS_PER_MINUTE * STEP_MINUTES)

# A CGM sample belongs to a step when it lies at most this far from the step's time:
# half a step, so that a sample every 5 minutes always finds its step.
NEAREST_SAMPLE_LIMIT_MINUTES = STEP_MINUTES / 2


# ---------------------------------------------------------------------------
# The grid of steps
# ---------------------------------------------------------------------------

def make_step_times(window_start: pd.Timestamp, window_end: pd.Timestamp) -> pd.DatetimeIndex:
    """Return the start time of every 5-minute step in the window.

    The first step starts at `window_start`, and the steps follow every 5 minutes up to
    and including `window_end` (when `window_end` falls on the grid, the last step
    starts there). Building the grid again from the first and last step times of a run
    therefore gives the same grid.
    """
    return pd.date_range(start=window_start, end=window_end, freq=STEP, inclusive="both")


def minutes_since(times, reference_time: pd.Timestamp) -> np.ndarray:
    """Return how many minutes each of `times` lies after `reference_time`, as numbers."""
    time_differences = pd.DatetimeIndex(times) - reference_time
    return np.asarray(time_differences / pd.Timedelta(minutes=1), dtype=float)


# ---------------------------------------------------------------------------
# Putting the record on the grid
# ---------------------------------------------------------------------------

def recorded_glucose_on_steps(glucose: pd.DataFrame, step_times: pd.DatetimeIndex) -> np.ndarray:
    """Return the recorded glucose at each step, NaN where the CGM has a gap.

    Reads the glucose table (sorted by time). For each step it takes the CGM sample
    nearest to the step's time, when that sample is at most half a step away.
    """
    glucose_on_steps = np.full(len(step_times), np.nan)
    if len(step_times) == 0 or len(glucose) == 0:
        return glucose_on_steps

    # Express every time as minutes after the first step, so the rest is plain arithmetic.
    first_step_time = step_times[0]
    step_minutes = minutes_since(step_times, first_step_time)
    sample_minutes = minutes_since(glucose["time"], first_step_time)
    sample_values = glucose["glucose_mgdl"].to_numpy(dtype=float)

    for step_index in range(len(step_times)):
        step_minute = step_minutes[step_index]

        # The samples are sorted, so the nearest one is either the last sample before
        # the step's time or the first sample at or after it.
        index_of_sample_after = int(np.searchsorted(sample_minutes, step_minute))
        index_of_sample_before = index_of_sample_after - 1

        nearest_index = None
        nearest_distance = None
        for candidate_index in (index_of_sample_before, index_of_sample_after):
            if candidate_index < 0 or candidate_index >= len(sample_minutes):
                continue
            distance = abs(sample_minutes[candidate_index] - step_minute)
            if nearest_distance is None or distance < nearest_distance:
                nearest_index = candidate_index
                nearest_distance = distance

        # Keep the nearest sample only when it is close enough to the step.
        if nearest_index is not None and nearest_distance <= NEAREST_SAMPLE_LIMIT_MINUTES:
            glucose_on_steps[step_index] = sample_values[nearest_index]

    return glucose_on_steps


def insulin_units_per_step(doses: pd.DataFrame, step_times: pd.DatetimeIndex) -> np.ndarray:
    """Return the insulin delivered during each step, in units.

    Reads a dose table. A bolus goes wholly into the step that contains its start_time.
    A basal segment is spread over the steps it overlaps, in proportion to the overlap.
    Any delivery, or part of one, that falls outside the grid is dropped.
    """
    number_of_steps = len(step_times)
    units_per_step = np.zeros(number_of_steps)
    if number_of_steps == 0 or len(doses) == 0:
        return units_per_step

    # Express every time as minutes after the first step. Step i then covers the minutes
    # from i * 5 up to (i + 1) * 5.
    first_step_time = step_times[0]
    start_minutes = minutes_since(doses["start_time"], first_step_time)
    end_minutes = minutes_since(doses["end_time"], first_step_time)
    delivery_types = doses["delivery_type"].to_numpy()
    dose_units = doses["units"].to_numpy(dtype=float)

    for dose_index in range(len(doses)):
        delivery_type = delivery_types[dose_index]
        units = dose_units[dose_index]
        start_minute = start_minutes[dose_index]
        end_minute = end_minutes[dose_index]
        duration_minutes = end_minute - start_minute

        if delivery_type != DELIVERY_TYPE_BOLUS and delivery_type != DELIVERY_TYPE_BASAL:
            raise ValueError(f"Unknown delivery type '{delivery_type}' in the dose table.")

        # A bolus, and a basal segment with no duration, is delivered all at once: it
        # goes into the step that contains its start time.
        if delivery_type == DELIVERY_TYPE_BOLUS or duration_minutes <= 0:
            step_index = math.floor(start_minute / STEP_MINUTES)
            if 0 <= step_index < number_of_steps:
                units_per_step[step_index] += units
            continue

        # A basal segment is delivered evenly over its duration. Walk the steps it
        # touches (only those on the grid) and give each one its share.
        first_step_touched = max(math.floor(start_minute / STEP_MINUTES), 0)
        last_step_touched = min(math.floor(end_minute / STEP_MINUTES), number_of_steps - 1)
        for step_index in range(first_step_touched, last_step_touched + 1):
            step_start_minute = step_index * STEP_MINUTES
            step_end_minute = step_start_minute + STEP_MINUTES
            overlap_minutes = min(end_minute, step_end_minute) - max(start_minute, step_start_minute)
            if overlap_minutes > 0:
                units_per_step[step_index] += units * overlap_minutes / duration_minutes

    return units_per_step


def sensitivity_per_step(settings: TherapySettings, step_times: pd.DatetimeIndex) -> np.ndarray:
    """Return the insulin sensitivity in force at each step, in mg/dL per unit."""
    sensitivity_by_step = np.zeros(len(step_times))
    for step_index in range(len(step_times)):
        sensitivity_by_step[step_index] = timeline_value_at(
            settings.insulin_sensitivity, step_times[step_index], "mgdl_per_unit"
        )
    return sensitivity_by_step


# ---------------------------------------------------------------------------
# The glucose effect of a difference in insulin
# ---------------------------------------------------------------------------

def add_insulin_difference(
    insulin_effect: np.ndarray,
    step_index: int,
    difference_units: float,
    sensitivity_mgdl_per_unit: float,
    absorbed_fraction: np.ndarray,
) -> None:
    """Add, in place, the glucose change caused by extra insulin delivered in one step.

    `insulin_effect` has one value per step and starts at zero; the arm's glucose at
    step j is recorded glucose[j] + insulin_effect[j]. `difference_units` is the insulin
    the arm delivered in step `step_index` minus what the record delivered there
    (negative when the arm delivered less). `absorbed_fraction` is the array from
    insulin_action.absorbed_fraction_by_step: index 0 is the delivery step, and the last
    value is 1.

    Only steps AFTER `step_index` change, and never past the end of the array. Extra
    insulin lowers glucose, so a positive difference makes the insulin effect more negative.
    """
    number_of_steps = len(insulin_effect)

    # The glucose change once all of the extra insulin has acted.
    full_change_mgdl = -difference_units * sensitivity_mgdl_per_unit

    # While the insulin is acting: step_index + n gets the share absorbed n steps after
    # delivery, for n = 1 up to the end of the action curve or the end of the run.
    first_later_step = step_index + 1
    step_after_action_ends = min(step_index + len(absorbed_fraction), number_of_steps)
    number_of_acting_steps = step_after_action_ends - first_later_step
    if number_of_acting_steps > 0:
        insulin_effect[first_later_step:step_after_action_ends] += (
            full_change_mgdl * absorbed_fraction[1:1 + number_of_acting_steps]
        )

    # After the action has ended: every remaining step keeps the full change.
    if step_after_action_ends < number_of_steps:
        insulin_effect[step_after_action_ends:] += full_change_mgdl


def insulin_effect_from_insulin_difference(
    arm_units_per_step: np.ndarray,
    recorded_units_per_step: np.ndarray,
    sensitivity_by_step: np.ndarray,
    absorbed_fraction: np.ndarray,
) -> np.ndarray:
    """Return the insulin effect of a whole run, before glucose effectiveness.

    Reads the insulin the arm and the record delivered in each step, the sensitivity at
    each step, and the insulin's absorbed fraction by step. Produces one value per step,
    built by adding the effect of each step's insulin difference in turn.
    """
    number_of_steps = len(arm_units_per_step)
    insulin_effect = np.zeros(number_of_steps)
    for step_index in range(number_of_steps):
        difference_units = arm_units_per_step[step_index] - recorded_units_per_step[step_index]
        if difference_units == 0:
            continue
        add_insulin_difference(
            insulin_effect,
            step_index,
            difference_units,
            sensitivity_by_step[step_index],
            absorbed_fraction,
        )
    return insulin_effect


def next_glucose_offset(previous_glucose_offset: float, change_in_insulin_effect: float) -> float:
    """Return the arm's distance from the record at a step, given the distance one step earlier.

    The earlier distance shrinks by glucose effectiveness, then the step's change in the
    insulin effect is added.
    """
    return previous_glucose_offset * FRACTION_OF_OFFSET_KEPT_PER_STEP + change_in_insulin_effect


def glucose_offset_from_insulin_effect(insulin_effect: np.ndarray) -> np.ndarray:
    """Return the glucose offset of a whole run: arm glucose minus recorded glucose.

    Reads the insulin effect at each step and applies glucose effectiveness step by step.
    The offset starts at zero.
    """
    glucose_offset = np.zeros(len(insulin_effect))
    for step_index in range(1, len(insulin_effect)):
        change_in_insulin_effect = insulin_effect[step_index] - insulin_effect[step_index - 1]
        glucose_offset[step_index] = next_glucose_offset(glucose_offset[step_index - 1], change_in_insulin_effect)
    return glucose_offset


def clip_to_sensor_range(glucose_mgdl):
    """Limit glucose to the range a CGM reports, 40 to 400 mg/dL. NaN stays NaN.

    Works on one value or on a numpy array.
    """
    return np.clip(glucose_mgdl, SENSOR_MINIMUM_MGDL, SENSOR_MAXIMUM_MGDL)

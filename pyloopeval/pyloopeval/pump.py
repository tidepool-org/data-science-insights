"""The pump: turns a controller's decision into insulin delivered in each step.

The pump keeps one piece of state, the temporary basal rate it is running and when that
rate ends. Each step the replay does one of two things:

- A decision was made: call apply_decision, which limits and rounds the request and
  starts (or cancels) a temporary basal rate, then basal_delivery_for_step.
- No decision could be made (a CGM gap): call only basal_delivery_for_step. A running
  temporary basal rate continues until its 30 minutes run out, and then the person's
  scheduled basal rate resumes, as on a real pump that has lost contact with Loop.
"""

import math
from dataclasses import dataclass
from typing import Optional, Tuple

import pandas as pd

from pyloopeval.records import STEP_MINUTES, DoseDecision, TherapySettings

# ---------------------------------------------------------------------------
# Constants
# ---------------------------------------------------------------------------

# The smallest bolus the pump can deliver, in units. 0.05 U is the pulse size of an
# Omnipod; the value is set by the PyLoopEval design.
BOLUS_INCREMENT_UNITS = 0.05

# The smallest change in basal rate the pump can run, in units per hour. Set by the
# PyLoopEval design, as above.
BASAL_RATE_INCREMENT_UNITS_PER_HOUR = 0.05

# How long a temporary basal rate runs before the pump returns to the schedule.
# LoopAlgorithm.swift: `tempBasalDuration = TimeInterval(minutes: 30)`.
TEMP_BASAL_DURATION = pd.Timedelta(minutes=30)

# A tolerance for rounding down. Without it 0.15 / 0.05 is 2.9999999999999996 in
# floating point, and 0.15 U would wrongly round down to 0.10 U.
ROUNDING_TOLERANCE = 1e-9


# ---------------------------------------------------------------------------
# State
# ---------------------------------------------------------------------------

@dataclass
class PumpState:
    """The temporary basal rate the pump is running, if any."""

    # The running temporary rate. None means the pump follows the scheduled basal rate.
    temp_basal_units_per_hour: Optional[float] = None
    # When the temporary rate stops. None when there is no temporary rate.
    temp_basal_end_time: Optional[pd.Timestamp] = None


# ---------------------------------------------------------------------------
# Functions
# ---------------------------------------------------------------------------

def round_down_to_increment(value: float, increment: float) -> float:
    """Return the largest whole multiple of `increment` that is not above `value`."""
    number_of_increments = math.floor(value / increment + ROUNDING_TOLERANCE)
    # Rounding to 10 decimals tidies floating-point noise such as 0.15000000000000002.
    return round(number_of_increments * increment, 10)


def limit_between(value: float, minimum: float, maximum: float) -> float:
    """Return `value`, moved to the nearer limit when it lies outside [minimum, maximum]."""
    if value < minimum:
        return minimum
    if value > maximum:
        return maximum
    return value


def apply_decision(
    pump_state: PumpState,
    decision: DoseDecision,
    time: pd.Timestamp,
    settings: TherapySettings,
) -> Tuple[PumpState, float]:
    """Carry out a controller's decision made at `time`.

    Returns the pump's new state and the automatic bolus actually delivered, in units.
    A new decision always replaces whatever temporary basal rate `pump_state` was
    running: a rate in the decision starts a fresh 30 minutes, and None cancels it.
    """
    # The automatic bolus: never negative, never above the maximum bolus, and rounded
    # down to what the pump can deliver.
    limited_bolus_units = limit_between(
        decision.automatic_bolus_units, 0.0, settings.maximum_bolus_units
    )
    automatic_bolus_units = round_down_to_increment(limited_bolus_units, BOLUS_INCREMENT_UNITS)

    # No temporary rate in the decision: cancel any running one and follow the schedule.
    if decision.temp_basal_units_per_hour is None:
        return PumpState(), automatic_bolus_units

    # The temporary rate: never negative, never above the maximum basal rate, rounded
    # down to what the pump can run, and lasting 30 minutes from now.
    limited_rate_units_per_hour = limit_between(
        decision.temp_basal_units_per_hour, 0.0, settings.maximum_basal_rate_units_per_hour
    )
    temp_basal_units_per_hour = round_down_to_increment(
        limited_rate_units_per_hour, BASAL_RATE_INCREMENT_UNITS_PER_HOUR
    )
    new_pump_state = PumpState(
        temp_basal_units_per_hour=temp_basal_units_per_hour,
        temp_basal_end_time=time + TEMP_BASAL_DURATION,
    )
    return new_pump_state, automatic_bolus_units


def basal_delivery_for_step(
    pump_state: PumpState,
    time: pd.Timestamp,
    scheduled_units_per_hour: float,
) -> Tuple[float, float]:
    """Return the basal insulin delivered in the step starting at `time`, and its rate.

    The rate is the running temporary rate when one is still active at `time`, and the
    scheduled rate otherwise. The units are that rate held for one 5-minute step.
    """
    temp_basal_is_active = (
        pump_state.temp_basal_units_per_hour is not None
        and pump_state.temp_basal_end_time is not None
        and time < pump_state.temp_basal_end_time
    )
    if temp_basal_is_active:
        rate_units_per_hour = pump_state.temp_basal_units_per_hour
    else:
        rate_units_per_hour = scheduled_units_per_hour

    basal_units = rate_units_per_hour * STEP_MINUTES / 60
    return basal_units, rate_units_per_hour

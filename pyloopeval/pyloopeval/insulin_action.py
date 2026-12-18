"""How fast a delivered dose of insulin acts: Loop's exponential insulin model.

After a dose is delivered nothing happens for a short delay. Then the insulin's activity
rises to a peak and falls back to zero at the end of the action duration. With

    t        = minutes since delivery - delay
    duration = action duration in minutes (counted from the end of the delay)
    peak     = minutes from the end of the delay to the peak of activity

Loop defines three helper terms

    tau = peak * (1 - peak / duration) / (1 - 2 * peak / duration)
    a   = 2 * tau / duration
    S   = 1 / (1 - a + (1 + a) * exp(-duration / tau))

and the activity at time t (the fraction of the dose acting per minute) is

    activity(t) = (S / tau**2) * t * (1 - t / duration) * exp(-t / tau)

The fraction of the dose absorbed by time t is the area under the activity curve from 0
to t, which has the closed form

    absorbed(t) = S * (1 - a)
                  * ((t**2 / (tau * duration * (1 - a)) - t / tau - 1) * exp(-t / tau) + 1)

It is 0 for t <= 0 and 1 for t >= duration. Loop's own code returns the fraction still
remaining (insulin on board), which is 1 - absorbed(t).

Source of the formula and of the parameters: LoopAlgorithm, the version pinned by
LoopAlgorithmToPython, files Sources/LoopAlgorithm/Insulin/ExponentialInsulinModel.swift,
ExponentialInsulinModelPreset.swift, and InsulinType.swift.
"""

import math
from dataclasses import dataclass

import numpy as np

from pyloopeval.records import STEP_MINUTES

# ---------------------------------------------------------------------------
# Constants
# ---------------------------------------------------------------------------


@dataclass
class InsulinActionParameters:
    """The three numbers that set the shape of one insulin's action curve, in minutes."""

    action_duration_minutes: float     # from the end of the delay to the end of action
    peak_activity_minutes: float       # from the end of the delay to the peak of activity
    delay_minutes: float               # from delivery to the start of action


# The parameters of Loop's presets, from ExponentialInsulinModelPreset.swift
# (actionDuration, peakActivity, delay).
RAPID_ACTING_ADULT = InsulinActionParameters(
    action_duration_minutes=360.0, peak_activity_minutes=75.0, delay_minutes=10.0
)
FIASP = InsulinActionParameters(
    action_duration_minutes=360.0, peak_activity_minutes=55.0, delay_minutes=10.0
)
LYUMJEV = InsulinActionParameters(
    action_duration_minutes=360.0, peak_activity_minutes=55.0, delay_minutes=10.0
)
AFREZZA = InsulinActionParameters(
    action_duration_minutes=300.0, peak_activity_minutes=29.0, delay_minutes=10.0
)

# Which preset each insulin type uses, from InsulinType.swift. The names are the raw
# strings of LoopAlgorithm's insulin type enum. Novolog, Humalog, and Apidra all use the
# rapid-acting adult preset. (Loop also has a rapid-acting child preset, with its peak at
# 65 minutes, but no insulin type selects it, so it is left out.)
PARAMETERS_BY_INSULIN_TYPE = {
    "novolog": RAPID_ACTING_ADULT,
    "humalog": RAPID_ACTING_ADULT,
    "apidra": RAPID_ACTING_ADULT,
    "fiasp": FIASP,
    "lyumjev": LYUMJEV,
    "afrezza": AFREZZA,
}


# ---------------------------------------------------------------------------
# Functions
# ---------------------------------------------------------------------------

def parameters_for_insulin_type(insulin_type: str) -> InsulinActionParameters:
    """Return the action parameters of an insulin type, or fail with the known names."""
    if insulin_type not in PARAMETERS_BY_INSULIN_TYPE:
        known_names = ", ".join(sorted(PARAMETERS_BY_INSULIN_TYPE))
        raise ValueError(
            f"Unknown insulin type '{insulin_type}'. The known types are: {known_names}."
        )
    return PARAMETERS_BY_INSULIN_TYPE[insulin_type]


def fraction_of_insulin_absorbed(minutes_since_delivery: float, insulin_type: str) -> float:
    """Return the fraction of a dose that has acted `minutes_since_delivery` after delivery.

    The result is 0 until the delay has passed, rises along the curve in the docstring at
    the top of this file, and is 1 once the action has ended.
    """
    parameters = parameters_for_insulin_type(insulin_type)
    duration = parameters.action_duration_minutes
    peak = parameters.peak_activity_minutes

    # Count time from the end of the delay. Before that nothing is absorbed, and after
    # the action duration everything is.
    minutes_after_delay = minutes_since_delivery - parameters.delay_minutes
    if minutes_after_delay <= 0:
        return 0.0
    if minutes_after_delay >= duration:
        return 1.0

    # The three helper terms of Loop's model.
    tau = peak * (1 - peak / duration) / (1 - 2 * peak / duration)
    a = 2 * tau / duration
    S = 1 / (1 - a + (1 + a) * math.exp(-duration / tau))

    # The closed form of the area under the activity curve up to this time.
    t = minutes_after_delay
    absorbed = S * (1 - a) * (
        (t ** 2 / (tau * duration * (1 - a)) - t / tau - 1) * math.exp(-t / tau) + 1
    )
    return absorbed


def absorbed_fraction_by_step(insulin_type: str) -> np.ndarray:
    """Return the fraction absorbed 0, 5, 10, ... minutes after delivery.

    Index 0 is the delivery step itself (nothing absorbed yet). The array runs out to the
    first step at or after the end of action, so its last value is exactly 1.
    """
    parameters = parameters_for_insulin_type(insulin_type)

    # The action ends this long after delivery: the delay, then the action duration.
    end_of_action_minutes = parameters.delay_minutes + parameters.action_duration_minutes
    number_of_steps_to_end_of_action = math.ceil(end_of_action_minutes / STEP_MINUTES)

    # One value per step, from the delivery step to the end of action.
    absorbed_fraction = np.zeros(number_of_steps_to_end_of_action + 1)
    for steps_since_delivery in range(number_of_steps_to_end_of_action + 1):
        minutes_since_delivery = steps_since_delivery * STEP_MINUTES
        absorbed_fraction[steps_since_delivery] = fraction_of_insulin_absorbed(
            minutes_since_delivery, insulin_type
        )
    return absorbed_fraction

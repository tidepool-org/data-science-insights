"""The shared records every PyLoopEval module reads and writes.

This file is the contract between the modules. It holds no logic beyond two small
look-up helpers. Every table is a pandas DataFrame whose columns are listed here, and
every time is a timezone-aware pandas Timestamp in UTC.

Units, everywhere: glucose in mg/dL, insulin in units, basal rates in units per hour,
carbohydrate in grams, insulin sensitivity in mg/dL per unit, carb ratio in grams per unit.
"""

from dataclasses import dataclass
from typing import Callable, Optional

import pandas as pd

# The simulation advances in steps of this length, the cycle of Loop and of the CGM.
STEP_MINUTES = 5
STEP = pd.Timedelta(minutes=STEP_MINUTES)

# ---------------------------------------------------------------------------
# Column names of each table
# ---------------------------------------------------------------------------

# Glucose table: one row per CGM sample, sorted by time.
GLUCOSE_COLUMNS = ["time", "glucose_mgdl"]

# Dose table: one row per delivery, sorted by start_time.
#   delivery_type  "bolus" or "basal"
#   start_time, end_time  equal for a bolus; the delivery period for a basal segment
#   units          insulin delivered by this row (absolute, not relative to the schedule)
#   is_automatic   True for a dose the controller gave, False for one the person gave
DOSE_COLUMNS = ["delivery_type", "start_time", "end_time", "units", "is_automatic"]
DELIVERY_TYPE_BOLUS = "bolus"
DELIVERY_TYPE_BASAL = "basal"

# Carb entry table: one row per entry, sorted by eaten_time.
#   eaten_time        when the food was eaten (drives absorption)
#   entered_time      when the entry was logged; a controller sees it only from then on
#   absorption_hours  the absorption time the person chose
CARB_ENTRY_COLUMNS = ["eaten_time", "entered_time", "grams", "absorption_hours"]

# Settings timelines: one row per period, sorted, covering the whole simulated span.
# A timeline has start_time, end_time, and its value column(s):
BASAL_RATE_COLUMNS = ["start_time", "end_time", "units_per_hour"]
INSULIN_SENSITIVITY_COLUMNS = ["start_time", "end_time", "mgdl_per_unit"]
CARB_RATIO_COLUMNS = ["start_time", "end_time", "grams_per_unit"]
TARGET_RANGE_COLUMNS = ["start_time", "end_time", "lower_mgdl", "upper_mgdl"]

# Trace table: what one simulated arm did, one row per 5-minute step.
#   time                      start of the step
#   recorded_glucose_mgdl     the person's recorded CGM value at this step (NaN in a CGM gap)
#   glucose_mgdl              the arm's glucose at this step (NaN in a CGM gap)
#   recorded_insulin_units    insulin the record delivered during the step
#   basal_units               insulin the arm delivered as basal during the step
#   automatic_bolus_units     automatic bolus the arm delivered at the start of the step
#   manual_bolus_units        the person's own bolus at this step (the same in every arm)
#   temp_basal_units_per_hour the basal rate the arm ran during the step
#   scheduled_basal_units_per_hour  the person's scheduled rate during the step
#   carbs_entered_grams       carbohydrate logged during the step (the same in every arm)
TRACE_COLUMNS = [
    "time",
    "recorded_glucose_mgdl",
    "glucose_mgdl",
    "recorded_insulin_units",
    "basal_units",
    "automatic_bolus_units",
    "manual_bolus_units",
    "temp_basal_units_per_hour",
    "scheduled_basal_units_per_hour",
    "carbs_entered_grams",
]


# ---------------------------------------------------------------------------
# Records
# ---------------------------------------------------------------------------

@dataclass
class TherapySettings:
    """A person's therapy settings over the simulated span."""

    basal_rate: pd.DataFrame            # BASAL_RATE_COLUMNS
    insulin_sensitivity: pd.DataFrame   # INSULIN_SENSITIVITY_COLUMNS
    carb_ratio: pd.DataFrame            # CARB_RATIO_COLUMNS
    target_range: pd.DataFrame          # TARGET_RANGE_COLUMNS
    suspend_threshold_mgdl: float
    maximum_bolus_units: float
    maximum_basal_rate_units_per_hour: float
    insulin_type: str                   # a LoopAlgorithm insulin name, for example "novolog"


@dataclass
class PersonData:
    """Everything the replay knows about one person."""

    alias: str
    glucose: pd.DataFrame        # GLUCOSE_COLUMNS
    doses: pd.DataFrame          # DOSE_COLUMNS, as recorded
    carb_entries: pd.DataFrame   # CARB_ENTRY_COLUMNS
    settings: TherapySettings
    # The period to simulate. The loader fills these from the person's manifest when it
    # has one, and otherwise from the span of the glucose record less a warm-up day.
    window_start: pd.Timestamp
    window_end: pd.Timestamp


@dataclass
class DecisionState:
    """What a controller may look at when it decides a dose at one time.

    Every table is cut off at `time`: the controller never sees the future.
    """

    time: pd.Timestamp
    glucose: pd.DataFrame        # GLUCOSE_COLUMNS, the arm's own glucose up to `time`
    doses: pd.DataFrame          # DOSE_COLUMNS, the arm's own deliveries up to `time`
    carb_entries: pd.DataFrame   # CARB_ENTRY_COLUMNS, entries logged at or before `time`
    settings: TherapySettings


@dataclass
class DoseDecision:
    """What a controller asks the pump to do for the next step."""

    automatic_bolus_units: float
    # The basal rate to run. None means "run the person's scheduled basal rate".
    temp_basal_units_per_hour: Optional[float]


# A controller is any function that takes a DecisionState and returns a DoseDecision.
Controller = Callable[[DecisionState], DoseDecision]


# ---------------------------------------------------------------------------
# Look-up helpers
# ---------------------------------------------------------------------------

def timeline_row_at(timeline: pd.DataFrame, time: pd.Timestamp) -> pd.Series:
    """Return the row of a settings timeline in force at `time`.

    A time before the first period gets the first period, and a time after the last
    period gets the last one, so a look-up at the edge of the record never fails.
    """
    if len(timeline) == 0:
        raise ValueError("The settings timeline is empty.")
    started = timeline[timeline["start_time"] <= time]
    if len(started) == 0:
        return timeline.iloc[0]
    return started.iloc[-1]


def timeline_value_at(timeline: pd.DataFrame, time: pd.Timestamp, value_column: str) -> float:
    """Return one value of a settings timeline in force at `time`."""
    return float(timeline_row_at(timeline, time)[value_column])

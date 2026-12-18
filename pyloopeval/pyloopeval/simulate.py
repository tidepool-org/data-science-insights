"""Replay one controller on one person's record: the simulation loop.

The loop walks the person's record in 5-minute steps. At each step it

    1. works out the arm's glucose (the recorded glucose, moved by the difference
       between the insulin the arm has delivered and the insulin the record delivered,
       less the part of that movement the body has pulled back; see body.py),
    2. shows the controller the arm's own history and asks it for a dose,
    3. passes the dose through the pump (limits, rounding, temp basal timing),
    4. delivers the insulin, together with the person's own boluses from the record,
    5. tells the body how the delivery differed from the record, which moves the
       arm's glucose at every later step.

The person's meals, carb entries, and manual boluses are taken from the record as
they happened and are the same in every arm.

A warm-up period before the window gives the controller a history to read. During the
warm-up the arm repeats the record exactly, so every arm enters the window in the same
state.
"""

import numpy as np
import pandas as pd

from pyloopeval import body
from pyloopeval import insulin_action
from pyloopeval import pump
from pyloopeval.records import (
    DELIVERY_TYPE_BASAL,
    DELIVERY_TYPE_BOLUS,
    DOSE_COLUMNS,
    GLUCOSE_COLUMNS,
    STEP,
    TRACE_COLUMNS,
    Controller,
    DecisionState,
    PersonData,
    timeline_value_at,
)

# How much of the record before the window the arm repeats unchanged. One day covers
# the longest look-back a controller needs (insulin action, carb absorption, and the
# glucose history Loop's retrospective correction reads).
WARM_UP = pd.Timedelta(hours=24)

# How far back the history handed to a controller reaches. A controller cuts this down
# to what it needs; the limit only keeps the tables small.
HISTORY_GIVEN_TO_CONTROLLER = pd.Timedelta(hours=24)


def simulate_arm(person: PersonData, controller: Controller) -> pd.DataFrame:
    """Replay `controller` on `person` over the person's window and return the trace.

    The trace has one row per 5-minute step of the window (records.TRACE_COLUMNS).
    """
    # --- The step grid: the warm-up, then the window ---------------------------------
    first_glucose_time = person.glucose["time"].min()
    grid_start = max(person.window_start - WARM_UP, first_glucose_time.ceil("5min"))
    step_times = body.make_step_times(grid_start, person.window_end)
    number_of_steps = len(step_times)
    first_window_step = int(np.searchsorted(step_times, person.window_start))

    # --- The record, laid on the grid -------------------------------------------------
    recorded_glucose = body.recorded_glucose_on_steps(person.glucose, step_times)
    recorded_units = body.insulin_units_per_step(person.doses, step_times)
    sensitivity = body.sensitivity_per_step(person.settings, step_times)
    absorbed_fraction = insulin_action.absorbed_fraction_by_step(person.settings.insulin_type)

    # The person's own boluses and carb entries, which every arm inherits unchanged.
    is_manual_bolus = (person.doses["delivery_type"] == DELIVERY_TYPE_BOLUS) & (~person.doses["is_automatic"].astype(bool))
    manual_bolus_units = body.insulin_units_per_step(person.doses[is_manual_bolus], step_times)
    carbs_entered_grams = carbohydrate_entered_per_step(person.carb_entries, step_times)

    # --- The arm's running state --------------------------------------------------------
    # insulin_effect[j] is the glucose change at step j from every insulin difference so far,
    # before glucose effectiveness. glucose_offset[j] is how far the arm's glucose at step j
    # sits from the record, after glucose effectiveness.
    insulin_effect = np.zeros(number_of_steps)
    glucose_offset = np.zeros(number_of_steps)
    arm_glucose = np.full(number_of_steps, np.nan)
    pump_state = pump.PumpState()

    # The arm's dose history. Before the window it is the record itself.
    warm_up_doses = person.doses[person.doses["start_time"] < person.window_start]
    arm_dose_rows = warm_up_doses[DOSE_COLUMNS].to_dict("records")

    trace_rows = []

    for step_index in range(number_of_steps):
        time = step_times[step_index]

        # 1. The arm's glucose at this step: the distance from the record one step ago,
        # shrunk by glucose effectiveness, plus this step's change in the insulin effect.
        if step_index > 0:
            change_in_insulin_effect = insulin_effect[step_index] - insulin_effect[step_index - 1]
            glucose_offset[step_index] = body.next_glucose_offset(glucose_offset[step_index - 1], change_in_insulin_effect)
        if not np.isnan(recorded_glucose[step_index]):
            arm_glucose[step_index] = body.clip_to_sensor_range(recorded_glucose[step_index] + glucose_offset[step_index])

        # During the warm-up the arm repeats the record: no decision, no difference.
        if step_index < first_window_step:
            continue

        scheduled_rate = timeline_value_at(person.settings.basal_rate, time, "units_per_hour")

        # The person acts first: a bolus the person gave at this step is in the history
        # the controller reads, as it was for the controller that ran on the day.
        manual_units = float(manual_bolus_units[step_index])
        if manual_units > 0:
            arm_dose_rows.append(make_dose_row(DELIVERY_TYPE_BOLUS, time, time, manual_units, False))

        # 2. and 3. Ask the controller and pass its decision through the pump. With no
        # glucose at this step (a CGM gap) there is no decision, and the pump carries on.
        automatic_bolus_units = 0.0
        if not np.isnan(arm_glucose[step_index]):
            state = build_decision_state(person, time, step_times, arm_glucose, step_index, arm_dose_rows)
            decision = controller(state)
            pump_state, automatic_bolus_units = pump.apply_decision(pump_state, decision, time, person.settings)

        # 4. Deliver: the basal for this step, the automatic bolus, the person's own bolus.
        basal_units, basal_rate = pump.basal_delivery_for_step(pump_state, time, scheduled_rate)
        arm_units = basal_units + automatic_bolus_units + manual_units

        arm_dose_rows.append(make_dose_row(DELIVERY_TYPE_BASAL, time, time + STEP, basal_units, True))
        if automatic_bolus_units > 0:
            arm_dose_rows.append(make_dose_row(DELIVERY_TYPE_BOLUS, time, time, automatic_bolus_units, True))

        # 5. Tell the body how this step's delivery differed from the record.
        difference_units = arm_units - float(recorded_units[step_index])
        body.add_insulin_difference(insulin_effect, step_index, difference_units, float(sensitivity[step_index]), absorbed_fraction)

        trace_rows.append({
            "time": time,
            "recorded_glucose_mgdl": recorded_glucose[step_index],
            "glucose_mgdl": arm_glucose[step_index],
            "recorded_insulin_units": float(recorded_units[step_index]),
            "basal_units": basal_units,
            "automatic_bolus_units": automatic_bolus_units,
            "manual_bolus_units": manual_units,
            "temp_basal_units_per_hour": basal_rate,
            "scheduled_basal_units_per_hour": scheduled_rate,
            "carbs_entered_grams": float(carbs_entered_grams[step_index]),
        })

    return pd.DataFrame(trace_rows, columns=TRACE_COLUMNS)


def build_decision_state(person, time, step_times, arm_glucose, step_index, arm_dose_rows) -> DecisionState:
    """Collect what the controller may see at `time`: the arm's own recent history."""
    history_start = time - HISTORY_GIVEN_TO_CONTROLLER

    # The arm's glucose at the steps up to and including this one, gaps left out.
    first_history_step = int(np.searchsorted(step_times, history_start))
    history_times = step_times[first_history_step:step_index + 1]
    history_values = arm_glucose[first_history_step:step_index + 1]
    has_value = ~np.isnan(history_values)
    glucose = pd.DataFrame({"time": history_times[has_value], "glucose_mgdl": history_values[has_value]}, columns=GLUCOSE_COLUMNS)

    # The arm's deliveries that started in the history period, up to now. The rows are
    # in time order, so the search walks back from the newest and stops early.
    recent_dose_rows = []
    for dose_row in reversed(arm_dose_rows):
        if dose_row["start_time"] < history_start:
            break
        if dose_row["start_time"] <= time:
            recent_dose_rows.append(dose_row)
    recent_dose_rows.reverse()
    doses = pd.DataFrame(recent_dose_rows, columns=DOSE_COLUMNS)

    # The carb entries the person had logged by now.
    carb_entries = person.carb_entries
    is_visible = (carb_entries["entered_time"] <= time) & (carb_entries["eaten_time"] >= history_start)
    visible_carb_entries = carb_entries[is_visible].reset_index(drop=True)

    return DecisionState(time=time, glucose=glucose, doses=doses, carb_entries=visible_carb_entries, settings=person.settings)


def make_dose_row(delivery_type, start_time, end_time, units, is_automatic) -> dict:
    """One row of the dose table (records.DOSE_COLUMNS)."""
    return {
        "delivery_type": delivery_type,
        "start_time": start_time,
        "end_time": end_time,
        "units": units,
        "is_automatic": is_automatic,
    }


def carbohydrate_entered_per_step(carb_entries: pd.DataFrame, step_times: pd.DatetimeIndex) -> np.ndarray:
    """Grams of carbohydrate logged in each step, by the time the entry was logged."""
    grams_per_step = np.zeros(len(step_times))
    for _, carb_entry in carb_entries.iterrows():
        step_index = int(np.searchsorted(step_times, carb_entry["entered_time"], side="right")) - 1
        if 0 <= step_index < len(step_times):
            grams_per_step[step_index] += float(carb_entry["grams"])
    return grams_per_step

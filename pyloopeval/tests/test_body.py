"""Tests of body: the grid, the record on the grid, and the glucose effect of insulin.

Run:  python tests/test_body.py
"""

import os
import sys

import numpy as np
import pandas as pd

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), ".."))

from pyloopeval import body
from pyloopeval.insulin_action import absorbed_fraction_by_step
from pyloopeval.records import DOSE_COLUMNS, STEP, TherapySettings

START = pd.Timestamp("2025-03-01 00:00", tz="UTC")


def minutes_after_start(minutes):
    return START + pd.Timedelta(minutes=minutes)


def make_doses(rows):
    """Build a dose table from (delivery_type, start minute, end minute, units) rows."""
    table_rows = []
    for delivery_type, start_minute, end_minute, units in rows:
        table_rows.append({
            "delivery_type": delivery_type,
            "start_time": minutes_after_start(start_minute),
            "end_time": minutes_after_start(end_minute),
            "units": units,
            "is_automatic": False,
        })
    return pd.DataFrame(table_rows, columns=DOSE_COLUMNS)


def make_glucose(rows):
    """Build a glucose table from (minute, glucose) rows."""
    return pd.DataFrame({
        "time": [minutes_after_start(minute) for minute, _ in rows],
        "glucose_mgdl": [float(value) for _, value in rows],
    })


# ---------------------------------------------------------------------------
# The grid
# ---------------------------------------------------------------------------

def test_make_step_times():
    step_times = body.make_step_times(START, minutes_after_start(60))
    assert len(step_times) == 13                      # 0, 5, ..., 60 minutes
    assert step_times[0] == START
    assert step_times[-1] == minutes_after_start(60)
    assert step_times[1] - step_times[0] == STEP
    assert str(step_times.tz) == "UTC"

    # A window end off the grid: the last step is the last one before it.
    step_times = body.make_step_times(START, minutes_after_start(58))
    assert step_times[-1] == minutes_after_start(55)

    # Building the grid again from its own first and last times gives the same grid.
    rebuilt = body.make_step_times(step_times[0], step_times[-1])
    assert rebuilt.equals(step_times)


# ---------------------------------------------------------------------------
# The record on the grid
# ---------------------------------------------------------------------------

def test_recorded_glucose_takes_the_nearest_sample_within_half_a_step():
    step_times = body.make_step_times(START, minutes_after_start(30))
    glucose = make_glucose([
        (-1, 100),     # 1 minute before step 0
        (6, 110),      # 1 minute after step 1
        (9, 118),      # 1 minute before step 2, and nearer to it than the sample at 12
        (12, 125),     # 2 minutes after step 2
        # nothing near step 3 (15 minutes) or step 4 (20 minutes): a CGM gap
        (27.5, 150),   # exactly half a step from step 5 and from step 6
    ])
    on_steps = body.recorded_glucose_on_steps(glucose, step_times)
    assert len(on_steps) == 7
    assert on_steps[0] == 100
    assert on_steps[1] == 110
    assert on_steps[2] == 118
    assert np.isnan(on_steps[3])
    assert np.isnan(on_steps[4])
    assert on_steps[5] == 150
    assert on_steps[6] == 150


def test_recorded_glucose_of_an_empty_table_is_all_gap():
    step_times = body.make_step_times(START, minutes_after_start(10))
    empty_glucose = pd.DataFrame({"time": [], "glucose_mgdl": []})
    on_steps = body.recorded_glucose_on_steps(empty_glucose, step_times)
    assert len(on_steps) == 3
    assert np.all(np.isnan(on_steps))


def test_a_bolus_goes_wholly_into_the_step_that_contains_it():
    step_times = body.make_step_times(START, minutes_after_start(25))
    doses = make_doses([
        ("bolus", 0, 0, 1.0),       # at the very start of step 0
        ("bolus", 7, 7, 2.0),       # inside step 1
        ("bolus", 9.9, 9.9, 0.5),   # still inside step 1
        ("bolus", 10, 10, 3.0),     # at the very start of step 2
    ])
    units = body.insulin_units_per_step(doses, step_times)
    assert np.allclose(units, [1.0, 2.5, 3.0, 0.0, 0.0, 0.0])


def test_a_basal_segment_across_a_step_boundary_is_split_in_proportion():
    step_times = body.make_step_times(START, minutes_after_start(25))
    # A 10-minute segment from minute 3 to minute 13 with 1 unit: 2 minutes fall in
    # step 0, 5 minutes in step 1, and 3 minutes in step 2.
    doses = make_doses([("basal", 3, 13, 1.0)])
    units = body.insulin_units_per_step(doses, step_times)
    assert np.allclose(units, [0.2, 0.5, 0.3, 0.0, 0.0, 0.0])


def test_rasterising_conserves_the_units_delivered_inside_the_grid():
    step_times = body.make_step_times(START, minutes_after_start(115))   # 24 steps, 120 minutes
    doses = make_doses([
        ("basal", 0, 30, 0.4),
        ("basal", 30, 61.5, 0.37),
        ("basal", 61.5, 118, 0.9),
        ("bolus", 12, 12, 2.35),
        ("bolus", 90.2, 90.2, 0.15),
        ("basal", 100, 100, 0.05),      # a segment with no duration counts as one delivery
    ])
    units = body.insulin_units_per_step(doses, step_times)
    assert len(units) == 24
    assert abs(units.sum() - doses["units"].sum()) < 1e-12
    assert np.all(units >= 0)


def test_deliveries_outside_the_grid_are_dropped():
    step_times = body.make_step_times(START, minutes_after_start(25))    # covers minutes 0 to 30
    doses = make_doses([
        ("bolus", -1, -1, 4.0),         # before the grid
        ("bolus", 30, 30, 4.0),         # at the end of the last step, so after the grid
        ("basal", -10, 10, 2.0),        # half before the grid
        ("basal", 25, 45, 4.0),         # three quarters after the grid
        ("basal", 200, 230, 1.0),       # wholly after the grid
    ])
    units = body.insulin_units_per_step(doses, step_times)
    assert np.allclose(units, [0.5, 0.5, 0.0, 0.0, 0.0, 1.0])


def test_an_empty_dose_table_gives_zero_units():
    step_times = body.make_step_times(START, minutes_after_start(10))
    units = body.insulin_units_per_step(make_doses([]), step_times)
    assert np.array_equal(units, [0.0, 0.0, 0.0])


def test_sensitivity_per_step_follows_the_settings_timeline():
    step_times = body.make_step_times(START, minutes_after_start(20))
    sensitivity_timeline = pd.DataFrame({
        "start_time": [minutes_after_start(-60), minutes_after_start(10)],
        "end_time": [minutes_after_start(10), minutes_after_start(600)],
        "mgdl_per_unit": [50.0, 40.0],
    })
    empty_timeline = pd.DataFrame()
    settings = TherapySettings(
        basal_rate=empty_timeline,
        insulin_sensitivity=sensitivity_timeline,
        carb_ratio=empty_timeline,
        target_range=empty_timeline,
        suspend_threshold_mgdl=70.0,
        maximum_bolus_units=5.0,
        maximum_basal_rate_units_per_hour=3.0,
        insulin_type="novolog",
    )
    sensitivity = body.sensitivity_per_step(settings, step_times)
    assert np.array_equal(sensitivity, [50.0, 50.0, 40.0, 40.0, 40.0])


# ---------------------------------------------------------------------------
# The glucose effect of a difference in insulin
# ---------------------------------------------------------------------------

def test_identity_equal_insulin_gives_a_zero_offset():
    number_of_steps = 200
    random_numbers = np.random.default_rng(seed=1)
    recorded_units = random_numbers.uniform(0.0, 0.3, size=number_of_steps)
    arm_units = recorded_units.copy()
    sensitivity = np.full(number_of_steps, 50.0)
    offset = body.insulin_effect_from_insulin_difference(
        arm_units, recorded_units, sensitivity, absorbed_fraction_by_step("novolog")
    )
    assert len(offset) == number_of_steps
    assert np.all(offset == 0.0)


def test_one_extra_unit_lowers_later_glucose_by_sensitivity_times_absorbed_fraction():
    absorbed_fraction = absorbed_fraction_by_step("novolog")     # 75 values, the last is 1
    number_of_steps = 120
    delivery_step = 10
    sensitivity = 45.0

    offset = np.zeros(number_of_steps)
    body.add_insulin_difference(offset, delivery_step, 1.0, sensitivity, absorbed_fraction)

    # Nothing changes before the delivery or in the delivery step itself.
    assert np.all(offset[: delivery_step + 1] == 0.0)

    # While the insulin acts, glucose is lower by sensitivity x fraction absorbed.
    for steps_since_delivery in range(1, len(absorbed_fraction)):
        expected = -sensitivity * absorbed_fraction[steps_since_delivery]
        assert abs(offset[delivery_step + steps_since_delivery] - expected) < 1e-12

    # At the end of action, and at every step after it, glucose is lower by the full
    # sensitivity.
    end_of_action_step = delivery_step + len(absorbed_fraction) - 1
    assert abs(offset[end_of_action_step] - (-sensitivity)) < 1e-12
    assert np.allclose(offset[end_of_action_step:], -sensitivity)

    # Glucose only goes down, never back up.
    assert np.all(np.diff(offset) <= 1e-12)


def test_less_insulin_raises_glucose_and_two_deliveries_add_up():
    absorbed_fraction = absorbed_fraction_by_step("novolog")
    offset = np.zeros(150)
    body.add_insulin_difference(offset, 0, -0.5, 60.0, absorbed_fraction)
    assert abs(offset[-1] - 30.0) < 1e-12           # half a unit less, 60 mg/dL per unit

    body.add_insulin_difference(offset, 20, 0.5, 60.0, absorbed_fraction)
    assert abs(offset[-1]) < 1e-12                   # the two differences cancel in the end
    assert offset[30] > 0                            # but not while they are out of step


def test_a_delivery_near_the_end_of_the_run_stays_inside_the_array():
    absorbed_fraction = absorbed_fraction_by_step("novolog")
    offset = np.zeros(20)
    body.add_insulin_difference(offset, 15, 1.0, 50.0, absorbed_fraction)
    assert len(offset) == 20
    assert np.all(offset[:16] == 0.0)
    assert np.allclose(offset[16:], -50.0 * absorbed_fraction[1:5])

    # A delivery in the last step changes nothing, because no later step exists.
    offset = np.zeros(20)
    body.add_insulin_difference(offset, 19, 1.0, 50.0, absorbed_fraction)
    assert np.all(offset == 0.0)


def test_whole_run_offset_uses_the_sensitivity_at_the_delivery_step():
    absorbed_fraction = absorbed_fraction_by_step("novolog")
    number_of_steps = 200
    recorded_units = np.full(number_of_steps, 0.05)
    arm_units = recorded_units.copy()
    arm_units[5] += 1.0            # one extra unit where the sensitivity is 40
    arm_units[60] += 2.0           # two extra units where the sensitivity is 70
    sensitivity = np.full(number_of_steps, 40.0)
    sensitivity[50:] = 70.0

    offset = body.insulin_effect_from_insulin_difference(
        arm_units, recorded_units, sensitivity, absorbed_fraction
    )
    assert abs(offset[30] - (-40.0 * absorbed_fraction[25])) < 1e-9
    assert abs(offset[-1] - (-1.0 * 40.0 - 2.0 * 70.0)) < 1e-9

    # The whole-run version equals adding the two deliveries one at a time.
    one_at_a_time = np.zeros(number_of_steps)
    body.add_insulin_difference(one_at_a_time, 5, 1.0, 40.0, absorbed_fraction)
    body.add_insulin_difference(one_at_a_time, 60, 2.0, 70.0, absorbed_fraction)
    assert np.allclose(offset, one_at_a_time, atol=1e-9)


def test_clip_to_sensor_range():
    clipped = body.clip_to_sensor_range(np.array([12.0, 40.0, 120.5, 400.0, 512.0, np.nan]))
    assert np.array_equal(clipped[:5], [40.0, 40.0, 120.5, 400.0, 400.0])
    assert np.isnan(clipped[5])
    assert body.clip_to_sensor_range(25.0) == 40.0
    assert body.clip_to_sensor_range(450.0) == 400.0
    assert np.isnan(body.clip_to_sensor_range(np.nan))


def test_glucose_effectiveness_shrinks_a_distance_from_the_record():
    # A distance of 100 mg/dL with no further insulin effect: after one step the kept
    # fraction is left, and after two hours about a third (exp(-0.008 x 120) = 0.383).
    insulin_effect = np.full(40, -100.0)
    insulin_effect[0] = 0.0
    offset = body.glucose_offset_from_insulin_effect(insulin_effect)
    assert offset[0] == 0.0
    assert offset[1] == -100.0
    assert np.isclose(offset[2], -100.0 * body.FRACTION_OF_OFFSET_KEPT_PER_STEP)
    assert np.isclose(offset[25], -100.0 * np.exp(-0.008 * 120))


def test_glucose_effectiveness_leaves_identity_alone():
    # No insulin difference means no insulin effect, and the offset stays at zero.
    offset = body.glucose_offset_from_insulin_effect(np.zeros(50))
    assert np.array_equal(offset, np.zeros(50))


def test_a_steady_insulin_effect_slope_gives_a_bounded_offset():
    # An insulin effect that falls by 1 mg/dL every step for good (a lasting insulin
    # difference) settles at a fixed distance: 1 / (1 - fraction kept per step).
    insulin_effect = -np.arange(3000, dtype=float)
    offset = body.glucose_offset_from_insulin_effect(insulin_effect)
    settled_distance = 1.0 / (1.0 - body.FRACTION_OF_OFFSET_KEPT_PER_STEP)
    assert np.isclose(offset[-1], -settled_distance)
    assert np.isclose(offset[-1], offset[-500])


if __name__ == "__main__":
    for test_function in [
        test_make_step_times,
        test_recorded_glucose_takes_the_nearest_sample_within_half_a_step,
        test_recorded_glucose_of_an_empty_table_is_all_gap,
        test_a_bolus_goes_wholly_into_the_step_that_contains_it,
        test_a_basal_segment_across_a_step_boundary_is_split_in_proportion,
        test_rasterising_conserves_the_units_delivered_inside_the_grid,
        test_deliveries_outside_the_grid_are_dropped,
        test_an_empty_dose_table_gives_zero_units,
        test_sensitivity_per_step_follows_the_settings_timeline,
        test_identity_equal_insulin_gives_a_zero_offset,
        test_one_extra_unit_lowers_later_glucose_by_sensitivity_times_absorbed_fraction,
        test_less_insulin_raises_glucose_and_two_deliveries_add_up,
        test_a_delivery_near_the_end_of_the_run_stays_inside_the_array,
        test_whole_run_offset_uses_the_sensitivity_at_the_delivery_step,
        test_clip_to_sensor_range,
        test_glucose_effectiveness_shrinks_a_distance_from_the_record,
        test_glucose_effectiveness_leaves_identity_alone,
        test_a_steady_insulin_effect_slope_gives_a_bounded_offset,
    ]:
        test_function()
        print(f"passed: {test_function.__name__}")

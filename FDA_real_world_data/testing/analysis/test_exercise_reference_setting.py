"""Offline test of the reference setting and the bands of the exercise presets plan's §7.9
(analysis/utils/exercise.py; no Spark).

The reference setting: insulin needs from 15% to 35%, an own target whose lower bound is from 120
to 140 mg/dL and whose upper bound is from 130 to 150 mg/dL, every bound inclusive; a preset with
no own target is never at it; the narrower sensitivity analysis halves the margins (needs 20 to
30%, lower bound 125 to 135, upper bound 135 to 145). Each edge is tested on both sides. The
insulin needs bands (at or below 35%, above that to 55%, to 75%, below 100%, exactly 100%, above
100%) and the target midpoint bands (below 110, 110 to below 130, 130 to below 150, 150 or above,
no own target) are tested at each edge.

Run locally:
  python testing/analysis/test_exercise_reference_setting.py
"""

import os
import sys

import pandas as pd

_HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.join(_HERE, "..", "..", "analysis"))
sys.path.insert(0, os.path.join(_HERE, ".."))

from offline_test_helpers import run_tests  # noqa: E402
from utils import data_loading as dl  # noqa: E402
from utils import exercise as ex  # noqa: E402

AT_REFERENCE = ex.SETTING_AT_REFERENCE
NEEDS_ONLY = ex.SETTING_NEEDS_ONLY
TARGET_ONLY = ex.SETTING_TARGET_ONLY
OTHER = ex.SETTING_OTHER

# A target inside both margins, and insulin needs inside the margin, to vary one value at a time.
INSIDE_NEEDS = 25
INSIDE_LOW = 130.0
INSIDE_HIGH = 140.0


def _classify(cases, narrow=False):
    """cases: (needs, has_target, low, high); the setting group of each."""
    needs, has_target, low, high = zip(*cases)
    return ex.reference_setting_group(list(needs), list(has_target), list(low), list(high), narrow=narrow).tolist()


def test_the_constants_are_the_plans():
    assert (ex.REFERENCE_BOUNDS.needs_low, ex.REFERENCE_BOUNDS.needs_high) == (15, 35)
    assert (ex.REFERENCE_BOUNDS.target_low_minimum, ex.REFERENCE_BOUNDS.target_low_maximum) == (120, 140)
    assert (ex.REFERENCE_BOUNDS.target_high_minimum, ex.REFERENCE_BOUNDS.target_high_maximum) == (130, 150)
    assert (ex.NARROW_REFERENCE_BOUNDS.needs_low, ex.NARROW_REFERENCE_BOUNDS.needs_high) == (20, 30)
    assert (ex.NARROW_REFERENCE_BOUNDS.target_low_minimum, ex.NARROW_REFERENCE_BOUNDS.target_low_maximum) == (125, 135)
    assert (ex.NARROW_REFERENCE_BOUNDS.target_high_minimum, ex.NARROW_REFERENCE_BOUNDS.target_high_maximum) == (135, 145)


def test_insulin_needs_edges():
    """Needs 15 and 35 are within the margin, 14 and 36 are not (the target within)."""
    got = _classify([(15, True, INSIDE_LOW, INSIDE_HIGH), (35, True, INSIDE_LOW, INSIDE_HIGH),
                     (14, True, INSIDE_LOW, INSIDE_HIGH), (36, True, INSIDE_LOW, INSIDE_HIGH)])
    assert got == [AT_REFERENCE, AT_REFERENCE, TARGET_ONLY, TARGET_ONLY]


def test_target_lower_bound_edges():
    """A lower bound of 120 and 140 is within the margin, 119.9 and 140.1 are not (the upper bound
    at 145, within its own margin)."""
    got = _classify([(INSIDE_NEEDS, True, 120.0, 145.0), (INSIDE_NEEDS, True, 140.0, 145.0),
                     (INSIDE_NEEDS, True, 119.9, 145.0), (INSIDE_NEEDS, True, 140.1, 145.0)])
    assert got == [AT_REFERENCE, AT_REFERENCE, NEEDS_ONLY, NEEDS_ONLY]


def test_target_upper_bound_edges():
    """An upper bound of 130 and 150 is within the margin, 129.9 and 150.1 are not (the lower
    bound at 125, within its own margin)."""
    got = _classify([(INSIDE_NEEDS, True, 125.0, 130.0), (INSIDE_NEEDS, True, 125.0, 150.0),
                     (INSIDE_NEEDS, True, 125.0, 129.9), (INSIDE_NEEDS, True, 125.0, 150.1)])
    assert got == [AT_REFERENCE, AT_REFERENCE, NEEDS_ONLY, NEEDS_ONLY]


def test_no_own_target_is_never_at_the_reference_setting():
    """A preset with no own target, its needs within the margin, is insulin needs only; with needs
    outside, other settings. A flag of an own target with a bound missing counts as none."""
    got = _classify([(INSIDE_NEEDS, False, None, None), (50, False, None, None), (INSIDE_NEEDS, True, None, 140.0)])
    assert got == [NEEDS_ONLY, OTHER, NEEDS_ONLY]


def test_the_four_groups_and_no_preset():
    got = _classify([(INSIDE_NEEDS, True, INSIDE_LOW, INSIDE_HIGH), (INSIDE_NEEDS, True, 100.0, 110.0),
                     (60, True, INSIDE_LOW, INSIDE_HIGH), (60, True, 100.0, 110.0), (None, False, None, None)])
    assert got == [AT_REFERENCE, NEEDS_ONLY, TARGET_ONLY, OTHER, None]


def test_narrow_margins_edges():
    """Halved margins: needs 20 and 30 in, 19 and 31 out; a lower bound of 125 and 135 in, 124.9 and
    135.1 out; an upper bound of 135 and 145 in, 134.9 and 145.1 out. A preset at the wide reference
    setting and outside the narrow one (needs 15) is not at the narrow one."""
    needs = _classify([(20, True, INSIDE_LOW, INSIDE_HIGH), (30, True, INSIDE_LOW, INSIDE_HIGH),
                       (19, True, INSIDE_LOW, INSIDE_HIGH), (31, True, INSIDE_LOW, INSIDE_HIGH)], narrow=True)
    assert needs == [AT_REFERENCE, AT_REFERENCE, TARGET_ONLY, TARGET_ONLY]
    lower = _classify([(INSIDE_NEEDS, True, 125.0, 140.0), (INSIDE_NEEDS, True, 135.0, 140.0),
                       (INSIDE_NEEDS, True, 124.9, 140.0), (INSIDE_NEEDS, True, 135.1, 140.0)], narrow=True)
    assert lower == [AT_REFERENCE, AT_REFERENCE, NEEDS_ONLY, NEEDS_ONLY]
    upper = _classify([(INSIDE_NEEDS, True, 130.0, 135.0), (INSIDE_NEEDS, True, 130.0, 145.0),
                       (INSIDE_NEEDS, True, 130.0, 134.9), (INSIDE_NEEDS, True, 130.0, 145.1)], narrow=True)
    assert upper == [AT_REFERENCE, AT_REFERENCE, NEEDS_ONLY, NEEDS_ONLY]
    assert _classify([(15, True, INSIDE_LOW, INSIDE_HIGH)]) == [AT_REFERENCE]
    assert _classify([(15, True, INSIDE_LOW, INSIDE_HIGH)], narrow=True) == [TARGET_ONLY]


def test_bounds_given_in_mmol_per_litre_are_read_at_the_edge():
    """A bound staged from mmol/L is rounded to one decimal (§7.4): 6.66 mmol/L is 120.0 mg/dL and
    within; a value carried with a rounding error below the edge is read at the edge."""
    staged_low = round(6.66 * 18.01559, 1)
    assert staged_low == 120.0
    assert _classify([(INSIDE_NEEDS, True, staged_low, INSIDE_HIGH)]) == [AT_REFERENCE]
    assert _classify([(INSIDE_NEEDS, True, 120.0 - 1e-9, INSIDE_HIGH)]) == [AT_REFERENCE]


def test_insulin_needs_bands():
    """At 35 the first band; 36 and 55 the second; 56 and 75 the third; 76 and 99 the fourth; 100
    exactly; 101 above. No needs, no band."""
    got = ex.insulin_needs_band([10, 35, 36, 55, 56, 75, 76, 99, 100, 101, None]).tolist()
    assert got == [ex.NEEDS_BAND_FIRST, ex.NEEDS_BAND_FIRST, ex.NEEDS_BAND_SECOND, ex.NEEDS_BAND_SECOND,
                   ex.NEEDS_BAND_THIRD, ex.NEEDS_BAND_THIRD, ex.NEEDS_BAND_FOURTH, ex.NEEDS_BAND_FOURTH,
                   ex.NEEDS_BAND_UNCHANGED, ex.NEEDS_BAND_ABOVE, None]
    assert ex.NEEDS_BANDS == (ex.NEEDS_BAND_FIRST, ex.NEEDS_BAND_SECOND, ex.NEEDS_BAND_THIRD, ex.NEEDS_BAND_FOURTH,
                              ex.NEEDS_BAND_UNCHANGED, ex.NEEDS_BAND_ABOVE)


def test_target_midpoint_bands():
    """Midpoints 109.9, 110, 129.95, 130, 149.95, and 150 at each edge, and no own target. A
    midpoint that a sum of two one-decimal bounds puts a rounding error off the edge is read at it."""
    cases = [(109.9, 109.9), (110.0, 110.0), (129.9, 130.0), (125.1, 134.9), (130.0, 130.0), (149.9, 150.0),
             (150.0, 150.0), (None, None)]
    low, high = zip(*cases)
    has_target = [True] * 7 + [False]
    got = ex.target_midpoint_band(has_target, list(low), list(high)).tolist()
    assert got == [ex.TARGET_BAND_FIRST, ex.TARGET_BAND_SECOND, ex.TARGET_BAND_SECOND, ex.TARGET_BAND_THIRD,
                   ex.TARGET_BAND_THIRD, ex.TARGET_BAND_THIRD, ex.TARGET_BAND_FOURTH, ex.TARGET_BAND_NONE]


def test_with_setting_groups():
    """The sessions with a preset at the start take the preset's group and bands; the sessions
    with no override take the no-override label in all three; any other session none."""
    frame = pd.DataFrame({
        "exposure_group": [dl.EXERCISE_GROUP_AT_START, dl.EXERCISE_GROUP_NONE, dl.EXERCISE_GROUP_STARTED_DURING],
        "at_start_insulin_needs_percent": [25, None, None], "at_start_has_own_target": [True, None, None],
        "at_start_target_low_mgdl": [130.0, None, None], "at_start_target_high_mgdl": [140.0, None, None],
        "has_premeal_in_session": [False, False, False],
    })
    out = ex.with_setting_groups(frame)
    assert out[ex.SETTING_GROUP_COLUMN].tolist()[:2] == [AT_REFERENCE, dl.EXERCISE_GROUP_NONE]
    assert out[ex.NEEDS_BAND_COLUMN].tolist()[:2] == [ex.NEEDS_BAND_FIRST, dl.EXERCISE_GROUP_NONE]
    assert out[ex.TARGET_BAND_COLUMN].tolist()[:2] == [ex.TARGET_BAND_THIRD, dl.EXERCISE_GROUP_NONE]
    columns = [ex.SETTING_GROUP_COLUMN, ex.NEEDS_BAND_COLUMN, ex.TARGET_BAND_COLUMN]
    assert out.loc[2, columns].isna().all()                        # a preset started during: none
    narrow = ex.with_setting_groups(frame.assign(at_start_insulin_needs_percent=[18, None, None]), narrow=True)
    assert narrow[ex.SETTING_GROUP_COLUMN].tolist()[:2] == [TARGET_ONLY, dl.EXERCISE_GROUP_NONE]


def test_a_premeal_override_in_the_session_leaves_the_setting_groups():
    """A session at the reference setting with a pre-meal override in effect in its session window
    is in no setting group and no band: Loop uses the pre-meal range as the target while it runs."""
    frame = pd.DataFrame({
        "exposure_group": [dl.EXERCISE_GROUP_AT_START, dl.EXERCISE_GROUP_AT_START],
        "at_start_insulin_needs_percent": [25, 25], "at_start_has_own_target": [True, True],
        "at_start_target_low_mgdl": [130.0, 130.0], "at_start_target_high_mgdl": [140.0, 140.0],
        "has_premeal_in_session": [False, True],
    })
    for narrow in (False, True):
        out = ex.with_setting_groups(frame, narrow=narrow)
        assert out.loc[0, ex.SETTING_GROUP_COLUMN] == AT_REFERENCE
        for column in (ex.SETTING_GROUP_COLUMN, ex.NEEDS_BAND_COLUMN, ex.TARGET_BAND_COLUMN):
            assert out.loc[1, column] == ex.SETTING_PREMEAL_IN_SESSION, (narrow, column, out.loc[1, column])
    assert ex.SETTING_PREMEAL_IN_SESSION not in ex.SETTING_GROUPS     # never compared


if __name__ == "__main__":
    run_tests([
        test_the_constants_are_the_plans,
        test_insulin_needs_edges,
        test_target_lower_bound_edges,
        test_target_upper_bound_edges,
        test_no_own_target_is_never_at_the_reference_setting,
        test_the_four_groups_and_no_preset,
        test_narrow_margins_edges,
        test_bounds_given_in_mmol_per_litre_are_read_at_the_edge,
        test_insulin_needs_bands,
        test_target_midpoint_bands,
        test_with_setting_groups,
        test_a_premeal_override_in_the_session_leaves_the_setting_groups,
    ], "test_exercise_reference_setting")

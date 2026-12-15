"""Offline test of the reference setting and the bands of the exercise presets plan's §7.9
(analysis/utils/exercise.py; no Spark).

The reference setting (MC, 2026-12-10): insulin needs from 30% to 50%, both bounds inclusive,
whatever the preset's target; a preset with any other insulin needs is at other settings. Each
edge is tested on both sides, and a preset is shown to keep its group when its target changes or
is absent. The insulin needs bands (below 30%, 30% to 50%, above that to 75%, below 100%, exactly
100%, above 100%) and the target midpoint bands (below 110, 110 to below 130, 130 to below 150,
150 or above, no own target) are tested at each edge; the second insulin needs band and the
reference setting hold the same presets.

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
OTHER = ex.SETTING_OTHER


def test_the_constants_are_the_plans():
    assert tuple(ex.REFERENCE_BOUNDS) == (30, 50)
    assert ex.SETTING_GROUPS == (AT_REFERENCE, OTHER)


def test_insulin_needs_edges():
    """Needs 30 and 50 are at the reference setting, 29 and 51 are not; 40 is, 100 is not."""
    got = ex.reference_setting_group([30, 50, 29, 51, 40, 100]).tolist()
    assert got == [AT_REFERENCE, AT_REFERENCE, OTHER, OTHER, AT_REFERENCE, OTHER]


def test_no_preset_has_no_group():
    """A row with no insulin needs (a session with no preset at its start) has no group."""
    got = ex.reference_setting_group([40, None, float("nan")]).tolist()
    assert got[0] == AT_REFERENCE and got[1] is None and got[2] is None


def test_the_target_takes_no_part():
    """The same insulin needs with a target at 130 to 140 mg/dL, far from it, or with no own
    target take the same group (with_setting_groups reads the needs alone)."""
    frame = pd.DataFrame({
        "exposure_group": [dl.EXERCISE_GROUP_AT_START] * 6,
        "at_start_insulin_needs_percent": [40, 40, 40, 60, 60, 60],
        "at_start_has_own_target": [True, True, False, True, True, False],
        "at_start_target_low_mgdl": [130.0, 90.0, None, 130.0, 90.0, None],
        "at_start_target_high_mgdl": [140.0, 100.0, None, 140.0, 100.0, None],
        "has_premeal_in_session": [False] * 6,
    })
    out = ex.with_setting_groups(frame)
    assert out[ex.SETTING_GROUP_COLUMN].tolist() == [AT_REFERENCE] * 3 + [OTHER] * 3


def test_the_second_needs_band_is_the_reference_setting():
    """Every whole percent from 0 to 200: in the second insulin needs band exactly when at the
    reference setting."""
    needs = list(range(0, 201))
    at_reference = ex.reference_setting_group(needs) == AT_REFERENCE
    in_second_band = ex.insulin_needs_band(needs) == ex.NEEDS_BAND_SECOND
    assert at_reference.tolist() == in_second_band.tolist()
    assert int(at_reference.sum()) == 21                          # 30, 31, ..., 50


def test_insulin_needs_bands():
    """29 the first band; 30 and 50 the second; 51 and 75 the third; 76 and 99 the fourth; 100
    exactly; 101 above. No needs, no band. The labels are the plan's."""
    got = ex.insulin_needs_band([10, 29, 30, 50, 51, 75, 76, 99, 100, 101, None]).tolist()
    assert got == [ex.NEEDS_BAND_FIRST, ex.NEEDS_BAND_FIRST, ex.NEEDS_BAND_SECOND, ex.NEEDS_BAND_SECOND,
                   ex.NEEDS_BAND_THIRD, ex.NEEDS_BAND_THIRD, ex.NEEDS_BAND_FOURTH, ex.NEEDS_BAND_FOURTH,
                   ex.NEEDS_BAND_UNCHANGED, ex.NEEDS_BAND_ABOVE, None]
    assert ex.NEEDS_BANDS == (ex.NEEDS_BAND_FIRST, ex.NEEDS_BAND_SECOND, ex.NEEDS_BAND_THIRD, ex.NEEDS_BAND_FOURTH,
                              ex.NEEDS_BAND_UNCHANGED, ex.NEEDS_BAND_ABOVE)
    assert ex.NEEDS_BANDS == ("below 30%", "30% to 50%", "above 50% to 75%", "above 75% to below 100%", "100%",
                              "above 100%")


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
        "at_start_insulin_needs_percent": [40, None, None], "at_start_has_own_target": [True, None, None],
        "at_start_target_low_mgdl": [130.0, None, None], "at_start_target_high_mgdl": [140.0, None, None],
        "has_premeal_in_session": [False, False, False],
    })
    out = ex.with_setting_groups(frame)
    assert out[ex.SETTING_GROUP_COLUMN].tolist()[:2] == [AT_REFERENCE, dl.EXERCISE_GROUP_NONE]
    assert out[ex.NEEDS_BAND_COLUMN].tolist()[:2] == [ex.NEEDS_BAND_SECOND, dl.EXERCISE_GROUP_NONE]
    assert out[ex.TARGET_BAND_COLUMN].tolist()[:2] == [ex.TARGET_BAND_THIRD, dl.EXERCISE_GROUP_NONE]
    columns = [ex.SETTING_GROUP_COLUMN, ex.NEEDS_BAND_COLUMN, ex.TARGET_BAND_COLUMN]
    assert out.loc[2, columns].isna().all()                        # a preset started during: none
    below = ex.with_setting_groups(frame.assign(at_start_insulin_needs_percent=[25, None, None]))
    assert below[ex.SETTING_GROUP_COLUMN].tolist()[:2] == [OTHER, dl.EXERCISE_GROUP_NONE]
    assert below[ex.NEEDS_BAND_COLUMN].tolist()[0] == ex.NEEDS_BAND_FIRST


def test_a_premeal_override_in_the_session_leaves_the_setting_groups():
    """A session at the reference setting with a pre-meal override in effect in its session window
    is in no setting group and no band: Loop uses the pre-meal range as the target while it runs."""
    frame = pd.DataFrame({
        "exposure_group": [dl.EXERCISE_GROUP_AT_START, dl.EXERCISE_GROUP_AT_START],
        "at_start_insulin_needs_percent": [40, 40], "at_start_has_own_target": [True, True],
        "at_start_target_low_mgdl": [130.0, 130.0], "at_start_target_high_mgdl": [140.0, 140.0],
        "has_premeal_in_session": [False, True],
    })
    out = ex.with_setting_groups(frame)
    assert out.loc[0, ex.SETTING_GROUP_COLUMN] == AT_REFERENCE
    for column in (ex.SETTING_GROUP_COLUMN, ex.NEEDS_BAND_COLUMN, ex.TARGET_BAND_COLUMN):
        assert out.loc[1, column] == ex.SETTING_PREMEAL_IN_SESSION, (column, out.loc[1, column])
    assert ex.SETTING_PREMEAL_IN_SESSION not in ex.SETTING_GROUPS     # never compared


if __name__ == "__main__":
    run_tests([
        test_the_constants_are_the_plans,
        test_insulin_needs_edges,
        test_no_preset_has_no_group,
        test_the_target_takes_no_part,
        test_the_second_needs_band_is_the_reference_setting,
        test_insulin_needs_bands,
        test_target_midpoint_bands,
        test_with_setting_groups,
        test_a_premeal_override_in_the_session_leaves_the_setting_groups,
    ], "test_exercise_reference_setting")

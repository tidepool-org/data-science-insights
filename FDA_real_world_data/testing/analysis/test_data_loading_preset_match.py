"""
Local test of the stricter preset match of analysis/utils/data_loading.py (Test Methods
Section 11.9; NMA decision D55). Pure pandas, no Spark.

Checked on a small designed frame:
  - a preset is its name and its parameters: two activations of one name with different
    parameters are two presets, and a parameter the preset does not set is a value of its own
  - a preset is matched across two periods when each holds at least
    MATCHED_PRESET_MINIMUM_ACTIVATIONS of the user's activations of it with a covered outcome
    window; an activation that is not covered, or not in the cohort's window, is not counted
  - the match with the second period and the match with the third are separate
  - aggregate_override_endpoints(match=name and parameters) keeps the matched presets only,
    and refuses the name grain
"""

import os
import sys

import pandas as pd

_here = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.normpath(os.path.join(_here, "..", "..", "analysis")))
sys.path.insert(0, os.path.normpath(os.path.join(_here, "..")))
from offline_test_helpers import run_tests  # noqa: E402
from utils import data_loading  # noqa: E402

SEG1, SEG2, SEG3 = "tb_to_ab_seg1", "tb_to_ab_seg2", "tb_to_ab_seg3"
# A parameter the preset does not set, as the staging writes it (export_cbg_from_overrides.py).
UNSET = -1.0
SEG2_FLAG = data_loading.NAME_AND_PARAMETER_MATCH_COLUMNS[SEG2]
SEG3_FLAG = data_loading.NAME_AND_PARAMETER_MATCH_COLUMNS[SEG3]

# (user, preset name, basal rate scale factor, target lower bound, period, covered, in the cohort's window)
DESIGN = [
    # "both": two covered activations in each of the first two periods, one in the third
    ("both", "Run", 0.5, UNSET, SEG1, True, True), ("both", "Run", 0.5, UNSET, SEG1, True, True),
    ("both", "Run", 0.5, UNSET, SEG2, True, True), ("both", "Run", 0.5, UNSET, SEG2, True, True),
    ("both", "Run", 0.5, UNSET, SEG3, True, True),
    # "changed": the name is in both periods, the parameters differ between them
    ("changed", "Run", 0.5, UNSET, SEG1, True, True), ("changed", "Run", 0.5, UNSET, SEG1, True, True),
    ("changed", "Run", 0.7, UNSET, SEG2, True, True), ("changed", "Run", 0.7, UNSET, SEG2, True, True),
    # "uncovered": the second activation of the second period has no covered outcome window
    ("uncovered", "Run", 0.5, 140.0, SEG1, True, True), ("uncovered", "Run", 0.5, 140.0, SEG1, True, True),
    ("uncovered", "Run", 0.5, 140.0, SEG2, True, True), ("uncovered", "Run", 0.5, 140.0, SEG2, False, True),
    # "third": matched with the third period and not with the second
    ("third", "Run", 0.5, UNSET, SEG1, True, True), ("third", "Run", 0.5, UNSET, SEG1, True, True),
    ("third", "Run", 0.5, UNSET, SEG3, True, True), ("third", "Run", 0.5, UNSET, SEG3, True, True),
    # "other_window": enough activations, of a window the cohort does not analyze
    ("other_window", "Run", 0.5, UNSET, SEG1, True, False), ("other_window", "Run", 0.5, UNSET, SEG1, True, False),
    ("other_window", "Run", 0.5, UNSET, SEG2, True, False), ("other_window", "Run", 0.5, UNSET, SEG2, True, False),
]


def frames():
    """The activation cohort table and the per-activation endpoints of the design."""
    activations, endpoints = [], []
    for index, (user, name, brsf, btl, segment, covered, in_window) in enumerate(DESIGN):
        key = {"_userId": user, "override_time": pd.Timestamp("2024-01-01") + pd.Timedelta(hours=index)}
        activations.append({**key, "segment": segment, "window_in_transition_cohort": in_window,
                            "passes_outcome_window_coverage": covered})
        endpoints.append({**key, "overridePreset": name, "brsf": brsf, "btl": btl, "bth": UNSET, "crsf": UNSET,
                          "issf": UNSET, "segment": segment, "tir": 70.0 + index, "tbr": 1.0, "tbr_very_low": 0.0,
                          "tar": 20.0, "tar_very_high": 5.0, "mean_glucose": 150.0, "cv": 30.0, "hypo_events": 0,
                          "window_hours": 3.0, "is_valid_name_only_seg2": True, "is_valid_name_only_seg3": True})
    return pd.DataFrame(activations), pd.DataFrame(endpoints)


def matched_users(flagged, column):
    return sorted(flagged.loc[flagged[column], "_userId"].unique())


def test_a_preset_is_matched_on_its_name_and_parameters_over_covered_activations():
    activations, endpoints = frames()
    flagged = data_loading.name_and_parameter_match(activations, endpoints)
    assert matched_users(flagged, SEG2_FLAG) == ["both"], matched_users(flagged, SEG2_FLAG)
    assert matched_users(flagged, SEG3_FLAG) == ["third"], matched_users(flagged, SEG3_FLAG)
    assert "other_window" not in set(flagged["_userId"]), "an activation outside the cohort's window has no row"
    assert not flagged.duplicated(data_loading.ACTIVATION_KEY).any(), "one row per activation"
    # every activation of a matched preset carries the flag, the one in the third period included
    assert int(flagged.loc[flagged["_userId"] == "both", SEG2_FLAG].sum()) == 5


def test_the_aggregation_keeps_the_presets_matched_on_name_and_parameters():
    activations, endpoints = frames()
    flagged = data_loading.name_and_parameter_match(activations, endpoints)
    rows = endpoints.merge(flagged, on=data_loading.ACTIVATION_KEY, how="inner")
    by_name = data_loading.aggregate_override_endpoints(rows, SEG2, "config")
    strict = data_loading.aggregate_override_endpoints(rows, SEG2, "config", match=data_loading.MATCH_BY_NAME_AND_PARAMETERS)
    assert sorted(strict["_userId"]) == ["both"], sorted(strict["_userId"])
    assert set(strict["_userId"]) < set(by_name["_userId"]), "the stricter match is a subset of the match by name"
    third = data_loading.aggregate_override_endpoints(rows, SEG3, "config", match=data_loading.MATCH_BY_NAME_AND_PARAMETERS)
    assert sorted(third["_userId"]) == ["third"], sorted(third["_userId"])
    for bad in ({"grain": "name", "match": data_loading.MATCH_BY_NAME_AND_PARAMETERS}, {"grain": "config", "match": "exact"}):
        try:
            data_loading.aggregate_override_endpoints(rows, SEG2, **bad)
        except ValueError:
            pass
        else:
            raise AssertionError(f"{bad} must be refused")


if __name__ == "__main__":
    run_tests([
        test_a_preset_is_matched_on_its_name_and_parameters_over_covered_activations,
        test_the_aggregation_keeps_the_presets_matched_on_name_and_parameters,
    ], "test_data_loading_preset_match")

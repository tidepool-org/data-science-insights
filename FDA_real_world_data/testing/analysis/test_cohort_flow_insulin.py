"""Offline test of the insulin class analysis's flows (no Spark).

analysis/utils/cohort_flow.py counts the flow of the dosing days by insulin
type for each dosing strategy, the flow of the transition windows by insulin
type, and the windows of the transition population by their insulin type.
The frames are the hand-built cohort tables of test_data_loading_insulin.py;
every count is computed by hand from the comments there. Every user id and
value is invented.

Run locally:
  python testing/analysis/test_cohort_flow_insulin.py
"""

import os
import sys

_HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.join(_HERE, "..", "..", "analysis"))
sys.path.insert(0, os.path.join(_HERE, ".."))
sys.path.insert(0, _HERE)

from offline_test_helpers import raises, run_tests  # noqa: E402
from test_data_loading_insulin import (  # noqa: E402
    DOSING_DAY_FLAG_COLUMNS,
    TRANSITION_FLAG_COLUMNS,
    dosing_days,
    transition_windows,
)
from utils import cohort_flow as flow  # noqa: E402

AUTOBOLUS_STAGES = [
    "Autobolus days", "Loop version criterion", "Age criterion", "Pump settings criterion",
    "Day coverage", "A branded dose", "A single brand", "No inhaled dose",
]
TRANSITION_STAGES = [
    "Transition population", "A single-brand day in the temp basal period",
    "A single-brand day in both periods", "One insulin type",
]


def _cells(long, value):
    """(stage, group) -> count, from a long flow."""
    return {(row.stage, row.group): getattr(row, value) for row in long.itertuples()}


def _assert_autobolus_counts(frame):
    long = flow.count_flow(frame, flow.dosing_day_insulin_stages(flow.DOSING_STRATEGY_AUTOBOLUS), unit="days")
    assert long.drop_duplicates("stage")["stage"].tolist() == AUTOBOLUS_STAGES
    days, users = _cells(long, "n_days"), _cells(long, "n_users")
    # (stage, group): (days, users), by hand from dosing_days()
    expected = {
        ("Autobolus days", "all"): (11, 5),
        ("Autobolus days", "primary"): (8, 3),
        ("Autobolus days", "type1"): (5, 2),
        ("Autobolus days", "type1 with LADA label"): (3, 1),
        ("Autobolus days", "type2"): (2, 1),
        ("Autobolus days", "unknown"): (1, 1),
        ("Autobolus days", "lada"): (0, 0),
        ("Loop version criterion", "all"): (10, 5),
        ("Loop version criterion", "primary"): (7, 3),
        ("Age criterion", "all"): (9, 4),
        ("Age criterion", "unknown"): (0, 0),
        ("Pump settings criterion", "all"): (9, 4),
        ("Day coverage", "all"): (8, 4),
        ("Day coverage", "type1"): (4, 2),
        ("A branded dose", "all"): (7, 4),
        ("A branded dose", "type1 with LADA label"): (1, 1),
        ("A single brand", "all"): (6, 3),
        ("A single brand", "primary"): (4, 2),
        ("A single brand", "type1"): (4, 2),
        ("A single brand", "type1 with LADA label"): (0, 0),
        ("A single brand", "type2"): (2, 1),
        ("A single brand", "other"): (0, 0),
        # no day of dosing_days() has an inhaled dose
        ("No inhaled dose", "all"): (6, 3),
        ("No inhaled dose", "primary"): (4, 2),
    }
    for cell, (n_days, n_users) in expected.items():
        assert (days[cell], users[cell]) == (n_days, n_users), f"{cell}: {(days[cell], users[cell])}"
    flow.assert_monotone(long)
    flow.assert_monotone(long, value="n_days")
    return long


def test_autobolus_day_flow_by_hand():
    long = _assert_autobolus_counts(dosing_days())
    # the last stage is the population, for the strategy
    frame = dosing_days()
    in_population = frame["in_dosing_day_insulin_cohort"] & (frame["dosing_strategy"] == flow.DOSING_STRATEGY_AUTOBOLUS)
    assert _cells(long, "n_days")[("No inhaled dose", "all")] == int(in_population.sum())
    # a single-brand day with an inhaled dose leaves at the last stage, as it leaves the population
    with_inhaled = frame.copy()
    first_single = with_inhaled.index[with_inhaled["in_dosing_day_insulin_cohort"]
                                      & (with_inhaled["dosing_strategy"] == flow.DOSING_STRATEGY_AUTOBOLUS)][0]
    with_inhaled.loc[first_single, ["inhaled_doses", "has_inhaled_dose", "in_dosing_day_insulin_cohort"]] = [1, True, False]
    days = _cells(flow.count_flow(with_inhaled, flow.dosing_day_insulin_stages(flow.DOSING_STRATEGY_AUTOBOLUS), unit="days"),
                  "n_days")
    assert days[("A single brand", "all")] == 6 and days[("No inhaled dose", "all")] == 5, days


def test_temporary_basal_day_flow_by_hand():
    long = flow.count_flow(dosing_days(), flow.dosing_day_insulin_stages(flow.DOSING_STRATEGY_TEMP_BASAL), unit="days")
    days, users = _cells(long, "n_days"), _cells(long, "n_users")
    assert long["stage"].iloc[0] == "Temp basal days"
    assert (days[("Temp basal days", "all")], users[("Temp basal days", "all")]) == (2, 2)
    assert days[("Temp basal days", "type2")] == 1
    assert days[("Age criterion", "all")] == 2
    assert (days[("Pump settings criterion", "all")], users[("Pump settings criterion", "all")]) == (1, 1)
    assert days[("Pump settings criterion", "type2")] == 0, "the type-2 user's day has settings outside the guardrails"
    final = long[long["stage"] == "No inhaled dose"].set_index("group")
    assert final.loc["all", "n_days"] == 1 and final.loc["type1", "n_days"] == 1 and final.loc["primary", "n_users"] == 1


def test_primary_gate_narrows_all_to_primary():
    long = flow.count_flow(dosing_days(),
                           flow.dosing_day_insulin_stages(flow.DOSING_STRATEGY_AUTOBOLUS, primary_gate=True), unit="days")
    days = _cells(long, "n_days")
    assert long.drop_duplicates("stage")["stage"].tolist()[:2] == ["Autobolus days", "Type 1 diagnosis"]
    assert days[("Type 1 diagnosis", "all")] == days[("Type 1 diagnosis", "primary")] == 8
    assert days[("A single brand", "all")] == 4
    long = flow.count_flow(transition_windows(), flow.transition_insulin_stages(primary_gate=True), unit="windows")
    assert _cells(long, "n_windows")[("One insulin type", "all")] == 3


def test_unknown_dosing_strategy_is_refused():
    raises(AssertionError, "unknown dosing strategy", lambda: flow.dosing_day_insulin_stages("autobolus_on"))


def test_dosing_day_flow_with_flags_as_bools_integers_and_nulls():
    as_objects = dosing_days().astype({column: object for column in DOSING_DAY_FLAG_COLUMNS})
    as_integers = dosing_days().astype({column: int for column in DOSING_DAY_FLAG_COLUMNS})
    with_nulls = dosing_days().astype({column: object for column in DOSING_DAY_FLAG_COLUMNS})
    with_nulls.at[3, "is_coverage_ok"] = None       # the day short of coverage
    with_nulls.at[5, "is_version_eligible"] = None  # the day on an ineligible version
    for frame in (as_objects, as_integers, with_nulls):
        _assert_autobolus_counts(frame)


def _assert_transition_counts(frame):
    long = flow.count_flow(frame, flow.transition_insulin_stages(), unit="windows")
    assert long.drop_duplicates("stage")["stage"].tolist() == TRANSITION_STAGES
    windows, users = _cells(long, "n_windows"), _cells(long, "n_users")
    # (stage, group): (windows, users), by hand from transition_windows()
    expected = {
        ("Transition population", "all"): (9, 9),
        ("Transition population", "primary"): (6, 6),
        ("Transition population", "type1"): (5, 5),
        ("Transition population", "type2"): (1, 1),
        ("A single-brand day in the temp basal period", "all"): (7, 7),
        ("A single-brand day in the temp basal period", "unknown"): (0, 0),
        # user_i, on the two rapid-acting brands, has no single-brand day in the autobolus period
        ("A single-brand day in both periods", "all"): (5, 5),
        ("A single-brand day in both periods", "type1 with LADA label"): (0, 0),
        # one brand (user_a, user_f, user_g) or the two rapid-acting brands and no other (user_h);
        # the type-2 window on Fiasp and Novolog leaves here
        ("One insulin type", "all"): (4, 4),
        ("One insulin type", "primary"): (3, 3),
        ("One insulin type", "type1"): (3, 3),
        ("One insulin type", "lada"): (1, 1),
        ("One insulin type", "type2"): (0, 0),
    }
    for cell, counts in expected.items():
        assert (windows[cell], users[cell]) == counts, f"{cell}: {(windows[cell], users[cell])}"
    flow.assert_monotone(long)
    return long


def test_transition_insulin_flow_by_hand():
    long = _assert_transition_counts(transition_windows())
    frame = transition_windows()
    assert _cells(long, "n_windows")[("One insulin type", "all")] == int(frame["in_transition_insulin_cohort"].sum())


def test_transition_flow_with_flags_as_bools_integers_and_nulls():
    as_objects = transition_windows().astype({column: object for column in TRANSITION_FLAG_COLUMNS})
    as_integers = transition_windows().astype({column: int for column in TRANSITION_FLAG_COLUMNS})
    with_nulls = transition_windows().astype({column: object for column in TRANSITION_FLAG_COLUMNS})
    with_nulls.at[1, "in_transition_cohort"] = None
    with_nulls.at[4, "has_single_brand_day_seg1"] = None
    for frame in (as_objects, as_integers, with_nulls):
        _assert_transition_counts(frame)


def test_window_insulin_types_partition_the_transition_population():
    counts = flow.count_window_insulin_types(transition_windows())
    windows = {(row.window_insulin_type, row.group): row.n_windows for row in counts.itertuples()}
    users = {(row.window_insulin_type, row.group): row.n_users for row in counts.itertuples()}
    assert windows[("Novolog", "all")] == 1 and windows[("Lyumjev", "all")] == 1 and windows[("Apidra", "all")] == 1
    assert windows[("Fiasp", "all")] == 0, "user_a's Fiasp window is outside the transition population"
    # the two rapid-acting brands with a single-brand day in each period are their own value, not "multiple"
    assert windows[("Novolog and Humalog", "all")] == 1 and users[("Novolog and Humalog", "type1")] == 1
    assert windows[("multiple", "all")] == 2 and users[("multiple", "all")] == 2
    assert windows[("multiple", "type2")] == 1 and windows[("multiple", "unknown")] == 1
    # user_i, on the two rapid-acting brands with a period short, is "not confirmed"
    assert windows[("not confirmed", "all")] == 3 and windows[("not confirmed", "primary")] == 3
    assert windows[("not confirmed", "type1 with LADA label")] == 1 and windows[("not confirmed", "type1")] == 2
    # the three kinds add up to the transition population, group by group
    flow_long = flow.count_flow(transition_windows(), flow.transition_insulin_stages(), unit="windows")
    first = flow_long[flow_long["stage"] == "Transition population"].set_index("group")["n_windows"]
    last = flow_long[flow_long["stage"] == "One insulin type"].set_index("group")["n_windows"]
    by_group = counts.groupby("group")["n_windows"].sum()
    brands = counts[~counts["window_insulin_type"].isin(["multiple", "not confirmed"])].groupby("group")["n_windows"].sum()
    for group in first.index:
        assert by_group[group] == first[group], group
        assert brands[group] == last[group], group
    # a fixed shape: eight values by eight groups
    assert len(counts) == 8 * 8
    # an unknown value is refused
    wrong = transition_windows()
    wrong.at[0, "window_insulin_type"] = "Novolin"
    raises(AssertionError, "unknown window insulin type", lambda: flow.count_window_insulin_types(wrong))


if __name__ == "__main__":
    run_tests([
        test_autobolus_day_flow_by_hand,
        test_temporary_basal_day_flow_by_hand,
        test_primary_gate_narrows_all_to_primary,
        test_unknown_dosing_strategy_is_refused,
        test_dosing_day_flow_with_flags_as_bools_integers_and_nulls,
        test_transition_insulin_flow_by_hand,
        test_transition_flow_with_flags_as_bools_integers_and_nulls,
        test_window_insulin_types_partition_the_transition_population,
    ], "cohort_flow insulin class offline tests")

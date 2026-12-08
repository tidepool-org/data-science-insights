"""Offline test of the exercise loaders of analysis/utils/data_loading.py (no Spark).

prepare_exercise_sessions re-derives the sessions table's population (the four criteria of the
plan's §7.3), whether the after window is analyzed (§7.6), and the exposure group (§7.5) from
their evidence columns, refuses a table that disagrees, and selects the diagnosis groups asked
for. prepare_exercise_endpoints closes the endpoints table against the sessions (one row per
window of every session) and keeps the covered windows, and for the after window only the
analyzed ones. Hand-built frames pin each rule and each refusal. Every user id is invented.

The builders `session_row` and `window_row` are shared with the end-to-end test of the three
exercise analyses (test_analysis_exercise_end_to_end.py).

Run locally:
  python testing/analysis/test_data_loading_exercise.py
"""

import os
import sys

import pandas as pd

_HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.join(_HERE, "..", "..", "analysis"))
sys.path.insert(0, os.path.join(_HERE, ".."))

from offline_test_helpers import raises, run_tests  # noqa: E402
from utils import data_loading as dl  # noqa: E402
from cohort_constants import (  # noqa: E402  (on the path once data_loading is imported)
    EXERCISE_DURATION_BAND_LONG_FROM_MINUTES,
    EXERCISE_DURATION_BAND_SHORT_BELOW_MINUTES,
)

# The kinds and groups the builders take, by their staged names.
EXERCISE_LIKE = dl.EXERCISE_NAME_CLASS_EXERCISE
OTHER_NAME = dl.EXERCISE_NAME_CLASS_OTHER
CUSTOM = dl.EXERCISE_NAME_CLASS_CUSTOM
AT_START = dl.EXERCISE_GROUP_AT_START
STARTED_DURING = dl.EXERCISE_GROUP_STARTED_DURING
ENDED_BEFORE = dl.EXERCISE_GROUP_ENDED_BEFORE
PREMEAL_ONLY = dl.EXERCISE_GROUP_PREMEAL_ONLY
NO_OVERRIDE = dl.EXERCISE_GROUP_NONE
TEMP_BASAL = dl.DOSING_STRATEGY_TEMP_BASAL
AUTOBOLUS = dl.DOSING_STRATEGY_AUTOBOLUS
LOOP_3_VERSION = dl.LOOP_3_MIN_VERSION_INT + 2_000
PREFIX_OF_GROUP = {AT_START: "at_start_", STARTED_DURING: "during_", ENDED_BEFORE: "before_"}


def _duration_band(minutes):
    if minutes < EXERCISE_DURATION_BAND_SHORT_BELOW_MINUTES:
        return dl.EXERCISE_DURATION_BAND_SHORT
    if minutes < EXERCISE_DURATION_BAND_LONG_FROM_MINUTES:
        return dl.EXERCISE_DURATION_BAND_MIDDLE
    return dl.EXERCISE_DURATION_BAND_LONG


def session_row(user, start, group=NO_OVERRIDE, diagnosis_group="type1", minutes=60, activity="walking",
                strategy=TEMP_BASAL, eligible=True, recording=True, isolated=True, day_in_table=True,
                version=LOOP_3_VERSION, kind=EXERCISE_LIKE, needs=50, has_target=True, target_low=140.0,
                target_high=160.0, programmed_hours=2.0, lead_minutes=30.0, during_minutes=10.0,
                ended_minutes=20.0, started_before_minutes=80.0, during_share=0.5, early=False, no_session_after=True, override_after=False, starting=120.0,
                ending=110.0, carbohydrate=0.0, carbohydrate_entries=0, not_loop_records=0, records=1):
    """One row of exercise_sessions whose derived columns agree with their evidence. The preset
    columns of the session's group (at_start_*, during_*, before_*) are filled; the others are empty."""
    start = pd.Timestamp(start)
    passes_duration = dl.EXERCISE_MINIMUM_MINUTES <= minutes <= dl.EXERCISE_MAXIMUM_MINUTES
    row = {
        "_userId": user, "diagnosis_group": diagnosis_group,
        "is_primary_diagnosis": diagnosis_group in dl.PRIMARY_DIAGNOSIS_GROUPS,
        "session_start": start, "session_end": start + pd.Timedelta(minutes=minutes),
        "session_day": start.date(), "duration_minutes": float(minutes), "duration_band": _duration_band(minutes),
        "records": records, "activity_type": activity,
        "dosing_strategy": strategy if day_in_table else None,
        "loop_version_int": version if day_in_table else None, "is_day_in_day_table": day_in_table,
        "is_eligible_dosing_day": eligible and day_in_table, "is_override_recording_day": recording and day_in_table,
        "passes_duration": passes_duration, "previous_session_end": None, "is_isolated": isolated,
        "exposure_group": group,
        "has_premeal_override": group == PREMEAL_ONLY, "has_premeal_in_session": group == PREMEAL_ONLY,
        "has_any_override": group != NO_OVERRIDE,
        "not_loop_override_records": not_loop_records,
        "has_no_session_after": no_session_after, "has_override_start_after": override_after,
        "is_after_window_analyzed": no_session_after and not override_after,
        "starting_glucose": starting, "ending_glucose": ending,
        "carbohydrate_grams": carbohydrate, "carbohydrate_entries": carbohydrate_entries,
    }
    for prefix in PREFIX_OF_GROUP.values():
        for column in ("kind", "insulin_needs_percent", "has_own_target", "target_low_mgdl", "target_high_mgdl",
                       "programmed_hours"):
            row[f"{prefix}{column}"] = None
    row.update({"at_start_lead_minutes": None, "at_start_share_of_session": None, "during_minutes_from_start": None,
                "during_share_elapsed": None, "during_started_early": None, "during_share_of_session": None,
                "before_minutes_ended_before_start": None, "before_minutes_started_before_start": None})
    if group in PREFIX_OF_GROUP:
        prefix = PREFIX_OF_GROUP[group]
        row.update({f"{prefix}kind": kind, f"{prefix}insulin_needs_percent": needs, f"{prefix}has_own_target": has_target,
                    f"{prefix}target_low_mgdl": target_low if has_target else None,
                    f"{prefix}target_high_mgdl": target_high if has_target else None,
                    f"{prefix}programmed_hours": programmed_hours})
    if group == AT_START:
        row.update({"at_start_lead_minutes": lead_minutes, "at_start_share_of_session": 1.0})
    if group == STARTED_DURING:
        row.update({"during_minutes_from_start": during_minutes, "during_share_elapsed": during_minutes / minutes,
                    "during_started_early": early, "during_share_of_session": during_share})
    if group == ENDED_BEFORE:
        row.update({"before_minutes_ended_before_start": ended_minutes,
                    "before_minutes_started_before_start": started_before_minutes})
    row["in_exercise_population"] = bool(eligible and day_in_table and recording and day_in_table
                                         and passes_duration and isolated)
    return row


def window_row(user, start, window, minutes, covered=True, tir=80.0, tbr=5.0, tbr_very_low=1.0, tar=15.0,
               tar_very_high=2.0, mean_glucose=140.0, hypo_events=0, lowest_glucose=65.0, below=True, cbg_count=None):
    """One row of glycemic_endpoints_exercise_sessions."""
    expected = int(minutes * 60 // 300)
    return {"_userId": user, "session_start": pd.Timestamp(start), "window_name": window,
            "window_minutes": float(minutes), "expected_readings": expected,
            "cbg_count": expected if cbg_count is None else cbg_count, "is_covered": covered,
            "tbr_very_low": tbr_very_low, "tbr": tbr, "tir": tir, "tar": tar, "tar_very_high": tar_very_high,
            "mean_glucose": mean_glucose, "cv": 20.0, "hypo_events": hypo_events, "lowest_glucose": lowest_glucose,
            "has_reading_below_range": below}


def _frame(*rows):
    return pd.DataFrame(list(rows))


def test_population_is_re_derived_and_selected():
    """The four criteria make the population; the primary groups are kept by default, None keeps
    every group, a list keeps those groups, and predicate None keeps every session."""
    frame = _frame(
        session_row("a", "2024-03-01 10:00"),                                         # in
        session_row("a", "2024-03-02 10:00", minutes=10),                             # too short
        session_row("b", "2024-03-01 10:00", eligible=False),                         # not an eligible day
        session_row("b", "2024-03-02 10:00", recording=False),                        # before Loop 3
        session_row("c", "2024-03-01 10:00", isolated=False),                         # not isolated
        session_row("c", "2024-03-02 10:00", diagnosis_group="type1 with LADA label"),  # in, primary
        session_row("d", "2024-03-01 10:00", diagnosis_group="type2"),                # in, not primary
        session_row("e", "2024-03-01 10:00", day_in_table=False),                     # no day row
    )
    derived = dl.exercise_session_predicates(frame)
    assert derived["in_exercise_population"].tolist() == [True, False, False, False, False, True, True, False]
    primary = dl.prepare_exercise_sessions(frame.copy())
    assert sorted(primary["_userId"]) == ["a", "c"]
    every_group = dl.prepare_exercise_sessions(frame.copy(), diagnosis_groups=None)
    assert sorted(every_group["_userId"]) == ["a", "c", "d"]
    type2 = dl.prepare_exercise_sessions(frame.copy(), diagnosis_groups=("type2",))
    assert type2["_userId"].tolist() == ["d"]
    every_session = dl.prepare_exercise_sessions(frame.copy(), predicate=None, diagnosis_groups=None)
    assert len(every_session) == len(frame)
    raises(AssertionError, "unknown diagnosis group", lambda: dl.prepare_exercise_sessions(frame.copy(),
                                                                                          diagnosis_groups=("typo",)))


def test_a_disagreeing_population_column_is_refused():
    """A staged in_exercise_population that disagrees with its criteria on one row stops the load."""
    frame = _frame(session_row("a", "2024-03-01 10:00"), session_row("b", "2024-03-01 10:00", isolated=False))
    frame.loc[1, "in_exercise_population"] = True
    raises(AssertionError, "in_exercise_population disagrees", lambda: dl.prepare_exercise_sessions(frame))
    frame = _frame(session_row("a", "2024-03-01 10:00"))
    frame.loc[0, "in_exercise_population"] = False
    raises(AssertionError, "in_exercise_population disagrees", lambda: dl.prepare_exercise_sessions(frame))


def test_a_disagreeing_after_window_column_is_refused():
    frame = _frame(session_row("a", "2024-03-01 10:00", override_after=True))
    assert not bool(dl.exercise_session_predicates(frame)["is_after_window_analyzed"].iloc[0])
    frame.loc[0, "is_after_window_analyzed"] = True
    raises(AssertionError, "is_after_window_analyzed disagrees", lambda: dl.prepare_exercise_sessions(frame))


def test_exposure_group_is_re_derived_in_the_plans_order():
    """The first rule of §7.5 that holds is the group: a preset at the start wins over one started
    during, which wins over one that ended before; a pre-meal override with a preset does not
    change the group; no override of any kind is the fifth group."""
    frame = _frame(
        session_row("a", "2024-03-01 10:00", group=AT_START),
        session_row("a", "2024-03-02 10:00", group=STARTED_DURING),
        session_row("a", "2024-03-03 10:00", group=ENDED_BEFORE),
        session_row("a", "2024-03-04 10:00", group=PREMEAL_ONLY),
        session_row("a", "2024-03-05 10:00", group=NO_OVERRIDE),
    )
    # a preset in effect at the start and another started during: still the first group
    frame.loc[0, "during_kind"] = OTHER_NAME
    # a pre-meal override beside a preset that ended before: still the third group
    frame.loc[2, "has_premeal_override"] = True
    assert dl.exercise_session_predicates(frame)["exposure_group"].tolist() == list(dl.EXERCISE_GROUPS)
    dl.prepare_exercise_sessions(frame.copy())
    frame.loc[4, "exposure_group"] = PREMEAL_ONLY
    raises(AssertionError, "exposure_group disagrees", lambda: dl.prepare_exercise_sessions(frame.copy()))


def test_a_premeal_override_in_the_session_with_none_near_it_is_refused():
    """A pre-meal override in effect in the session window is one in effect in the lookback or the
    session; a row with the first flag and not the second stops the load."""
    frame = _frame(session_row("a", "2024-03-01 10:00", group=AT_START))
    frame.loc[0, "has_premeal_in_session"] = True
    raises(AssertionError, "pre-meal override in the session window but none near it",
           lambda: dl.prepare_exercise_sessions(frame.copy()))
    frame.loc[0, "has_premeal_override"] = True
    dl.prepare_exercise_sessions(frame)


def test_a_population_session_with_no_group_is_refused():
    """An override in the lookback that none of the rules places leaves the group empty, as the
    staging's CASE does; a session of the population with no group stops the load."""
    frame = _frame(session_row("a", "2024-03-01 10:00"))
    frame.loc[0, "has_any_override"] = True
    frame.loc[0, "exposure_group"] = None
    raises(AssertionError, "no exposure group", lambda: dl.prepare_exercise_sessions(frame))


def _two_windows(user, start, minutes=60, session_covered=True, after_covered=True):
    return [window_row(user, start, dl.EXERCISE_WINDOW_SESSION, minutes, covered=session_covered),
            window_row(user, start, dl.EXERCISE_WINDOW_AFTER, dl.EXERCISE_AFTER_WINDOW_MINUTES, covered=after_covered)]


def test_endpoints_keep_the_covered_and_analyzed_windows():
    """A covered session window is kept; an uncovered one is not; a covered after window is kept
    only when the session's after window is analyzed. The session's columns travel with it."""
    sessions = dl.prepare_exercise_sessions(_frame(
        session_row("a", "2024-03-01 10:00", group=AT_START),
        session_row("a", "2024-03-02 10:00", override_after=True),
        session_row("b", "2024-03-01 10:00", no_session_after=False),
        session_row("c", "2024-03-01 10:00", diagnosis_group="type2"),
    ), diagnosis_groups=None)
    endpoints = pd.DataFrame(
        _two_windows("a", "2024-03-01 10:00")
        + _two_windows("a", "2024-03-02 10:00")
        + _two_windows("b", "2024-03-01 10:00", session_covered=False)
        + _two_windows("c", "2024-03-01 10:00"))
    kept = dl.prepare_exercise_endpoints(endpoints.copy(), sessions)
    got = sorted(zip(kept["_userId"], kept["session_start"].dt.day, kept["window_name"]))
    assert got == [("a", 1, "after"), ("a", 1, "session"), ("a", 2, "session"), ("c", 1, "after"), ("c", 1, "session")]
    assert set(kept.loc[kept["_userId"] == "a", "exposure_group"]) == {AT_START, NO_OVERRIDE}
    every = dl.prepare_exercise_endpoints(endpoints.copy(), sessions, analyzed_only=False)
    assert len(every) == len(endpoints) and int(every["is_analyzed_window"].sum()) == len(kept)
    # the sessions of one diagnosis group take only their own windows
    primary = dl.prepare_exercise_sessions(sessions.copy())
    assert set(dl.prepare_exercise_endpoints(endpoints.copy(), primary)["_userId"]) == {"a"}


def test_endpoints_that_do_not_close_are_refused():
    sessions = dl.prepare_exercise_sessions(_frame(session_row("a", "2024-03-01 10:00"),
                                                   session_row("a", "2024-03-02 10:00")))
    complete = _two_windows("a", "2024-03-01 10:00") + _two_windows("a", "2024-03-02 10:00")
    missing_after = pd.DataFrame(complete[:-1])
    raises(AssertionError, "lack a row for each of the windows",
           lambda: dl.prepare_exercise_endpoints(missing_after, sessions))
    duplicated = pd.DataFrame(complete + complete[:1])
    raises(AssertionError, "more than one row", lambda: dl.prepare_exercise_endpoints(duplicated, sessions))
    renamed = pd.DataFrame(complete)
    renamed.loc[0, "window_name"] = "before"
    raises(AssertionError, "unknown window name", lambda: dl.prepare_exercise_endpoints(renamed, sessions))
    outside = dl.prepare_exercise_sessions(_frame(session_row("a", "2024-03-01 10:00", isolated=False)), predicate=None)
    raises(AssertionError, "outside the population",
           lambda: dl.prepare_exercise_endpoints(pd.DataFrame(complete[:2]), outside))


def test_glucose_trace_selects_groups_and_refuses_an_unknown_group():
    trace = pd.DataFrame([
        {"_userId": "a", "diagnosis_group": "type1", "exposure_group": AT_START, "minutes_from_start": 0,
         "mean_glucose": 120.0, "readings": 2, "sessions": 1},
        {"_userId": "b", "diagnosis_group": "type2", "exposure_group": NO_OVERRIDE, "minutes_from_start": 0,
         "mean_glucose": 130.0, "readings": 1, "sessions": 1},
    ])
    assert dl.prepare_exercise_glucose_trace(trace.copy())["_userId"].tolist() == ["a"]
    assert len(dl.prepare_exercise_glucose_trace(trace.copy(), diagnosis_groups=None)) == 2
    trace.loc[0, "exposure_group"] = "a preset of some other kind"
    raises(AssertionError, "unknown exposure group", lambda: dl.prepare_exercise_glucose_trace(trace))


if __name__ == "__main__":
    run_tests([
        test_population_is_re_derived_and_selected,
        test_a_disagreeing_population_column_is_refused,
        test_a_disagreeing_after_window_column_is_refused,
        test_exposure_group_is_re_derived_in_the_plans_order,
        test_a_premeal_override_in_the_session_with_none_near_it_is_refused,
        test_a_population_session_with_no_group_is_refused,
        test_endpoints_keep_the_covered_and_analyzed_windows,
        test_endpoints_that_do_not_close_are_refused,
        test_glucose_trace_selects_groups_and_refuses_an_unknown_group,
    ], "test_data_loading_exercise")

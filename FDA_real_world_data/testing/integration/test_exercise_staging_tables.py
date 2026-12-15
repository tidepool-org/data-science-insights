"""Integration test: the staged tables of the exercise presets analysis over the synthetic fixture.

The analysis (the exercise presets plan, draft 1, 2026-12-07) is staged in six tables:
exercise_overrides (export_exercise_overrides.py); exercise_sessions, exercise_record_counts, and
exercise_override_recording (export_exercise_sessions.py); glycemic_endpoints_exercise_sessions
and exercise_glucose_trace (export_exercise_endpoints.py). The exercise archetypes int_user_52..60
of testing/integration/build_synthetic_bddp.py (archetypes.md, "Exercise sessions") are the only
users with workout records. For each of them this test pins the rows it must have, written out by
hand from the fixture; the comment beside each expectation gives the derivation.

Times are UTC on the days of the exercise window (day 0 = 2025-03-03). Every session starts 2
minutes after a 5-minute reading, so a session window of L minutes holds L / 5 readings, which is
also the whole 5-minute intervals in its length, and an after window holds 24. Every reading is
150 mg/dL except where int_user_59 and int_user_60 set it.

One expectation follows the staging where the plan can be read two ways; it is marked
"reading of the plan" below and named in the hand-over of 2026-12-08: a session with no
starting glucose has no ending glucose (§7.6: the ending reading must be later than the
starting reading), int_user_60.

Overrides run on two tracks (export_exercise_overrides.py, 2026-12-08): a preset or custom
override ends at the next preset or custom override, a pre-meal override at the next pre-meal
override, and neither track ends the other. int_user_55's days 10 and 12 pin both orders.

The expectations are derived by hand and have not been run: they are verified only when this
file passes on Databricks against the test catalog (run_pipeline.main(spark) first, since the
exercise users and tables force a rebuild).

Run on Databricks.
"""

import math
import os
import sys
from datetime import timedelta

import pandas as pd

try:
    _here = os.path.dirname(os.path.abspath(__file__))
except NameError:
    _here = "/Workspace/Users/mark.connolly@tidepool.org/data-science-insights/FDA_real_world_data/testing/integration"
sys.path.insert(0, os.path.join(_here, "..", ".."))
sys.path.insert(0, os.path.join(_here, "..", "..", "data_staging"))

from testing.integration import build_synthetic_bddp as fixture  # noqa: E402
from testing.integration import run_pipeline  # noqa: E402
import cohort_constants as cc  # type: ignore # noqa: E402


# ---------------------------------------------------------------------------
# Constants of the fixture and the staging the expectations are written from
# ---------------------------------------------------------------------------

EXERCISE_USERS = tuple(f"int_user_{number}" for number in range(52, 61))

TEMP_BASAL = cc.DOSING_STRATEGY_TEMP_BASAL
LOOP_3_2 = 3_002_000                      # version_int of Loop 3.2.0
LOOP_2_2 = 2_002_000                      # version_int of Loop 2.2.0 (int_user_57's day 2)
SHORT, MIDDLE, LONG = cc.EXERCISE_DURATION_BAND_SHORT, cc.EXERCISE_DURATION_BAND_MIDDLE, cc.EXERCISE_DURATION_BAND_LONG
AT_START, DURING, BEFORE = cc.EXERCISE_GROUP_AT_START, cc.EXERCISE_GROUP_STARTED_DURING, cc.EXERCISE_GROUP_ENDED_BEFORE
PREMEAL_ONLY, NO_OVERRIDE = cc.EXERCISE_GROUP_PREMEAL_ONLY, cc.EXERCISE_GROUP_NONE
EXERCISE_LIKE, OTHER_NAME = cc.EXERCISE_NAME_CLASS_EXERCISE, cc.EXERCISE_NAME_CLASS_OTHER
CUSTOM, PREMEAL = cc.EXERCISE_NAME_CLASS_CUSTOM, cc.EXERCISE_NAME_CLASS_PREMEAL
SESSION, AFTER = cc.EXERCISE_WINDOW_SESSION, cc.EXERCISE_WINDOW_AFTER
FLAT = fixture.EXERCISE_GLUCOSE_MGDL      # 150 mg/dL
AFTER_READINGS = 24                       # 120 minutes / 5


def at(day_index, hour, minute):
    """A UTC time on day `day_index` of the exercise window."""
    return pd.Timestamp(fixture._exercise_time(day_index, hour, minute))


def _missing(value):
    return value is None or value is pd.NaT or (isinstance(value, float) and math.isnan(value))


def _same(observed, expected):
    """Equal values: a missing value equal only to a missing value, floats to 1e-6, a boolean
    only to a boolean (never to a missing value), a time to the same time."""
    if _missing(expected):
        return _missing(observed)
    if _missing(observed):
        return False
    if isinstance(expected, bool):
        return bool(observed) is expected
    if isinstance(expected, pd.Timestamp):
        return pd.Timestamp(observed) == expected
    if isinstance(expected, float):
        return abs(float(observed) - expected) < 1e-6
    return observed == expected


def _check_row(label, row, expected):
    wrong = {column: (row[column], value) for column, value in expected.items() if not _same(row[column], value)}
    assert not wrong, f"{label}: (observed, expected) {wrong}"


# ---------------------------------------------------------------------------
# Expected sessions: one dict per (user, session start)
# ---------------------------------------------------------------------------

# An ordinary session: a Loop 3.2.0 temporary-basal day, isolated, no override from the lookback
# to the end of the after window, no other session in the after window, every reading 150.
ORDINARY = dict(
    diagnosis_group="type1", is_primary_diagnosis=True, dosing_strategy=TEMP_BASAL, loop_version_int=LOOP_3_2,
    is_day_in_day_table=True, is_eligible_dosing_day=True, is_override_recording_day=True, passes_duration=True,
    previous_session_end=None, is_isolated=True, exposure_group=NO_OVERRIDE,
    at_start_kind=None, during_kind=None, before_kind=None,
    has_premeal_override=False, has_premeal_in_session=False, has_any_override=False, not_loop_override_records=0,
    has_no_session_after=True, has_override_start_after=False, is_after_window_analyzed=True,
    starting_glucose=FLAT, ending_glucose=FLAT, carbohydrate_grams=0.0, carbohydrate_entries=0,
    in_exercise_population=True,
)


def at_start(kind, needs, low, high, hours, lead, share, **more):
    """The columns of a session whose group is "preset at the start"."""
    has_target = low is not None
    return dict(exposure_group=AT_START, at_start_kind=kind, at_start_insulin_needs_percent=needs,
                at_start_has_own_target=has_target, at_start_target_low_mgdl=low, at_start_target_high_mgdl=high,
                at_start_programmed_hours=hours, at_start_lead_minutes=lead, at_start_share_of_session=share,
                has_any_override=True, **more)


SESSIONS = {}


def session(user, day_index, hour, minute, minutes, records, activity, band, **changes):
    start = at(day_index, hour, minute)
    expected = dict(ORDINARY, session_end=start + timedelta(minutes=minutes), session_day=start.date(),
                    duration_minutes=float(minutes), duration_band=band, records=records, activity_type=activity)
    expected.update(changes)
    SESSIONS[(user, start)] = expected


# int_user_52, the records of §7.1. Day 2: Running 45 min (uploaded 15:00), Walking 2700 s
# (16:00), Cycling 30 min (20:00), all at 14:02, and Running 45 min at 14:02:00.400 (20:00), the
# same start to the second: the most recently created are the two of 20:00 and of those the longest
# is Running, a session of one record ending at 14:47:00 (taken to the millisecond, the fourth record would
# merge into it as a second record and end it at 14:47:00.400). Day 4: Yoga and Cycling, 40 min each, one upload time: the first name,
# Cycling. Day 6: 0.5 hours. Day 8: 25 minutes written {"$numberInt": "25"}.
session("int_user_52", 2, 14, 2, 45, 1, "running", MIDDLE)
session("int_user_52", 4, 14, 2, 40, 1, "cycling", SHORT, previous_session_end=at(2, 14, 47))
session("int_user_52", 6, 14, 2, 30, 1, "swimming and water sports", SHORT, previous_session_end=at(4, 14, 42))
session("int_user_52", 8, 14, 2, 25, 1, "running", SHORT, previous_session_end=at(6, 14, 32))

# int_user_53, merging (§7.2). Day 2: 14:02-14:32, 14:22-15:02, 14:57-15:27 is one chain,
# 85 minutes, typed by its longest record (Cycling, 40 min). Day 4: two records that touch at
# 14:32: two sessions; the second starts in the first's after window and 0 minutes after the
# first ends (not isolated). Day 6: Yoga 14:02-14:32 and Running 14:12-14:42, equal lengths: the
# earlier types the session.
session("int_user_53", 2, 14, 2, 85, 3, "cycling", MIDDLE)
session("int_user_53", 4, 14, 2, 30, 1, "running", SHORT, previous_session_end=at(2, 15, 27),
        has_no_session_after=False, is_after_window_analyzed=False)
session("int_user_53", 4, 14, 32, 30, 1, "walking", SHORT, previous_session_end=at(4, 14, 32), is_isolated=False,
        in_exercise_population=False)
session("int_user_53", 6, 14, 2, 40, 2, "mind-body and flexibility", SHORT, previous_session_end=at(4, 15, 2))

# int_user_54, the duration criterion: 20 and 240 pass, 19 and 241 do not; 90 is in the long band.
session("int_user_54", 2, 14, 2, 20, 1, "walking", SHORT)
session("int_user_54", 4, 14, 2, 19, 1, "walking", SHORT, passes_duration=False, in_exercise_population=False,
        previous_session_end=at(2, 14, 22))
session("int_user_54", 6, 12, 2, 240, 1, "walking", LONG, previous_session_end=at(4, 14, 21))
session("int_user_54", 8, 12, 2, 241, 1, "walking", LONG, passes_duration=False, in_exercise_population=False,
        previous_session_end=at(6, 16, 2))
session("int_user_54", 10, 14, 2, 90, 1, "walking", LONG, previous_session_end=at(8, 16, 3))
# Day 12: a record of 0.4 seconds ends at its start to the second: a session of no length, with
# no ending glucose apart from the starting one (the shares of such a session are NULL).
session("int_user_54", 12, 14, 2, 0, 1, "walking", SHORT, passes_duration=False, in_exercise_population=False,
        previous_session_end=at(10, 15, 32), ending_glucose=None)

# int_user_55, one session per group, each Running 14:02-15:02 (60 minutes, the middle band).
# The previous session of each is the one two days before, ended at 15:02.
G = dict(records=1, activity="running", band=MIDDLE)


def group_session(day_index, **changes):
    previous = at(day_index - 2, 15, 2) if day_index > 2 else None
    session("int_user_55", day_index, 14, 2, 60, previous_session_end=previous, **G, **changes)


# Day 2: "Running" starts at 14:02, the start itself: in effect at the start for the whole hour.
group_session(2, **at_start(EXERCISE_LIKE, 50, 150.0, 170.0, 1.0, 0.0, 1.0))
# Day 4: "Errands" 12:02-14:02 ends at the start, so it was not in effect at the start; it ended
# 0 minutes before the start and started 120 before; no own target.
group_session(4, exposure_group=BEFORE, before_kind=OTHER_NAME, before_insulin_needs_percent=70,
              before_has_own_target=False, before_target_low_mgdl=None, before_target_high_mgdl=None,
              before_programmed_hours=2.0, before_minutes_ended_before_start=0.0,
              before_minutes_started_before_start=120.0, has_any_override=True)
# Day 6: a custom override at 14:22, 20 minutes in (a third of the hour), programmed 30 minutes:
# in effect 14:22-14:52, half of the session.
group_session(6, exposure_group=DURING, during_kind=CUSTOM, during_insulin_needs_percent=80,
              during_has_own_target=True, during_target_low_mgdl=110.0, during_target_high_mgdl=130.0,
              during_programmed_hours=0.5, during_minutes_from_start=20.0, during_share_elapsed=20 / 60,
              during_started_early=False, during_share_of_session=30 / 60, has_any_override=True)
# Day 8: "Bike" at 14:04, 2 minutes in (the clock check counts it), to 15:04: in effect for the
# last 58 of the 60 minutes.
group_session(8, exposure_group=DURING, during_kind=EXERCISE_LIKE, during_insulin_needs_percent=60,
              during_has_own_target=True, during_target_low_mgdl=140.0, during_target_high_mgdl=160.0,
              during_programmed_hours=1.0, during_minutes_from_start=2.0, during_share_elapsed=2 / 60,
              during_started_early=True, during_share_of_session=58 / 60, has_any_override=True)
# Day 10: pre-meal 13:32-14:32, then "Workout" 13:52-14:52 on the other track, which does not end
# the pre-meal: the preset is in effect at the start, 10 minutes after it began, for 50 of the 60
# minutes, with the pre-meal in effect beside it.
group_session(10, **at_start(EXERCISE_LIKE, 60, 140.0, 160.0, 1.0, 10.0, 50 / 60, has_premeal_override=True,
                             has_premeal_in_session=True))
# Day 12: "Workout" 13:32-14:32, then a pre-meal 13:52-14:52, which does not end the preset: the
# preset is in effect at the start, 30 minutes after it began, for 30 of the 60 minutes. (Before
# the two tracks, 2026-12-08, the pre-meal ended the preset at 13:52 and the group was "preset
# ended before the start".)
group_session(12, **at_start(EXERCISE_LIKE, 60, 140.0, 160.0, 1.0, 30.0, 30 / 60, has_premeal_override=True,
                             has_premeal_in_session=True))
# Day 14: a pre-meal 13:32-14:32, in effect in the session, and no preset.
group_session(14, exposure_group=PREMEAL_ONLY, has_premeal_override=True, has_premeal_in_session=True,
              has_any_override=True)
# Day 16: no override of the three types; a sleep record at 13:02, in the lookback, is counted.
group_session(16, not_loop_override_records=1)
# Day 18: "Running" starts at 15:32, in the after window (15:02-17:02): no override from the
# lookback to the end, and the after window is not analyzed.
group_session(18, has_override_start_after=True, is_after_window_analyzed=False)
# Day 20: a pre-meal 12:32-13:32, ended in the lookback, then "Workout" 13:52-14:52: the preset is
# in effect at the start, 10 minutes after it began, for 50 of the 60 minutes; the pre-meal is
# counted (has_premeal_override) but was not in effect in the session (has_premeal_in_session).
group_session(20, **at_start(EXERCISE_LIKE, 60, 140.0, 160.0, 1.0, 10.0, 50 / 60, has_premeal_override=True))
# Day 22: a pre-meal with no duration at 13:32 (an override set to run until it is turned off),
# which runs to the next pre-meal, day 26 13:32: in effect from the lookback through the session.
group_session(22, exposure_group=PREMEAL_ONLY, has_premeal_override=True, has_premeal_in_session=True,
              has_any_override=True)
# Day 24: no override of its own; day 22's pre-meal is still in effect, so the session is
# "pre-meal override only" with the pre-meal in effect in the session.
group_session(24, exposure_group=PREMEAL_ONLY, has_premeal_override=True, has_premeal_in_session=True,
              has_any_override=True)

# int_user_56, the reference setting's edges: "Exercise" 13:52-14:52, Cycling 14:02-14:42, so
# the preset is in effect for the whole session, 10 minutes after it began.
for day_index, needs, low, high in ((2, 30, 120.0, 140.0), (4, 50, 130.0, 150.0), (6, 29, 130.0, 140.0),
                                    (8, 51, 130.0, 140.0)):
    session("int_user_56", day_index, 14, 2, 40, 1, "cycling", SHORT,
            previous_session_end=at(day_index - 2, 14, 42) if day_index > 2 else None,
            **at_start(EXERCISE_LIKE, needs, low, high, 1.0, 10.0, 1.0))

# int_user_57, the Loop version and the day table: "Run" 13:52-14:52 at each Walking session
# 14:02-14:42. Day 2 is a Loop 2.2.0 day: eligible, but before Loop 3. Day 4 has no dose, so no
# row in the day table. Day 6 is ordinary.
RUN = at_start(EXERCISE_LIKE, 50, 150.0, 170.0, 1.0, 10.0, 1.0)
session("int_user_57", 2, 14, 2, 40, 1, "walking", SHORT, loop_version_int=LOOP_2_2,
        is_override_recording_day=False, in_exercise_population=False, **RUN)
session("int_user_57", 4, 14, 2, 40, 1, "walking", SHORT, dosing_strategy=None, loop_version_int=None,
        is_day_in_day_table=False, is_eligible_dosing_day=False, is_override_recording_day=False,
        in_exercise_population=False, previous_session_end=at(2, 14, 42), **RUN)
session("int_user_57", 6, 14, 2, 40, 1, "walking", SHORT, previous_session_end=at(4, 14, 42), **RUN)

# int_user_58, isolation, 30-minute Walking sessions. Day 4: 10:02-10:32, then 12:31, 119
# minutes after the first ends: the second is not isolated and starts in the first's after
# window (10:32-12:32). Day 6: 10:02-10:32, then 12:32, 120 minutes after: isolated, and it starts
# at the very end of the first's after window, which is analyzed.
session("int_user_58", 2, 14, 2, 30, 1, "walking", SHORT)
session("int_user_58", 4, 10, 2, 30, 1, "walking", SHORT, previous_session_end=at(2, 14, 32),
        has_no_session_after=False, is_after_window_analyzed=False)
session("int_user_58", 4, 12, 31, 30, 1, "walking", SHORT, previous_session_end=at(4, 10, 32), is_isolated=False,
        in_exercise_population=False)
session("int_user_58", 6, 10, 2, 30, 1, "walking", SHORT, previous_session_end=at(4, 13, 1))
session("int_user_58", 6, 12, 32, 30, 1, "walking", SHORT, previous_session_end=at(6, 10, 32))

# int_user_59, glucose and carbohydrate. Day 2: the 14:00 reading is 170 (the starting glucose),
# the 14:45 reading 110 (the ending glucose); 30 g at 14:00 is counted, 40 g at 13:00 (before
# 13:02) and 20 g at 15:00 (after 14:47) are not. Day 4: no reading from 14:15 to 14:45, so none
# in the 30 minutes up to 14:47: no ending glucose.
session("int_user_59", 2, 14, 2, 45, 1, "running", MIDDLE, starting_glucose=170.0, ending_glucose=110.0,
        carbohydrate_grams=30.0, carbohydrate_entries=1)
session("int_user_59", 4, 14, 2, 45, 1, "running", MIDDLE, previous_session_end=at(2, 14, 47), ending_glucose=None)

# int_user_60 (reading of the plan): no reading from 13:35 to 14:00, so no starting glucose, and
# so no ending glucose, although the 14:45 reading is there.
session("int_user_60", 2, 14, 2, 45, 1, "running", MIDDLE, starting_glucose=None, ending_glucose=None)


# ---------------------------------------------------------------------------
# Expected endpoints: one dict per (user, session start, window)
# ---------------------------------------------------------------------------

def flat_window(minutes, readings=None):
    """A window whose readings are all 150: every one in range, no event."""
    readings = minutes // 5 if readings is None else readings
    return dict(window_minutes=float(minutes), expected_readings=minutes // 5, cbg_count=readings,
                is_covered=readings >= cc.MIN_CGM_COVERAGE * (minutes // 5) and readings > 0,
                tbr_very_low=0.0, tbr=0.0, tir=100.0, tar=0.0, tar_very_high=0.0, mean_glucose=FLAT, cv=0.0,
                hypo_events=0, lowest_glucose=FLAT, has_reading_below_range=False)


ENDPOINTS = {}
for (user, start), facts in SESSIONS.items():
    if facts["in_exercise_population"]:
        ENDPOINTS[(user, start, SESSION)] = flat_window(int(facts["duration_minutes"]))
        ENDPOINTS[(user, start, AFTER)] = flat_window(120)

# int_user_59 day 2. Session window 14:02-14:47: 14:05..14:40 at 120 (8) and 14:45 at 110:
# mean 1070 / 9 = 118.889; cv = sample standard deviation 3.333 / 118.889 = 2.804%.
ENDPOINTS[("int_user_59", at(2, 14, 2), SESSION)].update(mean_glucose=1070 / 9, cv=2.803738317757, lowest_glucose=110.0)
# After window 14:47-16:47: 14:50 and 14:55 at 90, 15:00..15:10 at 50 (three below 54: one
# event), 15:15..16:45 at 90 (19): 3 of 24 below 54 and below 70 (12.5%), 21 in range (87.5%),
# mean (21 x 90 + 3 x 50) / 24 = 85; cv 13.513 / 85 = 15.898%.
ENDPOINTS[("int_user_59", at(2, 14, 2), AFTER)].update(
    tbr_very_low=12.5, tbr=12.5, tir=87.5, mean_glucose=85.0, cv=15.897974698639, hypo_events=1, lowest_glucose=50.0,
    has_reading_below_range=True)
# int_user_59 day 4: 2 of the session window's 9 readings (14:05, 14:10): fewer than 0.7 x 9.
ENDPOINTS[("int_user_59", at(4, 14, 2), SESSION)] = flat_window(45, readings=2)
assert ENDPOINTS[("int_user_59", at(4, 14, 2), SESSION)]["is_covered"] is False


# ---------------------------------------------------------------------------
# Expected trace rows: (user, group) -> {minutes from start: (mean, readings, sessions)}
# ---------------------------------------------------------------------------

STEPS = range(-cc.EXERCISE_GLUCOSE_LOOKBACK_MINUTES, cc.EXERCISE_AFTER_WINDOW_MINUTES, 5)   # -30 .. 115


def _trace_59(step):
    """int_user_59's day 2 session (its day 4 session window is not covered): the reading of
    each step is the one 2 minutes after the step's start (13:35 is step -30, 16:00 step 115)."""
    if step < 0:
        return 170.0          # 13:35 .. 14:00
    if step < 40:
        return 120.0          # 14:05 .. 14:40
    if step == 40:
        return 110.0          # 14:45
    if 55 <= step <= 65:
        return 50.0           # 15:00 .. 15:10
    return 90.0               # 14:50, 14:55, 15:15 .. 16:00


TRACES = {
    ("int_user_59", NO_OVERRIDE): {step: (_trace_59(step), 1, 1) for step in STEPS},
    # four covered sessions with a preset at the start, every reading 150
    ("int_user_56", AT_START): {step: (FLAT, 4, 4) for step in STEPS},
    # no reading from 13:35 to 14:00: the steps before the start are empty
    ("int_user_60", NO_OVERRIDE): {step: (FLAT, 1, 1) for step in STEPS if step >= 0},
}


# ---------------------------------------------------------------------------
# Expected overrides of int_user_55: start -> facts (§7.4)
# ---------------------------------------------------------------------------

def override(kind, override_type, end, needs, low, high, stated, has_factor=True):
    track = cc.EXERCISE_TRACK_PREMEAL if override_type == "preprandial" else cc.EXERCISE_TRACK_PRESET
    return dict(override_kind=kind, override_type=override_type, override_track=track, effective_end=end,
                insulin_needs_percent=needs,
                has_needs_factor=has_factor, target_low_mgdl=low, target_high_mgdl=high,
                has_own_target=low is not None, stated_duration_seconds=stated)


OVERRIDES_55 = {
    at(2, 14, 2): override(EXERCISE_LIKE, "preset", at(2, 15, 2), 50, 150.0, 170.0, 3600),
    at(4, 12, 2): override(OTHER_NAME, "preset", at(4, 14, 2), 70, None, None, 7200),
    at(6, 14, 22): override(CUSTOM, "custom", at(6, 14, 52), 80, 110.0, 130.0, 1800),
    at(8, 14, 4): override(EXERCISE_LIKE, "preset", at(8, 15, 4), 60, 140.0, 160.0, 3600),
    # each track ends only its own overrides: the pre-meal runs its hour beside the preset that
    # starts at 13:52; no scale factor: insulin needs 100%
    at(10, 13, 32): override(PREMEAL, "preprandial", at(10, 14, 32), 100, 80.0, 100.0, 3600, has_factor=False),
    at(10, 13, 52): override(EXERCISE_LIKE, "preset", at(10, 14, 52), 60, 140.0, 160.0, 3600),
    # the preset runs its hour beside the pre-meal that starts at 13:52
    at(12, 13, 32): override(EXERCISE_LIKE, "preset", at(12, 14, 32), 60, 140.0, 160.0, 3600),
    at(12, 13, 52): override(PREMEAL, "preprandial", at(12, 14, 52), 100, 80.0, 100.0, 3600, has_factor=False),
    at(14, 13, 32): override(PREMEAL, "preprandial", at(14, 14, 32), 100, 80.0, 100.0, 3600, has_factor=False),
    at(18, 15, 32): override(EXERCISE_LIKE, "preset", at(18, 16, 32), 50, 150.0, 170.0, 3600),
    # a pre-meal that runs its hour and ends in day 20's lookback, then the preset at the start
    at(20, 12, 32): override(PREMEAL, "preprandial", at(20, 13, 32), 100, 80.0, 100.0, 3600, has_factor=False),
    at(20, 13, 52): override(EXERCISE_LIKE, "preset", at(20, 14, 52), 60, 140.0, 160.0, 3600),
    # pre-meals with no duration: the first runs to the next pre-meal, the second (the last of
    # the track) to the end of the data, midnight after the user's last day (day 27)
    at(22, 13, 32): override(PREMEAL, "preprandial", at(26, 13, 32), 100, 80.0, 100.0, None, has_factor=False),
    at(26, 13, 32): override(PREMEAL, "preprandial", at(28, 0, 0), 100, 80.0, 100.0, None, has_factor=False),
}


# ---------------------------------------------------------------------------
# Expected record counts (§7.1, §7.2)
# ---------------------------------------------------------------------------

def counts(records, sessions, with_start=None, no_duration=0, not_positive=0, kept=None, several=0):
    with_start = records if with_start is None else with_start
    return dict(records=records, records_with_start=with_start, records_with_no_readable_duration=no_duration,
                records_with_duration_not_positive=not_positive,
                records_with_start_and_duration=with_start - no_duration - not_positive,
                records_after_duplicates=sessions if kept is None else kept, sessions=sessions,
                sessions_of_several_records=several)


RECORD_COUNTS = {
    # 11 records: one with no time; of the 10 with a start, one in kilometers and one of 0 minutes;
    # the 8 left are 4 at day 2's 14:02 (one at 14:02:00.400, the same second) and 2 at day 4's,
    # so 4 after duplicates, 4 sessions
    "int_user_52": counts(11, 4, with_start=10, no_duration=1, not_positive=1, kept=4),
    # 7 records, no duplicate; 4 sessions, two of several records (day 2's chain of 3, day 6's pair)
    "int_user_53": counts(7, 4, kept=7, several=2),
    "int_user_54": counts(6, 6),
    "int_user_55": counts(12, 12),
    "int_user_56": counts(4, 4),
    "int_user_57": counts(3, 3),
    "int_user_58": counts(5, 5),
    "int_user_59": counts(2, 2),
    "int_user_60": counts(1, 1),
}


# Held back (MC, 2026-12-05): the exercise tables are built only with the insulin tables, since
# the session staging reads dosing_day_insulin_cohort.
assert not fixture.INSULIN_USERS_HELD_BACK, (
    "the insulin class users are held back (build_synthetic_bddp.INSULIN_USERS_HELD_BACK), so the test catalog "
    "holds no exercise table; set the flag False and rebuild with run_pipeline.main(spark) first")
assert set(EXERCISE_USERS) == set(fixture.EXERCISE_ARCHETYPES) == set(RECORD_COUNTS)
spark = run_pipeline.get_spark()

with run_pipeline.session(spark):
    tables = run_pipeline.TABLES

    def _of_exercise_users(key):
        frame = spark.table(tables[key]).toPandas()
        return frame[frame["_userId"].isin(EXERCISE_USERS)].copy()

    # ── The fixture's days: temporary-basal days only, never an autobolus day ───
    days = _of_exercise_users("dosing_day_insulin_cohort")
    assert set(days["_userId"]) == set(EXERCISE_USERS), sorted(set(days["_userId"]))
    assert not days["is_ab_day"].astype(bool).any(), "an exercise user has an autobolus day"
    assert days["dosing_strategy"].eq(TEMP_BASAL).all(), sorted(days["dosing_strategy"].unique())
    print("PASS: the exercise users' dosing days are temporary-basal days")

    # ── exercise_sessions ─────────────────────────────────────────────────
    sessions = _of_exercise_users("exercise_sessions")
    sessions["session_start"] = pd.to_datetime(sessions["session_start"])
    by_key = {(row["_userId"], row["session_start"]): row for _, row in sessions.iterrows()}
    assert len(by_key) == len(sessions), "one row per user and session start"
    assert set(by_key) == set(SESSIONS), (
        f"sessions not expected: {sorted(set(by_key) - set(SESSIONS))}; missing: {sorted(set(SESSIONS) - set(by_key))}")
    pinned = set().union(*(expected.keys() for expected in SESSIONS.values()))
    assert pinned <= set(sessions.columns), f"pinned columns not in exercise_sessions: {sorted(pinned - set(sessions.columns))}"
    for key, expected in SESSIONS.items():
        _check_row(f"session {key}", by_key[key], expected)
    population = {key for key, facts in SESSIONS.items() if facts["in_exercise_population"]}
    print(f"PASS: exercise_sessions, {len(SESSIONS)} sessions of {len(EXERCISE_USERS)} users "
          f"({len(population)} in the population), every column pinned")

    # ── exercise_overrides: int_user_55's overrides, effective ends, and kinds ─
    overrides = _of_exercise_users("exercise_overrides")
    overrides["override_time"] = pd.to_datetime(overrides["override_time"])
    of_55 = overrides[overrides["_userId"] == "int_user_55"].set_index("override_time")
    assert sorted(of_55.index) == sorted(OVERRIDES_55), (sorted(of_55.index), sorted(OVERRIDES_55))
    for start, expected in OVERRIDES_55.items():
        _check_row(f"int_user_55 override {start}", of_55.loc[start], expected)
    # the sleep record is not a Loop override; every other exercise user has one override per session
    assert len(overrides) == len(OVERRIDES_55) + 4 + 3, len(overrides)
    print(f"PASS: exercise_overrides, the tracks, effective ends, and kinds of int_user_55's {len(OVERRIDES_55)} overrides")

    # ── exercise_record_counts ────────────────────────────────────────────
    record_counts = _of_exercise_users("exercise_record_counts").set_index("_userId")
    assert sorted(record_counts.index) == sorted(RECORD_COUNTS), sorted(record_counts.index)
    every_user = spark.table(tables["exercise_record_counts"]).toPandas()
    assert set(every_user["_userId"]) == set(EXERCISE_USERS), "only the exercise users have workout records"
    for user, expected in RECORD_COUNTS.items():
        _check_row(f"record counts {user}", record_counts.loc[user], dict(expected, diagnosis_group="type1"))
    print("PASS: exercise_record_counts")

    # ── exercise_override_recording (data check 8.4a) ─────────────────────
    recording = spark.table(tables["exercise_override_recording"]).toPandas()
    recording = recording[recording["diagnosis_group"] == "type1"].set_index(["record_type", "version_class"])
    # only the exercise users write custom, pre-meal, and sleep records, and only int_user_57 a
    # preset on a day before Loop 3 (every other user's overrides are on Loop 3.2.0 days):
    # (records, users, records with no duration, records with settings)
    exact = {
        # int_user_55 day 6: 30 minutes, needs 80%
        ("custom", cc.EXERCISE_VERSION_LOOP_3): (1, 1, 0, 1),
        # int_user_55 days 10, 12, 14, 20 (one hour each) and 22, 26 (no duration); every one
        # has the pre-meal target 80-100
        ("preprandial", cc.EXERCISE_VERSION_LOOP_3): (6, 1, 2, 6),
        # int_user_55 day 16: one hour, no scale factor, no target
        ("sleep", cc.EXERCISE_VERSION_NOT_LOOP_TYPE): (1, 1, 0, 0),
        # int_user_57 day 2: one hour, needs 50%
        ("preset", cc.EXERCISE_VERSION_BEFORE_LOOP_3): (1, 1, 0, 1),
    }
    columns = ["records", "users", "records_with_no_duration", "records_with_settings"]
    for key, expected in exact.items():
        assert key in recording.index, (key, sorted(recording.index))
        assert tuple(int(recording.loc[key, column]) for column in columns) == expected, (
            key, recording.loc[key].to_dict())
    # every group's counts are counts of its records
    assert (recording["records_with_no_duration"] <= recording["records"]).all()
    assert (recording["records_with_settings"] <= recording["records"]).all()
    # int_user_57's day 4 has no dose (one hour, needs 50%); other users may have presets on such days
    no_day = recording.loc[("preset", cc.EXERCISE_VERSION_NO_DAY)]
    assert int(no_day["records"]) >= 1 and int(no_day["records_with_settings"]) >= 1, no_day.to_dict()
    # the types not from Loop carry no settings in the fixture
    not_loop = recording[recording.index.get_level_values("version_class") == cc.EXERCISE_VERSION_NOT_LOOP_TYPE]
    assert int(not_loop["records_with_settings"].sum()) == 0, not_loop
    assert not any(record_type in ("custom", "preprandial", "sleep") for record_type, _ in recording.index
                   if (record_type, _) not in exact), sorted(recording.index)
    print("PASS: exercise_override_recording")

    # ── glycemic_endpoints_exercise_sessions ──────────────────────────────
    endpoints = _of_exercise_users("glycemic_endpoints_exercise_sessions")
    endpoints["session_start"] = pd.to_datetime(endpoints["session_start"])
    by_window = {(row["_userId"], row["session_start"], row["window_name"]): row for _, row in endpoints.iterrows()}
    assert len(by_window) == len(endpoints), "one row per session and window"
    assert set(by_window) == set(ENDPOINTS), (
        f"windows not expected: {sorted(set(by_window) - set(ENDPOINTS))}; "
        f"missing: {sorted(set(ENDPOINTS) - set(by_window))}")
    for key, expected in ENDPOINTS.items():
        _check_row(f"endpoints {key}", by_window[key], expected)
    print(f"PASS: glycemic_endpoints_exercise_sessions, {len(ENDPOINTS)} windows (both windows of every "
          f"population session, none of a session outside it)")

    # ── exercise_glucose_trace ────────────────────────────────────────────
    trace = _of_exercise_users("exercise_glucose_trace")
    for (user, group), steps in TRACES.items():
        rows = trace[(trace["_userId"] == user) & (trace["exposure_group"] == group)].set_index("minutes_from_start")
        assert sorted(rows.index) == sorted(steps), (user, group, sorted(rows.index))
        for step, (mean, readings, sessions_in_step) in steps.items():
            _check_row(f"trace {user} {group} step {step}", rows.loc[step],
                       dict(mean_glucose=mean, readings=readings, sessions=sessions_in_step, diagnosis_group="type1"))
    # int_user_59's day 4 session window is not covered, so it is in no trace
    assert int(trace[trace["_userId"] == "int_user_59"]["sessions"].max()) == 1
    # every (user, group) of the trace has a covered population session of that group
    covered = {(user, SESSIONS[(user, start)]["exposure_group"]) for (user, start, window), facts in ENDPOINTS.items()
               if window == SESSION and facts["is_covered"]}
    assert set(zip(trace["_userId"], trace["exposure_group"])) == covered, sorted(set(zip(trace["_userId"], trace["exposure_group"])))
    print("PASS: exercise_glucose_trace")

print("\nAll integration assertions for the exercise staging tables passed.")

"""Cohort flow tables counted from a cohort table's criterion columns.

Execution plan 2026-10-27, Step 3 item 2: one flow table per analysis
population, counted from the staged cohort table's boolean columns so each
stage applies exactly the predicate the analysis applies, split by diagnosis
group (MC, 2026-10-29), and written for the corrected vintage beside the
issued one (item 3).

A flow is a list of stages. Each stage names itself, describes its criterion
in the words the report uses, and gives the criterion as a function of the
cohort frame returning a boolean Series. Stages are cumulative: a row counts
at a stage when it passes that stage and every stage before it. The counts
are users (distinct `_userId`) and units (rows: windows, activations,
segments) per diagnosis group, plus two totals, `all` (every group) and
`primary` (the type-1 cohort, cohort_constants.PRIMARY_DIAGNOSIS_GROUPS).

The functions are pure pandas so the offline test can pin them on a
hand-built frame (testing/analysis/test_cohort_flow.py).
"""

from collections import namedtuple

import pandas as pd

from .data_loading import DIAGNOSIS_GROUPS, PRIMARY_DIAGNOSIS_GROUPS
# The insulin class analysis: the staging's vocabulary, by way of the loaders.
from .data_loading import (
    DOSING_STRATEGY_AUTOBOLUS,
    DOSING_STRATEGY_TEMP_BASAL,
    INSULIN_BRANDS,
    WINDOW_INSULIN_BOTH_RAPID_ACTING,
    WINDOW_INSULIN_MULTIPLE,
    WINDOW_INSULIN_NOT_CONFIRMED,
    as_bool,
)

# A stage of a flow: the name a table prints, the criterion in words, and the
# criterion as a function of the cohort frame (a boolean Series).
Stage = namedtuple("Stage", ["name", "description", "criterion"])

# The two total columns beside the diagnosis groups.
ALL_GROUPS_LABEL = "all"
PRIMARY_LABEL = "primary"
GROUP_COLUMN = "diagnosis_group"
USER_COLUMN = "_userId"

# What a day of each dosing strategy of the insulin class analysis is called in a flow.
DOSING_STRATEGY_DAY_NAMES = {
    DOSING_STRATEGY_AUTOBOLUS: "autobolus day",
    DOSING_STRATEGY_TEMP_BASAL: "temp basal day",
}


def every_row(frame):
    """The first stage of a flow: every row of the cohort table."""
    return pd.Series(True, index=frame.index)


def count_flow(frame, stages, unit="rows"):
    """Count a cumulative flow over `frame`, one row per stage and group.

    Returns a long frame with columns `stage`, `description`, `group`,
    `n_users`, and `n_<unit>` (the rows passing), for every diagnosis group
    in DIAGNOSIS_GROUPS plus `all` and `primary`. A group with no rows at a
    stage has zeros, never a missing row, so the table's shape is fixed.
    """
    assert GROUP_COLUMN in frame.columns, f"the cohort frame carries no {GROUP_COLUMN}"
    assert USER_COLUMN in frame.columns, f"the cohort frame carries no {USER_COLUMN}"
    # A population counted in users has one count column, not two.
    unit_column = f"n_{unit}"
    columns = ["stage", "description", "group", "n_users"] + ([unit_column] if unit_column != "n_users" else [])
    keep = pd.Series(True, index=frame.index)
    rows = []
    for stage in stages:
        criterion = stage.criterion(frame).fillna(False).astype(bool)
        keep = keep & criterion
        passing = frame.loc[keep]
        memberships = [(ALL_GROUPS_LABEL, pd.Series(True, index=passing.index)),
                       (PRIMARY_LABEL, passing[GROUP_COLUMN].isin(PRIMARY_DIAGNOSIS_GROUPS))]
        memberships += [(group, passing[GROUP_COLUMN] == group) for group in DIAGNOSIS_GROUPS]
        for label, member in memberships:
            subset = passing.loc[member]
            rows.append({
                "stage": stage.name,
                "description": stage.description,
                "group": label,
                "n_users": int(subset[USER_COLUMN].nunique()),
                unit_column: int(len(subset)),
            })
    return pd.DataFrame(rows, columns=columns)


def widen_flow(long, value="n_users"):
    """One row per stage, one column per group, in flow order."""
    order = [ALL_GROUPS_LABEL, PRIMARY_LABEL, *DIAGNOSIS_GROUPS]
    stages = long.drop_duplicates("stage")[["stage", "description"]].reset_index(drop=True)
    wide = long.pivot(index="stage", columns="group", values=value).reindex(columns=order)
    wide = wide.reindex(stages["stage"]).reset_index()
    wide.insert(1, "description", stages["description"].values)
    wide.columns.name = None
    return wide


def side_by_side(current_long, issued_long, value="n_users", group=PRIMARY_LABEL):
    """One group's counts at every stage, corrected vintage beside the issued
    one, with the difference; a stage one vintage lacks is left blank.

    Execution plan Step 3 item 3: the flow shows what moved before any
    statistic is computed.
    """
    current = current_long.loc[current_long["group"] == group, ["stage", "description", value]]
    current = current.rename(columns={value: f"{value}_current"})
    if issued_long is None:
        current[f"{value}_issued"] = pd.NA
    else:
        issued = issued_long.loc[issued_long["group"] == group, ["stage", value]]
        issued = issued.rename(columns={value: f"{value}_issued"})
        current = current.merge(issued, on="stage", how="left")
    current[f"{value}_issued"] = current[f"{value}_issued"].astype("Int64")
    current["difference"] = (current[f"{value}_current"] - current[f"{value}_issued"]).astype("Int64")
    return current.reset_index(drop=True)


def assert_monotone(long, value="n_users"):
    """A flow only ever narrows: every group's count is non-increasing down
    the stages. A rise means a stage's criterion is not a subset of the
    previous ones, or the stages are out of order."""
    for group, counts in long.groupby("group", sort=False)[value]:
        values = counts.tolist()
        for previous, current in zip(values, values[1:]):
            assert current <= previous, f"flow not monotone for group {group}: {values}"


# ---------------------------------------------------------------------------
# The stages of each PLN-1001 population, from its cohort table's columns
# ---------------------------------------------------------------------------

def transition_stages(primary_gate=False):
    """The transition cohort's stages, in the order of the issued Table 6.3a.

    `primary_gate=True` inserts the "Type 1 diabetes" stage the issued table
    carries (the report's funnel narrows to the primary cohort there); the
    by-group flow leaves it out, since the groups are its columns.
    """
    stages = [
        Stage("Valid TB→AB transition segment",
              "At least the build's threshold of the 14 days of each period of the right kind "
              "(temp-basal days, then autobolus days; 12 for the primary build); staging age "
              "gate (> 6 y at segment start or DOB unknown)",
              every_row),
        Stage("Glycemic endpoints computed",
              "Segments with glycemic endpoints computed for ≥1 of the two 14-day periods "
              "(≥1 plausible CGM reading in the period)",
              lambda f: f["has_endpoints_seg1"] | f["has_endpoints_seg2"]),
        Stage("Analysis cohort gate",
              "Known Loop version below 3.4.0, or unknown version and segment ending before "
              "2024-07-13; age ≥ 6 y at segment start or unknown",
              lambda f: f["passes_loop_version_gate"] & f["passes_age_gate"]),
    ]
    if primary_gate:
        stages.append(Stage("Type 1 diabetes",
                            "Diagnosis group type 1 (a JAEB member whose profile reads LADA included)",
                            lambda f: f["is_primary_diagnosis"]))
    stages += [
        Stage("CGM coverage filter",
              "≥ 70% of expected 5-minute CGM samples in the 14-day period (≥ 2,822 plausible readings); "
              "segments keep counting here while ≥1 period survives",
              lambda f: (f["has_endpoints_seg1"] & f["passes_cgm_coverage_seg1"])
              | (f["has_endpoints_seg2"] & f["passes_cgm_coverage_seg2"])),
        Stage("Guardrail exclusion",
              "No guardrail violation in the pump settings in effect during the segment "
              "(NMA decision D54; the issued table checked the records dated within it)",
              lambda f: f["no_guardrail_violation_in_effect"]),
        Stage("Paired TB/AB halves",
              "Both the temp-basal and autobolus 14-day periods pass all per-period filters",
              lambda f: f["has_endpoints_seg1"] & f["passes_cgm_coverage_seg1"]
              & f["has_endpoints_seg2"] & f["passes_cgm_coverage_seg2"]),
        Stage("Final transition cohort",
              "One segment per user, the lowest segment rank among survivors",
              lambda f: f["is_best_window"]),
    ]
    return stages


def carbohydrate_stages():
    """Analysis 8-8's population: the transition cohort with carbohydrate data
    in both periods (cohort_constants.CARB_ENTRY_MIN_GRAMS to _MAX_GRAMS)."""
    return transition_stages() + [
        Stage("Carbohydrate data in both periods",
              "At least one plausible food entry (1 to 150 g) in each 14-day period",
              lambda f: f["has_carb_data_seg1"] & f["has_carb_data_seg2"]),
    ]


def activation_stages(ab_segment="seg2"):
    """The preset-activation population (8-2, 8-3, 8-4, IR-1), counted in
    activations; `ab_segment` picks which autobolus period pairs with the
    temp-basal period for the paired-outcome stages."""
    assert ab_segment in ("seg2", "seg3"), ab_segment
    return [
        Stage("Preset activations in the analyzed windows",
              "Every preset activation staged for a user's analyzed transition window, any period",
              every_row),
        Stage("Window in the transition cohort",
              "The window is the user's best-ranked window that passes every criterion of the comparison "
              "(Loop version, age, glucose coverage of both periods, pump settings)",
              lambda f: f["window_in_transition_cohort"]),
        Stage("Activation in the compared periods",
              f"The activation falls in the temp-basal period or the {ab_segment} autobolus period",
              lambda f: f["is_in_period_seg1"] | f[f"is_in_period_{ab_segment}"]),
        Stage("Starting glucose in range",
              "A plausible CGM reading within 30 minutes before activation between 70 and 180 mg/dL",
              lambda f: f["is_starting_glucose_in_range"]),
        Stage("Glucose coverage of the outcome window",
              "At least 70% of the readings the window would hold, from activation to two hours after its end",
              lambda f: f["passes_outcome_window_coverage"]),
        Stage("Preset valid by name in both periods",
              f"At least two activations of the preset name with glucose coverage of the outcome window "
              f"in the temp-basal period and in the {ab_segment} autobolus period",
              lambda f: f[f"is_valid_name_only_{ab_segment}"]),
    ]


def stable_stages():
    """Analysis 8-6's population. The pump-settings guardrail criterion is
    applied since 2026-12-03, asked of the settings in effect during the
    period; until then the flow showed it as a check 8-6 did not apply."""
    stages = [
        Stage("Stable-autobolus segment found",
              "The earliest 14-day window of autobolus days starting at least 30 days after the "
              "user's first autobolus day",
              every_row),
        Stage("Loop version gate",
              "Highest Loop version of the segment known and < 3.4.0, or unknown and the segment "
              "ending before 2024-07-13",
              lambda f: f["passes_loop_version_gate"]),
        Stage("Glycemic endpoints computed",
              "A glycemic-endpoints row for the segment (≥1 plausible CGM reading)",
              lambda f: f["has_endpoints"]),
        Stage("CGM coverage filter",
              "≥ 70% of expected 5-minute CGM samples in the 14-day segment (≥ 2,822 plausible readings)",
              lambda f: f["passes_cgm_coverage"]),
        Stage("Age gate",
              "Age ≥ 6 y at segment start or unknown",
              lambda f: f["passes_age_gate"]),
    ]
    stages.append(Stage("Pump settings within guardrails",
                        "No guardrail violation in the pump settings in effect during the segment",
                        lambda f: f["no_guardrail_violation_in_effect"]))
    stages.append(Stage("JAEB study linkage",
                        "The user carries a JAEB participant identifier (the socioeconomic hand-off)",
                        lambda f: f["is_jaeb_linked"]))
    return stages


def ab_day_stages(primary_gate=False):
    """The autobolus-day population of IR-1002 (IR-2 and IR-3), counted on
    ab_day_cohort's user-days: a user counts at a stage with at least one
    such day, the issued Table IR-2a's stages."""
    stages = [
        Stage("Loop users in extract",
              "Every user with a day in the day table",
              every_row),
    ]
    if primary_gate:
        stages.append(Stage("Type 1 diagnosis",
                            "Diagnosis group type 1 (a JAEB member whose profile reads LADA included)",
                            lambda f: f["is_primary_diagnosis"]))
    stages += [
        Stage("≥1 eligible AB day (AB × version/date × age × settings)",
              "An autobolus day (≥ 3 automated boluses) on a version- or date-eligible day at age ≥ 6, "
              "with the pump settings in effect within the guardrails",
              lambda f: f["is_eligible_ab_day"]),
        Stage("≥1 outcome-eligible (≥70% CGM-coverage) AB day",
              "An eligible AB day with ≥ 201 plausible CGM readings",
              lambda f: f["is_outcome_day"]),
    ]
    return stages


def dosing_day_insulin_stages(dosing_strategy, primary_gate=False):
    """The dosing days by insulin type of one dosing strategy (the insulin
    class analysis, Table 8.1a), counted on dosing_day_insulin_cohort's
    user-days: a user counts at a stage with at least one such day. The last
    stage is the population (`in_dosing_day_insulin_cohort`) for the strategy.

    `dosing_strategy` is DOSING_STRATEGY_AUTOBOLUS or
    DOSING_STRATEGY_TEMP_BASAL. `primary_gate=True` inserts the type 1 stage
    after the first, as ab_day_stages does for a report's flow.
    """
    assert dosing_strategy in DOSING_STRATEGY_DAY_NAMES, (
        f"unknown dosing strategy {dosing_strategy!r}; known: {tuple(DOSING_STRATEGY_DAY_NAMES)}"
    )
    day_name = DOSING_STRATEGY_DAY_NAMES[dosing_strategy]
    stages = [
        Stage(f"{day_name.capitalize()}s",
              f"Every {day_name} of a Loop user in the day table",
              lambda f: as_bool(f["is_dosing_day"]) & (f["dosing_strategy"] == dosing_strategy)),
    ]
    if primary_gate:
        stages.append(Stage("Type 1 diagnosis",
                            "Diagnosis group type 1 (a JAEB member whose profile reads LADA included)",
                            lambda f: as_bool(f["is_primary_diagnosis"])))
    stages += [
        Stage("Loop version criterion",
              "A day on a known Loop version below 3.4.0, or on an unknown version before 2024-07-13",
              lambda f: as_bool(f["is_version_eligible"])),
        Stage("Age criterion",
              "Age ≥ 6 y on the day, or unknown",
              lambda f: as_bool(f["is_age_eligible"])),
        Stage("Pump settings criterion",
              "The pump settings in effect on the day within the guardrails",
              lambda f: as_bool(f["is_settings_within_guardrails"])),
        Stage("Day coverage",
              "A day with ≥ 201 plausible CGM readings (≥ 70% of the day)",
              lambda f: as_bool(f["is_coverage_ok"])),
        Stage("A branded dose",
              "At least one dose of the day carries an insulin brand",
              lambda f: as_bool(f["has_branded_dose"])),
        Stage("A single brand",
              "The day's branded doses all carry one brand",
              lambda f: as_bool(f["is_single_brand_day"])),
        Stage("No inhaled dose",
              "No dose of an inhaled insulin on the day (the dosing days by insulin type)",
              lambda f: ~as_bool(f["has_inhaled_dose"])),
    ]
    return stages


def transition_insulin_stages(primary_gate=False):
    """The transition windows by insulin type (the insulin class analysis),
    counted on transition_insulin_cohort's windows. The first stage is the
    transition population (`in_transition_cohort`, one window per user) and
    the last is the population `in_transition_insulin_cohort`.

    The flow is cumulative, so it does not say how the windows that leave
    split between more than one brand and no confirmed type. The data checks
    table takes that from `window_insulin_type`, which gives every window of
    the transition population one value: a brand, the label of the two
    rapid-acting brands, the multiple word, or the not-confirmed word.
    count_window_insulin_types counts the windows and the users under each
    value. The windows under a brand or under the label of the two
    rapid-acting brands are the last stage of this flow, and the kinds add
    up to its first stage.
    """
    stages = [
        Stage("Transition population",
              "The user's best-ranked window that passes every criterion of the comparison",
              lambda f: as_bool(f["in_transition_cohort"])),
    ]
    if primary_gate:
        stages.append(Stage("Type 1 diagnosis",
                            "Diagnosis group type 1 (a JAEB member whose profile reads LADA included)",
                            lambda f: as_bool(f["is_primary_diagnosis"])))
    stages += [
        Stage("A single-brand day in the temp basal period",
              "At least one day of the temp basal period whose branded doses all carry one brand",
              lambda f: as_bool(f["has_single_brand_day_seg1"])),
        Stage("A single-brand day in both periods",
              "At least one such day in the autobolus period as well",
              lambda f: as_bool(f["has_single_brand_day_seg2"])),
        Stage("One insulin type",
              "The single-brand days of the window all carry the same brand, or the two rapid-acting brands "
              "and no other (the confirmed insulin type)",
              lambda f: as_bool(f["has_one_brand"]) | as_bool(f["has_both_rapid_acting_brands_only"])),
    ]
    return stages


def count_window_insulin_types(frame):
    """The windows of the transition population by `window_insulin_type`,
    for the data checks table: a partition, which a cumulative flow cannot
    count. Takes transition_insulin_cohort as a frame, every window.

    Returns a long frame with columns `window_insulin_type`, `group`,
    `n_users`, and `n_windows`, for each brand of INSULIN_BRANDS, then the
    label of the two rapid-acting brands, the multiple word, and the
    not-confirmed word, and for every diagnosis group
    plus `all` and `primary`. A value with no window has zeros, never a
    missing row. A value outside those raises.
    """
    values = list(INSULIN_BRANDS) + [WINDOW_INSULIN_BOTH_RAPID_ACTING, WINDOW_INSULIN_MULTIPLE, WINDOW_INSULIN_NOT_CONFIRMED]
    windows = frame.loc[as_bool(frame["in_transition_cohort"])]
    unknown = sorted(set(windows["window_insulin_type"].astype(str)) - set(values))
    assert not unknown, f"unknown window insulin type(s) {unknown}; known: {values}"
    memberships = [(ALL_GROUPS_LABEL, pd.Series(True, index=windows.index)),
                   (PRIMARY_LABEL, windows[GROUP_COLUMN].isin(PRIMARY_DIAGNOSIS_GROUPS))]
    memberships += [(group, windows[GROUP_COLUMN] == group) for group in DIAGNOSIS_GROUPS]
    rows = []
    for value in values:
        of_value = windows["window_insulin_type"] == value
        for label, member in memberships:
            subset = windows.loc[of_value & member]
            rows.append({
                "window_insulin_type": value,
                "group": label,
                "n_users": int(subset[USER_COLUMN].nunique()),
                "n_windows": int(len(subset)),
            })
    return pd.DataFrame(rows, columns=["window_insulin_type", "group", "n_users", "n_windows"])


def extreme_preset_stages():
    """IR-6's population, counted on extreme_preset_cohort's user-periods."""
    return [
        Stage("User-periods of extreme-preset users",
              "The three periods of every preset-cohort user with an extreme activation in the window",
              every_row),
        Stage("CGM present in the period",
              "At least one plausible CGM reading in the period",
              lambda f: f["has_cgm"]),
        Stage("CGM coverage filter",
              "≥ 70% of expected 5-minute CGM samples in the 14-day period (≥ 2,822 plausible readings)",
              lambda f: f["passes_cgm_coverage"]),
    ]


def dose_response_stages(series):
    """IR-6B's population for one series, counted on a frame of every candidate
    activation with the episode filters joined on (False where the activation
    did not survive filters 3 to 5): filters 1 and 3 to 7 of the plan."""
    return [
        Stage("Preset activations",
              "Every preset activation of the extract",
              every_row),
        Stage("In the series",
              f"Activation belongs to series {series}",
              lambda f: f[f"in_series_{series}"]),
        Stage("Single-activation day",
              "No other activation on the activation's calendar day",
              lambda f: f["pass_single_day"]),
        Stage("Window isolation",
              "The episode's window is disjoint from both neighbours' windows",
              lambda f: f["pass_isolation"]),
        Stage("Duration > 0",
              "The activation has a positive effective duration",
              lambda f: f["pass_duration"]),
        Stage("Starting glucose present",
              "A plausible CGM reading within 30 minutes before activation",
              lambda f: f["pass_start_bg"]),
        Stage("CGM coverage ≥ 70%",
              "Readings over the window reach 70% of the expected count",
              lambda f: f["pass_coverage"]),
    ]


def durability_stages():
    """Analysis 8-7's population, from autobolus_durability's columns."""
    return [
        Stage("Loop users with dosing data",
              "Every user with a day in the day table",
              every_row),
        Stage("Days below the Loop version limit",
              "At least one day with a known Loop version < 3.4.0, or an unknown version before "
              "2024-07-13; only these days are read below",
              lambda f: f["has_version_eligible_days"]),
        Stage("Adopted autobolus",
              "A 3-day window with ≥ 80% autobolus days",
              lambda f: f["is_adopted"]),
        Stage("Minimum follow-up",
              "≥ 56 days of data after adoption",
              lambda f: f["has_min_followup"]),
        Stage("Final period classifiable",
              "The final 28 days reach the dosing-coverage threshold, or a terminal drop-off "
              "anchors the final period",
              lambda f: f["has_final_coverage"]),
        Stage("Age gate",
              "Age ≥ 6 y at adoption or unknown",
              lambda f: f["is_age_eligible"]),
        Stage("JAEB study linkage",
              "The user carries a JAEB participant identifier (the subgroup hand-off)",
              lambda f: f["is_jaeb_linked"]),
    ]


# ---------------------------------------------------------------------------
# The exercise sessions (the exercise presets plan, Table 8.1a): the record
# steps of §7.1 from exercise_record_counts, the session steps of §7.2 and §7.3
# from exercise_sessions, and the two windows of §7.6 from the endpoints
# ---------------------------------------------------------------------------

# The unit each row of the exercise flow counts, beside its users.
EXERCISE_RECORDS_UNIT = "records"
EXERCISE_SESSIONS_UNIT = "sessions"

# §7.1: the columns of exercise_record_counts that split a user's records with a start by their
# duration. The three add up to the records with a start (a hard check of exercise_record_rows).
EXERCISE_RECORDS_WITH_START = "records_with_start"
EXERCISE_RECORDS_NO_READABLE_DURATION = "records_with_no_readable_duration"
EXERCISE_RECORDS_DURATION_NOT_POSITIVE = "records_with_duration_not_positive"
EXERCISE_RECORDS_WITH_START_AND_DURATION = "records_with_start_and_duration"
EXERCISE_DURATION_SPLIT = (EXERCISE_RECORDS_NO_READABLE_DURATION, EXERCISE_RECORDS_DURATION_NOT_POSITIVE,
                           EXERCISE_RECORDS_WITH_START_AND_DURATION)

# §7.1: the record steps, each with the user's records that pass it, read from the staging's
# per-user counts (a user counts at a step with at least one record). Each step removes one rule
# of §7.1: the start, then a readable duration, then a duration above zero, then the duplicates.
EXERCISE_RECORD_STEPS = [
    ("Workout records of the Loop users",
     "Every workout record of a Loop user in the device data",
     lambda counts: counts["records"]),
    ("With a start that parses",
     "The record's time parses",
     lambda counts: counts[EXERCISE_RECORDS_WITH_START]),
    ("With a readable duration",
     "A duration that parses, in seconds, minutes, or hours",
     lambda counts: counts[EXERCISE_RECORDS_WITH_START] - counts[EXERCISE_RECORDS_NO_READABLE_DURATION]),
    ("With a duration above zero",
     "A duration of more than zero",
     lambda counts: counts[EXERCISE_RECORDS_WITH_START_AND_DURATION]),
    ("After duplicate records are removed",
     "One record per user and start: the most recently created, then the longest, then the first name",
     lambda counts: counts["records_after_duplicates"]),
]
# The column of exercise_record_counts that counts each user's sessions; the sessions table must agree.
EXERCISE_RECORD_COUNT_SESSIONS = "sessions"

# The two window rows of Table 8.1a, counted on the population and not on each other.
EXERCISE_SESSION_WINDOW_COVERED = "is_session_window_covered"
EXERCISE_AFTER_WINDOW_COVERED = "is_after_window_covered"
EXERCISE_FIRST_AND_LAST_DATE_STAGE = "First and last session date"


def exercise_stages(primary_gate=False):
    """The session steps of Table 8.1a (§7.2 and §7.3), counted on exercise_sessions' rows. The
    last of the four criteria is the population (`in_exercise_population`). `primary_gate=True`
    adds the type 1 step the report's table carries; the by-group flow leaves it out, as
    transition_stages does."""
    stages = [
        Stage("Sessions, after overlapping records are merged",
              "A user's records whose times overlap are one session; records that only touch stay apart",
              every_row),
        Stage("Within the duration criterion",
              "The session lasts from 20 to 240 minutes, both included",
              lambda f: as_bool(f["passes_duration"])),
        Stage("On an eligible dosing day",
              "The session's day (the UTC date of its start) is an eligible temp-basal or autobolus day",
              lambda f: as_bool(f["is_eligible_dosing_day"])),
        Stage("On a day of Loop with override recording",
              "The session's day has a Loop version of 3.0.0 or later",
              lambda f: as_bool(f["is_override_recording_day"])),
        Stage("Isolated from an earlier session",
              "No other session of the user ends in the 120 minutes before the start",
              lambda f: as_bool(f["is_isolated"])),
    ]
    if primary_gate:
        stages.append(Stage("Analysis population (type 1 diagnosis)",
                            "Diagnosis group type 1, with or without a LADA label",
                            lambda f: as_bool(f["is_primary_diagnosis"])))
    return stages


def exercise_window_stages():
    """The two window rows of Table 8.1a (§7.6), each counted on the population alone: the
    session window covered, and the after window covered and analyzed. Each is a stage list of
    one, so that count_flow counts it on the population without the other."""
    return [
        [Stage("With a covered session window",
               "The session window holds at least 70% of the readings its length would hold",
               lambda f: as_bool(f[EXERCISE_SESSION_WINDOW_COVERED]))],
        [Stage("With a covered and analyzed after window",
               "No session and no override starts in the 120 minutes after the session, and those "
               "minutes hold at least 70% of their readings",
               lambda f: as_bool(f[EXERCISE_AFTER_WINDOW_COVERED]) & as_bool(f["is_after_window_analyzed"]))],
    ]


def _group_memberships(frame):
    """(label, boolean Series) for `all`, `primary`, and each diagnosis group, as count_flow cuts them."""
    memberships = [(ALL_GROUPS_LABEL, pd.Series(True, index=frame.index)),
                   (PRIMARY_LABEL, frame[GROUP_COLUMN].isin(PRIMARY_DIAGNOSIS_GROUPS))]
    return memberships + [(group, frame[GROUP_COLUMN] == group) for group in DIAGNOSIS_GROUPS]


def exercise_record_rows(record_counts):
    """The record steps of Table 8.1a from exercise_record_counts (one row per Loop user with a
    workout record): at each step of EXERCISE_RECORD_STEPS, the sum of the users' counts and the
    users with at least one record, for every diagnosis group plus `all` and `primary`.

    Returns a long frame with columns `stage`, `description`, `group`, `n_users`, and `n_records`.

    Hard check: each user's records with no readable duration, with a duration of zero or less, and
    with a duration above zero add up to the user's records with a start.
    """
    assert GROUP_COLUMN in record_counts.columns, f"the record counts carry no {GROUP_COLUMN}"
    numeric = record_counts.copy()
    for column in ("records", EXERCISE_RECORDS_WITH_START, *EXERCISE_DURATION_SPLIT, "records_after_duplicates"):
        numeric[column] = pd.to_numeric(numeric[column], errors="coerce").fillna(0)

    # Hard check: the duration split of §7.1 accounts for every record with a start.
    split_total = sum(numeric[column] for column in EXERCISE_DURATION_SPLIT)
    users_off = int((split_total != numeric[EXERCISE_RECORDS_WITH_START]).sum())
    assert users_off == 0, (
        f"{users_off} user(s) whose records with no readable duration, with a duration of zero or less, and with "
        f"a duration above zero do not add up to their records with a start; re-stage exercise_record_counts"
    )

    rows = []
    for name, description, step_count in EXERCISE_RECORD_STEPS:
        counts = step_count(numeric)
        for label, member in _group_memberships(record_counts):
            rows.append({"stage": name, "description": description, "group": label,
                         "n_users": int(((counts > 0) & member).sum()),
                         f"n_{EXERCISE_RECORDS_UNIT}": int(counts[member].sum())})
    return pd.DataFrame(rows, columns=["stage", "description", "group", "n_users", f"n_{EXERCISE_RECORDS_UNIT}"])


def _as_units(long, unit):
    """A flow's long frame with its count column renamed to `n_units` and the unit named."""
    out = long.rename(columns={f"n_{unit}": "n_units"})
    out.insert(3, "unit", unit)
    return out


def exercise_flow(sessions, record_counts, primary_gate=False):
    """Table 8.1a as a long frame, one row per step and group: the record steps, the session
    steps (exercise_stages), the two window rows counted on the population, and the first and
    last session date of the population.

    `sessions` is every row of exercise_sessions (every diagnosis group), with the two window
    columns EXERCISE_SESSION_WINDOW_COVERED and EXERCISE_AFTER_WINDOW_COVERED attached to the
    sessions of the population (False elsewhere); `record_counts` is exercise_record_counts.

    Columns: `stage`, `description`, `group`, `unit` (records or sessions), `n_users`,
    `n_units`, `first_session_date`, and `last_session_date` (on the date row only).

    Hard checks: the sessions the record counts give each group are the sessions table's own
    rows, and the record and session steps never widen (assert_monotone).
    """
    record_rows = exercise_record_rows(record_counts)
    stages = exercise_stages(primary_gate)
    session_rows = count_flow(sessions, stages, unit=EXERCISE_SESSIONS_UNIT)

    # Hard check: the two staged tables agree on every group's sessions.
    staged_sessions = pd.to_numeric(record_counts[EXERCISE_RECORD_COUNT_SESSIONS], errors="coerce").fillna(0)
    for label, member in _group_memberships(record_counts):
        first_stage = session_rows[(session_rows["stage"] == stages[0].name) & (session_rows["group"] == label)]
        counted = int(first_stage[f"n_{EXERCISE_SESSIONS_UNIT}"].iloc[0])
        assert int(staged_sessions[member].sum()) == counted, (
            f"group {label}: the record counts give {int(staged_sessions[member].sum())} session(s) and the "
            f"sessions table holds {counted}; re-stage the two tables from the same build"
        )

    cumulative = pd.concat([_as_units(record_rows, EXERCISE_RECORDS_UNIT),
                            _as_units(session_rows, EXERCISE_SESSIONS_UNIT)], ignore_index=True)
    assert_monotone(cumulative, value="n_users")
    assert_monotone(cumulative, value="n_units")

    # The population: the sessions passing every session step. The window rows and the dates are its.
    keep = pd.Series(True, index=sessions.index)
    for stage in stages:
        keep = keep & stage.criterion(sessions).fillna(False).astype(bool)
    population = sessions.loc[keep]
    window_rows = [_as_units(count_flow(population, window_stage, unit=EXERCISE_SESSIONS_UNIT),
                             EXERCISE_SESSIONS_UNIT)
                   for window_stage in exercise_window_stages()]
    days = pd.to_datetime(population["session_day"])
    date_rows = []
    for label, member in _group_memberships(population):
        of_group = days[member]
        date_rows.append({"stage": EXERCISE_FIRST_AND_LAST_DATE_STAGE,
                          "description": "The earliest and the latest day of a session of the population",
                          "group": label, "unit": EXERCISE_SESSIONS_UNIT,
                          "n_users": int(population.loc[member, USER_COLUMN].nunique()),
                          "n_units": int(member.sum()),
                          "first_session_date": of_group.min().date().isoformat() if len(of_group) else None,
                          "last_session_date": of_group.max().date().isoformat() if len(of_group) else None})
    return pd.concat([cumulative, *window_rows, pd.DataFrame(date_rows)], ignore_index=True)

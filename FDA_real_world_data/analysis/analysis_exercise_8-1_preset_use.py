"""Analysis 1 of the exercise presets plan (draft 1, 2026-12-07, §8.1): preset use during
exercise, and the data checks of §8.4.

How often a preset is in effect at the start of an exercise session, is started during it, or
ended shortly before it, and the insulin needs, glucose target, and timing of those presets.
Descriptive only: counts, shares, medians, and interquartile ranges; no test (§8.1).

Inputs, each through analysis/utils/data_loading.py, which re-derives the sessions table's
population, after-window, and exposure-group columns from their evidence and refuses a table
that disagrees:
  dev.fda_510k_rwd.exercise_sessions                     one row per session, every session read
  dev.fda_510k_rwd.glycemic_endpoints_exercise_sessions  the coverage of both windows (Table 8.1a)
  dev.fda_510k_rwd.exercise_record_counts                the record steps of Table 8.1a and 8.4a
  dev.fda_510k_rwd.exercise_override_recording           data check 8.4a

Sessions: every session of the population (§7.3), covered or not; the analysis population is
the type 1 diagnosis groups (cohort_constants.PRIMARY_DIAGNOSIS_GROUPS), and Tables 8.1a and
8.1b are repeated for each diagnosis series in the appendix files.

Hard checks (the run halts on failure): the loaders' re-derivations; every session of the
population has the endpoints of both windows; the record counts and the sessions table agree on
every group's sessions, each user's records with a start are split in full by their duration,
and the flow never widens (utils.cohort_flow.exercise_flow); every override recording row has a
version class the staging writes (cohort_constants.EXERCISE_VERSION_*); every file
of WRITTEN_FILES is written; no user identifier column in any written file.

Outputs: outputs/exercise/analysis_8_1/, the files of WRITTEN_FILES. The folder is emptied first.
"""
import os
import shutil
from typing import Dict

import matplotlib.pyplot as plt
import numpy as np
import pandas as pd
from matplotlib.patches import Rectangle

from analysis_rfai_insulin_class_outcomes import write_csv
from utils.cohort_flow import (
    ALL_GROUPS_LABEL,
    EXERCISE_RECORDS_DURATION_NOT_POSITIVE,
    EXERCISE_RECORDS_NO_READABLE_DURATION,
    EXERCISE_RECORDS_WITH_START,
    EXERCISE_RECORDS_WITH_START_AND_DURATION,
    exercise_flow,
    exercise_stages,
)
from utils.constants import COLORS_ACCENT, COLORS_PRIMARY, FONT
from utils.data_loading import (
    DOSING_STRATEGY_AUTOBOLUS,
    DOSING_STRATEGY_TEMP_BASAL,
    EXERCISE_ACTIVITY_ORDER,
    EXERCISE_DURATION_BANDS,
    EXERCISE_EARLY_START_MINUTES,
    EXERCISE_GROUP_AT_START,
    EXERCISE_GROUP_ENDED_BEFORE,
    EXERCISE_GROUP_STARTED_DURING,
    EXERCISE_GROUPS,
    EXERCISE_MAXIMUM_MINUTES,
    EXERCISE_MINIMUM_MINUTES,
    EXERCISE_NAME_CLASS_CUSTOM,
    EXERCISE_NAME_CLASS_EXERCISE,
    EXERCISE_NAME_CLASS_OTHER,
    EXERCISE_OVERRIDE_TYPES,
    EXERCISE_OVERRIDE_TYPES_NOT_LOOP,
    EXERCISE_VERSION_BEFORE_LOOP_3,
    EXERCISE_VERSION_CLASSES,
    EXERCISE_VERSION_NOT_LOOP_TYPE,
    LOOP_3_MIN_VERSION_INT,
    PRIMARY_DIAGNOSIS_GROUPS,
    as_bool,
    load_exercise_endpoints,
    load_exercise_override_recording,
    load_exercise_record_counts,
    load_exercise_sessions,
    prepare_exercise_sessions,
)
from utils.diagnosis_series import DIAGNOSIS_SERIES, MIN_USERS_PER_SERIES, tables_by_diagnosis_series
from utils.exercise import (
    NEEDS_BAND_FIRST,
    NEEDS_BANDS,
    SMALL_SUBGROUP_MINIMUM_USERS,
    TARGET_BAND_SECOND,
    TARGET_BAND_THIRD,
    TARGET_BANDS,
    attach_window_coverage,
    insulin_needs_band,
    target_midpoint_band,
    withhold_small_subgroups,
)
from utils.statistics import mean_t_interval, summarize_distribution

# ---------------------------------------------------------------------------
# Constants (the exercise presets plan, §7.4, §7.5, §8.1, §8.4)
# ---------------------------------------------------------------------------
OUTPUT_DIR = "outputs/exercise/analysis_8_1"
FIGURE_DPI = 300                                   # STYLE.md §4
USER_COLUMN = "_userId"

# The dosing strategies in the house order: temporary basal, then autobolus (STYLE.md §4).
DOSING_STRATEGIES = (DOSING_STRATEGY_TEMP_BASAL, DOSING_STRATEGY_AUTOBOLUS)
# §7.4: the kinds of a preset or custom override; a pre-meal override is never in the first three groups.
PRESET_KINDS = (EXERCISE_NAME_CLASS_EXERCISE, EXERCISE_NAME_CLASS_OTHER, EXERCISE_NAME_CLASS_CUSTOM)
# §7.5: the three groups whose preset is described, each with the prefix of its columns in the
# sessions table and its timing measures (column, label as Table 8.1d prints it).
DESCRIBED_GROUPS = [
    (EXERCISE_GROUP_AT_START, "at_start_",
     [("at_start_lead_minutes", "Lead time before the start (minutes)"),
      ("at_start_share_of_session", "Share of the session in effect")]),
    (EXERCISE_GROUP_STARTED_DURING, "during_",
     [("during_share_of_session", "Share of the session in effect"),
      ("during_minutes_from_start", "Minutes from the start"),
      ("during_share_elapsed", "Share of the session elapsed")]),
    (EXERCISE_GROUP_ENDED_BEFORE, "before_",
     [("before_minutes_ended_before_start", "Minutes from the end to the session's start")]),
]
# Figure 8.1b: the bins of the histogram of a preset's start relative to the session's start, in
# minutes. A start further away is counted in the first or the last bin (a display choice).
TIMING_BIN_MINUTES = 15
TIMING_RANGE_MINUTES = (-240, 240)

STATISTIC_COLUMNS = ["share", "mean", "sd", "median", "q1", "q3"]

WRITTEN_FILES = [
    "table_8_1a_population_flow.csv",
    "table_8_1a_by_diagnosis_group.csv",
    "table_8_1b_sessions_by_exposure_group.csv",
    "table_8_1b_by_diagnosis_group.csv",
    "table_8_1c_use_by_user.csv",
    "table_8_1d_settings_and_timing.csv",
    "table_8_4a_data_checks.csv",
    "figure_8_1a_settings_at_start.csv",
    "figure_8_1a_settings_at_start.png",
    "figure_8_1b_preset_start_times.png",
]


# ---------------------------------------------------------------------------
# Table 8.1a: population flow
# ---------------------------------------------------------------------------

FLOW_COLUMNS = ["stage", "description", "unit", "n_units", "n_users", "first_session_date", "last_session_date"]


def table_8_1a(sessions_with_coverage: pd.DataFrame, record_counts: pd.DataFrame) -> pd.DataFrame:
    """Table 8.1a: the report's flow, every diagnosis group up to the population, then the type 1
    step, the two window rows, and the first and last session date of the type 1 population."""
    flow = exercise_flow(sessions_with_coverage, record_counts, primary_gate=True)
    return flow.loc[flow["group"] == ALL_GROUPS_LABEL, FLOW_COLUMNS].reset_index(drop=True)


def table_8_1a_by_diagnosis_series(sessions_with_coverage: pd.DataFrame, record_counts: pd.DataFrame) -> pd.DataFrame:
    """Table 8.1a once per diagnosis series (the appendix): the flow of the series' sessions and
    records, with no type 1 step. A series of fewer than MIN_USERS_PER_SERIES users in its
    population is marked not drawn; a flow is counts only, so its rows are kept."""
    tables = []
    for label, groups in DIAGNOSIS_SERIES:
        flow = exercise_flow(sessions_with_coverage[sessions_with_coverage["diagnosis_group"].isin(groups)],
                             record_counts[record_counts["diagnosis_group"].isin(groups)], primary_gate=False)
        flow = flow.loc[flow["group"] == ALL_GROUPS_LABEL, FLOW_COLUMNS].reset_index(drop=True)
        population_users = int(flow.loc[flow["stage"] == exercise_stages()[-1].name, "n_users"].iloc[0])
        flow.insert(0, "Series", label)
        flow.insert(1, "Groups", " + ".join(groups))
        flow.insert(2, "Drawn", int(population_users >= MIN_USERS_PER_SERIES))
        tables.append(flow)
    return pd.concat(tables, ignore_index=True)


# ---------------------------------------------------------------------------
# Table 8.1b: sessions by exposure group
# ---------------------------------------------------------------------------

def _strata(population: pd.DataFrame):
    """The strata of Table 8.1b: every session, each dosing strategy, each activity type, and each
    duration band, in the plan's order."""
    strata = [("overall", "every session", population)]
    strata += [("dosing strategy", strategy, population[population["dosing_strategy"] == strategy])
               for strategy in DOSING_STRATEGIES]
    strata += [("activity type", activity, population[population["activity_type"] == activity])
               for activity in EXERCISE_ACTIVITY_ORDER]
    strata += [("duration band", band, population[population["duration_band"] == band])
               for band in EXERCISE_DURATION_BANDS]
    return strata


def table_8_1b(population: pd.DataFrame) -> pd.DataFrame:
    """Table 8.1b: for each exposure group of §7.5, within each stratum, the sessions, their share
    of the stratum's sessions, and the users with at least one. A group of fewer than
    SMALL_SUBGROUP_MINIMUM_USERS users keeps its counts and withholds its share."""
    rows = []
    for stratum_kind, stratum, sessions in _strata(population):
        for group in EXERCISE_GROUPS:
            of_group = sessions[sessions["exposure_group"] == group]
            rows.append({"stratum_kind": stratum_kind, "stratum": stratum, "group": group,
                         "n_sessions": int(len(of_group)),
                         "share": len(of_group) / len(sessions) if len(sessions) else np.nan,
                         "n_users": int(of_group[USER_COLUMN].nunique())})
    table = pd.DataFrame(rows, columns=["stratum_kind", "stratum", "group", "n_sessions", "share", "n_users"])
    return withhold_small_subgroups(table, ["share"])


# ---------------------------------------------------------------------------
# Table 8.1c: preset use by user
# ---------------------------------------------------------------------------

def table_8_1c(population: pd.DataFrame) -> pd.DataFrame:
    """Table 8.1c: the users, those with a session with a preset at the start and with a preset at
    the start or started during (counts and shares of the users), and each user's share of
    sessions with a preset at the start as a per-user observation (mean and standard deviation,
    median and quartiles). Fewer than SMALL_SUBGROUP_MINIMUM_USERS users withholds every statistic."""
    at_start = population["exposure_group"] == EXERCISE_GROUP_AT_START
    at_start_or_during = population["exposure_group"].isin([EXERCISE_GROUP_AT_START, EXERCISE_GROUP_STARTED_DURING])
    per_user = population.assign(at_start=at_start, at_start_or_during=at_start_or_during).groupby(USER_COLUMN).agg(
        sessions=("at_start", "size"), at_start=("at_start", "sum"), at_start_or_during=("at_start_or_during", "sum"))
    users = int(len(per_user))
    with_at_start = int((per_user["at_start"] > 0).sum())
    with_either = int((per_user["at_start_or_during"] > 0).sum())
    share_of_sessions = per_user["at_start"] / per_user["sessions"]
    interval, distribution = mean_t_interval(share_of_sessions), summarize_distribution(share_of_sessions)
    rows = [
        {"measure": "Users", "n_users": users},
        {"measure": "Users with a session with a preset at the start", "n_users": with_at_start,
         "share": with_at_start / users if users else np.nan},
        {"measure": "Users with a session with a preset at the start or started during", "n_users": with_either,
         "share": with_either / users if users else np.nan},
        {"measure": "Share of a user's sessions with a preset at the start", "n_users": users,
         "mean": interval["mean"], "sd": interval["sd"], "median": distribution["median"],
         "q1": distribution["q1"], "q3": distribution["q3"]},
    ]
    table = pd.DataFrame(rows, columns=["measure", "n_users", *STATISTIC_COLUMNS])
    table["population_users"] = users
    return withhold_small_subgroups(table, STATISTIC_COLUMNS, users_column="population_users").drop(
        columns="population_users")


# ---------------------------------------------------------------------------
# Table 8.1d: settings and timing of the presets
# ---------------------------------------------------------------------------

def _distribution_row(values: pd.Series, **labels) -> Dict:
    distribution = summarize_distribution(values)
    return {**labels, "n_values": distribution["n"], "median": distribution["median"],
            "q1": distribution["q1"], "q3": distribution["q3"]}


def table_8_1d(population: pd.DataFrame) -> pd.DataFrame:
    """Table 8.1d: for each of the first three groups of §7.5 and each kind of override (§7.4),
    the sessions and users; the insulin needs (median and quartiles, and the share in each band
    of §7.9); the share with an own target; the target bounds of those with one; the programmed
    duration in hours of those with one; and the group's timing measures (DESCRIBED_GROUPS).
    A group and kind of fewer than SMALL_SUBGROUP_MINIMUM_USERS users keeps its counts."""
    rows = []
    for group, prefix, timing in DESCRIBED_GROUPS:
        of_group = population[population["exposure_group"] == group]
        for kind in PRESET_KINDS:
            sessions = of_group[of_group[f"{prefix}kind"] == kind]
            n_sessions = int(len(sessions))
            head = {"group": group, "kind": kind, "n_sessions": n_sessions,
                    "n_users": int(sessions[USER_COLUMN].nunique())}
            needs = pd.to_numeric(sessions[f"{prefix}insulin_needs_percent"], errors="coerce")
            own_target = as_bool(sessions[f"{prefix}has_own_target"])
            with_target = sessions[own_target]
            bands = insulin_needs_band(needs)
            rows.append({**head, "measure": "Sessions (users)"})
            rows.append(_distribution_row(needs, **head, measure="Insulin needs (%)"))
            for band in NEEDS_BANDS:
                rows.append({**head, "measure": f"Insulin needs band: {band}",
                             "share": float((bands == band).sum()) / n_sessions if n_sessions else np.nan})
            rows.append({**head, "measure": "Share with an own target",
                         "share": float(own_target.sum()) / n_sessions if n_sessions else np.nan})
            rows.append(_distribution_row(with_target[f"{prefix}target_low_mgdl"], **head,
                                          measure="Target lower bound (mg/dL)"))
            rows.append(_distribution_row(with_target[f"{prefix}target_high_mgdl"], **head,
                                          measure="Target upper bound (mg/dL)"))
            rows.append(_distribution_row(sessions[f"{prefix}programmed_hours"], **head,
                                          measure="Recorded duration (hours)"))
            for column, label in timing:
                rows.append(_distribution_row(sessions[column], **head, measure=label))
    table = pd.DataFrame(rows, columns=["group", "kind", "measure", "n_sessions", "n_users", "n_values",
                                        "share", "median", "q1", "q3"])
    return withhold_small_subgroups(table, ["share", "median", "q1", "q3"])


# ---------------------------------------------------------------------------
# Table 8.4a: data checks
# ---------------------------------------------------------------------------

def _two_scopes(frame: pd.DataFrame, measure) -> Dict:
    """A measure of every diagnosis group and of the type 1 groups."""
    primary = frame[frame["diagnosis_group"].isin(PRIMARY_DIAGNOSIS_GROUPS)]
    return {"value_all_groups": measure(frame), "value_primary": measure(primary)}


def _sum_of(column):
    return lambda frame: int(pd.to_numeric(frame[column], errors="coerce").fillna(0).sum())


def _difference_of(first, second):
    return lambda frame: _sum_of(first)(frame) - _sum_of(second)(frame)


def _count_where(criterion):
    return lambda frame: int(criterion(frame).sum())


def data_checks(every_session: pd.DataFrame, record_counts: pd.DataFrame,
                override_recording: pd.DataFrame) -> pd.DataFrame:
    """Table 8.4a (§8.4): the hard checks that passed, then the counts the report gives beside the
    tables, for every diagnosis group and for the type 1 groups. Each session count is of the
    criterion alone, not of a flow. `every_session` is every row of exercise_sessions with the
    window coverage columns (attach_window_coverage)."""
    rows = [{"kind": "Hard check", "check": check, "value_all_groups": "passed", "value_primary": "passed"}
            for check in ("The population, after-window, and exposure-group columns agree with their evidence",
                          "Every session of the population has the endpoints of both windows",
                          "The record counts and the sessions table agree on every group's sessions",
                          "Each user's records with a start are split in full by their duration",
                          "Every override recording row has a known Loop version class",
                          "No user identifier column in any written file")]

    def add(kind, check, frame, measure):
        rows.append({"kind": kind, "check": check, **_two_scopes(frame, measure)})

    # Read: the record counts. Do: the records each rule of §7.1 leaves out, and the merging of §7.2.
    add("Workout records", "Records left out: a start that does not parse", record_counts,
        _difference_of("records", EXERCISE_RECORDS_WITH_START))
    add("Workout records", "Records left out: no duration, a value that does not parse, or a unit other than "
                           "seconds, minutes, or hours", record_counts, _sum_of(EXERCISE_RECORDS_NO_READABLE_DURATION))
    add("Workout records", "Records left out: a duration of zero or less", record_counts,
        _sum_of(EXERCISE_RECORDS_DURATION_NOT_POSITIVE))
    add("Workout records", "Duplicate records removed (same user and start)", record_counts,
        _difference_of(EXERCISE_RECORDS_WITH_START_AND_DURATION, "records_after_duplicates"))
    add("Workout records", "Records merged into another record's session", record_counts,
        _difference_of("records_after_duplicates", "sessions"))
    add("Workout records", "Sessions holding more than one record", record_counts, _sum_of("sessions_of_several_records"))

    # Read: every session. Do: each criterion of §7.3 alone.
    duration = lambda f: pd.to_numeric(f["duration_minutes"], errors="coerce")  # noqa: E731
    version = lambda f: pd.to_numeric(f["loop_version_int"], errors="coerce").fillna(0)  # noqa: E731
    add("Sessions", f"Sessions shorter than {EXERCISE_MINIMUM_MINUTES} minutes", every_session,
        _count_where(lambda f: duration(f) < EXERCISE_MINIMUM_MINUTES))
    add("Sessions", f"Sessions longer than {EXERCISE_MAXIMUM_MINUTES} minutes", every_session,
        _count_where(lambda f: duration(f) > EXERCISE_MAXIMUM_MINUTES))
    add("Sessions", "Sessions on a day that is not an eligible dosing day", every_session,
        _count_where(lambda f: ~as_bool(f["is_eligible_dosing_day"])))
    add("Sessions", "of which on a day with no row in the day table", every_session,
        _count_where(lambda f: ~as_bool(f["is_eligible_dosing_day"]) & ~as_bool(f["is_day_in_day_table"])))
    add("Sessions", "Sessions on a day of a known Loop version before 3.0.0", every_session,
        _count_where(lambda f: as_bool(f["is_day_in_day_table"]) & (version(f) > 0)
                     & (version(f) < LOOP_3_MIN_VERSION_INT)))
    add("Sessions", "Sessions on a day with no Loop version record", every_session,
        _count_where(lambda f: as_bool(f["is_day_in_day_table"]) & (version(f) == 0)))
    add("Sessions", "Sessions not isolated from an earlier session", every_session,
        _count_where(lambda f: ~as_bool(f["is_isolated"])))

    # Read: the override records by the Loop version of their day. Do: check every row's version
    # class against the staging's labels, then count the records by type and version class; a
    # record before Loop 3.0.0 is flagged for review before the analysis is read (§8.4).
    loop_types = override_recording[override_recording["record_type"].isin(EXERCISE_OVERRIDE_TYPES)]
    not_loop = override_recording[override_recording["record_type"].isin(EXERCISE_OVERRIDE_TYPES_NOT_LOOP)]
    unknown_classes = sorted((set(loop_types["version_class"].astype(str)) - set(EXERCISE_VERSION_CLASSES))
                             | (set(not_loop["version_class"].astype(str)) - {EXERCISE_VERSION_NOT_LOOP_TYPE}))
    assert not unknown_classes, (
        f"exercise_override_recording carries unknown version class(es) {unknown_classes}; known: "
        f"{EXERCISE_VERSION_CLASSES} for the Loop types and {EXERCISE_VERSION_NOT_LOOP_TYPE!r} for the others"
    )
    for record_type in EXERCISE_OVERRIDE_TYPES:
        for version_class in EXERCISE_VERSION_CLASSES:
            of_class = lambda f, t=record_type, v=version_class: f[(f["record_type"] == t) & (f["version_class"] == v)]  # noqa: E731
            add("Override recording", f"Override records of type {record_type}, {version_class}", loop_types,
                lambda f, select=of_class: _sum_of("records")(select(f)))
    before_loop_3 = _two_scopes(loop_types, lambda f: _sum_of("records")(f[f["version_class"] == EXERCISE_VERSION_BEFORE_LOOP_3]))
    review = "Review" if before_loop_3["value_all_groups"] > 0 else "Diagnostic"
    rows.append({"kind": review, "check": "Override records on a day before Loop 3.0.0 (above zero is reviewed "
                                          "before the analysis is read)", **before_loop_3})
    if review == "Review":
        print("  REVIEW: override records on days before Loop 3.0.0 (data check 8.4a)")
    # Do: the records with no duration, which run to the next override of their track or the end
    # of the data (§7.4), by type.
    for record_type in EXERCISE_OVERRIDE_TYPES:
        add("Override recording", f"Override records of type {record_type} with no duration", loop_types,
            lambda f, t=record_type: _sum_of("records_with_no_duration")(f[f["record_type"] == t]))
    for record_type in EXERCISE_OVERRIDE_TYPES_NOT_LOOP:
        add("Override types not analyzed", f"Records of type {record_type}", not_loop,
            lambda f, t=record_type: _sum_of("records")(f[f["record_type"] == t]))
    # Do: the records of those types that carry insulin needs or a target. They are left out as
    # carrying no settings (§7.4); above zero is reviewed before the analysis is read.
    with_settings = _two_scopes(not_loop, _sum_of("records_with_settings"))
    settings_review = "Review" if with_settings["value_all_groups"] > 0 else "Diagnostic"
    rows.append({"kind": settings_review, "check": "Records of the types not analyzed that carry insulin needs or a "
                                                   "target (above zero is reviewed before the analysis is read)",
                 **with_settings})
    if settings_review == "Review":
        print("  REVIEW: override records of a type not analyzed carry settings (data check 8.4a)")

    # Read: the sessions of the population. Do: the override types not analyzed, the clock
    # check, the after windows, the coverage, and the sessions per user in each group.
    population = every_session[as_bool(every_session["in_exercise_population"])]
    add("Override types not analyzed",
        "Sessions of the population with such a record from the lookback before the start to the end",
        population, _count_where(lambda f: pd.to_numeric(f["not_loop_override_records"], errors="coerce").fillna(0) > 0))
    add("Clock check", f"Sessions with a preset started during them within {EXERCISE_EARLY_START_MINUTES} minutes "
                       f"of the start", population,
        _count_where(lambda f: (f["exposure_group"] == EXERCISE_GROUP_STARTED_DURING) & as_bool(f["during_started_early"])))
    add("After windows", "Sessions whose after window is not analyzed", population,
        _count_where(lambda f: ~as_bool(f["is_after_window_analyzed"])))
    add("After windows", "of which another session starts in it", population,
        _count_where(lambda f: ~as_bool(f["has_no_session_after"])))
    add("After windows", "of which an override starts in it", population,
        _count_where(lambda f: as_bool(f["has_override_start_after"])))
    add("Coverage", "Sessions whose session window is not covered", population,
        _count_where(lambda f: ~as_bool(f["is_session_window_covered"])))
    add("Coverage", "Sessions whose after window is not covered", population,
        _count_where(lambda f: ~as_bool(f["is_after_window_covered"])))
    for group in EXERCISE_GROUPS:
        per_user = lambda f, g=group: f[f["exposure_group"] == g].groupby(USER_COLUMN).size()  # noqa: E731
        for statistic, read in (("median", lambda s: s.median()), ("first quartile", lambda s: s.quantile(0.25)),
                                ("third quartile", lambda s: s.quantile(0.75)), ("maximum", lambda s: s.max())):
            add("Sessions per user", f"{group}: {statistic}", population,
                lambda f, p=per_user, r=read: float(r(p(f))) if len(p(f)) else np.nan)
    return pd.DataFrame(rows, columns=["kind", "check", "value_all_groups", "value_primary"])


# ---------------------------------------------------------------------------
# Figures 8.1a and 8.1b
# ---------------------------------------------------------------------------

def figure_8_1a_counts(population: pd.DataFrame) -> pd.DataFrame:
    """Figure 8.1a's data: the sessions with a preset at the start and their users in each pair of
    an insulin needs band and a target band (§7.9), every pair listed."""
    at_start = population[population["exposure_group"] == EXERCISE_GROUP_AT_START]
    bands = pd.DataFrame({
        "needs_band": insulin_needs_band(at_start["at_start_insulin_needs_percent"]).to_numpy(),
        "target_band": target_midpoint_band(at_start["at_start_has_own_target"], at_start["at_start_target_low_mgdl"],
                                            at_start["at_start_target_high_mgdl"]).to_numpy(),
        USER_COLUMN: at_start[USER_COLUMN].to_numpy()})
    rows = []
    for target_band in TARGET_BANDS:
        for needs_band in NEEDS_BANDS:
            cell = bands[(bands["needs_band"] == needs_band) & (bands["target_band"] == target_band)]
            rows.append({"target_band": target_band, "needs_band": needs_band, "n_sessions": int(len(cell)),
                         "n_users": int(cell[USER_COLUMN].nunique())})
    return pd.DataFrame(rows)


# The band pairs that hold the reference setting (§7.9): insulin needs of 15 to 35% fall in the
# first needs band, and a target from 120-130 to 140-150 mg/dL has a midpoint from 125 to 145.
REFERENCE_CELLS = [(NEEDS_BAND_FIRST, TARGET_BAND_SECOND), (NEEDS_BAND_FIRST, TARGET_BAND_THIRD)]


def figure_8_1a(counts: pd.DataFrame, path: str) -> None:
    """Figure 8.1a: the sessions with a preset at the start in each band pair, the count printed in
    every cell and the cell shaded only where it holds at least SMALL_SUBGROUP_MINIMUM_USERS users;
    the band pairs that hold the reference setting outlined."""
    fig, ax = plt.subplots(figsize=(12, 6.5))
    largest = max(int(counts["n_sessions"].max()), 1)
    for row, target_band in enumerate(TARGET_BANDS):
        for column, needs_band in enumerate(NEEDS_BANDS):
            cell = counts[(counts["target_band"] == target_band) & (counts["needs_band"] == needs_band)].iloc[0]
            drawn = cell["n_users"] >= SMALL_SUBGROUP_MINIMUM_USERS
            shade = 0.15 + 0.85 * cell["n_sessions"] / largest if drawn else 0.0
            ax.add_patch(Rectangle((column, row), 1, 1, facecolor=COLORS_PRIMARY, alpha=shade,
                                   edgecolor="#CCCCCC", lw=0.8))
            ax.text(column + 0.5, row + 0.5, f"{int(cell['n_sessions'])}", ha="center", va="center",
                    fontsize=FONT["annotation"], color="black" if drawn else "#888888")
    for needs_band, target_band in REFERENCE_CELLS:
        ax.add_patch(Rectangle((NEEDS_BANDS.index(needs_band), TARGET_BANDS.index(target_band)), 1, 1,
                               fill=False, edgecolor=COLORS_ACCENT, lw=3))
    ax.set_xlim(0, len(NEEDS_BANDS))
    ax.set_ylim(0, len(TARGET_BANDS))
    ax.set_xticks(np.arange(len(NEEDS_BANDS)) + 0.5)
    ax.set_xticklabels(NEEDS_BANDS, fontsize=FONT["tick"], rotation=20, ha="right")
    ax.set_yticks(np.arange(len(TARGET_BANDS)) + 0.5)
    ax.set_yticklabels(TARGET_BANDS, fontsize=FONT["tick"])
    ax.set_xlabel("Insulin needs of the preset", fontsize=FONT["axis_label"])
    ax.set_ylabel("Midpoint of the preset's own target", fontsize=FONT["axis_label"])
    # no title in the image: the caption carries it (MC, 2026-12-08)
    fig.savefig(path, dpi=FIGURE_DPI, bbox_inches="tight")
    plt.close(fig)


# Figure 8.1b: for each of the first three groups of §7.5, the column of the sessions table that
# times its preset's start and the sign that puts it on the figure's axis (negative before the
# session's start): the lead time and the minutes started before the start count back from it,
# the minutes from the start of a preset started during count forward.
PRESET_START_COLUMNS = [
    (EXERCISE_GROUP_AT_START, "at_start_lead_minutes", -1),
    (EXERCISE_GROUP_STARTED_DURING, "during_minutes_from_start", 1),
    (EXERCISE_GROUP_ENDED_BEFORE, "before_minutes_started_before_start", -1),
]


def preset_start_minutes(population: pd.DataFrame) -> Dict[str, pd.DataFrame]:
    """Figure 8.1b's data: the start of each preset of the first three groups of §7.5 relative to
    the session's start, in minutes, negative before it (PRESET_START_COLUMNS)."""
    starts = {}
    for group, column, sign in PRESET_START_COLUMNS:
        of_group = population[population["exposure_group"] == group]
        starts[group] = pd.DataFrame({
            USER_COLUMN: of_group[USER_COLUMN].to_numpy(),
            "minutes": sign * pd.to_numeric(of_group[column], errors="coerce").to_numpy()})
    return starts


def figure_8_1b(starts: Dict[str, pd.DataFrame], path: str) -> None:
    """Figure 8.1b: a histogram of the preset start relative to the session's start for each group,
    one panel per group on a shared axis and shared bins of TIMING_BIN_MINUTES (panels, because the
    presets at the start and those ended before it both start before the session); a start beyond
    TIMING_RANGE_MINUTES falls in the end bin. A group of fewer than SMALL_SUBGROUP_MINIMUM_USERS
    users is not drawn, and its panel says so."""
    low, high = TIMING_RANGE_MINUTES
    edges = np.arange(low, high + TIMING_BIN_MINUTES, TIMING_BIN_MINUTES)
    fig, axes = plt.subplots(len(starts), 1, figsize=(12, 3.2 * len(starts)), sharex=True)
    for ax, (group, frame) in zip(np.atleast_1d(axes), starts.items()):
        users = int(frame[USER_COLUMN].nunique())
        minutes = frame["minutes"].dropna()
        if users < SMALL_SUBGROUP_MINIMUM_USERS:
            ax.text(0.5, 0.5, f"Fewer than {SMALL_SUBGROUP_MINIMUM_USERS} users: not drawn", transform=ax.transAxes,
                    ha="center", va="center", fontsize=FONT["annotation"], color="#888888")
        else:
            ax.hist(minutes.clip(low, high - 1e-9), bins=edges, color=COLORS_PRIMARY, edgecolor="white")
        ax.axvline(0, color="#888888", ls=":", lw=1.5, zorder=0)
        ax.set_title(f"{group} ({len(minutes)} presets, {users} users)", fontsize=FONT["axis_label"], loc="left")
        ax.set_ylabel("Presets", fontsize=FONT["axis_label"])
        ax.tick_params(axis="both", labelsize=FONT["tick"])
    np.atleast_1d(axes)[-1].set_xlabel("Preset start relative to the session's start (minutes; negative before it)",
                                       fontsize=FONT["axis_label"])
    np.atleast_1d(axes)[-1].set_xlim(low, high)
    # no title in the image: the caption carries it (MC, 2026-12-08)
    fig.savefig(path, dpi=FIGURE_DPI, bbox_inches="tight")
    plt.close(fig)


# ---------------------------------------------------------------------------
# The analysis on loaded frames
# ---------------------------------------------------------------------------

def analyze(every_session: pd.DataFrame, every_window: pd.DataFrame, record_counts: pd.DataFrame,
            override_recording: pd.DataFrame) -> Dict[str, pd.DataFrame]:
    """Every table, from frames the loaders admitted:

      every_session        every row of exercise_sessions, every diagnosis group
                           (prepare_exercise_sessions with predicate None)
      every_window         the endpoints of every window of the population, every diagnosis group
                           (prepare_exercise_endpoints with analyzed_only False)
      record_counts        exercise_record_counts
      override_recording   exercise_override_recording

    Pure pandas, so the offline test runs it on hand-built frames.
    """
    # Read: every session and the coverage of its windows. Do: attach the coverage and select the
    # population. Produce: the population of every diagnosis group and of the type 1 groups.
    sessions = attach_window_coverage(every_session, every_window)
    population_all_groups = sessions[as_bool(sessions["in_exercise_population"])]
    population = population_all_groups[population_all_groups["diagnosis_group"].isin(PRIMARY_DIAGNOSIS_GROUPS)]
    print(f"  population: {len(population)} session(s) of {population[USER_COLUMN].nunique()} type 1 user(s)")

    print("\n2. Table 8.1a: population flow...")
    tables = {"table_8_1a_population_flow": table_8_1a(sessions, record_counts),
              "table_8_1a_by_diagnosis_group": table_8_1a_by_diagnosis_series(sessions, record_counts)}

    print("\n3. Tables 8.1b to 8.1d...")
    tables["table_8_1b_sessions_by_exposure_group"] = table_8_1b(population)
    (tables["table_8_1b_by_diagnosis_group"],) = tables_by_diagnosis_series(
        population_all_groups, lambda frame: (table_8_1b(frame),),
        lambda frame: (table_8_1b(frame).to_dict("records"),), user_column=USER_COLUMN)
    tables["table_8_1c_use_by_user"] = table_8_1c(population)
    tables["table_8_1d_settings_and_timing"] = table_8_1d(population)
    tables["figure_8_1a_settings_at_start"] = figure_8_1a_counts(population)

    print("\n4. Table 8.4a: data checks...")
    tables["table_8_4a_data_checks"] = data_checks(sessions, record_counts, override_recording)
    return tables


def produce_outputs(every_session: pd.DataFrame, every_window: pd.DataFrame, record_counts: pd.DataFrame,
                    override_recording: pd.DataFrame, output_dir: str) -> Dict[str, pd.DataFrame]:
    """The tables (analyze), written to the analysis's own folder, emptied first (STYLE.md §5),
    and the figures. Hard check: the folder holds exactly the files of WRITTEN_FILES."""
    tables = analyze(every_session, every_window, record_counts, override_recording)
    shutil.rmtree(output_dir, ignore_errors=True)
    os.makedirs(output_dir)
    print("\n5. Writing the tables and the figures...")
    for name, table in tables.items():
        write_csv(table, output_dir, f"{name}.csv")
    population = every_session[as_bool(every_session["in_exercise_population"])
                               & every_session["diagnosis_group"].isin(PRIMARY_DIAGNOSIS_GROUPS)]
    figure_8_1a(tables["figure_8_1a_settings_at_start"], os.path.join(output_dir, "figure_8_1a_settings_at_start.png"))
    figure_8_1b(preset_start_minutes(population), os.path.join(output_dir, "figure_8_1b_preset_start_times.png"))
    written = sorted(os.listdir(output_dir))
    assert written == sorted(WRITTEN_FILES), f"the files written and WRITTEN_FILES differ on {sorted(set(written) ^ set(WRITTEN_FILES))}"
    return tables


# ---------------------------------------------------------------------------
# Main
# ---------------------------------------------------------------------------

def run_analysis(spark, output_dir: str = None) -> Dict[str, pd.DataFrame]:
    output_dir = output_dir or OUTPUT_DIR
    print("=" * 60)
    print("Exercise presets, Analysis 1: preset use during exercise (and data check 8.4a)")
    print("=" * 60)

    # Read: every session (the flow counts them all), the endpoints of the population's windows,
    # and the two count tables, every diagnosis group, each through its loader.
    print("\n1. Loading the sessions, the endpoints, and the count tables (every diagnosis group)...")
    every_session = load_exercise_sessions(spark, diagnosis_groups=None, predicate=None)
    population = prepare_exercise_sessions(every_session, diagnosis_groups=None, label="exercise population")
    every_window = load_exercise_endpoints(spark, population, analyzed_only=False)
    record_counts = load_exercise_record_counts(spark)
    override_recording = load_exercise_override_recording(spark)

    tables = produce_outputs(every_session, every_window, record_counts, override_recording, output_dir)
    print("\n" + "=" * 60)
    print(f"Analysis complete: {output_dir}")
    print("=" * 60)
    return tables


def run_in_databricks(spark):
    return run_analysis(spark)


if __name__ == "__main__":
    run_in_databricks(spark)  # type: ignore[name-defined]  # noqa: F821  (the Databricks notebook global)

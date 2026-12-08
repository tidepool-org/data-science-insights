"""The per-user machinery of the exercise presets analyses (the exercise presets plan, draft 1,
2026-12-07): the per-user observations of §7.8, the pairing of two groups of sessions within a
user, the reference setting and the bands of §7.9, the small-subgroup rule of §8.5, and the
tables and models the three analyses share (analysis_exercise_8-1_preset_use.py,
analysis_exercise_8-2_outcomes_with_and_without_presets.py, and
analysis_exercise_8-3_reference_setting.py), so each statistic has one implementation.

Every function takes pandas frames and needs no Spark. The windows frame they read is the one
utils.data_loading.prepare_exercise_endpoints returns: one row per session and window, the
session's columns beside the window's endpoints. add_session_values adds the session-level
values the per-user observations are built from.

Tested by testing/analysis/test_exercise_per_user.py and test_exercise_reference_setting.py.
"""

from collections import namedtuple

import numpy as np
import pandas as pd

from .data_loading import (
    EXERCISE_ACTIVITY_ORDER,
    EXERCISE_GROUP_AT_START,
    EXERCISE_GROUP_NONE,
    EXERCISE_NEEDS_BAND_FIRST_UPPER_PERCENT,
    EXERCISE_NEEDS_BAND_SECOND_UPPER_PERCENT,
    EXERCISE_NEEDS_BAND_THIRD_UPPER_PERCENT,
    EXERCISE_NEEDS_UNCHANGED_PERCENT,
    EXERCISE_PAIR_MINIMUM_SESSIONS,
    EXERCISE_REFERENCE_NARROW_NEEDS_HIGH_PERCENT,
    EXERCISE_REFERENCE_NARROW_NEEDS_LOW_PERCENT,
    EXERCISE_REFERENCE_NARROW_TARGET_HIGH_MAXIMUM_MGDL,
    EXERCISE_REFERENCE_NARROW_TARGET_HIGH_MINIMUM_MGDL,
    EXERCISE_REFERENCE_NARROW_TARGET_LOW_MAXIMUM_MGDL,
    EXERCISE_REFERENCE_NARROW_TARGET_LOW_MINIMUM_MGDL,
    EXERCISE_REFERENCE_NEEDS_HIGH_PERCENT,
    EXERCISE_REFERENCE_NEEDS_LOW_PERCENT,
    EXERCISE_REFERENCE_TARGET_HIGH_MAXIMUM_MGDL,
    EXERCISE_REFERENCE_TARGET_HIGH_MINIMUM_MGDL,
    EXERCISE_REFERENCE_TARGET_LOW_MAXIMUM_MGDL,
    EXERCISE_REFERENCE_TARGET_LOW_MINIMUM_MGDL,
    EXERCISE_SESSION_KEY,
    EXERCISE_TARGET_BAND_FIRST_MGDL,
    EXERCISE_TARGET_BAND_SECOND_MGDL,
    EXERCISE_TARGET_BAND_THIRD_MGDL,
    EXERCISE_WINDOW_AFTER,
    EXERCISE_WINDOW_COLUMN,
    EXERCISE_WINDOW_SESSION,
    as_bool,
)
from .diagnosis_series import MIN_USERS_PER_SERIES
from .statistics import (
    compute_paired_statistics,
    fit_random_intercept,
    hodges_lehmann_ci,
    mean_t_interval,
    summarize_distribution,
)

# ---------------------------------------------------------------------------
# Constants
# ---------------------------------------------------------------------------

USER_COLUMN = "_userId"
USER_KEYS = (USER_COLUMN,)
# §8.5: a group, band, or comparison with fewer users reports its counts and withholds its other
# statistics. The house minimum of the by-group outputs (utils/diagnosis_series.py), the same 5.
SMALL_SUBGROUP_MINIMUM_USERS = MIN_USERS_PER_SERIES
MINUTES_PER_HOUR = 60.0
# §7.4: the target bounds are mg/dL rounded to one decimal; a midpoint of two such bounds has at
# most two decimals. The classification rounds to these so a sum of two decimals that lands a
# rounding error below a band edge is read at the edge.
TARGET_DECIMALS = 1
TARGET_MIDPOINT_DECIMALS = 2

# The endpoints of a window (§7.7) in the order of the outcome tables (the order of analysis
# 8-1, then the three endpoints added for exercise): (column, label as the table shells print it).
ENDPOINTS = [
    ("tir", "Time in range (%)"),
    ("tbr", "Time below range (%)"),
    ("tbr_very_low", "Time below the very low threshold (%)"),
    ("hypo_events_per_hour", "Hypoglycemic events per hour"),
    ("tar", "Time above range (%)"),
    ("tar_very_high", "Time above the very high threshold (%)"),
    ("mean_glucose", "Mean glucose (mg/dL)"),
    ("lowest_glucose", "Lowest glucose (mg/dL)"),
    ("share_below_range", "Share of sessions with a reading below range"),
    ("change_in_glucose", "Change in glucose (mg/dL)"),
]
# §7.7: the endpoint of the session window only.
SESSION_WINDOW_ONLY_ENDPOINTS = ("change_in_glucose",)
# The session's own measures the outcome tables carry beside the endpoints (§7.6; Table 8.2a).
SESSION_DESCRIPTORS = [
    ("starting_glucose", "Starting glucose (mg/dL)"),
    ("carbohydrate_grams", "Carbohydrate before and during (g)"),
]
SESSION_DURATION = ("duration_minutes", "Session duration (minutes)")
# The two pooled endpoints of §7.8: the events over the hours of the windows, and the sessions
# with a reading below range over the sessions. Every other value is the mean of the sessions'.
POOLED_ENDPOINTS = ("hypo_events_per_hour", "share_below_range")
MEAN_COLUMNS = ([column for column, _ in ENDPOINTS if column not in POOLED_ENDPOINTS]
                + [column for column, _ in SESSION_DESCRIPTORS] + [SESSION_DURATION[0]])

# The rows of an outcome table that count and do not compare.
USERS_ROW = ("users", "Users (pairs)")
SESSIONS_ROW = ("sessions", "Sessions per user")

# §7.9: the setting groups of the sessions with a preset at the start.
SETTING_AT_REFERENCE = "at the reference setting"
SETTING_NEEDS_ONLY = "insulin needs only"
SETTING_TARGET_ONLY = "target only"
SETTING_OTHER = "other settings"
SETTING_GROUPS = (SETTING_AT_REFERENCE, SETTING_NEEDS_ONLY, SETTING_TARGET_ONLY, SETTING_OTHER)
# §7.9: a session with a pre-meal override in effect at some time in its session window is in no
# setting group and no band, because while a pre-meal override runs Loop uses the pre-meal range as
# the target in place of the preset's (Loop, LoopCore/LoopSettings.swift,
# effectiveGlucoseTargetRangeSchedule). Table 8.3a counts these sessions in a row of their own.
SETTING_PREMEAL_IN_SESSION = "pre-meal override during the session"
PREMEAL_IN_SESSION_COLUMN = "has_premeal_in_session"

# §7.9: the bounds of the reference setting, inclusive, and of the narrower sensitivity analysis.
ReferenceBounds = namedtuple("ReferenceBounds", ["needs_low", "needs_high", "target_low_minimum",
                                                 "target_low_maximum", "target_high_minimum", "target_high_maximum"])
REFERENCE_BOUNDS = ReferenceBounds(
    EXERCISE_REFERENCE_NEEDS_LOW_PERCENT, EXERCISE_REFERENCE_NEEDS_HIGH_PERCENT,
    EXERCISE_REFERENCE_TARGET_LOW_MINIMUM_MGDL, EXERCISE_REFERENCE_TARGET_LOW_MAXIMUM_MGDL,
    EXERCISE_REFERENCE_TARGET_HIGH_MINIMUM_MGDL, EXERCISE_REFERENCE_TARGET_HIGH_MAXIMUM_MGDL)
NARROW_REFERENCE_BOUNDS = ReferenceBounds(
    EXERCISE_REFERENCE_NARROW_NEEDS_LOW_PERCENT, EXERCISE_REFERENCE_NARROW_NEEDS_HIGH_PERCENT,
    EXERCISE_REFERENCE_NARROW_TARGET_LOW_MINIMUM_MGDL, EXERCISE_REFERENCE_NARROW_TARGET_LOW_MAXIMUM_MGDL,
    EXERCISE_REFERENCE_NARROW_TARGET_HIGH_MINIMUM_MGDL, EXERCISE_REFERENCE_NARROW_TARGET_HIGH_MAXIMUM_MGDL)

# §7.9: the insulin needs bands, whole percents, labelled from the constants.
NEEDS_BAND_FIRST = f"{EXERCISE_NEEDS_BAND_FIRST_UPPER_PERCENT}% or less"
NEEDS_BAND_SECOND = f"above {EXERCISE_NEEDS_BAND_FIRST_UPPER_PERCENT}% to {EXERCISE_NEEDS_BAND_SECOND_UPPER_PERCENT}%"
NEEDS_BAND_THIRD = f"above {EXERCISE_NEEDS_BAND_SECOND_UPPER_PERCENT}% to {EXERCISE_NEEDS_BAND_THIRD_UPPER_PERCENT}%"
NEEDS_BAND_FOURTH = f"above {EXERCISE_NEEDS_BAND_THIRD_UPPER_PERCENT}% to below {EXERCISE_NEEDS_UNCHANGED_PERCENT}%"
NEEDS_BAND_UNCHANGED = f"{EXERCISE_NEEDS_UNCHANGED_PERCENT}%"
NEEDS_BAND_ABOVE = f"above {EXERCISE_NEEDS_UNCHANGED_PERCENT}%"
NEEDS_BANDS = (NEEDS_BAND_FIRST, NEEDS_BAND_SECOND, NEEDS_BAND_THIRD, NEEDS_BAND_FOURTH, NEEDS_BAND_UNCHANGED,
               NEEDS_BAND_ABOVE)

# §7.9: the bands of the own target's midpoint, and the band of a preset with no own target.
TARGET_BAND_FIRST = f"below {EXERCISE_TARGET_BAND_FIRST_MGDL} mg/dL"
TARGET_BAND_SECOND = f"{EXERCISE_TARGET_BAND_FIRST_MGDL} to below {EXERCISE_TARGET_BAND_SECOND_MGDL} mg/dL"
TARGET_BAND_THIRD = f"{EXERCISE_TARGET_BAND_SECOND_MGDL} to below {EXERCISE_TARGET_BAND_THIRD_MGDL} mg/dL"
TARGET_BAND_FOURTH = f"{EXERCISE_TARGET_BAND_THIRD_MGDL} mg/dL or above"
TARGET_BAND_NONE = "no own target"
TARGET_BANDS = (TARGET_BAND_FIRST, TARGET_BAND_SECOND, TARGET_BAND_THIRD, TARGET_BAND_FOURTH, TARGET_BAND_NONE)

# The columns with_setting_groups adds, and the preset columns of the sessions table they read.
SETTING_GROUP_COLUMN = "setting_group"
NEEDS_BAND_COLUMN = "needs_band"
TARGET_BAND_COLUMN = "target_band"
AT_START_PRESET_COLUMNS = ("at_start_insulin_needs_percent", "at_start_has_own_target",
                           "at_start_target_low_mgdl", "at_start_target_high_mgdl")

# §8.2 supporting model: the fixed effects beside the compared groups, and the two models.
MODEL_ADJUSTMENT_FACTORS = ("activity_type", "duration_band", "dosing_strategy")
MODEL_WITHOUT_STARTING_GLUCOSE = "without starting glucose"
MODEL_WITH_STARTING_GLUCOSE = "with starting glucose"
MODELS = [(MODEL_WITHOUT_STARTING_GLUCOSE, ()), (MODEL_WITH_STARTING_GLUCOSE, ("starting_glucose",))]

# The statistics a table withholds below SMALL_SUBGROUP_MINIMUM_USERS (the counts stay).
PARAMETRIC_COLUMNS = ["first_mean", "first_sd", "first_ci_low", "first_ci_high",
                      "second_mean", "second_sd", "second_ci_low", "second_ci_high",
                      "difference_mean", "difference_sd", "difference_ci_low", "difference_ci_high",
                      "p_paired_t", "p_shapiro_wilk"]
NONPARAMETRIC_COLUMNS = ["first_median", "first_q1", "first_q3", "second_median", "second_q1", "second_q3",
                         "difference_median", "difference_q1", "difference_q3",
                         "hodges_lehmann", "hodges_lehmann_ci_low", "hodges_lehmann_ci_high", "p_wilcoxon"]
DESCRIPTIVE_COLUMNS = ["mean", "sd", "median", "q1", "q3", "share"]
MODEL_COLUMNS = ["estimate", "ci_low", "ci_high", "p_value"]


# ---------------------------------------------------------------------------
# Session values and per-user observations (§7.7, §7.8)
# ---------------------------------------------------------------------------

def endpoints_of_window(window):
    """The endpoints of a window's outcome table: every endpoint for the session window, and
    every one but the change in glucose for the after window (§7.7)."""
    assert window in (EXERCISE_WINDOW_SESSION, EXERCISE_WINDOW_AFTER), f"unknown window {window!r}"
    if window == EXERCISE_WINDOW_SESSION:
        return list(ENDPOINTS)
    return [endpoint for endpoint in ENDPOINTS if endpoint[0] not in SESSION_WINDOW_ONLY_ENDPOINTS]


def add_session_values(windows):
    """The session-level values of each window (§7.7), on a copy:

      window_hours          the window's length in hours (the denominator of the event rate)
      hypo_events_per_hour  the window's events over its hours (the models' session value)
      share_below_range     1 when the window holds a reading below 70 mg/dL, 0 when not
      change_in_glucose     the ending glucose less the starting glucose, on the session window
                            when both exist; missing on the after window and otherwise

    The numeric columns the per-user observations read are made numeric.
    """
    out = windows.copy()
    numeric = ["window_minutes", "hypo_events", "ending_glucose", *MEAN_COLUMNS]
    for column in [c for c in numeric if c in out.columns and c != "change_in_glucose"]:
        out[column] = pd.to_numeric(out[column], errors="coerce")
    out["window_hours"] = out["window_minutes"] / MINUTES_PER_HOUR
    out["hypo_events_per_hour"] = out["hypo_events"] / out["window_hours"]
    below = out["has_reading_below_range"]
    out["share_below_range"] = np.where(below.isna(), np.nan, as_bool(below).astype(float))
    is_session_window = out[EXERCISE_WINDOW_COLUMN] == EXERCISE_WINDOW_SESSION
    out["change_in_glucose"] = (out["ending_glucose"] - out["starting_glucose"]).where(is_session_window)
    return out


def _check_one_window_per_key(windows, keys):
    """A user's sessions are counted once: within each key, the windows of one name."""
    if EXERCISE_WINDOW_COLUMN in keys or windows.empty:
        return
    names = windows.groupby(list(keys))[EXERCISE_WINDOW_COLUMN].nunique()
    assert int(names.max()) <= 1, (
        "per-user observations over more than one window: select one window, or key by the window"
    )


def per_user_observations(windows, keys=USER_KEYS):
    """§7.8: one row per key (a user, or a user and a stratum), indexed by the keys.

    `windows` is the session-level frame (add_session_values) of the sessions compared, one
    window: the covered windows, and for the after window the analyzed ones. Every session counts
    once, whatever its length.

      sessions              the sessions behind the values
      <endpoint>            the mean over the sessions of the session's value, a session with no
                            value left out (change in glucose, starting glucose)
      hypo_events_per_hour  pooled: the events of the windows over the hours of the windows
      share_below_range     pooled: the sessions with a reading below range over the sessions
    """
    keys = list(keys)
    _check_one_window_per_key(windows, keys)
    grouped = windows.groupby(keys, sort=True)
    observations = grouped[MEAN_COLUMNS].mean()
    observations["sessions"] = grouped.size()
    observations["window_hours"] = grouped["window_hours"].sum()
    observations["hypo_events"] = grouped["hypo_events"].sum()
    observations["hypo_events_per_hour"] = observations["hypo_events"] / observations["window_hours"]
    observations["sessions_below_range"] = grouped["share_below_range"].sum()
    observations["share_below_range"] = observations["sessions_below_range"] / observations["sessions"]
    return observations


# A paired comparison's per-user observations: two frames on the same index (the keys).
Pairs = namedtuple("Pairs", ["first", "second"])


def pair_groups(windows, group_column, first, second, keys=USER_KEYS, minimum_sessions=EXERCISE_PAIR_MINIMUM_SESSIONS):
    """§7.8: the per-user observations of two groups of sessions, paired within the key.

    A key (a user, or a user and a stratum such as the activity type) enters the pair when it
    has at least `minimum_sessions` sessions in `windows` in each group. `windows` holds one
    window, already restricted to the sessions the comparison admits; `group_column` names the
    column whose values `first` and `second` are. The difference of a pair is first less second.
    """
    observed = []
    for group in (first, second):
        of_group = per_user_observations(windows[windows[group_column] == group], keys)
        observed.append(of_group[of_group["sessions"] >= minimum_sessions])
    common = observed[0].index.intersection(observed[1].index).sort_values()
    return Pairs(observed[0].loc[common], observed[1].loc[common])


def _users_of(index):
    """The user of each entry of a per-user index (a user, or a user and a stratum)."""
    if isinstance(index, pd.MultiIndex):
        return pd.Index(index.get_level_values(USER_COLUMN))
    return pd.Index(index)


# ---------------------------------------------------------------------------
# The small-subgroup rule (§8.5)
# ---------------------------------------------------------------------------

def withhold_small_subgroups(table, statistic_columns, users_column="n_users",
                             minimum_users=SMALL_SUBGROUP_MINIMUM_USERS):
    """§8.5: a row of fewer than `minimum_users` users keeps its counts, has its statistics
    emptied, and is flagged in `withheld`. Returns a copy."""
    out = table.copy()
    small = pd.to_numeric(out[users_column], errors="coerce").fillna(0) < minimum_users
    present = [c for c in statistic_columns if c in out.columns]
    out.loc[small, present] = np.nan
    out["withheld"] = small.to_numpy()
    return out


# ---------------------------------------------------------------------------
# The paired comparison (§8.2, Table 8.2a's layout)
# ---------------------------------------------------------------------------

def paired_comparison(pairs, endpoints, first_group, second_group):
    """An outcome table of a per-user comparison in its two parts (§8): the parametric part
    (each group's mean, standard deviation, and t-interval of the mean; the mean difference
    with its t-interval; the paired t-test; the Shapiro-Wilk test of the differences) and the
    nonparametric part (each group's median and quartiles; those of the differences; the
    Hodges-Lehmann estimate with its distribution-free interval; the Wilcoxon signed-rank test).

    The difference is first less second (compute_paired_statistics with first as seg2). Each
    endpoint row uses the pairs with a value on both sides and counts them (`n_pairs`) and
    their users (`n_users`); a row of fewer than SMALL_SUBGROUP_MINIMUM_USERS users is withheld.
    The first two rows count: the users (pairs), and the sessions per user of each group.
    Tests come from the shared functions, which give them for three or more pairs.
    """
    head = {"first_group": first_group, "second_group": second_group}
    users = _users_of(pairs.first.index)
    counts = {"n_pairs": int(len(pairs.first)), "n_users": int(users.nunique())}
    parametric = [{"endpoint": USERS_ROW[0], "outcome": USERS_ROW[1], **head, **counts}]
    nonparametric = [{"endpoint": USERS_ROW[0], "outcome": USERS_ROW[1], **head, **counts}]

    sessions_row = {"endpoint": SESSIONS_ROW[0], "outcome": SESSIONS_ROW[1], **head, **counts}
    parametric_sessions, nonparametric_sessions = dict(sessions_row), dict(sessions_row)
    for side, frame in (("first", pairs.first), ("second", pairs.second)):
        interval = mean_t_interval(frame["sessions"])
        distribution = summarize_distribution(frame["sessions"])
        parametric_sessions.update({f"{side}_mean": interval["mean"], f"{side}_sd": interval["sd"],
                                    f"{side}_ci_low": interval["ci_low"], f"{side}_ci_high": interval["ci_high"]})
        nonparametric_sessions.update({f"{side}_median": distribution["median"], f"{side}_q1": distribution["q1"],
                                       f"{side}_q3": distribution["q3"]})
    parametric.append(parametric_sessions)
    nonparametric.append(nonparametric_sessions)

    for column, label in endpoints:
        first = pd.to_numeric(pairs.first[column], errors="coerce").astype(float)
        second = pd.to_numeric(pairs.second[column], errors="coerce").astype(float)
        valid = first.notna() & second.notna()
        first, second = first[valid], second[valid]
        row_counts = {"n_pairs": int(valid.sum()), "n_users": int(_users_of(first.index).nunique())}
        paired = compute_paired_statistics(second, first)
        hodges_lehmann = hodges_lehmann_ci(second, first)
        first_interval, second_interval = mean_t_interval(first), mean_t_interval(second)
        parametric.append({
            "endpoint": column, "outcome": label, **head, **row_counts,
            "first_mean": first_interval["mean"], "first_sd": first_interval["sd"],
            "first_ci_low": first_interval["ci_low"], "first_ci_high": first_interval["ci_high"],
            "second_mean": second_interval["mean"], "second_sd": second_interval["sd"],
            "second_ci_low": second_interval["ci_low"], "second_ci_high": second_interval["ci_high"],
            "difference_mean": paired["diff_mean"], "difference_sd": paired["diff_sd"],
            "difference_ci_low": paired["diff_ci_low"], "difference_ci_high": paired["diff_ci_hi"],
            "p_paired_t": paired["p_ttest"], "p_shapiro_wilk": paired["normality_p"],
        })
        nonparametric.append({
            "endpoint": column, "outcome": label, **head, **row_counts,
            "first_median": paired["seg2_median"], "first_q1": paired["seg2_q1"], "first_q3": paired["seg2_q3"],
            "second_median": paired["seg1_median"], "second_q1": paired["seg1_q1"], "second_q3": paired["seg1_q3"],
            "difference_median": paired["diff_median"], "difference_q1": paired["diff_q1"],
            "difference_q3": paired["diff_q3"],
            "hodges_lehmann": hodges_lehmann["hl"], "hodges_lehmann_ci_low": hodges_lehmann["ci_low"],
            "hodges_lehmann_ci_high": hodges_lehmann["ci_hi"], "p_wilcoxon": paired["p_wsrt"],
        })
    parametric_columns = ["endpoint", "outcome", "first_group", "second_group", "n_pairs", "n_users",
                          *PARAMETRIC_COLUMNS]
    nonparametric_columns = ["endpoint", "outcome", "first_group", "second_group", "n_pairs", "n_users",
                             *NONPARAMETRIC_COLUMNS]
    return (withhold_small_subgroups(pd.DataFrame(parametric, columns=parametric_columns), PARAMETRIC_COLUMNS),
            withhold_small_subgroups(pd.DataFrame(nonparametric, columns=nonparametric_columns), NONPARAMETRIC_COLUMNS))


def labelled(table, **labels):
    """A copy of a table with label columns put first, in the order given."""
    out = table.copy()
    for position, (name, value) in enumerate(labels.items()):
        out.insert(position, name, value)
    return out


# ---------------------------------------------------------------------------
# Descriptive tables of groups (Tables 8.2e, 8.3c, 8.3d)
# ---------------------------------------------------------------------------

def describe_groups(windows, group_column, groups, endpoints, with_activity_types=False):
    """The per-user observations of each group, summarized across users: for each group the
    users and sessions, then for each endpoint, the session descriptors, and the session
    duration the users with a value, their mean and standard deviation, and their median and
    quartiles. With `with_activity_types`, each activity type's share of the group's sessions.
    Descriptive only: a user can be in more than one group. A group of fewer than
    SMALL_SUBGROUP_MINIMUM_USERS users keeps its counts. Long: one row per group and measure."""
    measures = list(endpoints) + SESSION_DESCRIPTORS + [SESSION_DURATION]
    rows = []
    for group in groups:
        of_group = windows[windows[group_column] == group]
        observations = per_user_observations(of_group)
        group_users, group_sessions = int(len(observations)), int(len(of_group))
        rows.append({"group": group, "endpoint": "users", "outcome": "Users (sessions)",
                     "n_users": group_users, "n_sessions": group_sessions})
        for column, label in measures:
            interval = mean_t_interval(observations[column])
            distribution = summarize_distribution(observations[column])
            rows.append({"group": group, "endpoint": column, "outcome": label,
                         "n_users": interval["n"], "n_sessions": group_sessions,
                         "mean": interval["mean"], "sd": interval["sd"], "median": distribution["median"],
                         "q1": distribution["q1"], "q3": distribution["q3"]})
        if with_activity_types:
            for activity in EXERCISE_ACTIVITY_ORDER:
                sessions_of_type = int((of_group["activity_type"] == activity).sum())
                rows.append({"group": group, "endpoint": f"activity_type: {activity}",
                             "outcome": f"Activity type: {activity} (share of sessions)",
                             "n_users": group_users, "n_sessions": sessions_of_type,
                             "share": sessions_of_type / group_sessions if group_sessions else np.nan})
    table = pd.DataFrame(rows, columns=["group", "endpoint", "outcome", "n_users", "n_sessions", *DESCRIPTIVE_COLUMNS])
    # The rule is the group's: every row of a small group is withheld, whatever its own count.
    group_users = table.loc[table["endpoint"] == "users"].set_index("group")["n_users"]
    table["group_users"] = table["group"].map(group_users)
    out = withhold_small_subgroups(table, DESCRIPTIVE_COLUMNS, users_column="group_users")
    small_measure = pd.to_numeric(out["n_users"], errors="coerce").fillna(0) < SMALL_SUBGROUP_MINIMUM_USERS
    is_share = out["endpoint"].str.startswith("activity_type: ")
    out.loc[small_measure & ~is_share, DESCRIPTIVE_COLUMNS] = np.nan
    out["withheld"] = out["withheld"] | (small_measure & ~is_share)
    return out.drop(columns="group_users")


# ---------------------------------------------------------------------------
# The reference setting and the bands (§7.9)
# ---------------------------------------------------------------------------

def _own_target(has_own_target, target_low, target_high):
    """The own target's bounds rounded as §7.4 states them, and whether the preset has one."""
    low = pd.to_numeric(target_low, errors="coerce").round(TARGET_DECIMALS)
    high = pd.to_numeric(target_high, errors="coerce").round(TARGET_DECIMALS)
    has_target = as_bool(pd.Series(has_own_target, index=low.index)) & low.notna() & high.notna()
    return has_target, low, high


def reference_setting_group(needs_percent, has_own_target, target_low, target_high, narrow=False):
    """§7.9: the setting group of each preset, from its insulin needs (whole percent) and its own
    target (mg/dL): at the reference setting (needs and both target bounds within the margins),
    insulin needs only (needs within, the target not or none), target only (the target within,
    the needs not), or other settings (neither). Every bound is inclusive. A preset with no own
    target is never at the reference setting. `narrow` halves the margins (the sensitivity
    analysis of §8.3). A row with no insulin needs (no preset) has no group."""
    bounds = NARROW_REFERENCE_BOUNDS if narrow else REFERENCE_BOUNDS
    needs = pd.to_numeric(pd.Series(needs_percent), errors="coerce")
    has_target, low, high = _own_target(has_own_target, pd.Series(target_low, index=needs.index),
                                        pd.Series(target_high, index=needs.index))
    needs_within = needs.between(bounds.needs_low, bounds.needs_high, inclusive="both")
    target_within = (has_target & low.between(bounds.target_low_minimum, bounds.target_low_maximum, inclusive="both")
                     & high.between(bounds.target_high_minimum, bounds.target_high_maximum, inclusive="both"))
    group = pd.Series(SETTING_OTHER, index=needs.index, dtype=object)
    group[needs_within & ~target_within] = SETTING_NEEDS_ONLY
    group[target_within & ~needs_within] = SETTING_TARGET_ONLY
    group[needs_within & target_within] = SETTING_AT_REFERENCE
    group[needs.isna()] = None
    return group


def insulin_needs_band(needs_percent):
    """§7.9: the insulin needs band: at or below 35%, above that to 55%, above that to 75%, above
    that and below 100%, exactly 100%, and above 100%. No band for a missing value."""
    needs = pd.to_numeric(pd.Series(needs_percent), errors="coerce")
    conditions = [needs <= EXERCISE_NEEDS_BAND_FIRST_UPPER_PERCENT,
                  needs <= EXERCISE_NEEDS_BAND_SECOND_UPPER_PERCENT,
                  needs <= EXERCISE_NEEDS_BAND_THIRD_UPPER_PERCENT,
                  needs < EXERCISE_NEEDS_UNCHANGED_PERCENT,
                  needs == EXERCISE_NEEDS_UNCHANGED_PERCENT,
                  needs > EXERCISE_NEEDS_UNCHANGED_PERCENT]
    band = pd.Series(np.select(conditions, NEEDS_BANDS, default=""), index=needs.index, dtype=object)
    band[band == ""] = None
    return band


def target_midpoint_band(has_own_target, target_low, target_high):
    """§7.9: the band of the own target's midpoint, the mean of its two bounds: below 110 mg/dL,
    from 110 to below 130, from 130 to below 150, 150 or above; and no own target."""
    low_series = pd.Series(target_low)
    has_target, low, high = _own_target(pd.Series(has_own_target, index=low_series.index), low_series,
                                        pd.Series(target_high, index=low_series.index))
    midpoint = ((low + high) / 2.0).round(TARGET_MIDPOINT_DECIMALS)
    conditions = [~has_target,
                  midpoint < EXERCISE_TARGET_BAND_FIRST_MGDL,
                  midpoint < EXERCISE_TARGET_BAND_SECOND_MGDL,
                  midpoint < EXERCISE_TARGET_BAND_THIRD_MGDL]
    band = np.select(conditions, [TARGET_BAND_NONE, TARGET_BAND_FIRST, TARGET_BAND_SECOND, TARGET_BAND_THIRD],
                     default=TARGET_BAND_FOURTH)
    return pd.Series(band, index=low_series.index, dtype=object)


def with_setting_groups(frame, narrow=False):
    """A copy of a sessions or windows frame with the setting group (§7.9), the insulin needs
    band, and the target band of the preset in effect at the start, for the sessions with a
    preset at the start and no pre-meal override in the session window; those with one take
    SETTING_PREMEAL_IN_SESSION in all three; the sessions with no override take the no-override
    group in all three; every other session has none."""
    out = frame.copy()
    at_start = out["exposure_group"] == EXERCISE_GROUP_AT_START
    premeal_in_session = as_bool(out[PREMEAL_IN_SESSION_COLUMN])
    no_override = out["exposure_group"] == EXERCISE_GROUP_NONE
    needs, has_target, low, high = (out[c] for c in AT_START_PRESET_COLUMNS)
    derived = {
        SETTING_GROUP_COLUMN: reference_setting_group(needs, has_target, low, high, narrow=narrow),
        NEEDS_BAND_COLUMN: insulin_needs_band(needs),
        TARGET_BAND_COLUMN: target_midpoint_band(has_target, low, high),
    }
    for column, values in derived.items():
        out[column] = pd.Series(None, index=out.index, dtype=object)
        out.loc[at_start, column] = values[at_start]
        out.loc[at_start & premeal_in_session, column] = SETTING_PREMEAL_IN_SESSION
        out.loc[no_override, column] = EXERCISE_GROUP_NONE
    return out


# ---------------------------------------------------------------------------
# The flow's window columns (Table 8.1a)
# ---------------------------------------------------------------------------

def attach_window_coverage(sessions, every_window):
    """A copy of `sessions` with is_session_window_covered and is_after_window_covered: whether
    each window of the session is covered (§7.6), from the endpoints of every window
    (prepare_exercise_endpoints with analyzed_only=False). A session with no endpoint row (one
    outside the population) is covered in neither."""
    out = sessions.copy()
    for window, column in ((EXERCISE_WINDOW_SESSION, "is_session_window_covered"),
                           (EXERCISE_WINDOW_AFTER, "is_after_window_covered")):
        of_window = every_window.loc[every_window[EXERCISE_WINDOW_COLUMN] == window,
                                     EXERCISE_SESSION_KEY + ["is_covered"]]
        of_window = of_window.assign(**{column: as_bool(of_window["is_covered"])}).drop(columns="is_covered")
        out = out.drop(columns=[column], errors="ignore").merge(of_window, on=EXERCISE_SESSION_KEY, how="left")
        out[column] = out[column].eq(True)
    return out


# ---------------------------------------------------------------------------
# The supporting mixed-effects models (Tables 8.2g and 8.3f)
# ---------------------------------------------------------------------------

def fit_session_models(windows, group_column, reference_level, compared_levels, endpoints):
    """§8.2 supporting model on the session-level values of one window: for each endpoint, the
    REML fit of value ~ group + activity type + duration band + dosing strategy + (1 | user),
    the group's reference level `reference_level`, and the same with the starting glucose as a
    fixed effect (utils.statistics.fit_random_intercept). One row per endpoint, model, and
    compared level: the sessions and users of the fit, the level's users, and the level's
    estimate with its 95% Wald interval and two-sided p-value.

    A fit that cannot be made (a constant value, a rank-deficient design, too few sessions)
    gives rows with `converged` False and no estimate. A level of fewer than
    SMALL_SUBGROUP_MINIMUM_USERS users is withheld, and every level is when the reference is."""
    levels = [reference_level, *compared_levels]
    frame = windows[windows[group_column].isin(levels)].copy()
    frame[group_column] = pd.Categorical(frame[group_column], categories=levels)
    factors = [group_column, *MODEL_ADJUSTMENT_FACTORS]
    rows = []
    for column, label in endpoints:
        for model, covariates in MODELS:
            used = frame.dropna(subset=[column, USER_COLUMN, *factors, *covariates])
            users_of_level = used.groupby(group_column, observed=False)[USER_COLUMN].nunique()
            reference_users = int(users_of_level.get(reference_level, 0))
            fit, converged = None, False
            can_fit = (reference_users >= SMALL_SUBGROUP_MINIMUM_USERS
                       and pd.to_numeric(used[column], errors="coerce").nunique() >= 2)
            if can_fit:
                try:
                    with np.errstate(all="ignore"):
                        fit = fit_random_intercept(used, column, factors=factors, covariates=list(covariates))
                    converged = True
                except (ValueError, np.linalg.LinAlgError):
                    fit = None
            for level in compared_levels:
                level_users = int(users_of_level.get(level, 0))
                term = f"{group_column}[T.{level}]"
                row = {"endpoint": column, "outcome": label, "model": model, "level": level,
                       "reference_level": reference_level, "n_sessions": int(len(used)),
                       "n_users": int(used[USER_COLUMN].nunique()), "n_level_users": level_users,
                       "n_reference_users": reference_users, "converged": converged and fit is not None}
                has_term = fit is not None and term in fit["params"].index
                estimate = float(fit["params"][term]) if has_term else np.nan
                row.update({"estimate": estimate,
                            "ci_low": float(fit["ci_lo"][term]) if has_term else np.nan,
                            "ci_high": float(fit["ci_hi"][term]) if has_term else np.nan,
                            "p_value": float(fit["pvalues"][term]) if has_term else np.nan})
                if has_term and not np.isfinite([row["estimate"], row["ci_low"], row["ci_high"]]).all():
                    row.update({"converged": False, "estimate": np.nan, "ci_low": np.nan, "ci_high": np.nan,
                                "p_value": np.nan})
                row["level_or_reference_users"] = min(level_users, reference_users)
                rows.append(row)
    columns = ["endpoint", "outcome", "model", "level", "reference_level", "n_sessions", "n_users",
               "n_level_users", "n_reference_users", "converged", *MODEL_COLUMNS, "level_or_reference_users"]
    table = withhold_small_subgroups(pd.DataFrame(rows, columns=columns), MODEL_COLUMNS,
                                     users_column="level_or_reference_users")
    return table.drop(columns="level_or_reference_users")

"""Analysis 2 of the exercise presets plan (draft 1, 2026-12-07, §8.2): glycemic outcomes during
and after exercise with and without a preset.

Within users, sessions that began with a preset in effect against sessions with no override. The
per-user observations of §7.8 are paired, the difference is the value with a preset less the
value with no override, and each endpoint gets the paired comparison of the Test Methods: each
group's and the differences' summaries, the mean difference with its t-interval, the paired
t-test, the Wilcoxon signed-rank test, the Shapiro-Wilk test of the differences, and the
Hodges-Lehmann estimate with its distribution-free interval (utils.exercise.paired_comparison).
The primary endpoint is time below 70 mg/dL in the session window (Table 8.2a).

Inputs, each through analysis/utils/data_loading.py, which re-derives the sessions table's
derived columns and closes the endpoints against the sessions:
  dev.fda_510k_rwd.exercise_sessions                     the sessions of the population
  dev.fda_510k_rwd.glycemic_endpoints_exercise_sessions  the covered and analyzed windows
  dev.fda_510k_rwd.exercise_glucose_trace                Figure 8.2c

The analysis population is the type 1 diagnosis groups; Table 8.2a is repeated for each
diagnosis series in the appendix file.

Hard checks (the run halts on failure): the loaders' re-derivations and closure; every file of
WRITTEN_FILES is written; no user identifier column in any written file.

Outputs: outputs/exercise/analysis_8_2/, the files of WRITTEN_FILES. The folder is emptied first.
"""
import os
import shutil
from typing import Dict, List, Tuple

import matplotlib.pyplot as plt
import numpy as np
import pandas as pd

from analysis_rfai_insulin_class_outcomes import write_csv
from utils.constants import COLORS_ACCENT, COLORS_PRIMARY, FONT, STARTING_GLUCOSE_HIGH, STARTING_GLUCOSE_LOW
from utils.data_loading import (
    DOSING_STRATEGY_AUTOBOLUS,
    DOSING_STRATEGY_TEMP_BASAL,
    EXERCISE_GROUP_AT_START,
    EXERCISE_GROUP_NONE,
    EXERCISE_GROUP_STARTED_DURING,
    EXERCISE_GROUPS,
    EXERCISE_NEEDS_UNCHANGED_PERCENT,
    EXERCISE_WINDOW_AFTER,
    EXERCISE_WINDOW_COLUMN,
    EXERCISE_WINDOW_SESSION,
    EXERCISE_WINDOWS,
    PRIMARY_DIAGNOSIS_GROUPS,
    load_exercise_endpoints,
    load_exercise_glucose_trace,
    load_exercise_sessions,
)
from utils.diagnosis_series import tables_by_diagnosis_series
from utils.exercise import (
    ENDPOINTS,
    SESSION_DESCRIPTORS,
    SMALL_SUBGROUP_MINIMUM_USERS,
    USER_KEYS,
    Pairs,
    add_session_values,
    describe_groups,
    endpoints_of_window,
    fit_session_models,
    labelled,
    pair_groups,
    paired_comparison,
)
from utils.figures import connect_band_boundaries, mean_bands_by_user, set_stacked_bar_ylim, stacked_bar_with_callouts
from utils.statistics import summarize_distribution

# ---------------------------------------------------------------------------
# Constants (the exercise presets plan, §7.5, §7.6, §8.2)
# ---------------------------------------------------------------------------
OUTPUT_DIR = "outputs/exercise/analysis_8_2"
FIGURE_DPI = 300                                   # STYLE.md §4
USER_COLUMN = "_userId"
GROUP_COLUMN = "exposure_group"

# §8.2: the compared groups. "With a preset" is the first group of §7.5, "with no override" the fifth.
WITH_PRESET = EXERCISE_GROUP_AT_START
WITH_NO_OVERRIDE = EXERCISE_GROUP_NONE
# The dosing strategies in the house order: temporary basal, then autobolus (STYLE.md §4).
DOSING_STRATEGIES = (DOSING_STRATEGY_TEMP_BASAL, DOSING_STRATEGY_AUTOBOLUS)

# Table 8.2f: the endpoints of the sensitivity analyses, and their rules.
SENSITIVITY_ENDPOINTS = ["tbr", "tir", "lowest_glucose", "change_in_glucose"]
SENSITIVITY_PRIMARY = "Primary comparison"
SENSITIVITY_REDUCED_NEEDS = "Reduced insulin needs"
SENSITIVITY_STARTING_GLUCOSE = "Starting glucose in range"
SENSITIVITY_SAME_ACTIVITY = "Same activity type"
SENSITIVITY_NO_CARBOHYDRATE = "No carbohydrate"
# A preset with reduced insulin needs is set below the unchanged 100%.
REDUCED_NEEDS_BELOW_PERCENT = EXERCISE_NEEDS_UNCHANGED_PERCENT
# The starting glucose in range: from 70 to 180 mg/dL, both included (the house range of a
# starting glucose, utils/constants.py, applied as the preset analyses apply it).
STARTING_GLUCOSE_RANGE = (STARTING_GLUCOSE_LOW, STARTING_GLUCOSE_HIGH)
SAME_ACTIVITY_KEYS = (USER_COLUMN, "activity_type")

# Figure 8.2c: a step is drawn where at least this many users have a reading (§8.2).
TRACE_MINIMUM_USERS = SMALL_SUBGROUP_MINIMUM_USERS

WRITTEN_FILES = [
    "table_8_2a_parametric.csv", "table_8_2a_nonparametric.csv",
    "table_8_2a_parametric_by_diagnosis_group.csv", "table_8_2a_nonparametric_by_diagnosis_group.csv",
    "table_8_2b_parametric.csv", "table_8_2b_nonparametric.csv",
    "table_8_2c_parametric.csv", "table_8_2c_nonparametric.csv",
    "table_8_2d_parametric.csv", "table_8_2d_nonparametric.csv",
    "table_8_2e_session_window.csv", "table_8_2e_after_window.csv",
    "table_8_2f_parametric.csv", "table_8_2f_nonparametric.csv",
    "table_8_2g_models.csv",
    "figure_8_2a_time_in_ranges.png",
    "figure_8_2b_paired_differences.png",
    "figure_8_2c_glucose_by_time.csv", "figure_8_2c_glucose_by_time.png",
]


# ---------------------------------------------------------------------------
# The paired comparisons (Tables 8.2a to 8.2d, 8.2f)
# ---------------------------------------------------------------------------

def of_window(windows: pd.DataFrame, window: str) -> pd.DataFrame:
    return windows[windows[EXERCISE_WINDOW_COLUMN] == window]


def compare(windows: pd.DataFrame, window: str, first: str, second: str, keys=USER_KEYS,
            endpoints=None) -> Tuple[pd.DataFrame, pd.DataFrame]:
    """One paired comparison of two exposure groups in one window: the endpoints of the window and
    the session descriptors (Table 8.2a's rows), or the endpoints given."""
    pairs = pair_groups(of_window(windows, window), GROUP_COLUMN, first, second, keys=keys)
    endpoints = endpoints if endpoints is not None else endpoints_of_window(window) + SESSION_DESCRIPTORS
    return paired_comparison(pairs, endpoints, first, second)


def primary_pairs(windows: pd.DataFrame, window: str = EXERCISE_WINDOW_SESSION) -> Pairs:
    """The pairs of the primary comparison (with a preset at the start against no override)."""
    return pair_groups(of_window(windows, window), GROUP_COLUMN, WITH_PRESET, WITH_NO_OVERRIDE)


def table_8_2a(windows: pd.DataFrame) -> Tuple[pd.DataFrame, pd.DataFrame]:
    """Table 8.2a, the primary comparison: the session window, a preset at the start against no override."""
    return compare(windows, EXERCISE_WINDOW_SESSION, WITH_PRESET, WITH_NO_OVERRIDE)


def table_8_2b(windows: pd.DataFrame) -> Tuple[pd.DataFrame, pd.DataFrame]:
    """Table 8.2b: the primary comparison in the after window."""
    return compare(windows, EXERCISE_WINDOW_AFTER, WITH_PRESET, WITH_NO_OVERRIDE)


def _stacked(parts: List[Tuple[Dict, Tuple[pd.DataFrame, pd.DataFrame]]]) -> Tuple[pd.DataFrame, pd.DataFrame]:
    """The parametric and nonparametric parts of several comparisons, each with its label columns."""
    parametric = pd.concat([labelled(tables[0], **labels) for labels, tables in parts], ignore_index=True)
    nonparametric = pd.concat([labelled(tables[1], **labels) for labels, tables in parts], ignore_index=True)
    return parametric, nonparametric


def table_8_2c(windows: pd.DataFrame) -> Tuple[pd.DataFrame, pd.DataFrame]:
    """Table 8.2c: a preset started during against no override, in each window."""
    return _stacked([({"window": window}, compare(windows, window, EXERCISE_GROUP_STARTED_DURING, WITH_NO_OVERRIDE))
                     for window in EXERCISE_WINDOWS])


def table_8_2d(windows: pd.DataFrame) -> Tuple[pd.DataFrame, pd.DataFrame]:
    """Table 8.2d: the primary comparison within the days of each dosing strategy; a user is paired
    within a strategy from the sessions on days of that strategy."""
    return _stacked([({"dosing_strategy": strategy},
                      compare(windows[windows["dosing_strategy"] == strategy], EXERCISE_WINDOW_SESSION,
                              WITH_PRESET, WITH_NO_OVERRIDE))
                     for strategy in DOSING_STRATEGIES])


def sensitivity_subsets(windows: pd.DataFrame):
    """Table 8.2f's analyses: (label, the session windows it compares, the pairing keys)."""
    session = of_window(windows, EXERCISE_WINDOW_SESSION)
    needs = pd.to_numeric(session["at_start_insulin_needs_percent"], errors="coerce")
    reduced = ((session[GROUP_COLUMN] == WITH_PRESET) & (needs < REDUCED_NEEDS_BELOW_PERCENT)) | (
        session[GROUP_COLUMN] == WITH_NO_OVERRIDE)
    starting = pd.to_numeric(session["starting_glucose"], errors="coerce")
    in_range = starting.between(*STARTING_GLUCOSE_RANGE, inclusive="both")
    no_carbohydrate = pd.to_numeric(session["carbohydrate_entries"], errors="coerce").fillna(0) == 0
    return [
        (SENSITIVITY_PRIMARY, session, USER_KEYS),
        (SENSITIVITY_REDUCED_NEEDS, session[reduced], USER_KEYS),
        (SENSITIVITY_STARTING_GLUCOSE, session[in_range], USER_KEYS),
        (SENSITIVITY_SAME_ACTIVITY, session, SAME_ACTIVITY_KEYS),
        (SENSITIVITY_NO_CARBOHYDRATE, session[no_carbohydrate], USER_KEYS),
    ]


def table_8_2f(windows: pd.DataFrame) -> Tuple[pd.DataFrame, pd.DataFrame]:
    """Table 8.2f: the primary comparison repeated on each sensitivity analysis, for time below
    70 mg/dL, time in range, lowest glucose, and change in glucose. Under the same activity type
    a pair is a user and an activity type with sessions in both groups."""
    endpoints = [endpoint for endpoint in ENDPOINTS if endpoint[0] in SENSITIVITY_ENDPOINTS]
    return _stacked([({"analysis": label},
                      compare(subset, EXERCISE_WINDOW_SESSION, WITH_PRESET, WITH_NO_OVERRIDE, keys=keys,
                              endpoints=endpoints))
                     for label, subset, keys in sensitivity_subsets(windows)])


# ---------------------------------------------------------------------------
# Tables 8.2e and 8.2g
# ---------------------------------------------------------------------------

def table_8_2e(windows: pd.DataFrame, window: str) -> pd.DataFrame:
    """Table 8.2e for one window: the per-user observations of every user with a covered session in
    each of the five groups of §7.5, with the starting glucose, the carbohydrate, the session
    duration, and the activity types. Descriptive only."""
    return labelled(describe_groups(of_window(windows, window), GROUP_COLUMN, EXERCISE_GROUPS,
                                    endpoints_of_window(window), with_activity_types=True), window=window)


def table_8_2g(windows: pd.DataFrame) -> pd.DataFrame:
    """Table 8.2g: the supporting mixed-effects models, each endpoint and window, without and with
    the starting glucose, on the sessions with a preset at the start and with no override."""
    return pd.concat([labelled(fit_session_models(of_window(windows, window), GROUP_COLUMN, WITH_NO_OVERRIDE,
                                                  [WITH_PRESET], endpoints_of_window(window)), window=window)
                      for window in EXERCISE_WINDOWS], ignore_index=True)


# ---------------------------------------------------------------------------
# Figures 8.2a to 8.2c
# ---------------------------------------------------------------------------

def figure_8_2a(windows: pd.DataFrame, path: str) -> None:
    """Figure 8.2a: the time in each glucose range, as stacked bars of the mean per-user
    observations of the paired users (each user's mean over the sessions, then the mean across
    users), a preset at the start beside no override, one panel per window."""
    fig, axes = plt.subplots(1, len(EXERCISE_WINDOWS), figsize=(14, 7), sharey=True)
    width = 0.5
    legend_pending = True                     # the bands are named once, on the first bar drawn
    for ax, window in zip(axes, EXERCISE_WINDOWS):
        pairs = primary_pairs(windows, window)
        users = pairs.first.index
        ax.set_title(f"{window.capitalize()} window ({len(users)} paired users)", fontsize=FONT["title"])
        ax.set_xticks([0, 1])
        ax.set_xticklabels(["Preset at the start", "No override"], fontsize=FONT["tick"])
        if len(users) < SMALL_SUBGROUP_MINIMUM_USERS:
            ax.text(0.5, 50, f"fewer than {SMALL_SUBGROUP_MINIMUM_USERS} paired users: not drawn",
                    ha="center", va="center", fontsize=FONT["annotation"], color="#888888")
            continue
        selected = of_window(windows, window)
        selected = selected[selected[USER_COLUMN].isin(users)]
        tops = []
        for x, group in enumerate((WITH_PRESET, WITH_NO_OVERRIDE)):
            means, _ = mean_bands_by_user(selected[selected[GROUP_COLUMN] == group])
            tops.append(stacked_bar_with_callouts(ax, x, means, width, legend=legend_pending))
            legend_pending = False
        connect_band_boundaries(ax, 0, 1, tops[0], tops[1], width)
    axes[0].set_ylabel("Percent time (%)", fontsize=FONT["axis_label"])
    set_stacked_bar_ylim(axes[0])
    handles, labels = axes[0].get_legend_handles_labels()
    if handles:
        fig.legend(handles[::-1], labels[::-1], loc="center right", bbox_to_anchor=(1.12, 0.5), fontsize=FONT["legend"])
    # no title in the image: the caption carries it (MC, 2026-12-08)
    fig.savefig(path, dpi=FIGURE_DPI, bbox_inches="tight")
    plt.close(fig)


def figure_8_2b(windows: pd.DataFrame, path: str) -> None:
    """Figure 8.2b: the paired differences of the primary comparison (preset less no override),
    one histogram per endpoint, its bins symmetric about zero so zero is a bin edge, the mean
    marked. An endpoint of fewer than SMALL_SUBGROUP_MINIMUM_USERS pairs is not drawn."""
    pairs = primary_pairs(windows)
    endpoints = endpoints_of_window(EXERCISE_WINDOW_SESSION)
    columns = 5
    rows = int(np.ceil(len(endpoints) / columns))
    fig, axes = plt.subplots(rows, columns, figsize=(4.2 * columns, 3.8 * rows))
    for ax, (column, label) in zip(axes.flatten(), endpoints):
        difference = (pd.to_numeric(pairs.first[column], errors="coerce")
                      - pd.to_numeric(pairs.second[column], errors="coerce")).dropna()
        ax.set_title(label, fontsize=FONT["legend"], fontweight="bold")
        if len(difference) < SMALL_SUBGROUP_MINIMUM_USERS:
            ax.text(0.5, 0.5, f"fewer than {SMALL_SUBGROUP_MINIMUM_USERS} pairs:\nnot drawn", ha="center",
                    va="center", transform=ax.transAxes, fontsize=FONT["legend"], color="#888888")
            ax.set_xticks([])
            ax.set_yticks([])
            continue
        reach = float(np.abs(difference).max()) or 1.0
        edges = np.linspace(-reach, reach, 21)
        ax.hist(difference, bins=edges, color=COLORS_PRIMARY, edgecolor="white")
        ax.axvline(0, color="#CCCCCC", ls="--", lw=1, zorder=0)
        ax.axvline(difference.mean(), color=COLORS_ACCENT, lw=2, label=f"Mean {difference.mean():.2f}")
        ax.legend(fontsize=FONT["legend"] - 2)
        ax.tick_params(axis="both", labelsize=FONT["tick"] - 2)
    for ax in axes.flatten()[len(endpoints):]:
        ax.axis("off")
    fig.supxlabel("Paired difference (preset at the start less no override)", fontsize=FONT["axis_label"])
    fig.supylabel("Users", fontsize=FONT["axis_label"])
    # no title in the image: the caption carries it (MC, 2026-12-08)
    fig.tight_layout()
    fig.savefig(path, dpi=FIGURE_DPI, bbox_inches="tight")
    plt.close(fig)


def glucose_by_time(trace: pd.DataFrame, users) -> pd.DataFrame:
    """Figure 8.2c's data: for a preset at the start and for no override, at each step of time from
    the session's start, the users with a reading and the median and quartiles across them of each
    user's mean reading (exercise_glucose_trace), for the users given (the paired users of the
    primary comparison). `drawn` marks a step of at least TRACE_MINIMUM_USERS users; the
    statistics of a smaller step are withheld."""
    selected = trace[trace[USER_COLUMN].isin(set(users)) & trace["exposure_group"].isin([WITH_PRESET, WITH_NO_OVERRIDE])]
    rows = []
    for (group, minutes), of_step in selected.groupby(["exposure_group", "minutes_from_start"], sort=True):
        distribution = summarize_distribution(of_step["mean_glucose"])
        n_users = int(of_step[USER_COLUMN].nunique())
        drawn = n_users >= TRACE_MINIMUM_USERS
        rows.append({"exposure_group": group, "minutes_from_start": int(minutes), "n_users": n_users,
                     "median": distribution["median"] if drawn else np.nan,
                     "q1": distribution["q1"] if drawn else np.nan,
                     "q3": distribution["q3"] if drawn else np.nan, "drawn": drawn})
    return pd.DataFrame(rows, columns=["exposure_group", "minutes_from_start", "n_users", "median", "q1", "q3", "drawn"])


def figure_8_2c(by_time: pd.DataFrame, path: str) -> None:
    """Figure 8.2c: the median and interquartile range across users of each user's mean reading at
    each step, a preset at the start and no override; a step of too few users is left out, so the
    line breaks there."""
    fig, ax = plt.subplots(figsize=(12, 6))
    for group, colour in ((WITH_PRESET, COLORS_PRIMARY), (WITH_NO_OVERRIDE, COLORS_ACCENT)):
        of_group = by_time[by_time["exposure_group"] == group].set_index("minutes_from_start").sort_index()
        if of_group.empty or not of_group["drawn"].any():
            ax.plot([], [], color=colour, label=f"{group} (no step with {TRACE_MINIMUM_USERS} users)")
            continue
        steps = of_group.index.to_numpy()
        ax.plot(steps, of_group["median"], color=colour, lw=2, label=f"{group}, median")
        ax.fill_between(steps, of_group["q1"], of_group["q3"], color=colour, alpha=0.15, lw=0,
                        label=f"{group}, interquartile range across users")
    ax.axvline(0, color="#888888", ls=":", lw=1.5, zorder=0)
    ax.set_xlabel("Minutes from the session's start", fontsize=FONT["axis_label"])
    ax.set_ylabel("Glucose (mg/dL)", fontsize=FONT["axis_label"])
    ax.tick_params(axis="both", labelsize=FONT["tick"])
    ax.legend(fontsize=FONT["legend"])
    # no title in the image: the caption carries it (MC, 2026-12-08)
    fig.savefig(path, dpi=FIGURE_DPI, bbox_inches="tight")
    plt.close(fig)


# ---------------------------------------------------------------------------
# The analysis on loaded frames
# ---------------------------------------------------------------------------

def analyze(windows_all_groups: pd.DataFrame, trace_all_groups: pd.DataFrame) -> Dict[str, pd.DataFrame]:
    """Every table, from frames the loaders admitted:

      windows_all_groups   the covered and analyzed windows of the population's sessions, every
                           diagnosis group (prepare_exercise_endpoints)
      trace_all_groups     exercise_glucose_trace, every diagnosis group

    Pure pandas, so the offline test runs it on hand-built frames.
    """
    # Read: the windows. Do: the session-level values, and the type 1 groups. Produce: the windows
    # of the analysis population, and of every group for the appendix.
    windows_all_groups = add_session_values(windows_all_groups)
    windows = windows_all_groups[windows_all_groups["diagnosis_group"].isin(PRIMARY_DIAGNOSIS_GROUPS)]
    print(f"  {len(windows)} analyzed window(s) of {windows[USER_COLUMN].nunique()} type 1 user(s)")

    print("\n2. Tables 8.2a to 8.2d: the paired comparisons...")
    tables = {}
    for stem, build in (("table_8_2a", table_8_2a), ("table_8_2b", table_8_2b), ("table_8_2c", table_8_2c),
                        ("table_8_2d", table_8_2d)):
        tables[f"{stem}_parametric"], tables[f"{stem}_nonparametric"] = build(windows)
    primary = tables["table_8_2a_parametric"].set_index("endpoint")
    print(f"  primary comparison: {int(primary.loc['users', 'n_pairs'])} paired user(s)")

    print("\n3. Table 8.2a by diagnosis series (the appendix)...")
    session_windows_all_groups = of_window(windows_all_groups, EXERCISE_WINDOW_SESSION)
    (tables["table_8_2a_parametric_by_diagnosis_group"],
     tables["table_8_2a_nonparametric_by_diagnosis_group"]) = tables_by_diagnosis_series(
        session_windows_all_groups, table_8_2a,
        lambda frame: tuple(part.to_dict("records") for part in table_8_2a(frame)), user_column=USER_COLUMN)

    print("\n4. Tables 8.2e to 8.2g...")
    tables["table_8_2e_session_window"] = table_8_2e(windows, EXERCISE_WINDOW_SESSION)
    tables["table_8_2e_after_window"] = table_8_2e(windows, EXERCISE_WINDOW_AFTER)
    tables["table_8_2f_parametric"], tables["table_8_2f_nonparametric"] = table_8_2f(windows)
    tables["table_8_2g_models"] = table_8_2g(windows)

    print("\n5. Figure 8.2c's data...")
    trace = trace_all_groups[trace_all_groups["diagnosis_group"].isin(PRIMARY_DIAGNOSIS_GROUPS)]
    paired_users = primary_pairs(windows).first.index
    tables["figure_8_2c_glucose_by_time"] = glucose_by_time(trace, paired_users)
    return tables


def produce_outputs(windows_all_groups: pd.DataFrame, trace_all_groups: pd.DataFrame,
                    output_dir: str) -> Dict[str, pd.DataFrame]:
    """The tables (analyze), written to the analysis's own folder, emptied first (STYLE.md §5),
    and the figures. Hard check: the folder holds exactly the files of WRITTEN_FILES."""
    tables = analyze(windows_all_groups, trace_all_groups)
    shutil.rmtree(output_dir, ignore_errors=True)
    os.makedirs(output_dir)
    print("\n6. Writing the tables and the figures...")
    for name, table in tables.items():
        write_csv(table, output_dir, f"{name}.csv")
    windows = add_session_values(windows_all_groups)
    windows = windows[windows["diagnosis_group"].isin(PRIMARY_DIAGNOSIS_GROUPS)]
    figure_8_2a(windows, os.path.join(output_dir, "figure_8_2a_time_in_ranges.png"))
    figure_8_2b(windows, os.path.join(output_dir, "figure_8_2b_paired_differences.png"))
    figure_8_2c(tables["figure_8_2c_glucose_by_time"], os.path.join(output_dir, "figure_8_2c_glucose_by_time.png"))
    written = sorted(os.listdir(output_dir))
    assert written == sorted(WRITTEN_FILES), f"the files written and WRITTEN_FILES differ on {sorted(set(written) ^ set(WRITTEN_FILES))}"
    return tables


# ---------------------------------------------------------------------------
# Main
# ---------------------------------------------------------------------------

def run_analysis(spark, output_dir: str = None) -> Dict[str, pd.DataFrame]:
    output_dir = output_dir or OUTPUT_DIR
    print("=" * 60)
    print("Exercise presets, Analysis 2: outcomes with and without a preset")
    print("=" * 60)

    # Read: the sessions of the population, their covered and analyzed windows, and the glucose
    # trace, every diagnosis group, each through its loader.
    print("\n1. Loading the sessions, the windows, and the glucose trace (every diagnosis group)...")
    sessions = load_exercise_sessions(spark, diagnosis_groups=None)
    windows = load_exercise_endpoints(spark, sessions)
    trace = load_exercise_glucose_trace(spark, diagnosis_groups=None)

    tables = produce_outputs(windows, trace, output_dir)
    print("\n" + "=" * 60)
    print(f"Analysis complete: {output_dir}")
    print("=" * 60)
    return tables


def run_in_databricks(spark):
    return run_analysis(spark)


if __name__ == "__main__":
    run_in_databricks(spark)  # type: ignore[name-defined]  # noqa: F821  (the Databricks notebook global)

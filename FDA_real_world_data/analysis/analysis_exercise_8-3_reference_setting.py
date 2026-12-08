"""Analysis 3 of the exercise presets plan (draft 1, 2026-12-07, §8.3): presets near the
reference setting.

The glycemic outcomes of sessions that began with a preset near the reference setting (§7.9:
insulin needs from 15 to 35%, an own target from 120-140 to 130-150 mg/dL, every bound
inclusive), compared within users with sessions with no override and with sessions with a preset
at other settings, by the paired comparison of Analysis 2; the outcomes by insulin needs band and
by target band; the comparisons again with the margins halved; and the supporting model with the
insulin needs band in place of the group.

Inputs, each through analysis/utils/data_loading.py:
  dev.fda_510k_rwd.exercise_sessions                     the sessions of the population
  dev.fda_510k_rwd.glycemic_endpoints_exercise_sessions  the covered and analyzed windows

The analysis population is the type 1 diagnosis groups. Within a band or a setting group, the
small-subgroup rule applies (§8.5): fewer than SMALL_SUBGROUP_MINIMUM_USERS users report counts.

Hard checks (the run halts on failure): the loaders' re-derivations and closure; every file of
WRITTEN_FILES is written; no user identifier column in any written file.

Outputs: outputs/exercise/analysis_8_3/, the files of WRITTEN_FILES. The folder is emptied first.
"""
import os
import shutil
from typing import Dict, Tuple

import matplotlib.pyplot as plt
import numpy as np
import pandas as pd

from analysis_rfai_insulin_class_outcomes import write_csv
from utils.constants import COLORS_ACCENT, COLORS_STACKED_BAR, FONT
from utils.data_loading import (
    EXERCISE_GROUP_NONE,
    EXERCISE_WINDOW_COLUMN,
    EXERCISE_WINDOW_SESSION,
    EXERCISE_WINDOWS,
    PRIMARY_DIAGNOSIS_GROUPS,
    as_bool,
    load_exercise_endpoints,
    load_exercise_sessions,
)
from utils.exercise import (
    NEEDS_BAND_COLUMN,
    NEEDS_BANDS,
    SESSION_DESCRIPTORS,
    SETTING_AT_REFERENCE,
    SETTING_GROUP_COLUMN,
    SETTING_GROUPS,
    SETTING_OTHER,
    TARGET_BAND_COLUMN,
    TARGET_BANDS,
    add_session_values,
    describe_groups,
    endpoints_of_window,
    fit_session_models,
    labelled,
    pair_groups,
    paired_comparison,
    per_user_observations,
    SETTING_PREMEAL_IN_SESSION,
    with_setting_groups,
    withhold_small_subgroups,
)
from utils.statistics import summarize_distribution

# ---------------------------------------------------------------------------
# Constants (the exercise presets plan, §7.9, §8.3)
# ---------------------------------------------------------------------------
OUTPUT_DIR = "outputs/exercise/analysis_8_3"
FIGURE_DPI = 300                                   # STYLE.md §4
USER_COLUMN = "_userId"

# Table 8.3b: sessions at the reference setting against the same user's sessions with no
# override, and against the same user's sessions with a preset at other settings (§7.9's fourth
# group: neither the insulin needs nor the target within the margins).
COMPARISONS = [(SETTING_AT_REFERENCE, EXERCISE_GROUP_NONE), (SETTING_AT_REFERENCE, SETTING_OTHER)]
# Figures 8.3a and 8.3b: the two endpoints drawn, each in its glycemic-range colour or the brand
# accent (STYLE.md §4), in the session window.
FIGURE_ENDPOINTS = [("tbr", "Time below range (%)", COLORS_STACKED_BAR["54-70"]),
                    ("lowest_glucose", "Lowest glucose (mg/dL)", COLORS_ACCENT)]

STATISTIC_COLUMNS = ["needs_median", "needs_q1", "needs_q3", "target_low_median", "target_low_q1", "target_low_q3",
                     "target_high_median", "target_high_q1", "target_high_q3"]

WRITTEN_FILES = [
    "table_8_3a_sessions_by_setting.csv",
    "table_8_3b_parametric.csv", "table_8_3b_nonparametric.csv",
    "table_8_3c_by_insulin_needs_band.csv",
    "table_8_3d_by_target_band.csv",
    "table_8_3e_parametric.csv", "table_8_3e_nonparametric.csv",
    "table_8_3f_models.csv",
    "figure_8_3a_by_insulin_needs_band.csv", "figure_8_3a_by_insulin_needs_band.png",
    "figure_8_3b_by_target_band.csv", "figure_8_3b_by_target_band.png",
]


# ---------------------------------------------------------------------------
# Tables
# ---------------------------------------------------------------------------

def table_8_3a(population: pd.DataFrame) -> pd.DataFrame:
    """Table 8.3a: the sessions and users of each setting group of §7.9 and of the no-override
    group, with the insulin needs and the target bounds of the presets (median and quartiles; the
    bounds of the presets with an own target). Every session of the population, covered or not."""
    sessions = with_setting_groups(population)
    rows = []
    for group in (*SETTING_GROUPS, SETTING_PREMEAL_IN_SESSION, EXERCISE_GROUP_NONE):
        of_group = sessions[sessions[SETTING_GROUP_COLUMN] == group]
        row = {"group": group, "n_sessions": int(len(of_group)), "n_users": int(of_group[USER_COLUMN].nunique())}
        if group != EXERCISE_GROUP_NONE:
            with_target = of_group[as_bool(of_group["at_start_has_own_target"])]
            for name, values in (("needs", of_group["at_start_insulin_needs_percent"]),
                                 ("target_low", with_target["at_start_target_low_mgdl"]),
                                 ("target_high", with_target["at_start_target_high_mgdl"])):
                distribution = summarize_distribution(values)
                row.update({f"{name}_median": distribution["median"], f"{name}_q1": distribution["q1"],
                            f"{name}_q3": distribution["q3"]})
        rows.append(row)
    table = pd.DataFrame(rows, columns=["group", "n_sessions", "n_users", *STATISTIC_COLUMNS])
    return withhold_small_subgroups(table, STATISTIC_COLUMNS)


def setting_comparisons(windows: pd.DataFrame, narrow: bool) -> Tuple[pd.DataFrame, pd.DataFrame]:
    """Table 8.3b (`narrow` False) or 8.3e (`narrow` True): each comparison of COMPARISONS in each
    window, by the paired comparison of §8.2, the setting groups classified with the margins of
    §7.9 or with half of them."""
    classified = with_setting_groups(windows, narrow=narrow)
    parametric, nonparametric = [], []
    for first, second in COMPARISONS:
        for window in EXERCISE_WINDOWS:
            pairs = pair_groups(classified[classified[EXERCISE_WINDOW_COLUMN] == window], SETTING_GROUP_COLUMN,
                                first, second)
            parts = paired_comparison(pairs, endpoints_of_window(window) + SESSION_DESCRIPTORS, first, second)
            labels = {"comparison": f"{first} against {second}", "window": window}
            parametric.append(labelled(parts[0], **labels))
            nonparametric.append(labelled(parts[1], **labels))
    return pd.concat(parametric, ignore_index=True), pd.concat(nonparametric, ignore_index=True)


def by_band(windows: pd.DataFrame, band_column: str, bands) -> pd.DataFrame:
    """Tables 8.3c and 8.3d: the per-user observations of the sessions with a preset at the start
    by the band of the preset, with the no-override group beside them, in each window. Descriptive."""
    classified = with_setting_groups(windows)
    return pd.concat([labelled(describe_groups(classified[classified[EXERCISE_WINDOW_COLUMN] == window], band_column,
                                               (*bands, EXERCISE_GROUP_NONE), endpoints_of_window(window)),
                               window=window)
                      for window in EXERCISE_WINDOWS], ignore_index=True)


def table_8_3f(windows: pd.DataFrame) -> pd.DataFrame:
    """Table 8.3f: the supporting model of §8.2 on the sessions with a preset at the start and with
    no override, the insulin needs band in place of the group, no override the reference level."""
    classified = with_setting_groups(windows)
    return pd.concat([labelled(fit_session_models(classified[classified[EXERCISE_WINDOW_COLUMN] == window],
                                                  NEEDS_BAND_COLUMN, EXERCISE_GROUP_NONE, list(NEEDS_BANDS),
                                                  endpoints_of_window(window)), window=window)
                      for window in EXERCISE_WINDOWS], ignore_index=True)


# ---------------------------------------------------------------------------
# Figures 8.3a and 8.3b
# ---------------------------------------------------------------------------

def band_figure_data(windows: pd.DataFrame, band_column: str, bands) -> pd.DataFrame:
    """The data of Figure 8.3a or 8.3b: for each band and for no override, the users with a covered
    session in the session window, and the median and quartiles of their per-user observations of
    each figure endpoint. A band of fewer than SMALL_SUBGROUP_MINIMUM_USERS users is withheld."""
    classified = with_setting_groups(windows)
    session = classified[classified[EXERCISE_WINDOW_COLUMN] == EXERCISE_WINDOW_SESSION]
    rows = []
    for band in (*bands, EXERCISE_GROUP_NONE):
        observations = per_user_observations(session[session[band_column] == band])
        for column, label, _ in FIGURE_ENDPOINTS:
            distribution = summarize_distribution(observations[column])
            rows.append({"band": band, "endpoint": column, "outcome": label, "n_users": distribution["n"],
                         "median": distribution["median"], "q1": distribution["q1"], "q3": distribution["q3"]})
    table = pd.DataFrame(rows, columns=["band", "endpoint", "outcome", "n_users", "median", "q1", "q3"])
    return withhold_small_subgroups(table, ["median", "q1", "q3"])


def band_figure(data: pd.DataFrame, bands, band_title: str, path: str) -> None:
    """Figure 8.3a or 8.3b: for each figure endpoint, the median and interquartile range of the
    per-user observations in each band, the no-override median as a reference line. A withheld
    band is not drawn; its users are printed under it."""
    fig, axes = plt.subplots(1, len(FIGURE_ENDPOINTS), figsize=(8 * len(FIGURE_ENDPOINTS), 6.5))
    for ax, (column, label, colour) in zip(axes, FIGURE_ENDPOINTS):
        of_endpoint = data[data["endpoint"] == column].set_index("band")
        for x, band in enumerate(bands):
            row = of_endpoint.loc[band]
            if not row["withheld"]:
                ax.errorbar(x, row["median"], yerr=[[row["median"] - row["q1"]], [row["q3"] - row["median"]]],
                            fmt="o", color=colour, ecolor=colour, elinewidth=2, capsize=6, markersize=8)
        reference = of_endpoint.loc[EXERCISE_GROUP_NONE]
        if not reference["withheld"]:
            ax.axhline(reference["median"], color="#888888", ls=":", lw=1.5, zorder=0)
            ax.text(len(bands) - 0.5, reference["median"], " no override", va="bottom", ha="right",
                    fontsize=FONT["legend"], color="#888888")
        ax.set_xticks(np.arange(len(bands)))
        ax.set_xticklabels([f"{band}\n(n={int(of_endpoint.loc[band, 'n_users'])})" for band in bands],
                           fontsize=FONT["tick"] - 2, rotation=20, ha="right")
        ax.set_xlim(-0.5, len(bands) - 0.5)
        ax.set_ylabel(label, fontsize=FONT["axis_label"])
        ax.set_xlabel(band_title, fontsize=FONT["axis_label"])
        ax.tick_params(axis="y", labelsize=FONT["tick"])
        # no panel label: it would repeat the y label; the caption names the session window
    # no title in the image: the caption carries it (MC, 2026-12-08)
    fig.tight_layout()
    fig.savefig(path, dpi=FIGURE_DPI, bbox_inches="tight")
    plt.close(fig)


# ---------------------------------------------------------------------------
# The analysis on loaded frames
# ---------------------------------------------------------------------------

def analyze(sessions_all_groups: pd.DataFrame, windows_all_groups: pd.DataFrame) -> Dict[str, pd.DataFrame]:
    """Every table, from frames the loaders admitted:

      sessions_all_groups  the sessions of the population, every diagnosis group (prepare_exercise_sessions)
      windows_all_groups   their covered and analyzed windows (prepare_exercise_endpoints)

    Pure pandas, so the offline test runs it on hand-built frames.
    """
    # Read: the sessions and the windows. Do: the type 1 groups and the session-level values.
    population = sessions_all_groups[sessions_all_groups["diagnosis_group"].isin(PRIMARY_DIAGNOSIS_GROUPS)]
    windows = add_session_values(windows_all_groups[windows_all_groups["diagnosis_group"].isin(PRIMARY_DIAGNOSIS_GROUPS)])
    print(f"  {len(population)} session(s) and {len(windows)} analyzed window(s) of type 1 users")

    print("\n2. Tables 8.3a to 8.3f...")
    tables = {"table_8_3a_sessions_by_setting": table_8_3a(population)}
    tables["table_8_3b_parametric"], tables["table_8_3b_nonparametric"] = setting_comparisons(windows, narrow=False)
    tables["table_8_3c_by_insulin_needs_band"] = by_band(windows, NEEDS_BAND_COLUMN, NEEDS_BANDS)
    tables["table_8_3d_by_target_band"] = by_band(windows, TARGET_BAND_COLUMN, TARGET_BANDS)
    tables["table_8_3e_parametric"], tables["table_8_3e_nonparametric"] = setting_comparisons(windows, narrow=True)
    tables["table_8_3f_models"] = table_8_3f(windows)

    print("\n3. The data of Figures 8.3a and 8.3b...")
    tables["figure_8_3a_by_insulin_needs_band"] = band_figure_data(windows, NEEDS_BAND_COLUMN, NEEDS_BANDS)
    tables["figure_8_3b_by_target_band"] = band_figure_data(windows, TARGET_BAND_COLUMN, TARGET_BANDS)
    return tables


def produce_outputs(sessions_all_groups: pd.DataFrame, windows_all_groups: pd.DataFrame,
                    output_dir: str) -> Dict[str, pd.DataFrame]:
    """The tables (analyze), written to the analysis's own folder, emptied first (STYLE.md §5),
    and the figures. Hard check: the folder holds exactly the files of WRITTEN_FILES."""
    tables = analyze(sessions_all_groups, windows_all_groups)
    shutil.rmtree(output_dir, ignore_errors=True)
    os.makedirs(output_dir)
    print("\n4. Writing the tables and the figures...")
    for name, table in tables.items():
        write_csv(table, output_dir, f"{name}.csv")
    band_figure(tables["figure_8_3a_by_insulin_needs_band"], NEEDS_BANDS, "Insulin needs band",
                os.path.join(output_dir, "figure_8_3a_by_insulin_needs_band.png"))
    band_figure(tables["figure_8_3b_by_target_band"], TARGET_BANDS, "Target band",
                os.path.join(output_dir, "figure_8_3b_by_target_band.png"))
    written = sorted(os.listdir(output_dir))
    assert written == sorted(WRITTEN_FILES), f"the files written and WRITTEN_FILES differ on {sorted(set(written) ^ set(WRITTEN_FILES))}"
    return tables


# ---------------------------------------------------------------------------
# Main
# ---------------------------------------------------------------------------

def run_analysis(spark, output_dir: str = None) -> Dict[str, pd.DataFrame]:
    output_dir = output_dir or OUTPUT_DIR
    print("=" * 60)
    print("Exercise presets, Analysis 3: presets near the reference setting")
    print("=" * 60)

    # Read: the sessions of the population and their covered and analyzed windows, every
    # diagnosis group, each through its loader.
    print("\n1. Loading the sessions and the windows (every diagnosis group)...")
    sessions = load_exercise_sessions(spark, diagnosis_groups=None)
    windows = load_exercise_endpoints(spark, sessions)

    tables = produce_outputs(sessions, windows, output_dir)
    print("\n" + "=" * 60)
    print(f"Analysis complete: {output_dir}")
    print("=" * 60)
    return tables


def run_in_databricks(spark):
    return run_analysis(spark)


if __name__ == "__main__":
    run_in_databricks(spark)  # type: ignore[name-defined]  # noqa: F821  (the Databricks notebook global)

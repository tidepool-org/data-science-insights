"""Analysis for PLN-RFAI-0001: glycemic outcomes by dosing strategy and confirmed
insulin class (rapid-acting against ultra-rapid-acting) in real-world Loop use.

Rewritten on 2026-12-05 on the staged cohort tables, in place of the scaffold of
2026-09-21. The methods are those of the Test Methods sections "Confirmed Insulin
Class" and "Comparisons Between Insulin Groups"; the tables carry the plan's
numbers, and the figures (WRITTEN_FIGURES) are drawn from the same frames.

Two analyses and their pediatric repeat:

  Dosing days by insulin type (Tables 8.1a to 8.1e, 8.3a). Every outcome day:
      an eligible autobolus or temporary-basal day with day coverage and a
      single brand. The staging computes a user's value in a subgroup (dosing
      strategy, insulin group, age group) once, over the readings of all the
      user's outcome days in it (compute_glycemic_endpoints.py, mode
      dosing_days_insulin). Here each subgroup is summarized across users,
      and within a dosing strategy three insulin groups are compared with the
      rapid-acting group. Estimation only: intervals, no tests.

  Transition windows by insulin type (Tables 8.2a to 8.2d, 8.3b). The windows
      of the transition population with a confirmed insulin type. Within each
      insulin group, the paired comparison of analysis 8-1, by analysis 8-1's
      own table function, and the non-inferiority criterion on time in range.
      Between insulin groups, the paired differences are compared by Welch's
      t-test and the Mann-Whitney test, and across the four brands by one-way
      analysis of variance and the Kruskal-Wallis test.

Inputs, each population through analysis/utils/data_loading.py, which asserts
every derived column against its criteria:
  dev.fda_510k_rwd.dosing_day_insulin_cohort               one row per Loop user-day
  dev.fda_510k_rwd.glycemic_endpoints_dosing_days_insulin   one row per user and subgroup
  dev.fda_510k_rwd.transition_insulin_cohort                one row per window
  dev.fda_510k_rwd.transition_cohort and glycemic_endpoints_transition (load_transition_endpoints)
  dev.fda_510k_rwd.glycemic_endpoints_ab_days               the reproduction check of the autobolus days
  outputs/analysis_8_1/table_8_1a_*.csv                     analysis 8-1 of the same run

Hard checks (the run halts on failure, on the synthetic data and on production alike):
  the cohort tables' derived columns (the loaders);
  the endpoints table against the outcome days, subgroup for subgroup (the loader);
  every window of the transition population is in the insulin table once;
  the all-users block of Table 8.2a reproduces analysis 8-1's Table 8.1a of the same run;
  a user whose autobolus outcome days are all outcome days here, of one class, has in
      that class the values of the outcomes by guardrail group (glycemic_endpoints_ab_days);
  no user identifier column in any written file.
The plan's two checks against the insulin-type supplement (the group counts, and the
day and user totals) need the supplement's values and are not made here.

Outputs: outputs/analysis_rfai_insulin_class_outcomes/, the files of WRITTEN_TABLES,
the post-hoc tables of POSTHOC_TABLES when a test across the brands calls for them, the
tables of AGE_REPEAT_TABLES for an age group with a window, and the figures of WRITTEN_FIGURES.
"""
import importlib.util
import io
import os
import shutil
from typing import Dict, List, Optional, Tuple

import numpy as np
import pandas as pd

from utils.cohort_flow import (
    count_flow,
    count_window_insulin_types,
    dosing_day_insulin_stages,
    transition_insulin_stages,
)
from utils.data_loading import (
    AGE_BAND_UNKNOWN,
    AGE_GROUP_ALL,
    AGE_GROUP_LEVEL_ALL,
    AGE_GROUP_LEVEL_BAND,
    AGE_GROUP_LEVEL_PEDIATRIC,
    AGE_GROUP_PEDIATRIC,
    CATALOG,
    DOSING_STRATEGY_AUTOBOLUS,
    DOSING_STRATEGY_TEMP_BASAL,
    INSULIN_CLASS_NOT_ON_LABEL,
    INSULIN_CLASS_RAPID_ACTING,
    INSULIN_CLASS_ULTRA_RAPID_ACTING,
    INSULIN_GROUP_LEVEL_BRAND,
    INSULIN_GROUP_LEVEL_CLASS,
    PEDIATRIC_AGE_BANDS,
    PRIMARY_DIAGNOSIS_GROUPS,
    SEGMENT_KEY,
    WINDOW_INSULIN_BOTH_RAPID_ACTING,
    WINDOW_INSULIN_MULTIPLE,
    WINDOW_INSULIN_NOT_CONFIRMED,
    analysis_dir,
    as_bool,
    load_dosing_day_insulin_cohort,
    load_dosing_day_insulin_endpoints,
    load_transition_endpoints,
    load_transition_insulin_cohort,
    prepare_dosing_day_insulin_cohort,
)
from utils.constants import FONT
from utils.diagnosis_series import DIAGNOSIS_SERIES, MIN_USERS_PER_SERIES
from utils.spark_frames import to_pandas
from utils.statistics import (
    compare_two_groups,
    compute_between_subgroup_stats,
    compute_posthoc,
    dunn_test,
    mean_t_interval,
    paired_non_inferiority,
    summarize_distribution,
)

# ---------------------------------------------------------------------------
# Constants (PLN-RFAI-0001 sections 7 and 8; Test Methods, "Confirmed Insulin Class")
# ---------------------------------------------------------------------------
OUTPUT_DIR = "outputs/analysis_rfai_insulin_class_outcomes"
# Analysis 8-1's folder in the same run: the all-users block of Table 8.2a must reproduce it.
PRODUCTION_8_1_DIR = "outputs/analysis_8_1"
TABLE_8_1A_FILES = ("table_8_1a_parametric.csv", "table_8_1a_nonparametric.csv")
# Analysis 8-1 as a module (its file name carries hyphens): the within-group tables are its.
PAIRED_ANALYSIS_FILE = (
    "analysis_8-1_comparative_clinical_performance_and_safety_of_autobolus_vs_temporary_basal_dosing_strategies.py"
)
AB_DAY_ENDPOINTS_TABLE = f"{CATALOG}.glycemic_endpoints_ab_days"

# A subgroup or group of fewer users is reported as its users and days, no other statistic
# (Test Methods, "Age Bands"). The report's methods text reads this constant. A statistical
# rule, not a privacy control (MC, 2026-12-07): a mean, spread, or interval of fewer users is
# too unstable to report. It does not stop a withheld group's values being recovered by
# subtraction (on the dosing days a class is exactly its two brands, so the class and the other
# brand give the withheld brand's mean; on the transition windows the rapid-acting class is its
# two brands and the windows confirmed on both, which are reported under no group of their own,
# so the class and its two brands give those windows' mean), and no complementary suppression
# is applied. To address with
# compliance: whether the donated data is protected health information, what the donation
# consent promises about publication, and whether Tidepool sets a minimum cell size; if small
# groups must be protected, withhold the other brand of the class as well.
SMALL_SUBGROUP_USERS = 5
# The sensitivity analysis of the dosing days: users with at least this many outcome days
# in the subgroup (Table 8.1d). The report's methods text reads this constant.
MIN_DAYS_SENSITIVITY = 14
# The non-inferiority margin on time in range, percentage points (analysis 8-1).
NI_MARGIN_TIR = 5.0
# Confidence level 95%. The post-hoc tests across the four brands run for an endpoint where
# the analysis of variance or the Kruskal-Wallis test gives a p-value below this.
ALPHA = 0.05
HOURS_PER_DAY = 24.0

# The insulin groups: (label, level, value in the data). A class holds the days, or the
# windows, of its brands.
RAPID_ACTING = ("RAI", INSULIN_GROUP_LEVEL_CLASS, INSULIN_CLASS_RAPID_ACTING)
ULTRA_RAPID_ACTING = ("URAI", INSULIN_GROUP_LEVEL_CLASS, INSULIN_CLASS_ULTRA_RAPID_ACTING)
NOT_ON_LABEL = ("Not on label", INSULIN_GROUP_LEVEL_CLASS, INSULIN_CLASS_NOT_ON_LABEL)
NOVOLOG = ("Novolog", INSULIN_GROUP_LEVEL_BRAND, "Novolog")
HUMALOG = ("Humalog", INSULIN_GROUP_LEVEL_BRAND, "Humalog")
FIASP = ("Fiasp", INSULIN_GROUP_LEVEL_BRAND, "Fiasp")
LYUMJEV = ("Lyumjev", INSULIN_GROUP_LEVEL_BRAND, "Lyumjev")
APIDRA = ("Apidra", INSULIN_GROUP_LEVEL_BRAND, "Apidra")
CLASS_GROUPS = [RAPID_ACTING, ULTRA_RAPID_ACTING, NOT_ON_LABEL]
BRAND_GROUPS = [NOVOLOG, HUMALOG, FIASP, LYUMJEV, APIDRA]
# The four groups the comparisons report, then the two rapid-acting brands the transition
# tables carry for the appendix. Apidra enters no comparison.
REPORTED_GROUPS = [RAPID_ACTING, ULTRA_RAPID_ACTING, FIASP, LYUMJEV]
TRANSITION_GROUPS = REPORTED_GROUPS + [NOVOLOG, HUMALOG]
# Each compared group is compared with the rapid-acting group; the ultra-rapid-acting class
# on time in range is the comparison named in advance.
REFERENCE_GROUP = RAPID_ACTING
COMPARED_GROUPS = [ULTRA_RAPID_ACTING, FIASP, LYUMJEV]
# The four brands of the proposed labeling, compared together.
FOUR_BRANDS = [NOVOLOG, HUMALOG, FIASP, LYUMJEV]
ALL_USERS = "All users"

DOSING_STRATEGIES = [DOSING_STRATEGY_TEMP_BASAL, DOSING_STRATEGY_AUTOBOLUS]
ALL_AGES = [(AGE_GROUP_LEVEL_ALL, AGE_GROUP_ALL)]
ADULT_AGE_BAND = "18+"
PEDIATRIC_AND_ADULT = [(AGE_GROUP_LEVEL_PEDIATRIC, AGE_GROUP_PEDIATRIC), (AGE_GROUP_LEVEL_BAND, ADULT_AGE_BAND)]
AGE_UNKNOWN = [(AGE_GROUP_LEVEL_BAND, AGE_BAND_UNKNOWN)]
# The age groups of every table of the dosing days, in the reporting order: all ages, pediatric
# (6-17), adult (18+), and age unknown (MC, 2026-12-08: "everywhere age comes up, show All, peds,
# adult, none"; 2026-12-07: adult against pediatric throughout, the bands 6-11 and 12-17 are not
# reported). A user of unknown age is in all ages and in the age-unknown group.
BY_AGE = PEDIATRIC_AND_ADULT + AGE_UNKNOWN
DOSING_DAY_AGE_GROUPS = ALL_AGES + BY_AGE
# How an age group is written in a table where that is not its value in the staged tables: the
# staging's band of a user with no usable date of birth is AGE_BAND_UNKNOWN.
AGE_GROUP_AS_WRITTEN = {AGE_BAND_UNKNOWN: "age unknown"}
# The age groups the transition window analyses are repeated on, after every window (Tables 8.2a
# to 8.2d): (the tables' name, the age group as written, its age bands). A window's age band is
# its band on the first day of the window. The pediatric tables are always written; the adult and
# the age-unknown tables are written when the group has a window (AGE_REPEAT_TABLES).
WINDOW_AGE_REPEATS = [
    ("8_3b", AGE_GROUP_PEDIATRIC, PEDIATRIC_AGE_BANDS),
    ("8_3c", ADULT_AGE_BAND, (ADULT_AGE_BAND,)),
    ("8_3d", AGE_GROUP_AS_WRITTEN[AGE_BAND_UNKNOWN], (AGE_BAND_UNKNOWN,)),
]
ALWAYS_WRITTEN_AGE_REPEATS = ("8_3b",)

# The endpoints of a dosing-day subgroup: (column, label). The two event rates are
# of glucose data are computed here from the staged counts.
DOSING_DAY_ENDPOINTS: List[Tuple[str, str]] = [
    ("tir", "Time 70–180 mg/dL (%)"),
    ("tbr", "Time <70 mg/dL (%)"),
    ("tbr_very_low", "Time <54 mg/dL (%)"),
    ("hypo_events_per_hour", "Hypoglycemic events per hour of the outcome days"),
    ("hypo_events_per_day", "Hypoglycemic events per outcome day"),
    ("tar", "Time >180 mg/dL (%)"),
    ("tar_very_high", "Time >250 mg/dL (%)"),
    ("mean_glucose", "Mean glucose (mg/dL)"),
    ("cv", "Coefficient of variation (%)"),
    ("outcome_days", "Outcome days per user"),
]
# The endpoints the comparisons between insulin groups are made on; the amounts of data are
# described, not compared.
COMPARED_DOSING_DAY_ENDPOINTS = [endpoint for endpoint in DOSING_DAY_ENDPOINTS if endpoint[0] != "outcome_days"]

# The endpoints of a transition window, as analysis 8-1 names its columns:
# (label, temporary-basal column, autobolus column).
TRANSITION_ENDPOINTS: List[Tuple[str, str, str]] = [
    ("Time 70–180 mg/dL (%)", "tir_seg1", "tir_seg2"),
    ("Time <70 mg/dL (%)", "tbr_seg1", "tbr_seg2"),
    ("Time <54 mg/dL (%)", "tbr_very_low_seg1", "tbr_very_low_seg2"),
    ("Hypoglycemic events (n/14 d)", "hypo_events_seg1", "hypo_events_seg2"),
    ("Time >180 mg/dL (%)", "tar_seg1", "tar_seg2"),
    ("Time >250 mg/dL (%)", "tar_very_high_seg1", "tar_very_high_seg2"),
    ("Mean glucose (mg/dL)", "mean_glucose_seg1", "mean_glucose_seg2"),
    ("Coefficient of variation (%)", "cv_seg1", "cv_seg2"),
]
TIME_IN_RANGE = next(endpoint for endpoint in TRANSITION_ENDPOINTS if endpoint[1] == "tir_seg1")
# The columns of the transition insulin table that the analysis attaches to each window.
WINDOW_INSULIN_COLUMNS = ["window_insulin_type", "insulin_class", "age_band", "in_transition_insulin_cohort"]

# The values the reproduction check against the outcomes by guardrail group compares, and how
# close they must be: the same readings give the same values, and the margin absorbs the order
# of floating-point sums.
REPRODUCED_AB_DAY_COLUMNS = ["cbg_count", "tbr_very_low", "tbr", "tir", "tar", "tar_very_high",
                             "mean_glucose", "cv", "hypo_events"]
REPRODUCTION_TOLERANCE = 1e-9

# The statistics of a summary; a group below SMALL_SUBGROUP_USERS keeps its counts and has
# these emptied.
PARAMETRIC_STATISTICS = ("mean", "sd", "ci_low", "ci_high")
NONPARAMETRIC_STATISTICS = ("median", "q1", "q3")
# Column names that identify a user, compared in lower case without underscores; no written
# table may carry one.
USER_ID_COLUMN_NAMES = ("userid", "ptid")

# Every file the analysis writes, in its folder.
WRITTEN_TABLES = [
    "table_8_1a_population.csv",
    "table_8_1b_parametric.csv", "table_8_1b_nonparametric.csv",
    "table_8_1c_parametric.csv", "table_8_1c_nonparametric.csv",
    "table_8_1d_parametric.csv", "table_8_1d_nonparametric.csv", "table_8_1d_removed.csv",
    "table_8_1e_between_group_differences.csv",
    "table_8_2_flow.csv",
    "table_8_2a_parametric.csv", "table_8_2b_nonparametric.csv",
    "table_8_2c_between_group_comparisons.csv", "table_8_2c_four_brands.csv",
    "table_8_2d_non_inferiority.csv",
    "table_8_3a_parametric.csv", "table_8_3a_nonparametric.csv",
    "table_8_3b_parametric.csv", "table_8_3b_nonparametric.csv",
    "table_8_3b_between_group_comparisons.csv", "table_8_3b_four_brands.csv",
    "table_8_3b_non_inferiority.csv",
    "table_8_4a_data_checks.csv", "table_8_4a_window_insulin_types.csv",
    "table_8_1b_by_diagnosis_series.csv", "table_8_2d_by_diagnosis_series.csv",
]
# Every figure, drawn after the tables into the same folder (PLN-RFAI-0001 sections 8.1 to 8.3).
WRITTEN_FIGURES = [
    "figure_8_1a_time_in_ranges.png",
    "figure_8_1b_distributions_range_and_hypoglycemia.png",
    "figure_8_1c_distributions_hyperglycemia_and_overall.png",
    "figure_8_2a_time_in_ranges.png",
    "figure_8_2b_paired_values.png",
    "figure_8_2c_paired_differences.png",
    "figure_8_3a_time_in_ranges_by_age.png",
]
# The figures' drawing: resolution, the widths of a stacked bar, a violin, and a box in units of
# the gap between groups, the gap between the two dosing-strategy blocks, and the jittered points.
BAR_WIDTH = 0.5
VIOLIN_WIDTH = 0.7
BOX_WIDTH = 0.25
BLOCK_GAP = 1
JITTER_HALF_WIDTH = 0.12
POINT_SIZE = 8
POINT_ALPHA = 0.35
VIOLIN_ALPHA = 0.3
# How far below the axis a pair's group name sits, in points, under tick labels of one line and of three.
PAIR_LABEL_UNDER_ONE_LINE = -30
PAIR_LABEL_UNDER_THREE_LINES = -62

# Written only when a test across the four brands gives a p-value below ALPHA, for every
# window and for the windows of each age group.
POSTHOC_TABLES = [f"table_{stem}_posthoc_{test}.csv"
                  for stem in ["8_2c"] + [stem for stem, _, _ in WINDOW_AGE_REPEATS] for test in ("tukey", "dunn")]
# Written only when the age group has a window: the adult and the age-unknown repeats of the
# transition window analyses.
AGE_REPEAT_TABLES = [f"table_{stem}_{name}.csv"
                     for stem, _, _ in WINDOW_AGE_REPEATS if stem not in ALWAYS_WRITTEN_AGE_REPEATS
                     for name in ("parametric", "nonparametric", "between_group_comparisons", "four_brands",
                                  "non_inferiority")]


def age_group_as_written(age_group: str) -> str:
    """The age group as a table carries it: "age unknown" for the staging's unknown band."""
    return AGE_GROUP_AS_WRITTEN.get(age_group, age_group)


# ---------------------------------------------------------------------------
# The dosing days by insulin type
# ---------------------------------------------------------------------------

def add_rates(endpoints: pd.DataFrame) -> pd.DataFrame:
    """The two hypoglycemic event rates of each per-user observation: events per hour of the
    outcome days (calendar hours, 24 to a day, whatever the glucose data within the day, as the
    rates of the outcomes by guardrail group; MC, 2026-12-07) and events per outcome day."""
    out = endpoints.copy()
    days = out["outcome_days"].astype(float)
    out["hypo_events_per_hour"] = out["hypo_events"].astype(float) / (days * HOURS_PER_DAY)
    out["hypo_events_per_day"] = out["hypo_events"].astype(float) / days
    return out


def select_subgroup(observations: pd.DataFrame, dosing_strategy: str, group: Tuple[str, str, str],
                    age_group_level: str, age_group: str) -> pd.DataFrame:
    """The per-user observations of one subgroup."""
    _, level, value = group
    return observations[(observations["dosing_strategy"] == dosing_strategy)
                        & (observations["insulin_group_level"] == level)
                        & (observations["insulin_group"] == value)
                        & (observations["age_group_level"] == age_group_level)
                        & (observations["age_group"] == age_group)]


def summarize_subgroup(observations: pd.DataFrame) -> Dict:
    """One subgroup's per-user observations summarized across users: the users, the outcome
    days, and for each endpoint the mean, standard deviation, and t-interval of the mean, and
    the median and quartiles. Below SMALL_SUBGROUP_USERS users only the counts are kept."""
    n_users = int(observations["_userId"].nunique())
    assert n_users == len(observations), "a subgroup holds more than one row for a user"
    withheld = n_users < SMALL_SUBGROUP_USERS
    row = {"n_users": n_users, "n_days": int(observations["outcome_days"].sum()), "withheld": withheld}
    for column, _ in DOSING_DAY_ENDPOINTS:
        interval = mean_t_interval(observations[column], alpha=ALPHA)
        distribution = summarize_distribution(observations[column])
        for statistic in PARAMETRIC_STATISTICS:
            row[f"{column}_{statistic}"] = np.nan if withheld else interval[statistic]
        for statistic in NONPARAMETRIC_STATISTICS:
            row[f"{column}_{statistic}"] = np.nan if withheld else distribution[statistic]
    return row


def summarize_subgroups(observations: pd.DataFrame, groups, age_groups) -> pd.DataFrame:
    """Every (dosing strategy, insulin group, age group) of the groups and age groups given,
    one row each, an empty subgroup included with zero users."""
    rows = []
    for dosing_strategy in DOSING_STRATEGIES:
        for group in groups:
            for age_group_level, age_group in age_groups:
                subgroup = select_subgroup(observations, dosing_strategy, group, age_group_level, age_group)
                rows.append({"dosing_strategy": dosing_strategy, "insulin_group": group[0],
                             "insulin_group_level": group[1], "age_group": age_group_as_written(age_group),
                             **summarize_subgroup(subgroup)})
    return pd.DataFrame(rows)


def split_parametric_nonparametric(summary: pd.DataFrame) -> Tuple[pd.DataFrame, pd.DataFrame]:
    """The two parts of an outcome table of the dosing days: the parametric part (mean,
    standard deviation, and interval) and the nonparametric part (median and quartiles),
    each with the subgroup's labels and counts."""
    parametric_suffixes = tuple(f"_{s}" for s in PARAMETRIC_STATISTICS)
    nonparametric_suffixes = tuple(f"_{s}" for s in NONPARAMETRIC_STATISTICS)
    common = [c for c in summary.columns if not c.endswith(parametric_suffixes + nonparametric_suffixes)]
    parametric = summary[common + [c for c in summary.columns if c.endswith(parametric_suffixes)]]
    nonparametric = summary[common + [c for c in summary.columns if c.endswith(nonparametric_suffixes)]]
    return parametric, nonparametric


def between_group_differences(observations: pd.DataFrame) -> pd.DataFrame:
    """Table 8.1e: within each dosing strategy and age group (DOSING_DAY_AGE_GROUPS), each
    compared insulin group minus the rapid-acting group on each endpoint: the difference in
    means with Welch's interval, and Hedges' g. No test. A comparison with a group below
    SMALL_SUBGROUP_USERS keeps its counts. Each comparison carries the number of users with a
    value in both groups, which Welch's method takes to be independent (Test Methods: "their
    number is reported with each difference")."""
    rows = []
    for dosing_strategy in DOSING_STRATEGIES:
        for age_group_level, age_group in DOSING_DAY_AGE_GROUPS:
            reference = select_subgroup(observations, dosing_strategy, REFERENCE_GROUP, age_group_level, age_group)
            for group in COMPARED_GROUPS:
                compared = select_subgroup(observations, dosing_strategy, group, age_group_level, age_group)
                in_both = len(set(compared["_userId"]) & set(reference["_userId"]))
                for column, label in COMPARED_DOSING_DAY_ENDPOINTS:
                    result = compare_two_groups(compared[column], reference[column], alpha=ALPHA)
                    withheld = min(result["n_a"], result["n_b"]) < SMALL_SUBGROUP_USERS
                    rows.append({
                        "dosing_strategy": dosing_strategy, "age_group": age_group_as_written(age_group),
                        "comparison": f"{group[0]} − {REFERENCE_GROUP[0]}",
                        "endpoint": label, "n_users_compared": result["n_a"], "n_users_reference": result["n_b"],
                        "n_users_in_both": in_both, "withheld": withheld,
                        **{key: (np.nan if withheld else result[key])
                           for key in ("mean_a", "mean_b", "diff", "ci_low", "ci_high", "hedges_g")},
                    })
    return pd.DataFrame(rows)


def sensitivity_minimum_days(observations: pd.DataFrame) -> Tuple[pd.DataFrame, pd.DataFrame]:
    """Table 8.1d: the reported groups in each age group, on the per-user observations with at
    least MIN_DAYS_SENSITIVITY outcome days, and the users and days the rule removes from each."""
    kept = observations[observations["outcome_days"] >= MIN_DAYS_SENSITIVITY]
    summary = summarize_subgroups(kept, REPORTED_GROUPS, DOSING_DAY_AGE_GROUPS)
    removed_rows = []
    for dosing_strategy in DOSING_STRATEGIES:
        for age_group_level, age_group in DOSING_DAY_AGE_GROUPS:
            for group in REPORTED_GROUPS:
                every = select_subgroup(observations, dosing_strategy, group, age_group_level, age_group)
                removed = every[every["outcome_days"] < MIN_DAYS_SENSITIVITY]
                removed_rows.append({"dosing_strategy": dosing_strategy,
                                     "age_group": age_group_as_written(age_group),
                                     "insulin_group": group[0],
                                     "n_users_removed": int(len(removed)),
                                     "n_days_removed": int(removed["outcome_days"].sum())})
    return summary, pd.DataFrame(removed_rows)


def dosing_day_flow(days: pd.DataFrame, population: pd.DataFrame) -> pd.DataFrame:
    """Table 8.1a: for each dosing strategy, the flow from its dosing days to the outcome days,
    in days and users by diagnosis group, then the outcome days of the primary groups by insulin
    group. A user with days of two groups counts in each, so the users of those rows do not add
    up to the population's users."""
    parts = []
    for dosing_strategy in DOSING_STRATEGIES:
        flow = count_flow(days, dosing_day_insulin_stages(dosing_strategy), unit="days")
        flow.insert(0, "dosing_strategy", dosing_strategy)
        parts.append(flow)
        of_strategy = population[population["dosing_strategy"] == dosing_strategy]
        rows = []
        for label, level, value in CLASS_GROUPS + BRAND_GROUPS:
            column = "insulin_class" if level == INSULIN_GROUP_LEVEL_CLASS else "insulin_type"
            of_group = of_strategy[of_strategy[column] == value]
            rows.append({"dosing_strategy": dosing_strategy, "stage": f"of which {label}",
                         "description": f"Outcome days of the {level} {value}", "group": "primary",
                         "n_users": int(of_group["_userId"].nunique()), "n_days": int(len(of_group))})
        parts.append(pd.DataFrame(rows))
    return pd.concat(parts, ignore_index=True)


# ---------------------------------------------------------------------------
# The transition windows by insulin type
# ---------------------------------------------------------------------------

def attach_window_insulin(transition: pd.DataFrame, windows: pd.DataFrame) -> pd.DataFrame:
    """The transition population with each window's insulin type, class, age band, and
    population flag, matched on the window key. Hard check: every window of the transition
    population is in the insulin table once, and flagged there as in the transition population."""
    insulin = windows[SEGMENT_KEY + WINDOW_INSULIN_COLUMNS + ["in_transition_cohort"]].rename(
        columns={"in_transition_cohort": "in_transition_cohort_insulin_table"})
    assert not insulin.duplicated(SEGMENT_KEY).any(), "a window is on more than one row of the insulin table"
    matched = transition.merge(insulin, on=SEGMENT_KEY, how="left", indicator=True)
    unmatched = int((matched["_merge"] != "both").sum())
    assert unmatched == 0, f"{unmatched} window(s) of the transition population are not in the insulin table"
    not_flagged = int((~as_bool(matched["in_transition_cohort_insulin_table"])).sum())
    assert not_flagged == 0, (
        f"{not_flagged} window(s) of the transition population are not flagged as such in the insulin table")
    return matched.drop(columns=["_merge", "in_transition_cohort_insulin_table"])


def windows_of_group(transition: pd.DataFrame, group: Tuple[str, str, str]) -> pd.DataFrame:
    """The windows of one insulin group: a confirmed insulin type of the class or the brand. A
    window confirmed on the two rapid-acting brands is in the rapid-acting class and in neither
    brand's group (MC, 2026-12-08), so that class holds more windows than its two brands together."""
    _, level, value = group
    confirmed = transition[as_bool(transition["in_transition_insulin_cohort"])]
    column = "insulin_class" if level == INSULIN_GROUP_LEVEL_CLASS else "window_insulin_type"
    return confirmed[confirmed[column] == value]


def paired_differences(windows: pd.DataFrame, endpoint: Tuple[str, str, str]) -> pd.Series:
    """Each user's paired difference on one endpoint, autobolus period minus temporary-basal period."""
    label, temp_basal, autobolus = endpoint
    return (windows[autobolus].astype(float) - windows[temp_basal].astype(float)).rename(label)


def load_paired_analysis():
    """Analysis 8-1 as a module, so that the paired comparison within an insulin group is the
    comparison of the transition population, value for value."""
    path = os.path.join(analysis_dir(), PAIRED_ANALYSIS_FILE)
    spec = importlib.util.spec_from_file_location("insulin_paired_analysis", path)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def withheld_block(windows: pd.DataFrame) -> pd.DataFrame:
    """The rows of a group below SMALL_SUBGROUP_USERS: each endpoint with its number of pairs
    and no statistic. Analysis 8-1's table function is not called on so few windows."""
    return pd.DataFrame([{"Endpoint": label,
                          "N": int((windows[temp_basal].notna() & windows[autobolus].notna()).sum())}
                         for label, temp_basal, autobolus in TRANSITION_ENDPOINTS])


def labelled_block(table: pd.DataFrame, label: str, withheld: bool) -> pd.DataFrame:
    """One group's block of a within-group table: the group's label first, the withheld flag last."""
    block = table.copy()
    block.insert(0, "Insulin group", label)
    block["withheld"] = withheld
    return block


def within_group_tables(transition: pd.DataFrame, groups, create_table_8_1a) -> Tuple[pd.DataFrame, pd.DataFrame]:
    """Tables 8.2a and 8.2b: analysis 8-1's two tables for every window given (the all-users
    block) and for each insulin group, one block per group. A group below SMALL_SUBGROUP_USERS
    keeps its numbers of pairs and has no statistic."""
    parametric_parts, nonparametric_parts = [], []
    blocks = [(ALL_USERS, transition)] + [(group[0], windows_of_group(transition, group)) for group in groups]
    for label, windows in blocks:
        withheld = len(windows) < SMALL_SUBGROUP_USERS
        if withheld:
            parametric = nonparametric = withheld_block(windows)
        else:
            parametric, nonparametric = create_table_8_1a(windows)
        parametric_parts.append(labelled_block(parametric, label, withheld))
        nonparametric_parts.append(labelled_block(nonparametric, label, withheld))
    return pd.concat(parametric_parts, ignore_index=True), pd.concat(nonparametric_parts, ignore_index=True)


def check_reproduces_8_1(transition: pd.DataFrame, create_table_8_1a, folder: str) -> None:
    """Hard check: the all-users block, built by analysis 8-1's table function on the same
    windows, equals the files analysis 8-1 wrote in the same run, as written text."""
    for built, filename in zip(create_table_8_1a(transition), TABLE_8_1A_FILES):
        path = os.path.join(folder, filename)
        assert os.path.exists(path), f"{path} is missing: analysis 8-1 runs before this analysis in the same run"
        with open(path) as written:
            written_text = written.read()
        buffer = io.StringIO()
        built.to_csv(buffer, index=False)
        built_text = buffer.getvalue()
        # On a failure, name the lines that differ, so the message alone tells a change of row
        # order (8-1's file written by older code) from a change of value (different windows)
        differing = [f"  line {number}:\n    8-1 wrote: {written_line}\n    built:     {built_line}"
                     for number, (written_line, built_line)
                     in enumerate(zip(written_text.splitlines(), built_text.splitlines()), start=1)
                     if written_line != built_line]
        if len(written_text.splitlines()) != len(built_text.splitlines()):
            differing.append(f"  {len(written_text.splitlines())} lines written, {len(built_text.splitlines())} built")
        assert built_text == written_text, (
            f"the all-users block does not reproduce {path}:\n" + "\n".join(differing))
    print("  The all-users block reproduces analysis 8-1's Table 8.1a")


def between_group_comparisons(transition: pd.DataFrame) -> Tuple[pd.DataFrame, pd.DataFrame, Dict[str, pd.DataFrame]]:
    """Table 8.2c: on each endpoint, the paired differences of each compared group against the
    rapid-acting group (Welch's t-test with its interval, and the Mann-Whitney test), and across
    the four brands (analysis of variance and the Kruskal-Wallis test, then Tukey's test and
    Dunn's test with the Bonferroni adjustment where either gives a p-value below ALPHA). The
    test across brands takes the brands with at least SMALL_SUBGROUP_USERS users; both post-hoc
    tables are written whenever the post-hoc tests run."""
    reference = windows_of_group(transition, REFERENCE_GROUP)
    rows, brand_rows, posthoc = [], [], {"tukey": [], "dunn": []}
    for endpoint in TRANSITION_ENDPOINTS:
        reference_differences = paired_differences(reference, endpoint)
        for group in COMPARED_GROUPS:
            compared_differences = paired_differences(windows_of_group(transition, group), endpoint)
            result = compare_two_groups(compared_differences, reference_differences, alpha=ALPHA)
            withheld = min(result["n_a"], result["n_b"]) < SMALL_SUBGROUP_USERS
            rows.append({
                "endpoint": endpoint[0], "comparison": f"{group[0]} − {REFERENCE_GROUP[0]}",
                "named_in_advance": group == ULTRA_RAPID_ACTING and endpoint == TIME_IN_RANGE,
                "n_users_compared": result["n_a"], "n_users_reference": result["n_b"], "withheld": withheld,
                **{key: (np.nan if withheld else result[key])
                   for key in ("mean_a", "mean_b", "diff", "ci_low", "ci_high", "welch_t_stat", "welch_p_value",
                               "mann_whitney_u_stat", "mann_whitney_p_value")},
            })
        brand_differences = {group[0]: paired_differences(windows_of_group(transition, group), endpoint).dropna()
                             for group in FOUR_BRANDS}
        sizes = {label: int(len(values)) for label, values in brand_differences.items()}
        tested = {label: values for label, values in brand_differences.items() if sizes[label] >= SMALL_SUBGROUP_USERS}
        omnibus = (compute_between_subgroup_stats(list(tested.values())) if len(tested) >= 2
                   else {"p_anova": np.nan, "f_stat": np.nan, "p_kruskal": np.nan, "h_stat": np.nan})
        brand_rows.append({"endpoint": endpoint[0], **{f"n_users_{label}": n for label, n in sizes.items()},
                           "brands_tested": "+".join(tested), **omnibus})
        if len(tested) >= 2 and np.nanmin([omnibus["p_anova"], omnibus["p_kruskal"], np.inf]) < ALPHA:
            tukey, _ = compute_posthoc(tested, alpha=ALPHA)
            assert tukey is not None, f"{endpoint[0]}: Tukey's test did not run (fewer than 4 values across the brands tested)"
            posthoc["tukey"].append(tukey.assign(endpoint=endpoint[0]))
            posthoc["dunn"].append(dunn_test(tested).assign(endpoint=endpoint[0]))
    posthoc_tables = {name: pd.concat(parts, ignore_index=True) for name, parts in posthoc.items() if parts}
    return pd.DataFrame(rows), pd.DataFrame(brand_rows), posthoc_tables


def non_inferiority_by_group(transition: pd.DataFrame, groups) -> pd.DataFrame:
    """Table 8.2d: analysis 8-1's non-inferiority criterion on time in range (the lower bound of
    the two-sided interval of the mean paired difference above minus the margin), for every
    window given and within each insulin group."""
    _, temp_basal, autobolus = TIME_IN_RANGE
    rows = []
    blocks = [(ALL_USERS, transition)] + [(group[0], windows_of_group(transition, group)) for group in groups]
    for label, windows in blocks:
        withheld = len(windows) < SMALL_SUBGROUP_USERS
        row = {"insulin_group": label, "n_users": int(len(windows)), "margin": NI_MARGIN_TIR, "withheld": withheld}
        if not withheld:
            result = paired_non_inferiority(windows[temp_basal], windows[autobolus], margin=NI_MARGIN_TIR, alpha=ALPHA)
            row.update({key: result[key] for key in ("mean_diff", "sd_diff", "ci_low", "ci_high", "t_stat",
                                                     "p_value", "non_inferior")})
        rows.append(row)
    return pd.DataFrame(rows)


def transition_tables(transition: pd.DataFrame, create_table_8_1a, table: str) -> Dict[str, pd.DataFrame]:
    """Every analysis of the transition windows on the windows given: analysis 8-1's parametric
    and nonparametric tables within each insulin group, the comparisons with the rapid-acting
    group and the test across the four brands with its post-hoc tables, and the non-inferiority
    criterion within each group. `table` names the tables: "8_2" for every window (Tables 8.2a to
    8.2d) and a name of WINDOW_AGE_REPEATS for the windows of one age group, the same analyses
    repeated (MC, 2026-12-07 for the pediatric windows, 2026-12-08 for each age group)."""
    names = {"8_2": ("table_8_2a_parametric", "table_8_2b_nonparametric", "table_8_2c", "table_8_2d_non_inferiority")}
    names.update({stem: (f"table_{stem}_parametric", f"table_{stem}_nonparametric", f"table_{stem}",
                         f"table_{stem}_non_inferiority") for stem, _, _ in WINDOW_AGE_REPEATS})
    names = names[table]
    parametric_name, nonparametric_name, comparison_stem, criterion_name = names
    tables = {}
    tables[parametric_name], tables[nonparametric_name] = within_group_tables(
        transition, TRANSITION_GROUPS, create_table_8_1a)
    comparisons, four_brands, posthoc = between_group_comparisons(transition)
    tables[f"{comparison_stem}_between_group_comparisons"] = comparisons
    tables[f"{comparison_stem}_four_brands"] = four_brands
    for name, posthoc_table in posthoc.items():
        tables[f"{comparison_stem}_posthoc_{name}"] = posthoc_table
    tables[criterion_name] = non_inferiority_by_group(transition, TRANSITION_GROUPS)
    return tables


def age_repeat_tables(transition: pd.DataFrame, create_table_8_1a) -> Dict[str, pd.DataFrame]:
    """The transition window analyses repeated on the windows of each age group of
    WINDOW_AGE_REPEATS. An age group with no window writes nothing, the pediatric group
    excepted, whose tables are always written. Hard check: every window is in one age group."""
    tables, placed = {}, 0
    for stem, age_group, age_bands in WINDOW_AGE_REPEATS:
        of_age_group = transition[transition["age_band"].isin(age_bands)]
        placed += len(of_age_group)
        if of_age_group.empty and stem not in ALWAYS_WRITTEN_AGE_REPEATS:
            print(f"  No window of the age group '{age_group}': its tables are not written")
            continue
        print(f"  The windows of the age group '{age_group}': {len(of_age_group)}")
        tables.update(transition_tables(of_age_group, create_table_8_1a, stem))
    assert placed == len(transition), (
        f"{len(transition) - placed} window(s) of the transition population are in no age group of WINDOW_AGE_REPEATS")
    return tables


# ---------------------------------------------------------------------------
# Checks
# ---------------------------------------------------------------------------

def check_reproduces_ab_days(days: pd.DataFrame, observations: pd.DataFrame, ab_day_endpoints: pd.DataFrame) -> int:
    """Hard check. An autobolus outcome day of the outcomes by guardrail group is an autobolus day
    that passes the version, age, pump settings, and coverage criteria (ab_day_cohort's
    is_outcome_day). A user whose such days are all outcome days here, of one class, has the same
    readings in both analyses, so the user's value in that class (autobolus, all ages) equals the
    user's value in glycemic_endpoints_ab_days. Returns the number of users compared."""
    autobolus_outcome = days[as_bool(days["is_ab_day"]) & as_bool(days["is_version_eligible"])
                             & as_bool(days["is_age_eligible"]) & as_bool(days["is_settings_within_guardrails"])
                             & as_bool(days["is_coverage_ok"])]
    per_user = autobolus_outcome.assign(in_population=as_bool(autobolus_outcome["in_dosing_day_insulin_cohort"]))
    per_user = per_user.groupby("_userId").agg(every_day_in=("in_population", "all"),
                                               classes=("insulin_class", "nunique"))
    users = set(per_user.index[per_user["every_day_in"] & (per_user["classes"] == 1)])
    mine = observations[(observations["dosing_strategy"] == DOSING_STRATEGY_AUTOBOLUS)
                        & (observations["insulin_group_level"] == INSULIN_GROUP_LEVEL_CLASS)
                        & (observations["age_group_level"] == AGE_GROUP_LEVEL_ALL)
                        & observations["_userId"].isin(users)].set_index("_userId")
    assert set(mine.index) == users, "a compared user has no autobolus class row at all ages in the endpoints"
    theirs = ab_day_endpoints[ab_day_endpoints["_userId"].isin(users)].set_index("_userId")
    assert set(theirs.index) == users and theirs.index.is_unique, (
        f"{len(users - set(theirs.index))} compared user(s) have no single row in {AB_DAY_ENDPOINTS_TABLE}")
    for column in REPRODUCED_AB_DAY_COLUMNS:
        gaps = (mine[column].astype(float) - theirs.loc[mine.index, column].astype(float)).abs()
        largest = float(gaps.max()) if len(gaps) else 0.0
        assert largest <= REPRODUCTION_TOLERANCE, (
            f"the autobolus class values differ from {AB_DAY_ENDPOINTS_TABLE} on {column} (largest gap {largest})")
    print(f"  {len(users)} user(s) reproduce the outcomes by guardrail group")
    return len(users)


def data_checks(days: pd.DataFrame, population: pd.DataFrame, windows: pd.DataFrame,
                users_reproducing_ab_days: Optional[int]) -> pd.DataFrame:
    """Table 8.4a: the hard checks that passed, then the counts the report gives beside the
    tables, for the primary diagnosis groups."""
    reproduced = "passed" if users_reproducing_ab_days is not None else "not run"
    rows = [
        ("Hard check", "Derived columns of the two cohort tables agree with their criteria", "passed"),
        ("Hard check", "Endpoints agree with the outcome days, subgroup for subgroup", "passed"),
        ("Hard check", "Every window of the transition population is in the insulin table once", "passed"),
        ("Hard check", "The all-users block reproduces analysis 8-1's Table 8.1a", "passed"),
        ("Hard check", "Users whose autobolus outcome days carry one class reproduce the outcomes by guardrail group",
         reproduced),
        ("Hard check", "No user identifier column in any written file", "passed"),
    ]
    if users_reproducing_ab_days is not None:
        rows.append(("Diagnostic", "Users compared with the outcomes by guardrail group", users_reproducing_ab_days))
    primary_days = days[days["diagnosis_group"].isin(PRIMARY_DIAGNOSIS_GROUPS)]
    for dosing_strategy in DOSING_STRATEGIES:
        with_coverage = primary_days[(primary_days["dosing_strategy"] == dosing_strategy)
                                     & as_bool(primary_days["is_eligible_dosing_day"])
                                     & as_bool(primary_days["is_coverage_ok"])]
        branded = as_bool(with_coverage["has_branded_dose"])
        single_brand = as_bool(with_coverage["is_single_brand_day"])
        loop_3 = as_bool(with_coverage["is_loop_3_day"])
        no_version = pd.to_numeric(with_coverage["loop_version_int"], errors="coerce").isna()
        of_strategy = population[population["dosing_strategy"] == dosing_strategy]
        rows += [
            ("Diagnostic", f"{dosing_strategy}: eligible days with day coverage", int(len(with_coverage))),
            # the days with no branded dose among the days of a known Loop 3 version, and the days
            # with no version record on their own line (MC, 2026-12-07: a Loop 2 day has no record)
            ("Diagnostic", f"{dosing_strategy}: of which a known Loop 3 version", int(loop_3.sum())),
            ("Diagnostic", f"{dosing_strategy}: of those, no branded dose", int((loop_3 & ~branded).sum())),
            ("Diagnostic", f"{dosing_strategy}: of which no Loop version record", int(no_version.sum())),
            ("Diagnostic", f"{dosing_strategy}: of which more than one brand", int((branded & ~single_brand).sum())),
            ("Diagnostic", f"{dosing_strategy}: of which a single brand and a dose of an inhaled insulin, not analyzed",
             int((single_brand & as_bool(with_coverage["has_inhaled_dose"])).sum())),
            ("Diagnostic", f"{dosing_strategy}: outcome days of the brand not on the labeling",
             int((of_strategy["insulin_class"] == INSULIN_CLASS_NOT_ON_LABEL).sum())),
            # a per-user observation in each of the two compared classes: the Welch comparison of
            # Table 8.1e treats the two as independent groups, which these users are not (MC,
            # 2026-12-07: state it beside this count)
            ("Diagnostic", f"{dosing_strategy}: users with outcome days in both the rapid-acting and the "
                           f"ultra-rapid-acting class",
             int((of_strategy.groupby("_userId")["insulin_class"]
                  .agg(lambda classes: {RAPID_ACTING[2], ULTRA_RAPID_ACTING[2]} <= set(classes))).sum())),
            ("Diagnostic", f"{dosing_strategy}: users with outcome days of unknown age",
             int(of_strategy.loc[of_strategy["age_band"] == AGE_BAND_UNKNOWN, "_userId"].nunique())),
            ("Diagnostic", f"{dosing_strategy}: users with outcome days of more than one brand",
             int((of_strategy.groupby("_userId")["insulin_type"].nunique() > 1).sum())),
        ]
    in_transition = windows[as_bool(windows["in_transition_cohort"])
                            & windows["diagnosis_group"].isin(PRIMARY_DIAGNOSIS_GROUPS)]
    rows += [
        ("Diagnostic", "Windows of the transition population", int(len(in_transition))),
        ("Diagnostic", "of which a confirmed insulin type",
         int(as_bool(in_transition["has_confirmed_insulin_type"]).sum())),
        ("Diagnostic", "of which confirmed on the two rapid-acting brands, in the class and in neither brand's group",
         int((in_transition["window_insulin_type"] == WINDOW_INSULIN_BOTH_RAPID_ACTING).sum())),
        ("Diagnostic", "of which more than one insulin type",
         int((in_transition["window_insulin_type"] == WINDOW_INSULIN_MULTIPLE).sum())),
        ("Diagnostic", "of which no confirmed insulin type",
         int((in_transition["window_insulin_type"] == WINDOW_INSULIN_NOT_CONFIRMED).sum())),
        ("Diagnostic", "of which confirmed on the brand not on the labeling",
         int((in_transition["insulin_class"] == INSULIN_CLASS_NOT_ON_LABEL).sum())),
    ]
    return pd.DataFrame(rows, columns=["kind", "check", "value"])


def check_no_user_ids(frame: pd.DataFrame, name: str) -> None:
    """Hard check: a written table carries no user identifier column."""
    identifying = [c for c in frame.columns if str(c).lower().replace("_", "") in USER_ID_COLUMN_NAMES]
    assert not identifying, f"{name}: user identifier column(s) {identifying} must not be written"


def write_csv(frame: pd.DataFrame, output_dir: str, name: str) -> None:
    check_no_user_ids(frame, name)
    frame.to_csv(os.path.join(output_dir, name), index=False)
    print(f"  Saved {name} ({len(frame)} rows)")


# ---------------------------------------------------------------------------
# By diagnosis series (the appendix)
# ---------------------------------------------------------------------------

def by_diagnosis_series(observations_all_groups: pd.DataFrame,
                        transition_all_groups: pd.DataFrame) -> Tuple[pd.DataFrame, pd.DataFrame]:
    """The two classes at all ages (Table 8.1b's rows of the comparison) and Table 8.2d once per
    diagnosis series. A series of fewer than MIN_USERS_PER_SERIES users is marked not drawn; its
    groups keep their own suppression below SMALL_SUBGROUP_USERS."""
    summaries, criteria = [], []
    for label, groups in DIAGNOSIS_SERIES:
        observations = observations_all_groups[observations_all_groups["diagnosis_group"].isin(groups)]
        summary = summarize_subgroups(observations, [RAPID_ACTING, ULTRA_RAPID_ACTING], ALL_AGES)
        summary.insert(0, "diagnosis_series", label)
        summary.insert(1, "drawn", observations["_userId"].nunique() >= MIN_USERS_PER_SERIES)
        summaries.append(summary)
        windows = transition_all_groups[transition_all_groups["diagnosis_group"].isin(groups)]
        criterion = non_inferiority_by_group(windows, REPORTED_GROUPS)
        criterion.insert(0, "diagnosis_series", label)
        criterion.insert(1, "drawn", len(windows) >= MIN_USERS_PER_SERIES)
        criteria.append(criterion)
    return pd.concat(summaries, ignore_index=True), pd.concat(criteria, ignore_index=True)


# ---------------------------------------------------------------------------
# The figures (PLN-RFAI-0001 sections 8.1 to 8.3; STYLE.md section 4)
# ---------------------------------------------------------------------------

def primary_frames(endpoints: pd.DataFrame, windows: pd.DataFrame,
                   transition_all_groups: pd.DataFrame) -> Tuple[pd.DataFrame, pd.DataFrame]:
    """The per-user observations of the dosing days with their event rates, and the transition
    population with each window's insulin type, both for the primary diagnosis groups. The tables
    and the figures read the same two frames."""
    observations = add_rates(endpoints)
    observations = observations[observations["diagnosis_group"].isin(PRIMARY_DIAGNOSIS_GROUPS)]
    transition = attach_window_insulin(transition_all_groups, windows)
    transition = transition[transition["diagnosis_group"].isin(PRIMARY_DIAGNOSIS_GROUPS)]
    return observations, transition


def strategy_label(dosing_strategy: str) -> str:
    return "Temp basal" if dosing_strategy == DOSING_STRATEGY_TEMP_BASAL else "Autobolus"


def save_figure(fig, output_dir: str, name: str) -> None:
    """Write one figure. No figure draws its own title: the caption in the document carries it
    (MC, 2026-12-08). A label above a panel says what that panel holds, lettered by the shared
    writer (utils.figures.save_figure)."""
    import matplotlib.pyplot as plt
    from utils import figures
    path = os.path.join(output_dir, name)
    figures.save_figure(fig, path)
    plt.close(fig)
    print(f"  Saved: {path}")


def draw_subgroup_bars(ax, observations: pd.DataFrame, dosing_strategy: str, groups,
                       age_group_level: str, age_group: str, x_start: float) -> Tuple[List[float], List[str]]:
    """One stacked range bar per insulin group of one dosing strategy and age group, the mean per
    user of each band. A group below SMALL_SUBGROUP_USERS users gets no bar, only its counts under
    its position. Returns the bar positions and their tick labels."""
    from utils.figures import mean_bands_by_user, stacked_bar_with_callouts
    positions, labels = [], []
    for offset, group in enumerate(groups):
        x = x_start + offset
        subgroup = select_subgroup(observations, dosing_strategy, group, age_group_level, age_group)
        means, n_users = mean_bands_by_user(subgroup)
        n_days = int(subgroup["outcome_days"].sum())
        if n_users >= SMALL_SUBGROUP_USERS:
            stacked_bar_with_callouts(ax, x, means, BAR_WIDTH, legend=False)
        positions.append(x)
        labels.append(f"{group[0]}\n{n_users} users\n{n_days} days")
    return positions, labels


def label_pair(ax, x: float, text: str, offset_points: float) -> None:
    """A group's name centred under its pair of bars, offset_points below the axis, clear of the
    tick labels."""
    ax.annotate(text, xy=(x, 0), xycoords=("data", "axes fraction"), xytext=(0, offset_points),
                textcoords="offset points", ha="center", va="top", fontsize=FONT["axis_label"], fontweight="bold")


def band_legend(ax) -> None:
    """The five bands, top band first, as the stack reads."""
    from matplotlib.patches import Patch
    from utils.constants import COLORS_STACKED_BAR
    from utils.figures import BAND_LABELS, BANDS
    handles = [Patch(facecolor=COLORS_STACKED_BAR[band], label=label) for band, label in zip(BANDS, BAND_LABELS)]
    ax.legend(handles=handles[::-1], loc="upper left", bbox_to_anchor=(1.01, 1), fontsize=FONT["legend"])


def figure_8_1a(observations: pd.DataFrame, output_dir: str) -> None:
    """Figure 8.1a: time in the glycemic ranges by insulin group, one panel per dosing strategy,
    all ages. The two panels are not the same users at the same time."""
    from utils.figures import set_stacked_bar_ylim
    import matplotlib.pyplot as plt
    fig, axes = plt.subplots(1, 2, figsize=(18, 8), sharey=True)
    for ax, dosing_strategy in zip(axes, DOSING_STRATEGIES):
        positions, labels = draw_subgroup_bars(ax, observations, dosing_strategy, REPORTED_GROUPS,
                                               AGE_GROUP_LEVEL_ALL, AGE_GROUP_ALL, 0)
        ax.set_xticks(positions)
        ax.set_xticklabels(labels, fontsize=FONT["tick"])
        ax.set_title(f"{strategy_label(dosing_strategy)} days", fontsize=FONT["title"], fontweight="bold")
        set_stacked_bar_ylim(ax)
        ax.spines[["top", "right"]].set_visible(False)
    axes[0].set_ylabel("Percent time (%)", fontsize=FONT["axis_label"])
    band_legend(axes[-1])
    fig.tight_layout()
    save_figure(fig, output_dir, "figure_8_1a_time_in_ranges.png")


def endpoint_colour(column: str) -> str:
    """The colour of an endpoint: its glycemic band, or a brand colour for the others (STYLE.md
    section 4)."""
    from utils.constants import COLORS_ACCENT, COLORS_PRIMARY, COLORS_SECONDARY, COLORS_STACKED_BAR
    stem = column.replace("_seg1", "").replace("_seg2", "")
    band = {"tir": "70-180", "tbr": "54-70", "tbr_very_low": "<54", "tar": "180-250", "tar_very_high": ">250"}
    if stem in band:
        return COLORS_STACKED_BAR[band[stem]]
    return {"mean_glucose": COLORS_SECONDARY, "cv": COLORS_ACCENT}.get(stem, COLORS_PRIMARY)


def draw_distribution(ax, x: float, values: pd.Series, colour: str, seed: int, jittered: bool = True) -> None:
    """One group's values: points behind, jittered unless lines join them to a second group,
    then a violin and a box when the group holds at least SMALL_SUBGROUP_USERS users; below that
    the points only, as open markers."""
    values = values.dropna().to_numpy(dtype=float)
    if len(values) == 0:
        return
    jitter = (np.random.default_rng(seed).uniform(-JITTER_HALF_WIDTH, JITTER_HALF_WIDTH, len(values))
              if jittered else np.zeros(len(values)))
    drawn = len(values) >= SMALL_SUBGROUP_USERS
    ax.scatter(x + jitter, values, s=POINT_SIZE, alpha=POINT_ALPHA if drawn else 1.0, zorder=1,
               facecolors=colour if drawn else "none", edgecolors=colour, linewidths=0.6)
    if not drawn:
        return
    if len(np.unique(values)) > 1:
        violin = ax.violinplot([values], positions=[x], widths=VIOLIN_WIDTH, showextrema=False)
        for body in violin["bodies"]:
            body.set_facecolor(colour)
            body.set_alpha(VIOLIN_ALPHA)
            body.set_zorder(2)
    ax.boxplot([values], positions=[x], widths=BOX_WIDTH, showfliers=False, patch_artist=True,
               boxprops={"facecolor": "white", "alpha": 0.8}, zorder=3)


def figure_dosing_day_distributions(observations: pd.DataFrame, output_dir: str, columns, name: str) -> None:
    """Figures 8.1b and 8.1c: the per-user values of four endpoints, one panel each (4 by 1), the
    insulin groups in two blocks, temporary basal then autobolus, all ages."""
    import matplotlib.pyplot as plt
    labels = dict(DOSING_DAY_ENDPOINTS)
    fig, axes = plt.subplots(len(columns), 1, figsize=(14, 4.5 * len(columns)))
    for panel, (ax, column) in enumerate(zip(axes, columns)):
        ticks, tick_labels = [], []
        for block, dosing_strategy in enumerate(DOSING_STRATEGIES):
            for offset, group in enumerate(REPORTED_GROUPS):
                x = block * (len(REPORTED_GROUPS) + BLOCK_GAP) + offset
                subgroup = select_subgroup(observations, dosing_strategy, group, AGE_GROUP_LEVEL_ALL, AGE_GROUP_ALL)
                draw_distribution(ax, x, subgroup[column], endpoint_colour(column), seed=panel * 100 + x)
                ticks.append(x)
                tick_labels.append(f"{group[0]}\n{strategy_label(dosing_strategy)}\n{len(subgroup)} users")
        ax.set_xticks(ticks)
        ax.set_xticklabels(tick_labels, fontsize=FONT["tick"])
        ax.set_title(labels[column], fontsize=FONT["title"], fontweight="bold")
        ax.grid(axis="y", alpha=0.3)
        ax.spines[["top", "right"]].set_visible(False)
    fig.tight_layout()
    save_figure(fig, output_dir, name)


def paired_band_means(windows: pd.DataFrame, period: str) -> Dict[str, float]:
    """The five bands of one period, the mean over the windows with every band of both periods
    present (paired-complete, so the bars match Table 8.2a)."""
    from utils.figures import disjoint_bands
    columns = {key: f"{stem}_{period}" for key, stem in
               (("below_54", "tbr_very_low"), ("below_70", "tbr"), ("in_range", "tir"),
                ("above_180", "tar"), ("above_250", "tar_very_high"))}
    both = [f"{stem}_{p}" for stem in ("tbr_very_low", "tbr", "tir", "tar", "tar_very_high") for p in ("seg1", "seg2")]
    complete = windows.dropna(subset=both)
    return disjoint_bands(complete, columns).mean().to_dict()


def figure_8_2a(transition: pd.DataFrame, output_dir: str) -> None:
    """Figure 8.2a: time in the glycemic ranges of the temporary-basal period beside the autobolus
    period, one pair per insulin group, dashed connectors between the two bars of a pair."""
    import matplotlib.pyplot as plt
    from utils.figures import connect_band_boundaries, set_stacked_bar_ylim, stacked_bar_with_callouts
    fig, ax = plt.subplots(figsize=(18, 8))
    ticks, tick_labels = [], []
    for index, group in enumerate(REPORTED_GROUPS):
        windows = windows_of_group(transition, group)
        x_temp_basal = index * (2 + BLOCK_GAP)
        x_autobolus = x_temp_basal + 1
        if len(windows) >= SMALL_SUBGROUP_USERS:
            tops_temp_basal = stacked_bar_with_callouts(ax, x_temp_basal, paired_band_means(windows, "seg1"),
                                                        BAR_WIDTH, legend=False)
            tops_autobolus = stacked_bar_with_callouts(ax, x_autobolus, paired_band_means(windows, "seg2"),
                                                       BAR_WIDTH, legend=False)
            connect_band_boundaries(ax, x_temp_basal, x_autobolus, tops_temp_basal, tops_autobolus, BAR_WIDTH)
        ticks += [x_temp_basal, x_autobolus]
        tick_labels += ["Temp basal", "Autobolus"]
        label_pair(ax, (x_temp_basal + x_autobolus) / 2, f"{group[0]}\n{len(windows)} users",
                   PAIR_LABEL_UNDER_ONE_LINE)
    ax.set_xticks(ticks)
    ax.set_xticklabels(tick_labels, fontsize=FONT["tick"])
    set_stacked_bar_ylim(ax)
    ax.set_ylabel("Percent time (%)", fontsize=FONT["axis_label"])
    ax.spines[["top", "right"]].set_visible(False)
    band_legend(ax)
    fig.tight_layout()
    save_figure(fig, output_dir, "figure_8_2a_time_in_ranges.png")


def figure_8_2b(transition: pd.DataFrame, output_dir: str) -> None:
    """Figure 8.2b: every user's own transition, rows the insulin groups and columns time in range
    and time below 70 mg/dL; a grey line per user, a box and violin per period where the group
    holds at least SMALL_SUBGROUP_USERS users. No p-values: the statistics are in the tables."""
    import matplotlib.pyplot as plt
    from utils.constants import COLORS_ACCENT, COLORS_PRIMARY
    endpoints = TRANSITION_ENDPOINTS[:2]
    fig, axes = plt.subplots(len(REPORTED_GROUPS), len(endpoints), figsize=(12, 4.5 * len(REPORTED_GROUPS)),
                             sharey="col")
    for row, group in enumerate(REPORTED_GROUPS):
        windows = windows_of_group(transition, group)
        for column, (label, temp_basal, autobolus) in enumerate(endpoints):
            ax = axes[row, column]
            pairs = windows[[temp_basal, autobolus]].dropna()
            for before, after in pairs.to_numpy():
                ax.plot([0, 1], [before, after], "-", color="grey", alpha=0.3, lw=0.5, zorder=1)
            draw_distribution(ax, 0, pairs[temp_basal], COLORS_ACCENT, seed=0, jittered=False)
            draw_distribution(ax, 1, pairs[autobolus], COLORS_PRIMARY, seed=0, jittered=False)
            ax.set_xticks([0, 1])
            ax.set_xlim(-0.5, 1.5)
            ax.set_xticklabels(["Temp basal", "Autobolus"], fontsize=FONT["tick"])
            ax.set_title(f"{group[0]} ({len(pairs)} users): {label}", fontsize=FONT["title"],
                         fontweight="bold")
            ax.grid(axis="y", alpha=0.3)
    fig.tight_layout()
    save_figure(fig, output_dir, "figure_8_2b_paired_values.png")


def figure_8_2c(transition: pd.DataFrame, output_dir: str) -> None:
    """Figure 8.2c: each user's paired difference (autobolus minus temporary basal) by insulin
    group, one panel per endpoint in the house order, a dashed zero line, and in the time-in-range
    panel a shaded band of the non-inferiority margin either side of the rapid-acting mean."""
    import matplotlib.pyplot as plt
    fig, axes = plt.subplots(4, 2, figsize=(14, 20))
    for panel, (ax, endpoint) in enumerate(zip(axes.flatten(), TRANSITION_ENDPOINTS)):
        label, temp_basal, _ = endpoint
        for x, group in enumerate(REPORTED_GROUPS):
            draw_distribution(ax, x, paired_differences(windows_of_group(transition, group), endpoint),
                              endpoint_colour(temp_basal), seed=panel * 10 + x)
        ax.axhline(0, color="#888888", ls="--", lw=1, zorder=0)
        if endpoint == TIME_IN_RANGE:
            reference = paired_differences(windows_of_group(transition, REFERENCE_GROUP), endpoint).mean()
            ax.axhspan(reference - NI_MARGIN_TIR, reference + NI_MARGIN_TIR, color="#CCCCCC", alpha=0.4, zorder=0)
        ax.set_xticks(range(len(REPORTED_GROUPS)))
        ax.set_xticklabels([f"{group[0]}\n{len(windows_of_group(transition, group))} users" for group in REPORTED_GROUPS],
                           fontsize=FONT["tick"])
        ax.set_title(label, fontsize=FONT["title"], fontweight="bold")
        ax.set_ylabel("Autobolus − temp basal", fontsize=FONT["axis_label"])
        ax.grid(axis="y", alpha=0.3)
    fig.tight_layout()
    save_figure(fig, output_dir, "figure_8_2c_paired_differences.png")


def figure_8_3a(observations: pd.DataFrame, output_dir: str) -> None:
    """Figure 8.3a: Figure 8.1a's bars for pediatric users beside adults, one panel per age
    group, each insulin group a pair of bars (temporary basal, autobolus). A group below
    SMALL_SUBGROUP_USERS users in a strategy gets no bar, only its counts."""
    from utils.figures import set_stacked_bar_ylim
    import matplotlib.pyplot as plt
    fig, axes = plt.subplots(1, len(PEDIATRIC_AND_ADULT), figsize=(30, 9), sharey=True)
    for ax, (age_group_level, age_group) in zip(axes, PEDIATRIC_AND_ADULT):
        ticks, tick_labels = [], []
        for index, group in enumerate(REPORTED_GROUPS):
            for offset, dosing_strategy in enumerate(DOSING_STRATEGIES):
                positions, labels = draw_subgroup_bars(ax, observations, dosing_strategy, [group],
                                                       age_group_level, age_group, index * (2 + BLOCK_GAP) + offset)
                ticks += positions
                tick_labels += [f"{strategy_label(dosing_strategy)}\n{label.split(chr(10), 1)[1]}" for label in labels]
            label_pair(ax, index * (2 + BLOCK_GAP) + 0.5, group[0], PAIR_LABEL_UNDER_THREE_LINES)
        ax.set_xticks(ticks)
        ax.set_xticklabels(tick_labels, fontsize=FONT["tick"] - 1)
        ax.set_title(f"Ages {age_group}", fontsize=FONT["title"], fontweight="bold")
        set_stacked_bar_ylim(ax)
        ax.spines[["top", "right"]].set_visible(False)
    axes[0].set_ylabel("Percent time (%)", fontsize=FONT["axis_label"])
    band_legend(axes[-1])
    fig.tight_layout()
    save_figure(fig, output_dir, "figure_8_3a_time_in_ranges_by_age.png")


def write_figures(observations: pd.DataFrame, transition: pd.DataFrame, output_dir: str) -> None:
    """Every figure of WRITTEN_FIGURES, into the folder the tables were written to."""
    figure_8_1a(observations, output_dir)
    figure_dosing_day_distributions(observations, output_dir, ["tir", "tbr", "tbr_very_low", "hypo_events_per_hour"],
                                    "figure_8_1b_distributions_range_and_hypoglycemia.png")
    figure_dosing_day_distributions(observations, output_dir, ["tar", "tar_very_high", "mean_glucose", "cv"],
                                    "figure_8_1c_distributions_hyperglycemia_and_overall.png")
    figure_8_2a(transition, output_dir)
    figure_8_2b(transition, output_dir)
    figure_8_2c(transition, output_dir)
    figure_8_3a(observations, output_dir)
    written = {name for name in os.listdir(output_dir) if name.endswith(".png")}
    assert written == set(WRITTEN_FIGURES), f"the figures and WRITTEN_FIGURES differ on {sorted(written ^ set(WRITTEN_FIGURES))}"


# ---------------------------------------------------------------------------
# The analysis on loaded frames
# ---------------------------------------------------------------------------

def analyze(days: pd.DataFrame, endpoints: pd.DataFrame, windows: pd.DataFrame, transition_all_groups: pd.DataFrame,
            create_table_8_1a, production_8_1_dir: str,
            ab_day_endpoints: Optional[pd.DataFrame]) -> Dict[str, pd.DataFrame]:
    """Every table, from frames already admitted by their loaders:

      days                    every user-day of dosing_day_insulin_cohort, every diagnosis group
      endpoints               the endpoint rows of every diagnosis group, closed against the
                              outcome days and with each user's diagnosis group
                              (prepare_dosing_day_insulin_endpoints)
      windows                 every window of transition_insulin_cohort, every diagnosis group
      transition_all_groups   the transition population with both periods' endpoints, every
                              diagnosis group (load_transition_endpoints)
      create_table_8_1a       analysis 8-1's table function
      production_8_1_dir      analysis 8-1's folder of the same run
      ab_day_endpoints        glycemic_endpoints_ab_days, or None to leave that check out

    Pure pandas, so the unit test runs it on hand-built frames.
    """
    # Read: the user-days and the per-user observations. Do: keep the outcome days, at every
    # group and for the primary groups, and add the event rates. Produce: the population and the
    # per-user observations at both scopes.
    population_all_groups = days[as_bool(days["in_dosing_day_insulin_cohort"])]
    population = population_all_groups[population_all_groups["diagnosis_group"].isin(PRIMARY_DIAGNOSIS_GROUPS)]
    observations_all_groups = add_rates(endpoints)
    observations, transition = primary_frames(endpoints, windows, transition_all_groups)

    print("\n2. Tables 8.1a to 8.1e and 8.3a: the dosing days by insulin type...")
    tables = {"table_8_1a_population": dosing_day_flow(days, population)}
    table_8_1d, tables["table_8_1d_removed"] = sensitivity_minimum_days(observations)
    summaries = {
        "table_8_1b": summarize_subgroups(observations, CLASS_GROUPS, DOSING_DAY_AGE_GROUPS),
        "table_8_1c": summarize_subgroups(observations, BRAND_GROUPS, DOSING_DAY_AGE_GROUPS),
        "table_8_1d": table_8_1d,
        "table_8_3a": summarize_subgroups(observations, REPORTED_GROUPS, BY_AGE),
    }
    for stem, summary in summaries.items():
        tables[f"{stem}_parametric"], tables[f"{stem}_nonparametric"] = split_parametric_nonparametric(summary)
    tables["table_8_1e_between_group_differences"] = between_group_differences(observations)

    print("\n3. The transition windows by insulin type, and the reproduction of analysis 8-1...")
    transition_with_insulin_all_groups = attach_window_insulin(transition_all_groups, windows)
    tables["table_8_2_flow"] = count_flow(windows, transition_insulin_stages(), unit="windows")
    check_reproduces_8_1(transition, create_table_8_1a, production_8_1_dir)

    print("\n4. Tables 8.2a to 8.2d, and the same analyses on the windows of each age group...")
    tables.update(transition_tables(transition, create_table_8_1a, "8_2"))
    tables.update(age_repeat_tables(transition, create_table_8_1a))

    print("\n5. Table 8.4a: data checks...")
    users_reproducing = (check_reproduces_ab_days(days, observations_all_groups, ab_day_endpoints)
                         if ab_day_endpoints is not None else None)
    tables["table_8_4a_data_checks"] = data_checks(days, population, windows, users_reproducing)
    tables["table_8_4a_window_insulin_types"] = count_window_insulin_types(windows)

    print("\n6. By diagnosis series...")
    tables["table_8_1b_by_diagnosis_series"], tables["table_8_2d_by_diagnosis_series"] = by_diagnosis_series(
        observations_all_groups, transition_with_insulin_all_groups)
    return tables


def write_tables(tables: Dict[str, pd.DataFrame], output_dir: str) -> None:
    """Write every table to the analysis's own folder, emptied first (STYLE.md section 5).
    Hard check: the tables are the files of WRITTEN_TABLES, the post-hoc tables called for, and
    the tables of the age groups with a window."""
    written = {f"{name}.csv" for name in tables}
    expected = set(WRITTEN_TABLES) | (written & set(POSTHOC_TABLES + AGE_REPEAT_TABLES))
    assert written == expected, f"the tables and WRITTEN_TABLES differ on {sorted(written ^ expected)}"
    shutil.rmtree(output_dir, ignore_errors=True)
    os.makedirs(output_dir)
    for name, table in tables.items():
        write_csv(table, output_dir, f"{name}.csv")


# ---------------------------------------------------------------------------
# Main
# ---------------------------------------------------------------------------

def run_analysis(spark, output_dir: str = None, production_8_1_dir: str = PRODUCTION_8_1_DIR) -> Dict[str, pd.DataFrame]:
    output_dir = output_dir or OUTPUT_DIR
    print("=" * 60)
    print("PLN-RFAI-0001: glycemic outcomes by dosing strategy and insulin class")
    print("=" * 60)

    # Read: the two cohort tables and the endpoints, every diagnosis group, each through its
    # loader. Every user-day is read for the flow; the outcome days are admitted from them.
    print("\n1. Loading the cohort tables and the endpoints (every diagnosis group)...")
    days = load_dosing_day_insulin_cohort(spark, diagnosis_groups=None, predicate=None)
    outcome_days = prepare_dosing_day_insulin_cohort(days, diagnosis_groups=None, label="outcome days")
    endpoints = load_dosing_day_insulin_endpoints(spark, outcome_days)
    windows = load_transition_insulin_cohort(spark, diagnosis_groups=None, predicate=None)
    transition_all_groups = load_transition_endpoints(spark, diagnosis_groups=None)
    ab_day_endpoints = to_pandas(spark.table(AB_DAY_ENDPOINTS_TABLE))

    tables = analyze(days, endpoints, windows, transition_all_groups, load_paired_analysis().create_table_8_1a,
                     production_8_1_dir, ab_day_endpoints)

    print("\n7. Writing the tables and the figures...")
    write_tables(tables, output_dir)
    write_figures(*primary_frames(endpoints, windows, transition_all_groups), output_dir)
    print("\n" + "=" * 60)
    print("Analysis complete: the tables and the figures")
    print("=" * 60)
    return tables


def run_in_databricks(spark):
    return run_analysis(spark)


if __name__ == "__main__":
    run_in_databricks(spark)  # type: ignore[name-defined]  # Databricks notebook global

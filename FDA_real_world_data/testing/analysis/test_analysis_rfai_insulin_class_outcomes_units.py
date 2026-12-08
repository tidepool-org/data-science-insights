"""Offline test of analysis_rfai_insulin_class_outcomes.py (no Spark).

Each part of the analysis is checked on hand-built frames against values worked
out by hand or by scipy: the event rates, the summaries and their withholding
below SMALL_SUBGROUP_USERS, the comparisons between insulin groups, the
sensitivity analysis, the flow's "of which" rows, the matching of the windows to
the insulin table, analysis 8-1's table within each group, the hard checks, and
the user identifier guard. Then the whole analysis runs on an invented world of
users that passes the loaders' own checks, and writes every file of
WRITTEN_TABLES. Every user id and value is invented.

Rewritten on 2026-12-05 with the analysis; the scaffold's re-pooling test went
with the re-pooling.

Run locally:
  python testing/analysis/test_analysis_rfai_insulin_class_outcomes_units.py
"""
import os
import shutil
import sys
import tempfile

import matplotlib
import numpy as np
import pandas as pd
from scipy import stats

matplotlib.use("Agg")

_HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.join(_HERE, "..", "..", "analysis"))
sys.path.insert(0, os.path.join(_HERE, ".."))
sys.path.insert(0, _HERE)

import analysis_rfai_insulin_class_outcomes as rfai  # noqa: E402
from offline_test_helpers import raises, run_tests  # noqa: E402
from test_data_loading_insulin import (  # noqa: E402
    AUTOBOLUS,
    BOTH_RAPID_ACTING,
    BOTH_RAPID_ACTING_BRANDS,
    CLASS_BY_HAND,
    MULTIPLE,
    NOT_CONFIRMED,
    TEMP_BASAL,
    _day,
    _insulin_window,
)
from utils import data_loading as dl  # noqa: E402
from utils.statistics import paired_non_inferiority  # noqa: E402

CREATE_TABLE_8_1A = rfai.load_paired_analysis().create_table_8_1a
SEED = 20261205
TOLERANCE = 1e-9

# The endpoint columns of the staged endpoints table, and of each period of a window.
STAGED_ENDPOINT_COLUMNS = ["tbr_very_low", "tbr", "tir", "tar", "tar_very_high", "mean_glucose", "cv"]
WINDOW_ENDPOINT_COLUMNS = STAGED_ENDPOINT_COLUMNS + ["hypo_events"]


# ---------------------------------------------------------------------------
# Hand-built per-user observations
# ---------------------------------------------------------------------------

def _observation(user, strategy, level, group, age_level, age_group, days, tir, cbg_count=None, hypo_events=0):
    """One per-user observation of the endpoints table, after the loader (diagnosis group attached)."""
    return {"_userId": user, "dosing_strategy": strategy, "insulin_group_level": level, "insulin_group": group,
            "age_group_level": age_level, "age_group": age_group, "outcome_days": days,
            "cbg_count": 280 * days if cbg_count is None else cbg_count, "hypo_events": hypo_events,
            "tbr_very_low": 0.5, "tbr": 2.0, "tir": tir, "tar": 100.0 - tir - 2.0, "tar_very_high": 5.0,
            "mean_glucose": 150.0, "cv": 33.0, "diagnosis_group": "type1"}


def _class_observations(strategy, insulin_class, tirs, days=7, prefix="u"):
    return [_observation(f"{prefix}{index}", strategy, "class", insulin_class, "all", "all ages", days, tir)
            for index, tir in enumerate(tirs)]


def test_rates_by_hand():
    # 3 events over 2 outcome days: 1.5 a day, and 3 / 48 = 0.0625 an hour of the outcome days,
    # whatever the readings (calendar hours; MC, 2026-12-07)
    frame = rfai.add_rates(pd.DataFrame([_observation("u1", AUTOBOLUS, "class", "RAI", "all", "all ages", 2, 70.0,
                                                      cbg_count=201, hypo_events=3)]))
    assert "cgm_hours" not in frame
    assert frame.loc[0, "hypo_events_per_hour"] == 0.0625
    assert frame.loc[0, "hypo_events_per_day"] == 1.5


def test_summary_against_scipy_and_withheld_below_five_users():
    tirs = [60.0, 64.0, 70.0, 71.0, 80.0]
    observations = rfai.add_rates(pd.DataFrame(_class_observations(AUTOBOLUS, "RAI", tirs)))
    row = rfai.summarize_subgroup(observations)
    half_width = stats.t.ppf(0.975, df=4) * np.std(tirs, ddof=1) / np.sqrt(5)
    assert row["n_users"] == 5 and row["n_days"] == 35 and not row["withheld"]
    assert abs(row["tir_mean"] - 69.0) < TOLERANCE
    assert abs(row["tir_ci_low"] - (69.0 - half_width)) < TOLERANCE
    assert abs(row["tir_ci_high"] - (69.0 + half_width)) < TOLERANCE
    assert row["tir_median"] == 70.0 and row["tir_q1"] == 64.0 and row["tir_q3"] == 71.0
    four = rfai.summarize_subgroup(observations.iloc[:4])
    assert four["withheld"] and four["n_users"] == 4 and four["n_days"] == 28
    assert all(np.isnan(four[f"{column}_{statistic}"]) for column, _ in rfai.DOSING_DAY_ENDPOINTS
               for statistic in rfai.PARAMETRIC_STATISTICS + rfai.NONPARAMETRIC_STATISTICS)


def test_summary_refuses_two_rows_for_one_user():
    observations = rfai.add_rates(pd.DataFrame(_class_observations(AUTOBOLUS, "RAI", [60.0, 61.0])))
    observations["_userId"] = "u0"
    raises(AssertionError, "more than one row for a user", lambda: rfai.summarize_subgroup(observations))


def test_empty_subgroups_are_rows_with_zero_users():
    observations = rfai.add_rates(pd.DataFrame(_class_observations(AUTOBOLUS, "RAI", [60.0] * 5)))
    table = rfai.summarize_subgroups(observations, rfai.CLASS_GROUPS, rfai.ALL_AGES)
    # two strategies by three classes
    assert len(table) == 6
    temp_basal = table[table["dosing_strategy"] == TEMP_BASAL]
    assert (temp_basal["n_users"] == 0).all() and temp_basal["withheld"].all()
    parametric, nonparametric = rfai.split_parametric_nonparametric(table)
    assert "tir_mean" in parametric and "tir_median" not in parametric
    assert "tir_median" in nonparametric and "tir_mean" not in nonparametric
    assert list(parametric.columns[:7]) == list(nonparametric.columns[:7]) == [
        "dosing_strategy", "insulin_group", "insulin_group_level", "age_group", "n_users", "n_days", "withheld"]


def test_between_group_differences_by_hand():
    rapid = [60.0, 62.0, 64.0, 66.0, 68.0]                  # mean 64
    ultra = [66.0, 68.0, 70.0, 72.0, 74.0]                  # mean 70
    observations = rfai.add_rates(pd.DataFrame(
        _class_observations(AUTOBOLUS, "RAI", rapid, prefix="r") + _class_observations(AUTOBOLUS, "URAI", ultra, prefix="x")
        + [_observation("f0", AUTOBOLUS, "brand", "Fiasp", "all", "all ages", 7, 70.0)]))
    table = rfai.between_group_differences(observations)
    row = table[(table["dosing_strategy"] == AUTOBOLUS) & (table["comparison"] == "URAI − RAI")
                & (table["endpoint"] == "Time 70–180 mg/dL (%)")].iloc[0]
    # equal spreads (sd sqrt(10)) and equal sizes: Welch's interval is the pooled one, df 8
    half_width = stats.t.ppf(0.975, df=8) * np.sqrt(10 / 5 + 10 / 5)
    assert abs(row["diff"] - 6.0) < TOLERANCE
    assert abs(row["ci_low"] - (6.0 - half_width)) < 1e-6 and abs(row["ci_high"] - (6.0 + half_width)) < 1e-6
    # Hedges' g: d = 6 / sqrt(10), J = 1 - 3 / (4 * 10 - 9)
    assert abs(row["hedges_g"] - (1 - 3 / 31) * 6 / np.sqrt(10)) < TOLERANCE
    fiasp = table[(table["dosing_strategy"] == AUTOBOLUS) & (table["comparison"] == "Fiasp − RAI")].iloc[0]
    assert fiasp["withheld"] and fiasp["n_users_compared"] == 1 and np.isnan(fiasp["diff"])
    assert (table["n_users_in_both"] == 0).all(), "no user here has days of two groups"
    # a user with rapid-acting and Fiasp values is counted with the Fiasp comparison only
    both = pd.concat([observations, rfai.add_rates(pd.DataFrame(
        [_observation("r0", AUTOBOLUS, "brand", "Fiasp", "all", "all ages", 7, 70.0)]))], ignore_index=True)
    counted = rfai.between_group_differences(both)
    counted = counted[(counted["dosing_strategy"] == AUTOBOLUS) & (counted["age_group"] == "all ages")]
    assert set(counted.groupby("comparison")["n_users_in_both"].first().items()) == {
        ("Fiasp − RAI", 1), ("URAI − RAI", 0), ("Lyumjev − RAI", 0)}
    assert set(table["endpoint"]) == {label for _, label in rfai.COMPARED_DOSING_DAY_ENDPOINTS}
    # all ages, then pediatric, adult, and age unknown; these users are all at all ages only
    assert list(table["age_group"].unique()) == ["all ages", "6-17", "18+", "age unknown"]
    assert table[table["age_group"] != "all ages"]["withheld"].all()
    assert "welch_p_value" not in table.columns, "the dosing days are estimated, not tested"


def test_age_unknown_group_is_the_unknown_band_written_as_age_unknown():
    """MC, 2026-12-08: wherever results are split by age, a fourth group of the users of unknown
    age. The staging keys them under the band "unknown"; the tables write "age unknown"."""
    rapid = [60.0, 62.0, 64.0, 66.0, 68.0]                  # mean 64
    ultra = [66.0, 68.0, 70.0, 72.0, 74.0]                  # mean 70
    observations = rfai.add_rates(pd.DataFrame(
        [_observation(f"r{index}", AUTOBOLUS, "class", "RAI", level, group, 7, tir)
         for index, tir in enumerate(rapid) for level, group in (("all", "all ages"), ("band", "unknown"))]
        + [_observation(f"x{index}", AUTOBOLUS, "class", "URAI", level, group, 7, tir)
           for index, tir in enumerate(ultra) for level, group in (("all", "all ages"), ("band", "unknown"))]))
    summary = rfai.summarize_subgroups(observations, rfai.CLASS_GROUPS, rfai.DOSING_DAY_AGE_GROUPS)
    assert list(summary["age_group"].unique()) == ["all ages", "6-17", "18+", "age unknown"]
    of_strategy = summary[summary["dosing_strategy"] == AUTOBOLUS].set_index(["insulin_group", "age_group"])
    for age_group in ("all ages", "age unknown"):
        assert of_strategy.loc[("RAI", age_group), "n_users"] == 5 and not of_strategy.loc[("RAI", age_group), "withheld"]
        assert abs(of_strategy.loc[("RAI", age_group), "tir_mean"] - 64.0) < TOLERANCE
        assert abs(of_strategy.loc[("URAI", age_group), "tir_mean"] - 70.0) < TOLERANCE
    assert of_strategy.loc[("RAI", "18+"), "n_users"] == 0 and of_strategy.loc[("RAI", "6-17"), "n_users"] == 0
    differences = rfai.between_group_differences(observations)
    row = differences[(differences["dosing_strategy"] == AUTOBOLUS) & (differences["comparison"] == "URAI − RAI")
                      & (differences["endpoint"] == "Time 70–180 mg/dL (%)")
                      & (differences["age_group"] == "age unknown")].iloc[0]
    assert abs(row["diff"] - 6.0) < TOLERANCE and not row["withheld"]
    _, removed = rfai.sensitivity_minimum_days(observations)
    assert list(removed["age_group"].unique()) == ["all ages", "6-17", "18+", "age unknown"]
    assert "unknown" not in set(summary["age_group"]) | set(differences["age_group"]) | set(removed["age_group"])


def test_sensitivity_removes_users_below_the_minimum_days():
    minimum = rfai.MIN_DAYS_SENSITIVITY
    days = [minimum - 1, minimum, minimum + 5, minimum, minimum, minimum, 3]
    observations = rfai.add_rates(pd.DataFrame(
        [_observation(f"u{index}", AUTOBOLUS, "class", "RAI", "all", "all ages", day_count, 70.0)
         for index, day_count in enumerate(days)]))
    summary, removed = rfai.sensitivity_minimum_days(observations)
    rapid = summary[(summary["dosing_strategy"] == AUTOBOLUS) & (summary["insulin_group"] == "RAI")].iloc[0]
    assert rapid["n_users"] == 5 and rapid["n_days"] == 5 * minimum + 5
    removed_rapid = removed[(removed["dosing_strategy"] == AUTOBOLUS) & (removed["insulin_group"] == "RAI")].iloc[0]
    assert removed_rapid["n_users_removed"] == 2 and removed_rapid["n_days_removed"] == minimum - 1 + 3


# ---------------------------------------------------------------------------
# The flow
# ---------------------------------------------------------------------------

def test_of_which_rows_by_hand():
    days = pd.DataFrame([
        _day("p1", 1, "type1", AUTOBOLUS, "Novolog"), _day("p1", 2, "type1", AUTOBOLUS, "Fiasp"),
        _day("p2", 1, "type1", AUTOBOLUS, "Novolog"), _day("p2", 2, "type1", TEMP_BASAL, "Humalog"),
        _day("p3", 1, "type1", AUTOBOLUS, "Apidra"),
    ])
    days = dl.prepare_dosing_day_insulin_cohort(days, predicate=None, diagnosis_groups=None)
    flow = rfai.dosing_day_flow(days, days[dl.as_bool(days["in_dosing_day_insulin_cohort"])])
    of_which = flow[flow["stage"].str.startswith("of which")].set_index(["dosing_strategy", "stage"])
    assert of_which.loc[(AUTOBOLUS, "of which RAI"), "n_days"] == 2
    assert of_which.loc[(AUTOBOLUS, "of which RAI"), "n_users"] == 2
    assert of_which.loc[(AUTOBOLUS, "of which URAI"), "n_users"] == 1
    assert of_which.loc[(AUTOBOLUS, "of which Not on label"), "n_days"] == 1
    assert of_which.loc[(TEMP_BASAL, "of which Humalog"), "n_days"] == 1
    assert of_which.loc[(TEMP_BASAL, "of which Novolog"), "n_days"] == 0
    # the flow's last stage is the population of the strategy
    population = flow[(flow["dosing_strategy"] == AUTOBOLUS) & (flow["group"] == "all")
                      & ~flow["stage"].str.startswith("of which")].iloc[-1]
    assert population["n_days"] == 4 and population["n_users"] == 3


# ---------------------------------------------------------------------------
# The transition windows
# ---------------------------------------------------------------------------

def _window_endpoints(window, rng, change):
    """Both periods' endpoints of one window: invented values with a chosen change in time in range."""
    tir_seg1 = float(rng.uniform(50, 70))
    values = {"_userId": window["_userId"], "tb_to_ab_seg1_start": window["tb_to_ab_seg1_start"],
              "diagnosis_group": window["diagnosis_group"], "in_transition_cohort": True}
    for period, tir in (("seg1", tir_seg1), ("seg2", tir_seg1 + change + float(rng.normal(0, 2)))):
        values.update({f"tbr_very_low_{period}": float(rng.uniform(0, 1)), f"tbr_{period}": float(rng.uniform(1, 4)),
                       f"tir_{period}": tir, f"tar_{period}": 96.0 - tir, f"tar_very_high_{period}": float(rng.uniform(3, 9)),
                       f"hypo_events_{period}": float(rng.integers(0, 6)),
                       f"mean_glucose_{period}": float(rng.uniform(130, 170)), f"cv_{period}": float(rng.uniform(28, 40))})
    return values


# The transition world: (user, diagnosis group, window insulin type, age, band, change in time in range).
TRANSITION_USERS = (
    [(f"n{index}", "type1", "Novolog", 10.0 if index < 3 else 40.0, "6-11" if index < 3 else "18+", 3.0)
     for index in range(8)]
    + [(f"h{index}", "type1", "Humalog", 14.0 if index < 3 else 40.0, "12-17" if index < 3 else "18+", 4.0)
       for index in range(7)]
    + [(f"f{index}", "type1", "Fiasp", 10.0 if index < 3 else 40.0, "6-11" if index < 3 else "18+", 6.0)
       for index in range(6)]
    + [(f"l{index}", "type1 with LADA label", "Lyumjev", 14.0 if index < 3 else 40.0, "12-17" if index < 3 else "18+", 7.0)
       for index in range(5)]
    + [("a0", "type1", "Apidra", 40.0, "18+", 5.0), ("a1", "type1", "Apidra", 40.0, "18+", 5.0),
       ("m0", "type1", MULTIPLE, 40.0, "18+", 5.0), ("c0", "type1", NOT_CONFIRMED, 40.0, "18+", 5.0),
       # Novolog in one period and Humalog in the other: in the rapid-acting class, in neither brand's group
       ("b0", "type1", BOTH_RAPID_ACTING, 40.0, "18+", 3.5)]
    + [(f"t{index}", "type2", "Novolog", 50.0, "18+", 2.0) for index in range(3)]
)


def transition_world():
    """The windows of the insulin table, every one admitted by its loader, a second window of
    one user outside the transition population, and the transition population's endpoints."""
    rows = []
    for user, group, window_type, age, band, _ in TRANSITION_USERS:
        if window_type == MULTIPLE:
            rows.append(_insulin_window(user, 1, group, True, 4, 5, 2, "Fiasp+Novolog", MULTIPLE, None, age, band))
        elif window_type == BOTH_RAPID_ACTING:
            rows.append(_insulin_window(user, 1, group, True, 4, 5, 2, BOTH_RAPID_ACTING_BRANDS, BOTH_RAPID_ACTING,
                                        "RAI", age, band))
        elif window_type == NOT_CONFIRMED:
            rows.append(_insulin_window(user, 1, group, True, 3, 0, 1, "Humalog", NOT_CONFIRMED, None, age, band))
        else:
            rows.append(_insulin_window(user, 1, group, True, 5, 6, 1, window_type, window_type,
                                        CLASS_BY_HAND[window_type], age, band))
    rows.append(_insulin_window("n0", 2, "type1", False, 5, 6, 1, "Fiasp", "Fiasp", "URAI", 10.5, "6-11"))
    windows = dl.prepare_transition_insulin_cohort(pd.DataFrame(rows), predicate=None, diagnosis_groups=None)
    rng = np.random.default_rng(SEED)
    change_of = {user: change for user, *_, change in TRANSITION_USERS}
    in_population = windows[dl.as_bool(windows["in_transition_cohort"])]
    transition = pd.DataFrame([_window_endpoints(window, rng, change_of[window["_userId"]])
                               for _, window in in_population.iterrows()])
    return windows, transition


def test_windows_attach_and_groups_select_confirmed_windows():
    windows, transition = transition_world()
    attached = rfai.attach_window_insulin(transition, windows)
    assert len(attached) == len(transition) == len(TRANSITION_USERS)
    # the class holds its two brands' windows, every diagnosis group, and the window on both brands
    assert len(rfai.windows_of_group(attached, rfai.RAPID_ACTING)) == 8 + 7 + 3 + 1
    assert len(rfai.windows_of_group(attached, rfai.NOVOLOG)) == 8 + 3
    assert len(rfai.windows_of_group(attached, rfai.HUMALOG)) == 7
    assert len(rfai.windows_of_group(attached, rfai.ULTRA_RAPID_ACTING)) == 6 + 5
    assert len(rfai.windows_of_group(attached, rfai.FIASP)) == 6
    assert len(rfai.windows_of_group(attached, rfai.APIDRA)) == 2
    assert len(rfai.windows_of_group(attached, rfai.NOT_ON_LABEL)) == 2


def test_window_missing_from_the_insulin_table_is_refused():
    windows, transition = transition_world()
    raises(AssertionError, "1 window(s) of the transition population are not in the insulin table",
           lambda: rfai.attach_window_insulin(transition, windows[windows["_userId"] != "h3"]))


def test_window_not_flagged_in_the_insulin_table_is_refused():
    windows, transition = transition_world()
    windows.loc[windows["_userId"] == "h3", "in_transition_cohort"] = False
    raises(AssertionError, "not flagged as such", lambda: rfai.attach_window_insulin(transition, windows))


def test_window_twice_in_the_insulin_table_is_refused():
    windows, transition = transition_world()
    doubled = pd.concat([windows, windows[windows["_userId"] == "h3"]], ignore_index=True)
    raises(AssertionError, "more than one row of the insulin table", lambda: rfai.attach_window_insulin(transition, doubled))


def _primary_transition():
    windows, transition = transition_world()
    attached = rfai.attach_window_insulin(transition, windows)
    return attached[attached["diagnosis_group"].isin(dl.PRIMARY_DIAGNOSIS_GROUPS)]


def test_within_group_blocks_are_analysis_8_1_tables_and_small_groups_are_withheld():
    transition = _primary_transition()
    parametric, nonparametric = rfai.within_group_tables(transition, rfai.TRANSITION_GROUPS + [rfai.APIDRA],
                                                         CREATE_TABLE_8_1A)
    expected_parametric, _ = CREATE_TABLE_8_1A(rfai.windows_of_group(transition, rfai.FIASP))
    fiasp = parametric[parametric["Insulin group"] == "Fiasp"].drop(columns=["Insulin group", "withheld"])
    pd.testing.assert_frame_equal(fiasp.reset_index(drop=True), expected_parametric)
    everyone, _ = CREATE_TABLE_8_1A(transition)
    all_users = parametric[parametric["Insulin group"] == rfai.ALL_USERS].drop(columns=["Insulin group", "withheld"])
    pd.testing.assert_frame_equal(all_users.reset_index(drop=True), everyone)
    apidra = nonparametric[nonparametric["Insulin group"] == "Apidra"]
    assert apidra["withheld"].all() and (apidra["N"] == 2).all() and len(apidra) == len(rfai.TRANSITION_ENDPOINTS)
    assert apidra["HL Median Diff (95% CI)"].isna().all()


def test_reproduction_of_analysis_8_1_passes_and_refuses():
    transition = _primary_transition()
    folder = tempfile.mkdtemp()
    try:
        parametric, nonparametric = CREATE_TABLE_8_1A(transition)
        parametric.to_csv(os.path.join(folder, "table_8_1a_parametric.csv"), index=False)
        nonparametric.to_csv(os.path.join(folder, "table_8_1a_nonparametric.csv"), index=False)
        rfai.check_reproduces_8_1(transition, CREATE_TABLE_8_1A, folder)
        # one window fewer than analysis 8-1 counted
        raises(AssertionError, "does not reproduce",
               lambda: rfai.check_reproduces_8_1(transition.iloc[1:], CREATE_TABLE_8_1A, folder))
        os.remove(os.path.join(folder, "table_8_1a_nonparametric.csv"))
        raises(AssertionError, "analysis 8-1 runs before this analysis",
               lambda: rfai.check_reproduces_8_1(transition, CREATE_TABLE_8_1A, folder))
    finally:
        shutil.rmtree(folder)


def test_between_group_comparisons_by_hand():
    transition = _primary_transition()
    comparisons, four_brands, _ = rfai.between_group_comparisons(transition)
    row = comparisons[(comparisons["comparison"] == "URAI − RAI")
                      & (comparisons["endpoint"] == "Time 70–180 mg/dL (%)")].iloc[0]
    ultra = rfai.paired_differences(rfai.windows_of_group(transition, rfai.ULTRA_RAPID_ACTING), rfai.TIME_IN_RANGE)
    rapid = rfai.paired_differences(rfai.windows_of_group(transition, rfai.RAPID_ACTING), rfai.TIME_IN_RANGE)
    welch = stats.ttest_ind(ultra, rapid, equal_var=False)
    # the reference class is its two brands' windows and the window on both brands (8 + 7 + 1)
    assert row["n_users_compared"] == 11 and row["n_users_reference"] == 16
    assert abs(row["diff"] - (ultra.mean() - rapid.mean())) < TOLERANCE
    assert abs(row["welch_p_value"] - welch.pvalue) < 1e-9
    assert abs(row["mann_whitney_p_value"] - stats.mannwhitneyu(ultra, rapid, alternative="two-sided").pvalue) < 1e-12
    assert comparisons["named_in_advance"].sum() == 1 and row["named_in_advance"]
    tir = four_brands[four_brands["endpoint"] == "Time 70–180 mg/dL (%)"].iloc[0]
    # the type-2 Novolog windows are not in the primary groups
    assert (tir["n_users_Novolog"], tir["n_users_Humalog"], tir["n_users_Fiasp"], tir["n_users_Lyumjev"]) == (8, 7, 6, 5)
    brands = [rfai.paired_differences(rfai.windows_of_group(transition, group), rfai.TIME_IN_RANGE)
              for group in rfai.FOUR_BRANDS]
    assert abs(tir["p_anova"] - stats.f_oneway(*brands).pvalue) < 1e-12
    assert abs(tir["p_kruskal"] - stats.kruskal(*brands).pvalue) < 1e-12


def test_brand_below_five_users_leaves_the_test_across_brands():
    transition = _primary_transition()
    transition = transition[~transition["_userId"].isin(["l0", "l1"])]
    _, four_brands, _ = rfai.between_group_comparisons(transition)
    tir = four_brands[four_brands["endpoint"] == "Time 70–180 mg/dL (%)"].iloc[0]
    assert tir["n_users_Lyumjev"] == 3 and tir["brands_tested"] == "Novolog+Humalog+Fiasp"


def test_posthoc_tables_follow_a_significant_test_across_brands():
    transition = _primary_transition().copy()
    # Fiasp's autobolus periods 40 points higher: the test across brands is significant on time in range
    fiasp = transition["window_insulin_type"] == "Fiasp"
    transition.loc[fiasp, "tir_seg2"] = transition.loc[fiasp, "tir_seg2"] + 40.0
    _, _, posthoc = rfai.between_group_comparisons(transition)
    assert "tukey" in posthoc and "dunn" in posthoc, "both post-hoc tests run where the test across brands is significant"
    assert "Time 70–180 mg/dL (%)" in set(posthoc["tukey"]["endpoint"]) & set(posthoc["dunn"]["endpoint"])
    dunn = posthoc["dunn"][posthoc["dunn"]["endpoint"] == "Time 70–180 mg/dL (%)"]
    assert len(dunn) == 6, "Dunn's test compares every pair of the four brands"
    assert ((dunn["p_value_bonferroni"] - (dunn["p_value"] * 6).clip(upper=1.0)).abs() < TOLERANCE).all()


def test_non_inferiority_matches_analysis_8_1_criterion():
    transition = _primary_transition()
    table = rfai.non_inferiority_by_group(transition, rfai.REPORTED_GROUPS).set_index("insulin_group")
    direct = paired_non_inferiority(transition["tir_seg1"], transition["tir_seg2"], margin=5.0)
    assert abs(table.loc[rfai.ALL_USERS, "ci_low"] - direct["ci_low"]) < TOLERANCE
    assert table.loc[rfai.ALL_USERS, "non_inferior"] == direct["non_inferior"]
    assert table.loc["URAI", "n_users"] == 11 and not table.loc["URAI", "withheld"]


def test_pediatric_windows_repeat_every_transition_analysis():
    """MC, 2026-12-07: the pediatric windows get the full repeat of the transition analyses."""
    transition = _primary_transition()
    pediatric = transition[transition["age_band"].isin(rfai.PEDIATRIC_AGE_BANDS)]
    tables = rfai.transition_tables(pediatric, CREATE_TABLE_8_1A, "8_3b")
    # the post-hoc tables follow a significant test across brands, which these windows do not give
    assert not [name for name in tables if "posthoc" in name], sorted(tables)
    for name in ("table_8_3b_parametric", "table_8_3b_nonparametric", "table_8_3b_between_group_comparisons",
                 "table_8_3b_four_brands", "table_8_3b_non_inferiority"):
        assert name in tables, name
    # three pediatric windows of each brand: 6 rapid-acting, 6 ultra-rapid-acting, Fiasp and Lyumjev withheld
    contrast = tables["table_8_3b_between_group_comparisons"]
    contrast = contrast[contrast["named_in_advance"]].iloc[0]
    assert contrast["n_users_compared"] == 6 and contrast["n_users_reference"] == 6 and not contrast["withheld"]
    blocks = tables["table_8_3b_parametric"].groupby("Insulin group")["withheld"].first()
    assert not blocks[rfai.ALL_USERS] and blocks["Fiasp"] and blocks["Lyumjev"]
    assert (tables["table_8_3b_parametric"].loc[
        tables["table_8_3b_parametric"]["Insulin group"] == rfai.ALL_USERS, "N"] == 12).all()
    # the nonparametric half and the non-inferiority criterion are the pediatric windows' own
    assert not tables["table_8_3b_nonparametric"].empty
    criterion = tables["table_8_3b_non_inferiority"].set_index("insulin_group")
    direct = paired_non_inferiority(pediatric["tir_seg1"], pediatric["tir_seg2"], margin=5.0)
    assert criterion.loc[rfai.ALL_USERS, "n_users"] == 12
    assert abs(criterion.loc[rfai.ALL_USERS, "ci_low"] - direct["ci_low"]) < TOLERANCE


# ---------------------------------------------------------------------------
# The dosing-day world, the reproduction of the autobolus days, and the whole analysis
# ---------------------------------------------------------------------------

# (user, diagnosis group, age, band, temporary-basal brand, autobolus brands in order, autobolus days)
DOSING_DAY_USERS = (
    [(f"r{index}", "type1", 10.0 if index < 3 else 40.0, "6-11" if index < 3 else "18+", "Novolog",
      ["Novolog"] if index % 2 else ["Humalog"], 16 if index == 5 else 4) for index in range(6)]
    + [(f"x{index}", "type1", 14.0 if index < 3 else 40.0, "12-17" if index < 3 else "18+", "Fiasp",
        ["Fiasp"] if index % 2 else ["Lyumjev"], 15 if index == 4 else 4) for index in range(6)]
    # autobolus days of two classes: never compared with the outcomes by guardrail group
    + [("both", "type1", 40.0, "18+", "Novolog", ["Novolog", "Fiasp"], 4)]
    + [("apidra", "type1", 40.0, "18+", "Apidra", ["Apidra"], 4)]
    + [("type2", "type2", 40.0, "18+", "Humalog", ["Humalog"], 4)]
)
# Days outside the population: a user's autobolus day of two brands, and a day under the coverage floor.
TWO_BRAND_USER = "r1"
LOW_COVERAGE_USER = "x1"


def test_each_age_group_repeats_the_transition_analyses():
    """MC, 2026-12-08: the windows of the adult and the age-unknown users get the repeat the
    pediatric windows have. An age group with no window writes nothing; a window in no age group
    is refused."""
    transition = _primary_transition()
    adult_windows = int((transition["age_band"] == "18+").sum())
    tables = rfai.age_repeat_tables(transition, CREATE_TABLE_8_1A)
    stems = {name.split("_")[2] for name in tables}
    assert stems == {"3b", "3c"}, sorted(tables)            # no window of unknown age here
    all_users = tables["table_8_3c_parametric"]
    assert (all_users.loc[all_users["Insulin group"] == rfai.ALL_USERS, "N"] == adult_windows).all()
    direct = rfai.transition_tables(transition[transition["age_band"] == "18+"], CREATE_TABLE_8_1A, "8_3c")
    assert set(direct) == {name for name in tables if name.startswith("table_8_3c")}
    pd.testing.assert_frame_equal(tables["table_8_3c_non_inferiority"], direct["table_8_3c_non_inferiority"])
    # three adult windows of unknown age instead: their tables are written, withheld below five windows
    with_unknown = transition.copy()
    moved = with_unknown.index[with_unknown["age_band"] == "18+"][:3]
    with_unknown.loc[moved, "age_band"] = "unknown"
    tables = rfai.age_repeat_tables(with_unknown, CREATE_TABLE_8_1A)
    assert {f"{name}.csv" for name in tables if name.startswith("table_8_3d")} == {
        name for name in rfai.AGE_REPEAT_TABLES if name.startswith("table_8_3d")}
    unknown = tables["table_8_3d_non_inferiority"].set_index("insulin_group")
    assert unknown.loc[rfai.ALL_USERS, "n_users"] == 3 and unknown.loc[rfai.ALL_USERS, "withheld"]
    assert tables["table_8_3d_parametric"]["withheld"].all()
    criterion = tables["table_8_3c_non_inferiority"].set_index("insulin_group")
    assert criterion.loc[rfai.ALL_USERS, "n_users"] == adult_windows - 3
    # no pediatric window: the pediatric tables are still written, the all-users block empty
    no_pediatric = transition[transition["age_band"] == "18+"]
    assert "table_8_3b_parametric" in rfai.age_repeat_tables(no_pediatric, CREATE_TABLE_8_1A)
    under_minimum = transition.copy()
    under_minimum.loc[under_minimum.index[0], "age_band"] = "under 6"
    raises(AssertionError, "in no age group", lambda: rfai.age_repeat_tables(under_minimum, CREATE_TABLE_8_1A))


def dosing_day_world():
    """Every user-day of the cohort table, admitted by its loader."""
    rows = []
    for user, group, age, band, temp_basal_brand, autobolus_brands, autobolus_days in DOSING_DAY_USERS:
        day = 1
        for _ in range(3):
            rows.append(_day(user, day, group, TEMP_BASAL, temp_basal_brand, age=age, band=band))
            day += 1
        for brand in autobolus_brands:
            for _ in range(autobolus_days):
                rows.append(_day(user, day, group, AUTOBOLUS, brand, age=age, band=band))
                day += 1
        if user == TWO_BRAND_USER:
            rows.append(_day(user, day, group, AUTOBOLUS, "Humalog", brand_count=2, age=age, band=band))
        if user == LOW_COVERAGE_USER:
            rows.append(_day(user, day, group, AUTOBOLUS, "Lyumjev", coverage=False, age=age, band=band))
    return dl.prepare_dosing_day_insulin_cohort(pd.DataFrame(rows), predicate=None, diagnosis_groups=None)


def endpoints_of(outcome_days, rng):
    """The endpoints table for the outcome days: one row per user and subgroup, keyed and counted
    here from the six selections the staging makes (class or brand, by band, at all ages, and in
    the pediatric group for a pediatric band), with invented values."""
    keys = []
    for _, day in outcome_days.iterrows():
        ages = [("band", day["age_band"]), ("all", "all ages")]
        if day["age_band"] in ("6-11", "12-17"):
            ages.append(("pediatric", "6-17"))
        for level, group in (("class", day["insulin_class"]), ("brand", day["insulin_type"])):
            for age_level, age_group in ages:
                keys.append((day["_userId"], day["dosing_strategy"], level, group, age_level, age_group))
    counted = pd.DataFrame(keys, columns=dl.INSULIN_SUBGROUP_COLUMNS).value_counts().rename("outcome_days").reset_index()
    counted["cbg_count"] = counted["outcome_days"] * 280
    counted["hypo_events"] = rng.integers(0, 4, len(counted))
    for column in STAGED_ENDPOINT_COLUMNS:
        counted[column] = rng.uniform(1, 90, len(counted))
    return counted


def _world():
    rng = np.random.default_rng(SEED)
    days = dosing_day_world()
    outcome_days = dl.prepare_dosing_day_insulin_cohort(days, diagnosis_groups=None)
    endpoints = dl.prepare_dosing_day_insulin_endpoints(endpoints_of(outcome_days, rng), outcome_days)
    windows, transition = transition_world()
    return days, endpoints, windows, transition


def _ab_day_endpoints(endpoints):
    """glycemic_endpoints_ab_days for every user: the autobolus class value at all ages, which is
    what the guardrail analysis computes from the same readings for a user of one class."""
    autobolus = endpoints[(endpoints["dosing_strategy"] == AUTOBOLUS) & (endpoints["insulin_group_level"] == "class")
                          & (endpoints["age_group_level"] == "all")]
    first = autobolus.drop_duplicates("_userId")
    return first[["_userId"] + rfai.REPRODUCED_AB_DAY_COLUMNS].reset_index(drop=True)


def test_reproduction_of_the_autobolus_days_compares_users_of_one_class_only():
    days, endpoints, _, _ = _world()
    compared = rfai.check_reproduces_ab_days(days, endpoints, _ab_day_endpoints(endpoints))
    # every user with autobolus days except: the user of two classes, the user with a day of two
    # brands, and the user with an autobolus day under the coverage floor (which is no outcome day
    # in either analysis, so that user is compared)
    assert compared == len(DOSING_DAY_USERS) - 2


def test_reproduction_of_the_autobolus_days_refuses_a_different_value():
    days, endpoints, _, _ = _world()
    theirs = _ab_day_endpoints(endpoints)
    theirs.loc[theirs["_userId"] == "x3", "tir"] += 0.01
    raises(AssertionError, "differ from dev.fda_510k_rwd.glycemic_endpoints_ab_days on tir",
           lambda: rfai.check_reproduces_ab_days(days, endpoints, theirs))
    raises(AssertionError, "have no single row",
           lambda: rfai.check_reproduces_ab_days(days, endpoints, theirs[theirs["_userId"] != "x3"]))


def test_user_identifier_columns_are_refused():
    for column in ("_userId", "userId", "user_id", "ptid"):
        raises(AssertionError, "must not be written",
               lambda column=column: rfai.check_no_user_ids(pd.DataFrame({column: [1]}), "a table"))
    rfai.check_no_user_ids(pd.DataFrame({"n_users": [1], "n_users_compared": [1]}), "a table")


def test_whole_analysis_writes_every_table():
    days, endpoints, windows, transition = _world()
    folder = tempfile.mkdtemp()
    try:
        production_8_1 = os.path.join(folder, "analysis_8_1")
        os.makedirs(production_8_1)
        primary = transition[transition["diagnosis_group"].isin(dl.PRIMARY_DIAGNOSIS_GROUPS)]
        for table, filename in zip(CREATE_TABLE_8_1A(primary), rfai.TABLE_8_1A_FILES):
            table.to_csv(os.path.join(production_8_1, filename), index=False)
        tables = rfai.analyze(days, endpoints, windows, transition, CREATE_TABLE_8_1A, production_8_1,
                              _ab_day_endpoints(endpoints))
        output = os.path.join(folder, "insulin")
        rfai.write_tables(tables, output)
        written = set(os.listdir(output))
        assert set(rfai.WRITTEN_TABLES) <= written and written <= set(
            rfai.WRITTEN_TABLES) | set(rfai.POSTHOC_TABLES) | set(rfai.AGE_REPEAT_TABLES)
        # the adult windows' tables are written and the age-unknown windows' are not: no such window here
        assert {name for name in written if name.startswith("table_8_3c")} == {
            name for name in rfai.AGE_REPEAT_TABLES if name.startswith("table_8_3c")}
        assert not [name for name in written if name.startswith("table_8_3d")]
        for name in written:
            rfai.check_no_user_ids(pd.read_csv(os.path.join(output, name)), name)
        checks = tables["table_8_4a_data_checks"].set_index("check")["value"]
        assert checks["Users compared with the outcomes by guardrail group"] == len(DOSING_DAY_USERS) - 2
        assert checks["temp_basal: eligible days with day coverage"] == 3 * 14
        assert checks["autobolus: of which more than one brand"] == 1
        assert checks["of which more than one insulin type"] == 1 and checks["of which no confirmed insulin type"] == 1
        assert checks["of which confirmed on the two rapid-acting brands, in the class and in neither brand's group"] == 1
        # "both" (Novolog, then Fiasp); the Apidra user's one class does not count
        assert checks["autobolus: users with outcome days in both the rapid-acting and the ultra-rapid-acting class"] == 1
        # the type-2 user is in the appendix series and not in the primary tables
        table_8_1b = tables["table_8_1b_parametric"]
        rapid_autobolus = table_8_1b[(table_8_1b["dosing_strategy"] == AUTOBOLUS) & (table_8_1b["insulin_group"] == "RAI")]
        assert rapid_autobolus["n_users"].iloc[0] == 7
        series = tables["table_8_1b_by_diagnosis_series"]
        type2 = series[(series["diagnosis_series"] == "Type 2") & (series["dosing_strategy"] == AUTOBOLUS)
                       & (series["insulin_group"] == "RAI")].iloc[0]
        assert type2["n_users"] == 1 and type2["withheld"] and not type2["drawn"]
        # a rerun empties the folder first
        open(os.path.join(output, "stale.csv"), "w").close()
        rfai.write_tables(tables, output)
        assert "stale.csv" not in os.listdir(output)
        # the figures are drawn from the same frames into the same folder, every one of
        # WRITTEN_FIGURES and no other, groups below SMALL_SUBGROUP_USERS users included
        rfai.write_figures(*rfai.primary_frames(endpoints, windows, transition), output)
        figures = {name for name in os.listdir(output) if name.endswith(".png")}
        assert figures == set(rfai.WRITTEN_FIGURES), sorted(figures)
    finally:
        shutil.rmtree(folder)


def test_a_table_missing_from_the_list_is_refused():
    # refused before the folder is made, so the folder never exists
    never_made = os.path.join(tempfile.gettempdir(), "insulin_tables_never_written")
    raises(AssertionError, "differ on", lambda: rfai.write_tables({"table_8_1a_population": pd.DataFrame()}, never_made))
    assert not os.path.exists(never_made)


def test_constants_the_report_reads():
    assert rfai.MIN_DAYS_SENSITIVITY == 14 and rfai.SMALL_SUBGROUP_USERS == 5


if __name__ == "__main__":
    run_tests([
        test_rates_by_hand,
        test_summary_against_scipy_and_withheld_below_five_users,
        test_summary_refuses_two_rows_for_one_user,
        test_empty_subgroups_are_rows_with_zero_users,
        test_between_group_differences_by_hand,
        test_age_unknown_group_is_the_unknown_band_written_as_age_unknown,
        test_sensitivity_removes_users_below_the_minimum_days,
        test_of_which_rows_by_hand,
        test_windows_attach_and_groups_select_confirmed_windows,
        test_window_missing_from_the_insulin_table_is_refused,
        test_window_not_flagged_in_the_insulin_table_is_refused,
        test_window_twice_in_the_insulin_table_is_refused,
        test_within_group_blocks_are_analysis_8_1_tables_and_small_groups_are_withheld,
        test_reproduction_of_analysis_8_1_passes_and_refuses,
        test_between_group_comparisons_by_hand,
        test_brand_below_five_users_leaves_the_test_across_brands,
        test_posthoc_tables_follow_a_significant_test_across_brands,
        test_non_inferiority_matches_analysis_8_1_criterion,
        test_pediatric_windows_repeat_every_transition_analysis,
        test_each_age_group_repeats_the_transition_analyses,
        test_reproduction_of_the_autobolus_days_compares_users_of_one_class_only,
        test_reproduction_of_the_autobolus_days_refuses_a_different_value,
        test_user_identifier_columns_are_refused,
        test_whole_analysis_writes_every_table,
        test_a_table_missing_from_the_list_is_refused,
        test_constants_the_report_reads,
    ], "analysis_rfai_insulin_class_outcomes")

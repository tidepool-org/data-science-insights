"""Offline test of the per-user machinery of analysis/utils/exercise.py (no Spark): the session
values, the per-user observations of the plan's §7.8 (means of the session values, the pooled
hypoglycemic event rate, and the pooled share of sessions with a reading below range), the
change in glucose (session window only, when both readings exist), the pairing of two groups
within a user, within a user and an activity type, and within a user and a dosing strategy, the
paired comparison's sign and its small-subgroup rule, the descriptive table of groups, and the
supporting model's wiring. Every expectation is worked out by hand in the comments; the
statistics are checked against scipy. Every user id is invented.

Run locally:
  python testing/analysis/test_exercise_per_user.py
"""

import math
import os
import sys

import numpy as np
import pandas as pd
from scipy import stats

_HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.join(_HERE, "..", "..", "analysis"))
sys.path.insert(0, os.path.join(_HERE, ".."))

from offline_test_helpers import raises, run_tests  # noqa: E402
from utils import data_loading as dl  # noqa: E402
from utils import exercise as ex  # noqa: E402
from utils.statistics import fit_random_intercept  # noqa: E402

AT_START = dl.EXERCISE_GROUP_AT_START
NO_OVERRIDE = dl.EXERCISE_GROUP_NONE
SESSION = dl.EXERCISE_WINDOW_SESSION
AFTER = dl.EXERCISE_WINDOW_AFTER
TEMP_BASAL = dl.DOSING_STRATEGY_TEMP_BASAL
AUTOBOLUS = dl.DOSING_STRATEGY_AUTOBOLUS
TOLERANCE = 1e-12


def _close(actual, expected, tolerance=TOLERANCE):
    return math.isclose(float(actual), float(expected), rel_tol=tolerance, abs_tol=tolerance)


def _window(user, number, group, window=SESSION, minutes=60.0, tbr=0.0, hypo_events=0, below=False,
            starting=120.0, ending=110.0, lowest=90.0, activity="walking", strategy=TEMP_BASAL, tir=90.0,
            carbohydrate=0.0, needs=None):
    """A window row as prepare_exercise_endpoints returns it: the window's endpoints and the session's columns."""
    return {"_userId": user, "session_start": pd.Timestamp("2024-03-01") + pd.Timedelta(days=number),
            "window_name": window, "window_minutes": minutes, "is_covered": True, "is_analyzed_window": True,
            "exposure_group": group, "activity_type": activity, "dosing_strategy": strategy,
            "duration_band": dl.EXERCISE_DURATION_BAND_MIDDLE, "duration_minutes": minutes,
            "tir": tir, "tbr": tbr, "tbr_very_low": 0.0, "tar": 100.0 - tir - tbr, "tar_very_high": 0.0,
            "mean_glucose": 130.0, "lowest_glucose": lowest, "hypo_events": hypo_events,
            "has_reading_below_range": below, "starting_glucose": starting, "ending_glucose": ending,
            "carbohydrate_grams": carbohydrate, "at_start_insulin_needs_percent": needs}


def _windows(*rows):
    return ex.add_session_values(pd.DataFrame(list(rows)))


# User a, with a preset at the start, session window:
#   s1: 30 minutes, time below 10%, 1 event, a reading below range, glucose 150 then 120 (change -30), lowest 60
#   s2: 90 minutes, time below 0%,  1 event, no reading below range, no ending glucose (no change), lowest 90
# and with no override:
#   s3: 60 minutes, time below 20%, no event, a reading below range, glucose 100 then 140 (change +40), lowest 50
A_ROWS = [
    _window("a", 1, AT_START, minutes=30.0, tbr=10.0, hypo_events=1, below=True, starting=150.0, ending=120.0, lowest=60.0),
    _window("a", 2, AT_START, minutes=90.0, tbr=0.0, hypo_events=1, below=False, starting=100.0, ending=None, lowest=90.0),
    _window("a", 3, NO_OVERRIDE, minutes=60.0, tbr=20.0, hypo_events=0, below=True, starting=100.0, ending=140.0,
            lowest=50.0),
]


def test_session_values():
    """The change in glucose is the ending less the starting glucose on the session window when
    both exist, and none on the after window; the event rate of a window is its events over its hours."""
    windows = _windows(*A_ROWS, _window("a", 1, AT_START, window=AFTER, minutes=120.0, starting=150.0, ending=120.0))
    assert windows["change_in_glucose"].iloc[0] == -30.0
    assert pd.isna(windows["change_in_glucose"].iloc[1])           # no ending glucose
    assert windows["change_in_glucose"].iloc[2] == 40.0
    assert pd.isna(windows["change_in_glucose"].iloc[3])           # the after window has none
    assert windows["window_hours"].tolist() == [0.5, 1.5, 1.0, 2.0]
    assert _close(windows["hypo_events_per_hour"].iloc[0], 2.0)    # 1 event in half an hour
    assert windows["share_below_range"].tolist() == [1.0, 0.0, 1.0, 0.0]


def test_per_user_observations_pool_the_rate_and_the_share():
    """User a with a preset at the start: time below range is the mean of 10 and 0, 5; the event
    rate is pooled, 2 events over 2 hours = 1.0 per hour (the mean of the two sessions' rates,
    2.0 and 0.667, would be 1.333); the share with a reading below range is 1 of 2 sessions; the
    change in glucose is the one session's -30; the lowest glucose is the mean of 60 and 90."""
    windows = _windows(*A_ROWS)
    observed = ex.per_user_observations(windows[windows["exposure_group"] == AT_START])
    a = observed.loc["a"]
    assert a["sessions"] == 2
    assert _close(a["tbr"], 5.0)
    assert _close(a["window_hours"], 2.0) and a["hypo_events"] == 2
    assert _close(a["hypo_events_per_hour"], 1.0)
    mean_of_rates = (1 / 0.5 + 1 / 1.5) / 2
    assert not _close(a["hypo_events_per_hour"], mean_of_rates)
    assert _close(a["share_below_range"], 0.5)
    assert _close(a["change_in_glucose"], -30.0)
    assert _close(a["lowest_glucose"], 75.0)
    assert _close(a["starting_glucose"], 125.0)
    # every session counts once, whatever its length: the 30-minute and the 90-minute session weigh alike
    assert _close(a["duration_minutes"], 60.0)


def test_per_user_observations_refuse_two_windows():
    """A user's session counted in both windows at once would count twice: refused unless keyed by window."""
    windows = _windows(*A_ROWS, _window("a", 1, AT_START, window=AFTER, minutes=120.0))
    raises(AssertionError, "more than one window", lambda: ex.per_user_observations(windows))
    by_window = ex.per_user_observations(windows, keys=("_userId", "window_name"))
    assert by_window.loc[("a", AFTER), "sessions"] == 1


def test_pairing_within_user():
    """User a has sessions in both groups and is paired; b has only a preset and c only no
    override. The difference of a pair is the preset's value less no override's: 5 - 20 = -15 for
    time below range, -30 - 40 = -70 for the change in glucose. With a minimum of 2 sessions in
    each group, a's single session with no override leaves a out."""
    windows = _windows(*A_ROWS, _window("b", 1, AT_START, tbr=3.0), _window("c", 1, NO_OVERRIDE, tbr=7.0))
    pairs = ex.pair_groups(windows, "exposure_group", AT_START, NO_OVERRIDE)
    assert pairs.first.index.tolist() == ["a"] and pairs.second.index.tolist() == ["a"]
    assert _close(pairs.first.loc["a", "tbr"] - pairs.second.loc["a", "tbr"], -15.0)
    assert _close(pairs.first.loc["a", "change_in_glucose"] - pairs.second.loc["a", "change_in_glucose"], -70.0)
    assert ex.EXERCISE_PAIR_MINIMUM_SESSIONS == 1
    strict = ex.pair_groups(windows, "exposure_group", AT_START, NO_OVERRIDE, minimum_sessions=2)
    assert len(strict.first) == 0 and len(strict.second) == 0


def test_pairing_within_user_and_activity_type():
    """Sensitivity analysis 3: user d runs with a preset and walks without one, so d is paired by
    user and not by user and activity type. User e runs with a preset and both runs and walks
    without one: one pair, (e, running), whose no-override value is e's runs alone (tbr 4)."""
    windows = _windows(
        _window("d", 1, AT_START, activity="running", tbr=2.0), _window("d", 2, NO_OVERRIDE, activity="walking", tbr=6.0),
        _window("e", 1, AT_START, activity="running", tbr=1.0), _window("e", 2, NO_OVERRIDE, activity="running", tbr=4.0),
        _window("e", 3, NO_OVERRIDE, activity="walking", tbr=30.0))
    by_user = ex.pair_groups(windows, "exposure_group", AT_START, NO_OVERRIDE)
    assert by_user.first.index.tolist() == ["d", "e"]
    assert _close(by_user.second.loc["e", "tbr"], 17.0)            # (4 + 30) / 2
    by_activity = ex.pair_groups(windows, "exposure_group", AT_START, NO_OVERRIDE, keys=("_userId", "activity_type"))
    assert by_activity.first.index.tolist() == [("e", "running")]
    assert _close(by_activity.second.loc[("e", "running"), "tbr"], 4.0)
    first, _ = ex.paired_comparison(by_activity, [("tbr", "Time below range (%)")], AT_START, NO_OVERRIDE)
    assert first.set_index("endpoint").loc["tbr", "n_pairs"] == 1
    assert first.set_index("endpoint").loc["tbr", "n_users"] == 1


def test_pairing_within_user_and_dosing_strategy():
    """Table 8.2d: user f has a preset on a temporary-basal day and no override on an autobolus
    day, paired overall and in neither strategy; user g has both groups on autobolus days."""
    windows = _windows(
        _window("f", 1, AT_START, strategy=TEMP_BASAL), _window("f", 2, NO_OVERRIDE, strategy=AUTOBOLUS),
        _window("g", 1, AT_START, strategy=AUTOBOLUS), _window("g", 2, NO_OVERRIDE, strategy=AUTOBOLUS))
    assert ex.pair_groups(windows, "exposure_group", AT_START, NO_OVERRIDE).first.index.tolist() == ["f", "g"]
    by_strategy = ex.pair_groups(windows, "exposure_group", AT_START, NO_OVERRIDE, keys=("_userId", "dosing_strategy"))
    assert by_strategy.first.index.tolist() == [("g", AUTOBOLUS)]
    temp_basal = windows[windows["dosing_strategy"] == TEMP_BASAL]
    assert len(ex.pair_groups(temp_basal, "exposure_group", AT_START, NO_OVERRIDE).first) == 0


def _five_users(differences, base=10.0):
    """One session per group for each user: no override at `base`, a preset at `base` plus the difference."""
    rows = []
    for number, difference in enumerate(differences):
        user = f"u{number}"
        rows.append(_window(user, 2 * number, AT_START, tbr=base + difference))
        rows.append(_window(user, 2 * number + 1, NO_OVERRIDE, tbr=base))
    return _windows(*rows)


def test_paired_comparison_sign_and_statistics():
    """The difference is preset less no override. Differences -4, -2, 0, 1, 5: mean 0, the paired
    t-test and the Wilcoxon test from scipy, the Hodges-Lehmann estimate the median of the Walsh
    averages; each group's mean and its t-interval."""
    differences = [-4.0, -2.0, 0.0, 1.0, 5.0]
    pairs = ex.pair_groups(_five_users(differences), "exposure_group", AT_START, NO_OVERRIDE)
    parametric, nonparametric = ex.paired_comparison(pairs, [("tbr", "Time below range (%)")], AT_START, NO_OVERRIDE)
    row = parametric.set_index("endpoint").loc["tbr"]
    assert row["n_pairs"] == 5 and not row["withheld"]
    assert _close(row["difference_mean"], np.mean(differences))
    assert _close(row["first_mean"], 10.0 + np.mean(differences)) and _close(row["second_mean"], 10.0)
    preset = pd.Series([10.0 + d for d in differences])
    assert _close(row["p_paired_t"], stats.ttest_rel(preset, pd.Series([10.0] * 5)).pvalue, 1e-10)
    half_width = stats.t.ppf(0.975, 4) * np.std(differences, ddof=1) / np.sqrt(5)
    assert _close(row["difference_ci_high"], np.mean(differences) + half_width, 1e-10)
    walsh = sorted((a + b) / 2 for i, a in enumerate(differences) for b in differences[i:])
    nonparametric_row = nonparametric.set_index("endpoint").loc["tbr"]
    assert _close(nonparametric_row["hodges_lehmann"], np.median(walsh))
    assert _close(nonparametric_row["p_wilcoxon"], stats.wilcoxon(preset, [10.0] * 5).pvalue, 1e-10)
    assert _close(nonparametric_row["difference_median"], 0.0)
    counts = parametric.set_index("endpoint")
    assert counts.loc["users", "outcome"] == "Users (pairs)" and counts.loc["users", "n_pairs"] == 5
    assert _close(counts.loc["sessions", "first_mean"], 1.0)


def test_paired_comparison_withholds_below_the_minimum_users():
    """Four pairs, below the minimum of 5 users: the counts stay, every statistic is emptied, and
    the row is flagged, in both parts."""
    assert ex.SMALL_SUBGROUP_MINIMUM_USERS == 5
    pairs = ex.pair_groups(_five_users([-4.0, -2.0, 0.0, 1.0]), "exposure_group", AT_START, NO_OVERRIDE)
    parametric, nonparametric = ex.paired_comparison(pairs, [("tbr", "Time below range (%)")], AT_START, NO_OVERRIDE)
    for table, statistics in ((parametric, ex.PARAMETRIC_COLUMNS), (nonparametric, ex.NONPARAMETRIC_COLUMNS)):
        assert table["withheld"].all()
        assert table[statistics].isna().all().all()
        assert table.set_index("endpoint").loc["tbr", "n_pairs"] == 4


def test_withhold_small_subgroups():
    table = pd.DataFrame({"n_users": [4, 5, 0], "n_sessions": [9, 9, 0], "mean": [1.0, 2.0, np.nan]})
    out = ex.withhold_small_subgroups(table, ["mean"])
    assert out["withheld"].tolist() == [True, False, True]
    assert pd.isna(out.loc[0, "mean"]) and out.loc[1, "mean"] == 2.0 and out.loc[0, "n_sessions"] == 9


def test_describe_groups():
    """Five users with a preset at the start and one with no override: the first group is summarized
    across its users, the second keeps its counts and is withheld; the activity types' shares are
    of the group's sessions."""
    rows = [_window(f"u{n}", n, AT_START, tbr=float(n), activity="running" if n < 2 else "walking") for n in range(5)]
    rows.append(_window("v", 9, NO_OVERRIDE, tbr=3.0))
    table = ex.describe_groups(_windows(*rows), "exposure_group", (AT_START, NO_OVERRIDE),
                               ex.endpoints_of_window(SESSION), with_activity_types=True).set_index(["group", "endpoint"])
    assert table.loc[(AT_START, "users"), "n_users"] == 5 and table.loc[(AT_START, "users"), "n_sessions"] == 5
    assert _close(table.loc[(AT_START, "tbr"), "mean"], 2.0) and _close(table.loc[(AT_START, "tbr"), "median"], 2.0)
    assert _close(table.loc[(AT_START, "activity_type: running"), "share"], 0.4)
    assert not table.loc[(AT_START, "tbr"), "withheld"]
    assert table.loc[(NO_OVERRIDE, "tbr"), "withheld"] and pd.isna(table.loc[(NO_OVERRIDE, "tbr"), "mean"])
    assert table.loc[(NO_OVERRIDE, "users"), "n_users"] == 1


def _model_world(seed=20261208, users=8):
    """Users with sessions in both groups, two activity types, two strategies, a known group effect."""
    generator = np.random.default_rng(seed)
    rows, number = [], 0
    for user in range(users):
        level = generator.normal(0, 2)
        for session in range(4):
            group = AT_START if session % 2 == 0 else NO_OVERRIDE
            number += 1
            row = _window(f"m{user}", number, group, activity="running" if session < 2 else "walking",
                          strategy=TEMP_BASAL if user % 2 else AUTOBOLUS,
                          tbr=5.0 + level + (-2.0 if group == AT_START else 0.0) + generator.normal(0, 1),
                          starting=100.0 + 10 * generator.normal())
            rows.append(row)
    return _windows(*rows)


def test_fit_session_models_wiring():
    """The estimate of the preset level is fit_random_intercept's coefficient of that level, with
    no override the reference; a constant endpoint is reported as not converged; a reference level
    of fewer than 5 users withholds the rows."""
    windows = _model_world()
    table = ex.fit_session_models(windows, "exposure_group", NO_OVERRIDE, [AT_START],
                                  [("tbr", "Time below range (%)"), ("tbr_very_low", "Time <54")])
    row = table[(table["endpoint"] == "tbr") & (table["model"] == ex.MODEL_WITHOUT_STARTING_GLUCOSE)].iloc[0]
    frame = windows.copy()
    frame["exposure_group"] = pd.Categorical(frame["exposure_group"], categories=[NO_OVERRIDE, AT_START])
    direct = fit_random_intercept(frame, "tbr", factors=["exposure_group", *ex.MODEL_ADJUSTMENT_FACTORS])
    term = f"exposure_group[T.{AT_START}]"
    assert row["converged"] and _close(row["estimate"], direct["params"][term], 1e-9)
    assert _close(row["ci_low"], direct["ci_lo"][term], 1e-9) and _close(row["p_value"], direct["pvalues"][term], 1e-9)
    assert row["n_users"] == 8 and row["n_sessions"] == 32 and row["n_level_users"] == 8
    with_glucose = table[(table["endpoint"] == "tbr") & (table["model"] == ex.MODEL_WITH_STARTING_GLUCOSE)].iloc[0]
    assert with_glucose["converged"] and not _close(with_glucose["estimate"], row["estimate"])
    constant = table[table["endpoint"] == "tbr_very_low"]
    assert (~constant["converged"]).all() and constant["estimate"].isna().all()
    few = windows[windows["_userId"].isin(["m0", "m1", "m2", "m3"])]
    withheld = ex.fit_session_models(few, "exposure_group", NO_OVERRIDE, [AT_START], [("tbr", "Time below range (%)")])
    assert withheld["withheld"].all() and withheld["estimate"].isna().all()


def test_attach_window_coverage():
    sessions = pd.DataFrame({"_userId": ["a", "a", "b"],
                             "session_start": pd.to_datetime(["2024-03-01", "2024-03-02", "2024-03-01"])})
    every_window = pd.DataFrame({"_userId": ["a", "a", "a", "a"],
                                 "session_start": pd.to_datetime(["2024-03-01"] * 2 + ["2024-03-02"] * 2),
                                 "window_name": [SESSION, AFTER, SESSION, AFTER],
                                 "is_covered": [True, False, False, True]})
    out = ex.attach_window_coverage(sessions, every_window)
    assert out["is_session_window_covered"].tolist() == [True, False, False]
    assert out["is_after_window_covered"].tolist() == [False, True, False]


if __name__ == "__main__":
    run_tests([
        test_session_values,
        test_per_user_observations_pool_the_rate_and_the_share,
        test_per_user_observations_refuse_two_windows,
        test_pairing_within_user,
        test_pairing_within_user_and_activity_type,
        test_pairing_within_user_and_dosing_strategy,
        test_paired_comparison_sign_and_statistics,
        test_paired_comparison_withholds_below_the_minimum_users,
        test_withhold_small_subgroups,
        test_describe_groups,
        test_fit_session_models_wiring,
        test_attach_window_coverage,
    ], "test_exercise_per_user")

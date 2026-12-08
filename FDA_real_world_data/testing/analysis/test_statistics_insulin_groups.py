"""
Tests for the comparisons between insulin groups of `analysis/utils/statistics.py`:
`mean_t_interval`, `summarize_distribution`, `hedges_g`, `mann_whitney_u`, and
`compare_two_groups`, and that `welch_difference_ci` returns what it returned before them.

Every expectation is computed by hand on a tiny invented sample (the arithmetic is in the
comment), or comes from scipy where scipy has the statistic. No Spark; pytest-free: the checks
run from __main__.

The two samples most tests use:
    A = 2, 4, 6, 8    n 4, mean 5, sum of squares 9 + 1 + 1 + 9 = 20, variance 20 / 3
    B = 1, 2, 3       n 3, mean 2, sum of squares 1 + 0 + 1 = 2,      variance 1
"""

import math
import os
import sys

import numpy as np
import pandas as pd
from scipy import stats

_here = os.path.dirname(os.path.abspath(__file__))
_analysis_dir = os.path.normpath(os.path.join(_here, "..", "..", "analysis"))
sys.path.insert(0, _analysis_dir)
sys.path.insert(0, os.path.normpath(os.path.join(_here, "..")))
from offline_test_helpers import run_tests  # noqa: E402

from utils.statistics import (  # noqa: E402
    dunn_test,
    compare_two_groups,
    hedges_g,
    mann_whitney_u,
    mean_t_interval,
    summarize_distribution,
    welch_difference_ci,
)

# The keys `welch_difference_ci` returns.
WELCH_KEYS = ["n_a", "n_b", "diff", "se", "df", "ci_low", "ci_high", "t_stat", "p_value"]

TOLERANCE = 1e-12

SAMPLE_A = [2.0, 4.0, 6.0, 8.0]
SAMPLE_B = [1.0, 2.0, 3.0]


def _series(values):
    return pd.Series(values, dtype=float)


def _close(actual, expected, tolerance=TOLERANCE):
    return abs(actual - expected) <= tolerance


def _same(actual, expected):
    """Equal values, two NaN counting as equal."""
    if isinstance(expected, float) and math.isnan(expected):
        return isinstance(actual, float) and math.isnan(actual)
    return actual == expected


# ---------------------------------------------------------------------------
# mean_t_interval
# ---------------------------------------------------------------------------

def test_mean_t_interval_hand_computed():
    # A: mean 5, sd = sqrt(20 / 3) = 2.581989, standard error = sd / sqrt(4) = 1.290994.
    # t(0.975, 3 degrees of freedom) = 3.182446, so the half width is 3.182446 * 1.290994 = 4.108520
    # and the interval is 0.891480 to 9.108520.
    r = mean_t_interval(_series(SAMPLE_A))
    assert r["n"] == 4 and _close(r["mean"], 5.0)
    assert _close(r["sd"], math.sqrt(20.0 / 3.0))
    assert _close(r["ci_low"], 0.891480, 5e-6) and _close(r["ci_high"], 9.108520, 5e-6)
    # against scipy's interval of the t distribution
    low, high = stats.t.interval(0.95, df=3, loc=5.0, scale=math.sqrt(20.0 / 3.0) / 2.0)
    assert _close(r["ci_low"], low, 1e-9) and _close(r["ci_high"], high, 1e-9)
    assert set(r) == {"n", "mean", "sd", "ci_low", "ci_high"}


def test_mean_t_interval_alpha_sets_the_level():
    wide = mean_t_interval(_series(SAMPLE_A), alpha=0.01)
    narrow = mean_t_interval(_series(SAMPLE_A), alpha=0.10)
    low, high = stats.t.interval(0.90, df=3, loc=5.0, scale=math.sqrt(20.0 / 3.0) / 2.0)
    assert _close(narrow["ci_low"], low, 1e-9) and _close(narrow["ci_high"], high, 1e-9)
    assert wide["ci_low"] < narrow["ci_low"] and wide["ci_high"] > narrow["ci_high"]


def test_mean_t_interval_guards():
    none = mean_t_interval(_series([]))
    assert none["n"] == 0 and all(math.isnan(none[k]) for k in ["mean", "sd", "ci_low", "ci_high"])
    one = mean_t_interval(_series([7.0]))
    assert one["n"] == 1 and one["mean"] == 7.0
    assert all(math.isnan(one[k]) for k in ["sd", "ci_low", "ci_high"])
    # zero variance: the interval has no width
    constant = mean_t_interval(_series([3.0, 3.0, 3.0]))
    assert constant["n"] == 3 and constant["sd"] == 0.0
    assert constant["ci_low"] == 3.0 and constant["ci_high"] == 3.0
    # missing values are dropped: the same result as A alone
    with_missing = mean_t_interval(_series([2.0, np.nan, 4.0, 6.0, np.nan, 8.0]))
    assert with_missing == mean_t_interval(_series(SAMPLE_A))
    all_missing = mean_t_interval(_series([np.nan, np.nan]))
    assert all_missing["n"] == 0 and math.isnan(all_missing["mean"])


# ---------------------------------------------------------------------------
# summarize_distribution
# ---------------------------------------------------------------------------

def test_summarize_distribution_hand_computed():
    # 1, 2, 3, 4, 10 (given out of order): the quantile position is p * (n - 1).
    # q1 at 0.25 * 4 = 1, the second value, 2. Median at 2, the third value, 3. q3 at 3, the fourth, 4.
    r = summarize_distribution(_series([10.0, 1.0, 3.0, 2.0, 4.0]))
    assert r == {"n": 5, "median": 3.0, "q1": 2.0, "q3": 4.0}
    # 1, 2, 3, 4: q1 at 0.25 * 3 = 0.75, so 1 + 0.75 * (2 - 1) = 1.75. Median at 1.5, so 2.5.
    # q3 at 2.25, so 3 + 0.25 * (4 - 3) = 3.25.
    r = summarize_distribution(_series([1.0, 2.0, 3.0, 4.0]))
    assert r["n"] == 4 and _close(r["median"], 2.5) and _close(r["q1"], 1.75) and _close(r["q3"], 3.25)


def test_summarize_distribution_guards():
    none = summarize_distribution(_series([]))
    assert none["n"] == 0 and all(math.isnan(none[k]) for k in ["median", "q1", "q3"])
    one = summarize_distribution(_series([7.0]))
    assert one == {"n": 1, "median": 7.0, "q1": 7.0, "q3": 7.0}
    constant = summarize_distribution(_series([3.0, 3.0, 3.0]))
    assert constant == {"n": 3, "median": 3.0, "q1": 3.0, "q3": 3.0}
    with_missing = summarize_distribution(_series([np.nan, 10.0, 1.0, 3.0, np.nan, 2.0, 4.0]))
    assert with_missing == {"n": 5, "median": 3.0, "q1": 2.0, "q3": 4.0}


# ---------------------------------------------------------------------------
# hedges_g
# ---------------------------------------------------------------------------

def _hedges_g_written_out(a, b):
    """The formula, written without pandas or the module: pooled standard deviation, the
    standardized difference, and the correction factor J = 1 - 3 / (4 (n_a + n_b) - 9)."""
    n_a, n_b = len(a), len(b)
    mean_a, mean_b = sum(a) / n_a, sum(b) / n_b
    squares_a = sum((x - mean_a) ** 2 for x in a)
    squares_b = sum((x - mean_b) ** 2 for x in b)
    pooled_sd = math.sqrt((squares_a + squares_b) / (n_a + n_b - 2))
    correction = 1.0 - 3.0 / (4.0 * (n_a + n_b) - 9.0)
    return correction * (mean_a - mean_b) / pooled_sd


def test_hedges_g_hand_computed():
    # pooled variance = (3 * 20 / 3 + 2 * 1) / (4 + 3 - 2) = 22 / 5 = 4.4, pooled sd = 2.097618
    # d = (5 - 2) / 2.097618 = 1.430194
    # J = 1 - 3 / (4 * 7 - 9) = 1 - 3 / 19 = 16 / 19 = 0.842105
    # g = 0.842105 * 1.430194 = 1.204374
    r = hedges_g(_series(SAMPLE_A), _series(SAMPLE_B))
    assert r["n_a"] == 4 and r["n_b"] == 3
    assert _close(r["pooled_sd"], math.sqrt(4.4))
    assert _close(r["correction"], 16.0 / 19.0)
    assert _close(r["g"], (16.0 / 19.0) * 3.0 / math.sqrt(4.4))
    assert _close(r["g"], 1.204374, 5e-6)
    assert set(r) == {"n_a", "n_b", "pooled_sd", "correction", "g"}


def test_hedges_g_matches_the_formula_written_out():
    rng = np.random.default_rng(11)
    for _ in range(5):
        a = rng.normal(60.0, 12.0, size=int(rng.integers(2, 30))).tolist()
        b = rng.normal(55.0, 9.0, size=int(rng.integers(2, 30))).tolist()
        assert _close(hedges_g(_series(a), _series(b))["g"], _hedges_g_written_out(a, b), 1e-10)


def test_hedges_g_sign_is_a_minus_b():
    forward = hedges_g(_series(SAMPLE_A), _series(SAMPLE_B))
    backward = hedges_g(_series(SAMPLE_B), _series(SAMPLE_A))
    assert forward["g"] > 0, "A has the larger mean, so a minus b is positive"
    assert _close(backward["g"], -forward["g"])
    assert _close(backward["pooled_sd"], forward["pooled_sd"])


def test_hedges_g_guards():
    for a, b, n_a, n_b in [([], SAMPLE_B, 0, 3), (SAMPLE_A, [], 4, 0), ([5.0], SAMPLE_B, 1, 3),
                           (SAMPLE_A, [5.0], 4, 1), ([], [], 0, 0)]:
        r = hedges_g(_series(a), _series(b))
        assert r["n_a"] == n_a and r["n_b"] == n_b
        assert math.isnan(r["g"]) and math.isnan(r["pooled_sd"]) and math.isnan(r["correction"])
    # zero pooled standard deviation: every value within each group the same, the means apart
    constant = hedges_g(_series([5.0, 5.0, 5.0]), _series([4.0, 4.0]))
    assert math.isnan(constant["g"]) and constant["pooled_sd"] == 0.0
    # a repeated decimal value, whose computed variance is a rounding error above zero
    decimal = hedges_g(_series([0.1, 0.1, 0.1]), _series([1.1] * 7))
    assert math.isnan(decimal["g"]) and decimal["pooled_sd"] == 0.0
    # one constant group is no guard case: the other group carries the pooled deviation
    # pooled variance = (2 * 0 + 2 * 1) / 4 = 0.5, J = 1 - 3 / 15 = 0.8, g = 0.8 * (5 - 2) / sqrt(0.5)
    half = hedges_g(_series([5.0, 5.0, 5.0]), _series(SAMPLE_B))
    assert _close(half["g"], 0.8 * 3.0 / math.sqrt(0.5))


def test_hedges_g_drops_missing_values():
    with_missing = hedges_g(_series([2.0, np.nan, 4.0, 6.0, 8.0]), _series([np.nan, 1.0, 2.0, 3.0, np.nan]))
    assert with_missing == hedges_g(_series(SAMPLE_A), _series(SAMPLE_B))
    # a group left with one value after the drop is guarded
    r = hedges_g(_series([2.0, np.nan]), _series(SAMPLE_B))
    assert r["n_a"] == 1 and math.isnan(r["g"])


# ---------------------------------------------------------------------------
# mann_whitney_u
# ---------------------------------------------------------------------------

def test_mann_whitney_u_hand_computed_without_ties():
    # a = 2.5, 4, 6, 8 against b = 1, 2, 3. Values of b below each value of a: 2, 3, 3, 3, so U = 11.
    # Exact distribution: C(7, 3) = 35 equally likely placements of the three values of b among
    # the seven ranks. U = 12 for one placement (ranks 1, 2, 3) and U = 11 for one (ranks 1, 2, 4),
    # so P(U >= 11) = 2 / 35 and the two-sided p-value is 4 / 35 = 0.114286.
    r = mann_whitney_u(_series([2.5, 4.0, 6.0, 8.0]), _series(SAMPLE_B))
    assert r["n_a"] == 4 and r["n_b"] == 3
    assert r["u_stat"] == 11.0
    assert _close(r["p_value"], 4.0 / 35.0)
    assert set(r) == {"n_a", "n_b", "u_stat", "p_value"}


def test_mann_whitney_u_counts_a_tie_as_one_half():
    # A = 2, 4, 6, 8 against B = 1, 2, 3. The 2 of A is above 1 and ties with 2: 1.5.
    # Each of 4, 6, and 8 is above all three: 3 each. U = 1.5 + 9 = 10.5.
    r = mann_whitney_u(_series(SAMPLE_A), _series(SAMPLE_B))
    assert r["u_stat"] == 10.5
    expected = stats.mannwhitneyu(SAMPLE_A, SAMPLE_B, alternative="two-sided")
    assert _close(r["p_value"], expected.pvalue)


def test_mann_whitney_u_matches_scipy():
    rng = np.random.default_rng(12)
    for size_a, size_b in [(5, 7), (12, 9), (30, 40)]:
        a = rng.normal(3.0, 4.0, size=size_a)
        b = rng.normal(1.0, 4.0, size=size_b)
        r = mann_whitney_u(_series(a), _series(b))
        expected = stats.mannwhitneyu(a, b, alternative="two-sided")
        assert _close(r["u_stat"], expected.statistic) and _close(r["p_value"], expected.pvalue)
        assert r["n_a"] == size_a and r["n_b"] == size_b


def test_mann_whitney_u_is_two_sided_and_of_group_a():
    forward = mann_whitney_u(_series([2.5, 4.0, 6.0, 8.0]), _series(SAMPLE_B))
    backward = mann_whitney_u(_series(SAMPLE_B), _series([2.5, 4.0, 6.0, 8.0]))
    # the two statistics sum to n_a * n_b = 12, and the two-sided p-value does not depend on the order
    assert forward["u_stat"] + backward["u_stat"] == 12.0
    assert forward["u_stat"] > 6.0, "the values of a tend to be the larger"
    assert _close(forward["p_value"], backward["p_value"])


def test_mann_whitney_u_guards():
    for a, b, n_a, n_b in [([], SAMPLE_B, 0, 3), (SAMPLE_A, [], 4, 0), ([], [], 0, 0),
                           ([np.nan, np.nan], SAMPLE_B, 0, 3)]:
        r = mann_whitney_u(_series(a), _series(b))
        assert r["n_a"] == n_a and r["n_b"] == n_b
        assert math.isnan(r["u_stat"]) and math.isnan(r["p_value"])
    # one value in a group is enough for the test: 9 is above all three values of B, U = 3.
    # Exact: 4 placements of the one value among four ranks, P(U >= 3) = 1 / 4, two-sided 1 / 2.
    one = mann_whitney_u(_series([9.0]), _series(SAMPLE_B))
    assert one["u_stat"] == 3.0 and _close(one["p_value"], 0.5)
    # zero variance: every pair tied, U = 3 * 2 / 2 = 3, and nothing to tell the groups apart
    constant = mann_whitney_u(_series([5.0, 5.0, 5.0]), _series([5.0, 5.0]))
    assert constant["u_stat"] == 3.0 and constant["p_value"] == 1.0
    # missing values are dropped
    with_missing = mann_whitney_u(_series([2.5, np.nan, 4.0, 6.0, 8.0]), _series([1.0, 2.0, np.nan, 3.0]))
    assert with_missing == mann_whitney_u(_series([2.5, 4.0, 6.0, 8.0]), _series(SAMPLE_B))


# ---------------------------------------------------------------------------
# welch_difference_ci: Welch's t-test, and nothing it returned has changed
# ---------------------------------------------------------------------------

def test_welch_difference_ci_hand_computed_and_against_scipy():
    # diff = 5 - 2 = 3
    # se^2 = (20 / 3) / 4 + 1 / 3 = 5 / 3 + 1 / 3 = 2, se = sqrt(2) = 1.414214
    # df = 2^2 / ((5 / 3)^2 / 3 + (1 / 3)^2 / 2) = 4 / (25 / 27 + 1 / 18) = 4 / (53 / 54) = 216 / 53 = 4.075472
    # t = 3 / sqrt(2) = 2.121320
    r = welch_difference_ci(_series(SAMPLE_A), _series(SAMPLE_B))
    assert r["n_a"] == 4 and r["n_b"] == 3
    assert _close(r["diff"], 3.0) and _close(r["se"], math.sqrt(2.0)) and _close(r["df"], 216.0 / 53.0, 1e-10)
    assert _close(r["t_stat"], 3.0 / math.sqrt(2.0), 1e-10)
    half_width = stats.t.ppf(0.975, df=216.0 / 53.0) * math.sqrt(2.0)
    assert _close(r["ci_low"], 3.0 - half_width, 1e-9) and _close(r["ci_high"], 3.0 + half_width, 1e-9)
    expected = stats.ttest_ind(SAMPLE_A, SAMPLE_B, equal_var=False)
    assert _close(r["t_stat"], expected.statistic, 1e-10) and _close(r["p_value"], expected.pvalue, 1e-10)
    # the two-sided p-value from the t distribution on the Welch degrees of freedom
    assert _close(r["p_value"], 2.0 * stats.t.sf(3.0 / math.sqrt(2.0), df=216.0 / 53.0), 1e-10)
    # sign: a minus b
    backward = welch_difference_ci(_series(SAMPLE_B), _series(SAMPLE_A))
    assert _close(backward["diff"], -3.0) and _close(backward["t_stat"], -r["t_stat"], 1e-10)
    assert _close(backward["ci_low"], -r["ci_high"], 1e-10) and _close(backward["ci_high"], -r["ci_low"], 1e-10)


def test_welch_difference_ci_with_no_spread_in_either_group():
    # [5, 5, 5] against [4, 4]: the difference is 1 and the standard error 0; the
    # Welch-Satterthwaite degrees of freedom would divide by zero, so they, the
    # interval, and the test are NaN. The repeated decimal checks that the guard
    # reads the values and not a variance a rounding error above zero.
    for a, b, diff in (([5.0, 5.0, 5.0], [4.0, 4.0], 1.0), ([0.1, 0.1, 0.1], [0.3, 0.3], 0.1 - 0.3)):
        result = welch_difference_ci(_series(a), _series(b))
        assert list(result) == WELCH_KEYS, list(result)
        assert result["n_a"] == len(a) and result["n_b"] == len(b)
        assert abs(result["diff"] - diff) < 1e-12 and result["se"] == 0.0, result
        for key in ("df", "ci_low", "ci_high", "t_stat", "p_value"):
            assert math.isnan(result[key]), (key, result[key])


# ---------------------------------------------------------------------------
# compare_two_groups
# ---------------------------------------------------------------------------

COMPARISON_KEYS = ["n_a", "n_b", "mean_a", "mean_b", "diff", "se", "df", "ci_low", "ci_high",
                   "welch_t_stat", "welch_p_value", "hedges_g", "mann_whitney_u_stat", "mann_whitney_p_value"]


def test_compare_two_groups_combines_the_parts():
    a, b = _series(SAMPLE_A), _series(SAMPLE_B)
    r = compare_two_groups(a, b)
    assert list(r) == COMPARISON_KEYS
    welch, standardized, rank_test = welch_difference_ci(a, b), hedges_g(a, b), mann_whitney_u(a, b)
    for key in ["n_a", "n_b", "diff", "se", "df", "ci_low", "ci_high"]:
        assert r[key] == welch[key], key
    assert r["welch_t_stat"] == welch["t_stat"] and r["welch_p_value"] == welch["p_value"]
    assert r["hedges_g"] == standardized["g"]
    assert r["mann_whitney_u_stat"] == rank_test["u_stat"] and r["mann_whitney_p_value"] == rank_test["p_value"]
    # the hand computations of the tests above
    assert r["mean_a"] == 5.0 and r["mean_b"] == 2.0 and _close(r["diff"], 3.0)
    assert _close(r["welch_t_stat"], 3.0 / math.sqrt(2.0), 1e-10)
    assert _close(r["hedges_g"], (16.0 / 19.0) * 3.0 / math.sqrt(4.4))
    assert r["mann_whitney_u_stat"] == 10.5
    # scipy
    expected_t = stats.ttest_ind(SAMPLE_A, SAMPLE_B, equal_var=False)
    expected_u = stats.mannwhitneyu(SAMPLE_A, SAMPLE_B, alternative="two-sided")
    assert _close(r["welch_p_value"], expected_t.pvalue, 1e-10)
    assert _close(r["mann_whitney_p_value"], expected_u.pvalue)


def test_compare_two_groups_sign_and_alpha():
    forward = compare_two_groups(_series(SAMPLE_A), _series(SAMPLE_B))
    backward = compare_two_groups(_series(SAMPLE_B), _series(SAMPLE_A))
    assert forward["diff"] > 0 and forward["welch_t_stat"] > 0 and forward["hedges_g"] > 0
    assert _close(backward["diff"], -forward["diff"]) and _close(backward["hedges_g"], -forward["hedges_g"])
    assert backward["mean_a"] == forward["mean_b"] and backward["n_a"] == forward["n_b"]
    # alpha reaches the interval and only the interval
    narrow = compare_two_groups(_series(SAMPLE_A), _series(SAMPLE_B), alpha=0.10)
    assert narrow["ci_low"] > forward["ci_low"] and narrow["ci_high"] < forward["ci_high"]
    assert narrow["ci_low"] == welch_difference_ci(_series(SAMPLE_A), _series(SAMPLE_B), alpha=0.10)["ci_low"]
    for key in ["diff", "welch_t_stat", "welch_p_value", "hedges_g", "mann_whitney_p_value"]:
        assert narrow[key] == forward[key], key


def test_dunn_test_by_hand():
    """Three groups with no ties: ranks 1-9, mean ranks 2, 5, 8; N (N + 1) / 12 = 7.5 and
    1/3 + 1/3 = 2/3, so the scale is sqrt(5); z = -3 / sqrt(5) = -1.3416 for the neighbours and
    -6 / sqrt(5) = -2.6833 for the outer pair; Bonferroni over three pairs."""
    table = dunn_test({"A": pd.Series([1.0, 2.0, 3.0]), "B": pd.Series([4.0, 5.0, 6.0]),
                          "C": pd.Series([7.0, 8.0, 9.0, None])})
    assert list(zip(table["group_a"], table["group_b"])) == [("A", "B"), ("A", "C"), ("B", "C")]
    assert list(table["n_b"]) == [3, 3, 3], "a missing value is dropped"
    near, far = -3 / math.sqrt(5), -6 / math.sqrt(5)
    assert abs(table.loc[0, "z"] - near) < 1e-12 and abs(table.loc[1, "z"] - far) < 1e-12
    assert abs(table.loc[0, "p_value"] - 0.179712) < 1e-6 and abs(table.loc[1, "p_value"] - 0.007290) < 1e-6
    assert abs(table.loc[0, "p_value_bonferroni"] - 3 * 0.179712) < 3e-6
    assert abs(table.loc[1, "p_value_bonferroni"] - 3 * 0.007290) < 3e-6
    # ties: A = [1, 1], B = [1, 2]; ranks 2, 2, 2, 4; the tied run of three gives T = 24 / 36
    tied = dunn_test({"A": pd.Series([1.0, 1.0]), "B": pd.Series([1.0, 2.0])})
    expected = (2.0 - 3.0) / math.sqrt((4 * 5 / 12 - 24 / 36) * (1 / 2 + 1 / 2))
    assert abs(tied.loc[0, "z"] - expected) < 1e-12 and tied.loc[0, "p_value_bonferroni"] == tied.loc[0, "p_value"]


def test_compare_two_groups_guards():
    # an empty group: counts, and the mean of the other group; nothing else
    empty = compare_two_groups(_series([]), _series(SAMPLE_B))
    assert empty["n_a"] == 0 and empty["n_b"] == 3 and math.isnan(empty["mean_a"]) and empty["mean_b"] == 2.0
    for key in COMPARISON_KEYS[4:]:
        assert math.isnan(empty[key]), key
    # one value: the Welch part and Hedges' g are guarded, the Mann-Whitney test runs
    one = compare_two_groups(_series([9.0]), _series(SAMPLE_B))
    assert one["n_a"] == 1 and one["mean_a"] == 9.0
    for key in ["diff", "se", "df", "ci_low", "ci_high", "welch_t_stat", "welch_p_value", "hedges_g"]:
        assert math.isnan(one[key]), key
    assert one["mann_whitney_u_stat"] == 3.0 and _close(one["mann_whitney_p_value"], 0.5)
    # zero variance in both groups: nothing raises; the difference is returned with a zero
    # standard error, and the interval, Welch's test, and Hedges' g are NaN
    constant = compare_two_groups(_series([5.0, 5.0, 5.0]), _series([4.0, 4.0]))
    assert constant["diff"] == 1.0 and constant["se"] == 0.0
    for key in ["df", "ci_low", "ci_high", "welch_t_stat", "welch_p_value", "hedges_g"]:
        assert math.isnan(constant[key]), key
    assert constant["n_a"] == 3 and constant["n_b"] == 2
    # every pair has the value of a above: U = 3 * 2 = 6
    assert constant["mann_whitney_u_stat"] == 6.0
    # a repeated decimal value is caught by its values, not by a variance a rounding error above zero
    decimal = compare_two_groups(_series([0.1, 0.1, 0.1]), _series([1.1] * 7))
    assert decimal["se"] == 0.0 and math.isnan(decimal["welch_t_stat"]) and math.isnan(decimal["hedges_g"])
    # one constant group is no guard case: the Welch part runs on the other group's variance
    half = compare_two_groups(_series([5.0, 5.0, 5.0]), _series(SAMPLE_B))
    assert half["welch_t_stat"] == welch_difference_ci(_series([5.0, 5.0, 5.0]), _series(SAMPLE_B))["t_stat"]
    # missing values are dropped
    with_missing = compare_two_groups(_series([2.0, np.nan, 4.0, 6.0, 8.0]), _series([1.0, np.nan, 2.0, 3.0]))
    assert with_missing == compare_two_groups(_series(SAMPLE_A), _series(SAMPLE_B))


if __name__ == "__main__":
    run_tests([
        test_mean_t_interval_hand_computed,
        test_mean_t_interval_alpha_sets_the_level,
        test_mean_t_interval_guards,
        test_summarize_distribution_hand_computed,
        test_summarize_distribution_guards,
        test_hedges_g_hand_computed,
        test_hedges_g_matches_the_formula_written_out,
        test_hedges_g_sign_is_a_minus_b,
        test_hedges_g_guards,
        test_hedges_g_drops_missing_values,
        test_mann_whitney_u_hand_computed_without_ties,
        test_mann_whitney_u_counts_a_tie_as_one_half,
        test_mann_whitney_u_matches_scipy,
        test_mann_whitney_u_is_two_sided_and_of_group_a,
        test_mann_whitney_u_guards,
        test_welch_difference_ci_hand_computed_and_against_scipy,
        test_welch_difference_ci_with_no_spread_in_either_group,
        test_compare_two_groups_combines_the_parts,
        test_compare_two_groups_sign_and_alpha,
        test_dunn_test_by_hand,
        test_compare_two_groups_guards,
    ], "test_statistics_insulin_groups")

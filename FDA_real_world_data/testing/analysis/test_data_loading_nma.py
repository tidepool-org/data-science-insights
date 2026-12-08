"""
Unit tests for the NMA section of `analysis/utils/data_loading.py` — the cohort /
comparator / day-level helpers. Pure pandas (no Spark, no statsmodels), so they run in the
local non-Spark layer.

Each helper is fed a small designed DataFrame with a hand-computed expectation.
"""

import os
import sys

import numpy as np
import pandas as pd

# The loader is a module of the analysis `utils` package, so add
# analysis/ to the path and import it the way the analyses do.
_here = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.normpath(os.path.join(_here, "..", "..", "analysis")))
sys.path.insert(0, os.path.normpath(os.path.join(_here, "..")))
from offline_test_helpers import run_tests  # noqa: E402

from utils import data_loading  # type: ignore # noqa: E402
from utils.data_loading import (  # type: ignore # noqa: E402
    DIAGNOSIS_GROUPS,
    assert_nma_day_predicates,
    nma_day_predicates,
    select_nma_cohort,
    prepare_nma_day_level,
    restrict_nma_comparator,
    windowed_matched_means,
)


# ---------------------------------------------------------------------------
# restrict_nma_comparator — zero CE>0 / HMA for users with no CE=0 day
# ---------------------------------------------------------------------------

def test_restrict_nma_comparator_zeros_non_ce0_users():
    df = pd.DataFrame({
        "_userId":          ["u1", "u1", "u2", "u2"],
        "in_ce0_be_inf":    [True, False, False, False],
        "in_ce_gt0":        [False, True, True, True],
        "in_ce_ge3_be_ge3": [False, False, True, True],
    })
    out = restrict_nma_comparator(df)
    u1 = out[out["_userId"] == "u1"]
    u2 = out[out["_userId"] == "u2"]
    # u1 contributed a CE=0 day → its comparator flags are untouched.
    assert u1["in_ce_gt0"].tolist() == [False, True]
    # u2 has no CE=0 day → its CE>0 AND HMA flags are zeroed.
    assert (u2["in_ce_gt0"] == False).all()
    assert (u2["in_ce_ge3_be_ge3"] == False).all()


def test_restrict_nma_comparator_no_hma_column_is_ok():
    """The HMA flag is optional (older snapshots) — restrict must not require it."""
    df = pd.DataFrame({
        "_userId":       ["u1", "u2"],
        "in_ce0_be_inf": [True, False],
        "in_ce_gt0":     [True, True],
    })
    out = restrict_nma_comparator(df)
    assert out.loc[out["_userId"] == "u2", "in_ce_gt0"].tolist() == [False]


# ---------------------------------------------------------------------------
# select_nma_cohort — §7.6 age cohort + the diagnosis-group selection (D23)
# ---------------------------------------------------------------------------

def _cohort_frame():
    """Rows of the analysis cohort (the age gate is a staged column, applied by
    prepare_nma_day_level, so it is not re-applied here): an adult, a pediatric user, one
    with an unknown DOB, and a LADA-labelled JAEB member (the primary cohort keeps it)."""
    return pd.DataFrame({
        "_userId":         ["a", "p", "u", "l"],
        "is_pediatric":    [False, True, np.nan, False],
        "age_years":       [40.0, 12.0, np.nan, 50.0],
        "diagnosis_group": ["type1", "type1", "type1", "type1 with LADA label"],
    })


def test_select_nma_cohort_adult_excludes_unknown_dob():
    out = select_nma_cohort(_cohort_frame(), cohort="adult")
    assert set(out["_userId"]) == {"a", "l"}


def test_select_nma_cohort_pediatric():
    out = select_nma_cohort(_cohort_frame(), cohort="pediatric")
    assert out["_userId"].tolist() == ["p"]


def test_select_nma_cohort_all_retains_unknown_dob():
    out = select_nma_cohort(_cohort_frame(), cohort="all")
    assert set(out["_userId"]) == {"a", "p", "u", "l"}


def test_select_nma_cohort_age_unknown_holds_only_the_unknown_dob():
    out = select_nma_cohort(_cohort_frame(), cohort="age_unknown")
    assert out["_userId"].tolist() == ["u"]


def test_the_three_age_groups_partition_all_and_the_order_is_the_reporting_order():
    # MC, 2026-12-08: wherever age comes up the groups are All ages, Pediatric, Adult, Age unknown.
    assert data_loading.NMA_AGE_COHORTS == ("all", "pediatric", "adult", "age_unknown")
    assert list(data_loading.NMA_AGE_COHORT_LABELS.values()) == ["All ages", "Pediatric", "Adult", "Age unknown"]
    parts = [set(select_nma_cohort(_cohort_frame(), cohort=cohort)["_userId"]) for cohort in data_loading.NMA_AGE_COHORTS[1:]]
    assert sum(len(part) for part in parts) == len(set().union(*parts)) == 4
    assert set().union(*parts) == set(select_nma_cohort(_cohort_frame(), cohort="all")["_userId"])


def _diagnosis_frame():
    """All adult, so only the diagnosis-group selection decides who is kept."""
    return pd.DataFrame({
        "_userId":         ["t1", "lada_jaeb", "lada", "t2", "oth", "unk"],
        "is_pediatric":    [False] * 6,
        "age_years":       [40.0] * 6,
        "diagnosis_group": ["type1", "type1 with LADA label", "lada", "type2", "other", "unknown"],
    })


def test_select_nma_cohort_primary_groups_by_default():
    out = select_nma_cohort(_diagnosis_frame(), cohort="all")
    assert out["_userId"].tolist() == ["t1", "lada_jaeb"], "the type-1 gate admits the LADA-labelled JAEB member"


def test_select_nma_cohort_every_group_on_request():
    out = select_nma_cohort(_diagnosis_frame(), cohort="all", diagnosis_groups=None)
    assert set(out["_userId"]) == {"t1", "lada_jaeb", "lada", "t2", "oth", "unk"}
    lada = select_nma_cohort(_diagnosis_frame(), cohort="all", diagnosis_groups=("lada", "type1 with LADA label"))
    assert set(lada["_userId"]) == {"lada_jaeb", "lada"}


def test_select_nma_cohort_refuses_an_unknown_group():
    raised = False
    try:
        select_nma_cohort(_diagnosis_frame(), cohort="all", diagnosis_groups=("type1", "mody"))
    except AssertionError:
        raised = True
    assert raised
    assert set(DIAGNOSIS_GROUPS) == {"type1", "type1 with LADA label", "lada", "type2", "other", "unknown"}


# ---------------------------------------------------------------------------
# prepare_nma_day_level — numeric coercion, the predicate assertion, the cohort rows
# ---------------------------------------------------------------------------

def _cohort_table():
    """Five user-days with one criterion failed at a time, and a neither day."""
    df = pd.DataFrame({
        "_userId":                  ["a", "b", "c", "d", "e", "n"],
        "passes_loop_version_gate": [True, False, True, True, True, True],
        "day_eligible":             [True, True, False, True, True, True],
        "user_eligible":            [True, True, True, False, True, True],
        "passes_age_gate":          [True, True, True, True, False, True],
        "delivery_strategy":        ["autobolus_on", "autobolus_on", "temp_basal_only", "autobolus_on",
                                     "temp_basal_only", None],
        "diagnosis_group":          ["type1"] * 6,
        "tir":                      ["80.0", "70.0", "60.0", "50.0", "40.0", "30.0"],
    })
    return pd.concat([df, nma_day_predicates(df)], axis=1)


def test_nma_day_predicates_from_the_criteria():
    df = _cohort_table()
    assert df["in_analysis_cohort"].tolist() == [True, False, False, False, False, True]
    assert df["in_strategy_contrast"].tolist() == [True, False, False, False, False, False], \
        "a neither day is in the cohort and in no strategy contrast"


def test_prepare_nma_day_level_keeps_the_cohort_and_coerces_numeric():
    out = prepare_nma_day_level(_cohort_table())
    assert out["_userId"].tolist() == ["a", "n"]
    assert out["tir"].dtype.kind == "f" and out["tir"].iloc[0] == 80.0


def test_prepare_nma_day_level_refuses_a_disagreeing_predicate():
    df = _cohort_table()
    df.loc[1, "in_analysis_cohort"] = True      # the staged predicate contradicts the version gate
    raised = False
    try:
        assert_nma_day_predicates(df)
    except AssertionError as error:
        raised = "in_analysis_cohort" in str(error)
    assert raised


def test_prepare_nma_day_level_refuses_a_pre_migration_snapshot():
    df = pd.DataFrame({"_userId": ["a"], "day_eligible": [True], "user_eligible": [True], "tir": [80.0]})
    raised = False
    try:
        prepare_nma_day_level(df)
    except AssertionError as error:
        raised = "predates" in str(error)
    assert raised


# ---------------------------------------------------------------------------
# windowed_matched_means — ±45-day per-NMA-day comparator match (§8.1 / §12.1)
# ---------------------------------------------------------------------------

def test_windowed_matched_means_uses_only_in_window_comparator_days():
    df = pd.DataFrame({
        "_userId":       ["u1", "u1", "u1"],
        "local_day":     ["2024-02-01", "2024-02-10", "2024-06-01"],
        "in_ce0_be_inf": [True, False, False],
        "in_ce_gt0":     [False, True, True],
        "tir":           [80.0, 60.0, 20.0],
    })
    per_user, cov = windowed_matched_means(df, "in_ce0_be_inf", "in_ce_gt0", ["tir"], half=45)
    assert len(per_user) == 1
    row = per_user.iloc[0]
    assert row["tir__nma"] == 80.0     # the NMA day's own value
    assert row["tir__cmp"] == 60.0     # only the 02-10 comparator (06-01 is >45 days away)
    assert cov["total_nma_days"] == 1
    assert cov["matched_nma_days"] == 1


def test_windowed_matched_means_empty_arm_keeps_columns():
    """The 2026-06-07 robustness guard: an arm with no qualifying days must still return a frame
    carrying {ep}__nma / {ep}__cmp columns (empty), not a column-less frame that KeyErrors."""
    df = pd.DataFrame({
        "_userId":          ["u1", "u1"],
        "local_day":        ["2024-02-01", "2024-02-10"],
        "in_ce_ge3_be_ge3": [False, False],   # no HMA days in this fixture
        "in_ce_gt0":        [False, True],
        "tir":              [80.0, 60.0],
    })
    per_user, cov = windowed_matched_means(df, "in_ce_ge3_be_ge3", "in_ce_gt0", ["tir"])
    assert per_user.empty
    assert "tir__nma" in per_user.columns
    assert "tir__cmp" in per_user.columns
    assert cov["n_users_matched"] == 0


# ---------------------------------------------------------------------------
# load_nma_day_level — one pull per table version per process
# ---------------------------------------------------------------------------

class _FakeSpark:
    """Counts the pulls of a table and reports a Delta version (None: no history to read)."""

    def __init__(self, frame, version):
        self._frame, self.version, self.pulls = frame, version, 0

    def table(self, name):
        spark = self

        class _Table:
            def toPandas(self):
                spark.pulls += 1
                return spark._frame.copy()
        return _Table()

    def sql(self, query):
        if self.version is None:
            raise RuntimeError("no history")
        version = self.version

        class _Result:
            def collect(self):
                return [{"version": version}]
        return _Result()


def test_load_nma_day_level_pulls_once_per_table_version():
    data_loading.forget_nma_day_level()
    spark = _FakeSpark(_cohort_table(), version=7)
    first = data_loading.load_nma_day_level(spark, "t")
    again = data_loading.load_nma_day_level(spark, "t")
    assert spark.pulls == 1 and again is first, "the same version is pulled once"
    assert first["_userId"].tolist() == ["a", "n"], "and it is the prepared cohort frame"
    spark.version = 8                                   # the table was restaged
    data_loading.load_nma_day_level(spark, "t")
    assert spark.pulls == 2, "a new version is pulled again"
    unversioned = _FakeSpark(_cohort_table(), version=None)
    data_loading.load_nma_day_level(unversioned, "t")
    data_loading.load_nma_day_level(unversioned, "t")
    assert unversioned.pulls == 2, "with no version to read, nothing is reused"
    data_loading.forget_nma_day_level()


if __name__ == "__main__":
    run_tests([
        test_load_nma_day_level_pulls_once_per_table_version,
        test_restrict_nma_comparator_zeros_non_ce0_users,
        test_restrict_nma_comparator_no_hma_column_is_ok,
        test_select_nma_cohort_adult_excludes_unknown_dob,
        test_select_nma_cohort_pediatric,
        test_select_nma_cohort_all_retains_unknown_dob,
        test_select_nma_cohort_primary_groups_by_default,
        test_select_nma_cohort_every_group_on_request,
        test_select_nma_cohort_refuses_an_unknown_group,
        test_nma_day_predicates_from_the_criteria,
        test_prepare_nma_day_level_keeps_the_cohort_and_coerces_numeric,
        test_prepare_nma_day_level_refuses_a_disagreeing_predicate,
        test_prepare_nma_day_level_refuses_a_pre_migration_snapshot,
        test_windowed_matched_means_uses_only_in_window_comparator_days,
        test_windowed_matched_means_empty_arm_keeps_columns,
    ], "test_data_loading_nma")

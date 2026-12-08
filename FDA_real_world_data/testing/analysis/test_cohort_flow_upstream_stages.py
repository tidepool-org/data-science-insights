"""Offline test of the upstream stages of Table 6.3a (no Spark).

analysis/analysis_6-3a_cohort_flow.py counts four stages above the window
search: three that every window build shares, and the day-coverage stage,
which depends on the days each period needs in the build. A stand-in for the
Spark session answers each count from the number of days the statement asks
for, so the test reads which statement each stage runs. The same stages are
then written as an analysis bundle file and read back for each build.

Run locally:
  python testing/analysis/test_cohort_flow_upstream_stages.py
"""

import importlib.util
import os
import re
import sys
import tempfile

import pandas as pd

_HERE = os.path.dirname(os.path.abspath(__file__))
_ANALYSIS = os.path.abspath(os.path.join(_HERE, "..", "..", "analysis"))
sys.path.insert(0, _ANALYSIS)

from utils.local_tables import LocalTables  # noqa: E402

_spec = importlib.util.spec_from_file_location(
    "cohort_flow_analysis_under_test", os.path.join(_ANALYSIS, "analysis_6-3a_cohort_flow.py"))
flow_analysis = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(flow_analysis)

# Invented type 1 users each statement returns: the two statements with no day
# rule, then the window statement by the days it asks of each period.
USERS_WITHOUT_A_DAY_RULE = {"bddp_sample_all_2": 50, "loop_recommendations": 40}
USERS_BY_DAYS_ASKED = {1: 30, 10: 24, 12: 20, 13: 15}


class _Answer:
    def __init__(self, n_users):
        self.n_users = n_users

    def toPandas(self):
        return pd.DataFrame({"diagnosis_group": ["type1"], "n_users": [self.n_users]})


class _SessionStandIn:
    """Answers a count statement and keeps the days each window statement asked for."""

    def __init__(self):
        self.days_asked = []

    def sql(self, statement):
        asked = re.search(r"total_days_seg1 >= (\d+) AND total_days_seg2 >= (\d+)", statement)
        if asked:
            assert asked.group(1) == asked.group(2), "both periods need the same number of days"
            self.days_asked.append(int(asked.group(1)))
            return _Answer(USERS_BY_DAYS_ASKED[int(asked.group(1))])
        for table, n_users in USERS_WITHOUT_A_DAY_RULE.items():
            if f"{table}) u" in statement.replace("\n", " "):
                return _Answer(n_users)
        raise AssertionError(f"unexpected statement: {statement[:200]}")


def _users_by_stage(stages):
    of_all = stages[stages["group"] == flow_analysis.ALL_GROUPS_LABEL]
    return dict(zip(of_all["stage"], of_all["n_users"]))


def test_each_build_counts_its_own_day_coverage_stage():
    for suffix, min_period_days in flow_analysis.MIN_PERIOD_DAYS_BY_SUFFIX.items():
        session = _SessionStandIn()
        stages = flow_analysis.upstream_flow(session, suffix)
        assert list(stages.columns) == ["stage", "description", "group", "n_users", "n_windows"]
        assert session.days_asked == [1, min_period_days], session.days_asked
        assert list(dict.fromkeys(stages["stage"])) == [
            "BDDP sample", "Loop automated dosing observed", "Candidate 28-day window", "Day-coverage gate"]
        assert _users_by_stage(stages) == {
            "BDDP sample": 50, "Loop automated dosing observed": 40, "Candidate 28-day window": 30,
            "Day-coverage gate": USERS_BY_DAYS_ASKED[min_period_days]}
        description = stages.loc[stages["stage"] == "Day-coverage gate", "description"].iloc[0]
        assert f"≥ {min_period_days} of the 14 days" in description, description
    print("PASS: each build counts the day-coverage stage at its own number of days")


def test_a_build_with_unknown_days_gets_the_shared_stages_only():
    session = _SessionStandIn()
    stages = flow_analysis.upstream_flow(session, "_an_exploratory_variant")
    assert session.days_asked == [1]
    assert "Day-coverage gate" not in set(stages["stage"])
    assert len(set(stages["stage"])) == 3
    print("PASS: a build with unknown days per period gets the three shared stages")


def test_the_bundle_file_serves_every_build():
    every_build = flow_analysis.upstream_flow_of_every_build(_SessionStandIn())
    assert sorted(every_build["min_period_days"].dropna().unique().tolist()) == [10, 12, 13]
    with tempfile.TemporaryDirectory() as folder:
        every_build[["stage", "description", "group", "n_users", "min_period_days"]].to_parquet(
            os.path.join(folder, f"{flow_analysis.UPSTREAM_STAGES_BUNDLE_TABLE}.parquet"), index=False)
        bundle = LocalTables(folder)
        for suffix, min_period_days in flow_analysis.MIN_PERIOD_DAYS_BY_SUFFIX.items():
            from_bundle = flow_analysis.upstream_flow(bundle, suffix)
            on_databricks = flow_analysis.upstream_flow(_SessionStandIn(), suffix)
            assert _users_by_stage(from_bundle) == _users_by_stage(on_databricks)
            assert from_bundle["stage"].tolist() == on_databricks["stage"].tolist()
    print("PASS: the bundle file gives each build the stages Databricks gives it")


if __name__ == "__main__":
    test_each_build_counts_its_own_day_coverage_stage()
    test_a_build_with_unknown_days_gets_the_shared_stages_only()
    test_the_bundle_file_serves_every_build()
    print("\nAll upstream stage tests passed.")

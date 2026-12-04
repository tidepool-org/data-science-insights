"""
Local test of the time zone sensitivity of analysis/analysis_ir-2_guardrail_group_outcomes.py
(NMA decision D50). Pure pandas, no Spark.

Checked on a small designed frame:
  - an activation counts as checked at an assumed time zone only when it qualifies and its
    is_tz_offset_known is FALSE (NULL means the check did not use the schedule)
  - the sensitivity keeps the users with no such activation, and a user with no activation at all
"""

import importlib.util
import os
import sys

import pandas as pd

_here = os.path.dirname(os.path.abspath(__file__))
_ANALYSIS = os.path.normpath(os.path.join(_here, "..", "..", "analysis"))
sys.path.insert(0, _ANALYSIS)
sys.path.insert(0, os.path.normpath(os.path.join(_here, "..")))
from offline_test_helpers import run_tests  # noqa: E402

_spec = importlib.util.spec_from_file_location(
    "guardrail_groups", os.path.join(_ANALYSIS, "analysis_ir-2_guardrail_group_outcomes.py"))
guardrail_groups = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(guardrail_groups)

USERS = pd.DataFrame({"_userId": ["known", "assumed", "not_qualifying", "no_schedule", "no_activation"]})
FLAGS = pd.DataFrame({
    "_userId":            ["known", "assumed", "assumed", "not_qualifying", "no_schedule"],
    "is_qualifying":      [True,    True,      True,      False,            True],
    "is_tz_offset_known": pd.array([True, False, None, False, None], dtype="boolean"),
})


def test_only_qualifying_activations_with_an_assumed_offset_are_counted():
    assumed = guardrail_groups.assumed_time_zone_activations(FLAGS)
    assert list(assumed["_userId"]) == ["assumed"], list(assumed["_userId"])


def test_the_sensitivity_keeps_the_users_with_no_assumed_offset():
    kept = guardrail_groups.users_with_known_time_zone(USERS, FLAGS)
    assert list(kept["_userId"]) == ["known", "not_qualifying", "no_schedule", "no_activation"], list(kept["_userId"])


if __name__ == "__main__":
    run_tests([
        test_only_qualifying_activations_with_an_assumed_offset_are_counted,
        test_the_sensitivity_keeps_the_users_with_no_assumed_offset,
    ], "test_analysis_ir_2_time_zone_sensitivity")

"""Offline check of the hand-off selection rule (no Spark): a user is selected
when the required criteria hold, and the others are reported (MC, 2026-12-15).

Run locally:
    /Users/mconn/miniconda3/envs/tidepool-data-science-simulator-dev/bin/python \
        loopeval_export/testing/test_select_clean_users.py
"""
import os
import sys

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.abspath(os.path.join(HERE, "..")))

import select_clean_users as sel  # noqa: E402

ALL_PASS = dict(core_tier=True, decision_coverage=True, cgm_ratio_in_band=True, inactive_rows_low=True,
                automatic_boluses_labelled=True, periods_as_classified=True, carbs_usable=True)


def test_required_criteria_select_and_the_rest_are_reported():
    assert sel.REQUIRED_CRITERIA == ("periods_as_classified", "carbs_usable")
    assert set(sel.REQUIRED_CRITERIA) <= set(ALL_PASS)
    assert sel.verdict(ALL_PASS) == (True, [], [])
    # A HealthKit-route user: no decisions, so not core and no decision coverage, still selected.
    checks = dict(ALL_PASS, core_tier=False, decision_coverage=False, cgm_ratio_in_band=False)
    assert sel.verdict(checks) == (True, [], ["core_tier", "decision_coverage", "cgm_ratio_in_band"])
    # A "transition" that was automated-bolus dosing throughout is not selected.
    checks = dict(ALL_PASS, periods_as_classified=False, inactive_rows_low=False)
    assert sel.verdict(checks) == (False, ["periods_as_classified"], ["inactive_rows_low"])
    assert sel.verdict(dict(ALL_PASS, carbs_usable=False))[0] is False


if __name__ == "__main__":
    test_required_criteria_select_and_the_rest_are_reported()
    print("test_select_clean_users: all checks passed")

"""Offline test of the loaders' predicate re-derivations (no Spark).

analysis/utils/data_loading.py re-derives each cohort table's predicate
columns from its criterion columns and refuses a table whose staged
predicates disagree (Gate C's loader half). Hand-built frames pin every
predicate, the best-window rule across a user's windows, and the refusal.

Run locally:
  python testing/analysis/test_data_loading_predicates.py
"""

import os
import sys

import pandas as pd

_HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.join(_HERE, "..", "..", "analysis"))

from utils import data_loading as dl  # noqa: E402


def _window(user, rank, start, **flags):
    row = {
        "_userId": user, "segment_rank": rank, "tb_to_ab_seg1_start": pd.Timestamp(start),
        "passes_loop_version_gate": True, "passes_age_gate": True,
        "has_endpoints_seg1": True, "has_endpoints_seg2": True,
        "passes_cgm_coverage_seg1": True, "passes_cgm_coverage_seg2": True,
        "passes_daily_cgm_coverage_seg1": True, "passes_daily_cgm_coverage_seg2": True,
        "no_guardrail_violation_in_effect": True, "has_settings_record_in_effect": True,
        "has_carb_data_seg1": True, "has_carb_data_seg2": True,
    }
    row.update(flags)
    return row


def test_daily_coverage_rule_reselects_the_best_window():
    """Under the per-day rule a user whose best window has a day short falls back to the next window
    that passes, and a user with no such window leaves; the period rule's predicates do not move."""
    frame = pd.DataFrame([
        _window("a", 1, "2024-01-01", passes_daily_cgm_coverage_seg2=False),  # best by period, a day short
        _window("a", 2, "2024-02-01"),                                        # the best under the per-day rule
        _window("b", 1, "2024-01-01", passes_daily_cgm_coverage_seg1=False),  # only window, a day short
        _window("c", 1, "2024-01-01", has_carb_data_seg1=False),              # every day covered, no carbs
        _window("d", 1, "2024-01-01", passes_cgm_coverage_seg1=False),        # fails the period rule itself
    ])
    got = dl.transition_predicates(frame)
    assert got["in_transition_cohort"].tolist() == [True, False, True, True, False]
    assert got["passes_window_criteria_daily"].tolist() == [False, True, False, True, False]
    assert got["is_best_window_daily"].tolist() == [False, True, False, True, False]
    assert got["in_transition_cohort_daily"].tolist() == [False, True, False, True, False]
    assert got["in_carb_cohort_daily"].tolist() == [False, True, False, False, False]
    staged = pd.concat([frame, got], axis=1)
    staged["diagnosis_group"] = "type1"
    period = dl.prepare_transition_cohort(staged)
    daily = dl.prepare_transition_cohort(staged, predicate="in_transition_cohort_daily")
    assert period["_userId"].tolist() == ["a", "b", "c"] and period["segment_rank"].tolist() == [1, 1, 1]
    assert daily["_userId"].tolist() == ["a", "c"] and daily["segment_rank"].tolist() == [2, 1]
    assert dl.COVERAGE_RULE_PREDICATE_SUFFIX == {dl.PERIOD_COVERAGE: "", dl.DAILY_COVERAGE: "_daily"}
    print("PASS: the per-day coverage rule re-selects the best window")


def test_settings_rules_bracket_the_cohort_and_reselect_the_best_window():
    """With the pump settings not read, a window with a guardrail violation is admitted and a user's
    best-ranked window is the window of the cohort; with a settings record required, a window with
    no record leaves and the user falls back to the next window that has one. The cohort of the
    criterion does not move."""
    violation = {"no_guardrail_violation_in_effect": False}
    no_record = {"has_settings_record_in_effect": False}
    frame = pd.DataFrame([
        _window("a", 1, "2024-01-01", **violation),             # best-ranked, a violation in effect
        _window("a", 2, "2024-02-01"),                          # the window of the criterion
        _window("b", 1, "2024-01-01", **violation),             # only window, a violation in effect
        _window("c", 1, "2024-01-01", **no_record),             # passes the criterion with no settings read
        _window("c", 2, "2024-02-01"),                          # the next window, with a record
        _window("d", 1, "2024-01-01", **no_record),             # only window, no settings read
        _window("e", 1, "2024-01-01", passes_age_gate=False),   # fails another criterion under every rule
    ])
    frame["settings_records_in_effect"] = [1, 1, 1, 0, 1, 0, 1]
    frame["guardrail_violations_in_effect"] = [2, 0, 1, 0, 0, 0, 0]
    got = dl.transition_predicates(frame)
    assert got["in_transition_cohort"].tolist() == [False, True, False, True, False, True, False]
    assert got["passes_window_criteria_no_settings_criterion"].tolist() == [True, True, True, True, True, True, False]
    assert got["in_transition_cohort_no_settings_criterion"].tolist() == [True, False, True, True, False, True, False]
    assert got["passes_window_criteria_settings_record_required"].tolist() == [False, True, False, False, True, False, False]
    assert got["in_transition_cohort_settings_record_required"].tolist() == [False, True, False, False, True, False, False]
    staged = pd.concat([frame, got], axis=1)
    staged["diagnosis_group"] = "type1"
    for rule, users, ranks in [
        (dl.SETTINGS_WITHIN_GUARDRAILS, ["a", "c", "d"], [2, 1, 1]),
        (dl.NO_SETTINGS_CRITERION, ["a", "b", "c", "d"], [1, 1, 1, 1]),
        (dl.SETTINGS_RECORD_REQUIRED, ["a", "c"], [2, 2]),
    ]:
        cohort = dl.prepare_transition_cohort(
            staged, predicate="in_transition_cohort" + dl.SETTINGS_RULE_PREDICATE_SUFFIX[rule])
        assert cohort["_userId"].tolist() == users and cohort["segment_rank"].tolist() == ranks, rule
    assert dl.settings_status(frame).tolist() == [
        dl.SETTINGS_STATUS_VIOLATION, dl.SETTINGS_STATUS_WITHIN_GUARDRAILS, dl.SETTINGS_STATUS_VIOLATION,
        dl.SETTINGS_STATUS_NO_RECORD, dl.SETTINGS_STATUS_WITHIN_GUARDRAILS, dl.SETTINGS_STATUS_NO_RECORD,
        dl.SETTINGS_STATUS_WITHIN_GUARDRAILS]
    # one rule is changed at a time: the loader refuses the per-day rule with a settings rule
    try:
        dl.load_transition_endpoints(None, coverage_rule=dl.DAILY_COVERAGE, settings_rule=dl.NO_SETTINGS_CRITERION)
    except AssertionError as error:
        assert "one changed rule at a time" in str(error)
    else:
        raise AssertionError("two changed rules were accepted")
    print("PASS: the pump-settings rules bracket the cohort and re-select the best window")


def test_transition_predicates_and_best_window():
    frame = pd.DataFrame([
        _window("a", 1, "2024-01-01", passes_cgm_coverage_seg2=False),   # rank 1 fails
        _window("a", 2, "2024-02-01"),                                    # rank 2 is the best
        _window("a", 3, "2024-03-01"),                                    # passes but ranks lower
        _window("b", 1, "2024-01-01", has_carb_data_seg2=False),          # in the cohort, no carbs
        _window("c", 1, "2024-01-01", passes_loop_version_gate=False),    # out: version
        _window("d", 1, "2024-01-01", no_guardrail_violation_in_effect=False),  # out: settings in effect
        _window("e", 2, "2024-01-01"),                                    # passes, but rank 2 only
    ])
    got = dl.transition_predicates(frame)
    assert got["passes_window_criteria"].tolist() == [False, True, True, True, False, False, True]
    assert got["is_best_window"].tolist() == [False, True, False, True, False, False, True]
    assert got["in_transition_cohort"].tolist() == [False, True, False, True, False, False, True]
    assert got["in_carb_cohort"].tolist() == [False, True, False, False, False, False, True]
    staged = pd.concat([frame, got], axis=1)
    dl.assert_transition_predicates(staged)
    broken = staged.copy()
    broken.loc[0, "in_transition_cohort"] = True
    try:
        dl.assert_transition_predicates(broken)
    except AssertionError as error:
        assert "in_transition_cohort" in str(error)
        print("PASS: transition predicates, best window, and the refusal")
    else:
        raise AssertionError("a wrong staged predicate was accepted")


def test_outcome_window_coverage_is_a_criterion_of_the_paired_outcomes():
    """An activation whose outcome window is not covered stays in the activation and duration cohorts
    and leaves the paired-outcome cohorts and the activations analysis 8-2 reads (2026-12-03)."""
    base = {"window_in_transition_cohort": True, "is_in_period_seg1": True, "is_in_period_seg2": False,
            "is_in_period_seg3": False, "is_starting_glucose_in_range": True, "is_valid_name_only_seg2": True,
            "is_valid_name_only_seg3": True, "diagnosis_group": "type1"}
    frame = pd.DataFrame([
        dict(base, _userId="a", passes_outcome_window_coverage=True),
        dict(base, _userId="b", passes_outcome_window_coverage=False),
    ])
    got = dl.activation_predicates(frame)
    assert got["in_activation_cohort"].tolist() == [True, True]
    assert got["in_duration_cohort"].tolist() == [True, True]
    assert got["in_paired_outcome_cohort_seg2"].tolist() == [True, False]
    assert got["in_paired_outcome_cohort_seg3"].tolist() == [True, False]
    staged = pd.concat([frame, got], axis=1)
    assert dl.prepare_override_activations(staged)["_userId"].tolist() == ["a"]
    print("PASS: outcome window coverage is a criterion of the paired outcomes")


def test_activation_predicates():
    frame = pd.DataFrame([
        {"_userId": "a", "window_in_transition_cohort": True, "is_in_period_seg1": True, "is_in_period_seg2": False,
         "is_in_period_seg3": False, "is_starting_glucose_in_range": True, "passes_outcome_window_coverage": True, "is_valid_name_only_seg2": True,
         "is_valid_name_only_seg3": False},
        {"_userId": "a", "window_in_transition_cohort": True, "is_in_period_seg1": False, "is_in_period_seg2": False,
         "is_in_period_seg3": True, "is_starting_glucose_in_range": False, "passes_outcome_window_coverage": True, "is_valid_name_only_seg2": True,
         "is_valid_name_only_seg3": True},
        {"_userId": "b", "window_in_transition_cohort": False, "is_in_period_seg1": True, "is_in_period_seg2": False,
         "is_in_period_seg3": False, "is_starting_glucose_in_range": True, "passes_outcome_window_coverage": True, "is_valid_name_only_seg2": True,
         "is_valid_name_only_seg3": True},
    ])
    got = dl.activation_predicates(frame)
    assert got["in_activation_cohort"].tolist() == [True, True, False]
    assert got["in_duration_cohort"].tolist() == [True, False, False]
    assert got["in_paired_outcome_cohort_seg2"].tolist() == [True, False, False]
    assert got["in_paired_outcome_cohort_seg3"].tolist() == [False, False, False]
    dl.assert_activation_predicates(pd.concat([frame, got], axis=1))
    print("PASS: activation predicates")


def test_stable_and_durability_predicates():
    stable = pd.DataFrame([
        {"_userId": "a", "passes_loop_version_gate": True, "has_endpoints": True, "passes_cgm_coverage": True,
         "passes_age_gate": True, "no_guardrail_violation_in_effect": True, "is_jaeb_linked": True},
        {"_userId": "b", "passes_loop_version_gate": True, "has_endpoints": True, "passes_cgm_coverage": True,
         "passes_age_gate": False, "no_guardrail_violation_in_effect": True, "is_jaeb_linked": True},
        {"_userId": "c", "passes_loop_version_gate": True, "has_endpoints": False, "passes_cgm_coverage": False,
         "passes_age_gate": True, "no_guardrail_violation_in_effect": True, "is_jaeb_linked": False},
        {"_userId": "d", "passes_loop_version_gate": False, "has_endpoints": True, "passes_cgm_coverage": True,
         "passes_age_gate": True, "no_guardrail_violation_in_effect": True, "is_jaeb_linked": True},
    ])
    got = dl.stable_predicates(stable)
    assert got["in_stable_cohort"].tolist() == [True, False, False, False], "the Loop version gate is one of the criteria"
    assert got["in_jaeb_cohort"].tolist() == [True, False, False, False]
    violating = stable.assign(no_guardrail_violation_in_effect=[False, True, True, True])
    assert dl.stable_predicates(violating)["in_stable_cohort"].tolist() == [False, False, False, False], \
        "a period with a guardrail violation in the settings in effect is out (2026-12-03)"
    dl.assert_stable_predicates(pd.concat([stable, got], axis=1))

    durability = pd.DataFrame([
        {"_userId": "a", "is_adopted": True, "has_min_followup": True, "has_final_coverage": True,
         "is_age_eligible": True, "is_jaeb_linked": False},
        {"_userId": "b", "is_adopted": True, "has_min_followup": True, "has_final_coverage": None,
         "is_age_eligible": True, "is_jaeb_linked": True},
    ])
    got = dl.durability_predicates(durability)
    assert got["in_durability_cohort"].tolist() == [True, False], "a missing flag reads as False"
    assert got["in_jaeb_cohort"].tolist() == [False, False]
    dl.assert_durability_predicates(pd.concat([durability, got], axis=1))
    print("PASS: stable and durability predicates")


def test_interactive_review_predicates():
    days = pd.DataFrame([
        {"_userId": "a", "is_ab_day": True, "is_version_eligible": True, "is_age_eligible": True, "is_settings_within_guardrails": True, "is_coverage_ok": True},
        {"_userId": "a", "is_ab_day": True, "is_version_eligible": True, "is_age_eligible": True, "is_settings_within_guardrails": True, "is_coverage_ok": False},
        {"_userId": "b", "is_ab_day": False, "is_version_eligible": True, "is_age_eligible": True, "is_settings_within_guardrails": True, "is_coverage_ok": True},
        {"_userId": "c", "is_ab_day": True, "is_version_eligible": False, "is_age_eligible": None, "is_settings_within_guardrails": True, "is_coverage_ok": True},
    ])
    got = dl.ab_day_predicates(days)
    assert got["is_eligible_ab_day"].tolist() == [True, True, False, False]
    assert got["is_outcome_day"].tolist() == [True, False, False, False]
    violating = days.assign(is_settings_within_guardrails=[False, True, True, True])
    assert dl.ab_day_predicates(violating)["is_eligible_ab_day"].tolist() == [False, True, False, False], \
        "a day with a guardrail violation in the settings in effect is not an eligible autobolus day (2026-12-03)"
    dl.assert_ab_day_predicates(pd.concat([days, got], axis=1))

    groups = pd.DataFrame([
        {"_userId": "a", "n_qualifying_activations": 0, "ever_p": False, "ever_m": False},
        {"_userId": "b", "n_qualifying_activations": 2, "ever_p": False, "ever_m": False},
        {"_userId": "c", "n_qualifying_activations": 1, "ever_p": True, "ever_m": False},
        {"_userId": "d", "n_qualifying_activations": 1, "ever_p": False, "ever_m": True},
        {"_userId": "e", "n_qualifying_activations": 3, "ever_p": True, "ever_m": True},
    ])
    got = dl.guardrail_group_predicates(groups)
    assert got["guardrail_group"].tolist() == ["never_preset", "compliant", "p_only", "m_only", "both"]
    dl.assert_guardrail_group_predicates(pd.concat([groups, got], axis=1))
    wrong = pd.concat([groups, got], axis=1)
    wrong.loc[1, "guardrail_group"] = "p_only"
    try:
        dl.assert_guardrail_group_predicates(wrong)
    except AssertionError:
        pass
    else:
        raise AssertionError("a wrong guardrail group was accepted")

    flags = pd.DataFrame([
        {"_userId": "a", "is_version_eligible": True, "is_after_first_ab": True, "is_all_days_ab": True},
        {"_userId": "a", "is_version_eligible": True, "is_after_first_ab": True, "is_all_days_ab": False},
        {"_userId": "a", "is_version_eligible": False, "is_after_first_ab": True, "is_all_days_ab": True},
        {"_userId": "a", "is_version_eligible": True, "is_after_first_ab": None, "is_all_days_ab": True},
    ])
    got = dl.guardrail_flag_predicates(flags)
    assert got["is_qualifying"].tolist() == [True, True, False, False]
    assert got["in_characterization_cohort"].tolist() == [True, False, False, False]
    dl.assert_guardrail_flag_predicates(pd.concat([flags, got], axis=1))

    extreme = pd.DataFrame([
        {"_userId": "a", "any_extreme": True, "has_cgm": True, "passes_cgm_coverage": True},
        {"_userId": "a", "any_extreme": True, "has_cgm": True, "passes_cgm_coverage": False},
        {"_userId": "a", "any_extreme": True, "has_cgm": False, "passes_cgm_coverage": False},
    ])
    got = dl.extreme_preset_predicates(extreme)
    assert got["in_extreme_cohort"].tolist() == [True, False, False]
    dl.assert_extreme_preset_predicates(pd.concat([extreme, got], axis=1))

    candidates = pd.DataFrame([
        {"_userId": "a", "in_c1": True, "in_c2": True, "is_phase_tb": True, "is_phase_ab": False, "is_within_guardrails": True},
        {"_userId": "a", "in_c1": True, "in_c2": False, "is_phase_tb": False, "is_phase_ab": True, "is_within_guardrails": True},
        {"_userId": "a", "in_c1": False, "in_c2": False, "is_phase_tb": None, "is_phase_ab": None, "is_within_guardrails": True},
        # in a window and outside the guardrails: in no series (NMA decision D53)
        {"_userId": "a", "in_c1": True, "in_c2": False, "is_phase_tb": True, "is_phase_ab": False, "is_within_guardrails": False},
    ])
    got = dl.dose_response_candidate_predicates(candidates)
    assert got["in_candidate_pool"].tolist() == [True, True, False, False]
    assert got["in_series_C1a"].tolist() == [True, False, False, False]
    assert got["in_series_C1b"].tolist() == [False, True, False, False]
    assert got["in_series_C2"].tolist() == [True, False, False, False]
    dl.assert_dose_response_candidate_predicates(pd.concat([candidates, got], axis=1))

    episodes = pd.DataFrame([
        {"_userId": "a", "pass_single_day": True, "pass_isolation": True, "pass_duration": True,
         "pass_start_bg": True, "pass_coverage": True},
        {"_userId": "a", "pass_single_day": True, "pass_isolation": True, "pass_duration": True,
         "pass_start_bg": False, "pass_coverage": True},
        {"_userId": "a", "pass_single_day": False, "pass_isolation": True, "pass_duration": True,
         "pass_start_bg": True, "pass_coverage": True},
    ])
    got = dl.dose_response_episode_predicates(episodes)
    assert got["is_survivor"].tolist() == [True, True, False]
    assert got["is_retained"].tolist() == [True, False, False]
    dl.assert_dose_response_episode_predicates(pd.concat([episodes, got], axis=1))
    print("PASS: the interactive-review predicates")


def test_numeric_coercion_keeps_dates_labels_and_timestamps():
    """The Databricks suite of 2026-11-06: Spark dates, timestamps cast to
    strings, and labels reach pandas as object columns and must keep their
    values; only columns that are numbers throughout are converted."""
    import datetime
    from decimal import Decimal
    frame = pd.DataFrame({
        "tb_to_ab_seg1_start": [datetime.date(2024, 1, 1), datetime.date(2024, 2, 1)],
        "t0": ["2024-01-03 10:00:00", "2024-01-20 10:00:00"],
        "guardrail_group": ["compliant", "never_preset"],
        "cbg_count": [Decimal("2822"), None],
        "violation_count": ["2", "0"],
        "needs_fraction": [0.7, None],
    }).astype(object)
    out = dl._coerce_numeric(frame.copy())
    assert out["tb_to_ab_seg1_start"].tolist() == frame["tb_to_ab_seg1_start"].tolist(), "dates kept"
    assert out["t0"].tolist() == frame["t0"].tolist(), "timestamp strings kept"
    assert out["guardrail_group"].tolist() == frame["guardrail_group"].tolist(), "labels kept"
    assert out["cbg_count"].tolist()[0] == 2822 and pd.isna(out["cbg_count"].tolist()[1]), "decimals converted, a null stays null"
    assert out["violation_count"].tolist() == [2, 0], "numeric strings converted"
    assert out["needs_fraction"].dtype.kind == "f"
    print("PASS: numeric coercion keeps dates, timestamps, and labels")


def test_constants_are_the_staging_constants():
    sys.path.insert(0, os.path.join(_HERE, "..", "..", "data_staging"))
    import cohort_constants as c
    assert dl.MIN_CBG_COUNT is c.MIN_CBG_COUNT or dl.MIN_CBG_COUNT == c.MIN_CBG_COUNT
    assert dl.DIAGNOSIS_GROUPS == c.DIAGNOSIS_GROUPS
    assert dl.PRIMARY_DIAGNOSIS_GROUPS == c.PRIMARY_DIAGNOSIS_GROUPS
    assert dl.diagnosis_group is c.diagnosis_group
    assert not hasattr(dl, "COHORT_WHERE") and not hasattr(dl, "load_type1_user_ids"), (
        "the loader applies no gate of its own since 2026-11-05"
    )
    print("PASS: the loader re-exports the staging constants")


def test_prepare_transition_cohort_selects_rows_and_groups():
    """The pure half of a loader on a hand-built table: coerce, assert, keep the
    predicate's rows, select the diagnosis groups (the FDA-wide split, 2026-11-16)."""
    frame = pd.DataFrame([
        _window("a", 1, "2024-01-01"),                                    # in, type 1
        _window("b", 1, "2024-01-01"),                                    # in, LADA-labelled JAEB member
        _window("c", 1, "2024-01-01"),                                    # in the table, type 2
        _window("d", 1, "2024-01-01", passes_loop_version_gate=False),    # out: version
    ])
    frame["diagnosis_group"] = ["type1", "type1 with LADA label", "type2", "type1"]
    frame["tb_to_ab_age_years"] = ["40", "51", "33", "27"]               # numeric strings, as Spark decimals arrive
    staged = pd.concat([frame, dl.transition_predicates(frame)], axis=1)
    primary = dl.prepare_transition_cohort(staged)
    assert primary["_userId"].tolist() == ["a", "b"], "the primary groups of the admitted windows"
    assert primary["tb_to_ab_age_years"].dtype.kind in "if", "numeric strings coerced"
    assert primary["tb_to_ab_seg1_start"].iloc[0] == pd.Timestamp("2024-01-01"), "dates kept"
    every = dl.prepare_transition_cohort(staged, diagnosis_groups=None)
    assert every["_userId"].tolist() == ["a", "b", "c"], "None keeps every group"
    all_rows = dl.prepare_transition_cohort(staged, predicate=None, diagnosis_groups=None)
    assert len(all_rows) == 4, "predicate None keeps every row"
    broken = staged.copy(); broken.loc[3, "in_transition_cohort"] = True
    try:
        dl.prepare_transition_cohort(broken)
    except AssertionError as error:
        assert "in_transition_cohort" in str(error)
        print("PASS: prepare_transition_cohort selects rows and groups and refuses a disagreeing table")
    else:
        raise AssertionError("a wrong staged predicate was accepted")


if __name__ == "__main__":
    test_transition_predicates_and_best_window()
    test_daily_coverage_rule_reselects_the_best_window()
    test_settings_rules_bracket_the_cohort_and_reselect_the_best_window()
    test_prepare_transition_cohort_selects_rows_and_groups()
    test_activation_predicates()
    test_outcome_window_coverage_is_a_criterion_of_the_paired_outcomes()
    test_stable_and_durability_predicates()
    test_interactive_review_predicates()
    test_numeric_coercion_keeps_dates_labels_and_timestamps()
    test_constants_are_the_staging_constants()
    print("\nAll loader predicate tests passed.")

"""
Unit test for production_runs/run_production_staging.py (no Spark).

Replaces every staging run() the driver calls with a recorder and checks that
the driver runs the steps in dependency order, that --steps selects a subset,
that the window and coverage builds are passed through with the analyses off,
that an unknown step is refused, that the first step builds the copy of the
Loop users' records and the link table (and only the link table with the
switch off), and that a run records the device-data source it read and closes
with the comparison against the raw-source builds.
"""

import contextlib
import io
import os
import tempfile
import sys
import time

try:
    _here = os.path.dirname(os.path.abspath(__file__))
except NameError:
    _here = ("/Workspace/Users/mark.connolly@tidepool.org/data-science-insights/"
             "FDA_real_world_data/testing/production_runs")
sys.path.insert(0, os.path.join(_here, "..", "..", "production_runs"))

import run_production_staging as driver  # noqa: E402
import run_reuse  # noqa: E402

# The driver is run here with stand-in steps and no Spark. The record of earlier builds is
# tested in test_run_reuse.py and is off in this file.
run_reuse.REUSE_UNCHANGED = False

# The stub runs take no time; send their durations to a throwaway file, away from the record of
# real runs (outputs/run_times/run_times.csv) that the estimates and the summary read.
driver.run_progress.HISTORY_PATH = os.path.join(tempfile.mkdtemp(), "run_times.csv")

# (module attribute on the driver, the run() argument that names what is built)
STAGING_RUNS = [
    "export_loop_dose_classification", "export_loop_recommendations", "export_cbg_from_loop",
    "export_user_diagnosis_type", "export_pump_settings_in_effect", "export_stable_autobolus_segments", "export_cbg_from_stable",
    "compute_glycemic_endpoints", "export_segments_within_guardrails", "export_overrides_all",
    "export_correction_range_history", "export_ab_day_cohort", "export_override_guardrail_flags",
    "export_cbg_from_ab_days",
    "compute_nma_user_day_glycemic_endpoints",
    "export_nma_user_day_bolus_classification", "export_nma_user_day_bolus_counts",
    "export_nma_user_day_carbs", "export_nma_user_day_tdd", "export_nma_user_day_age",
    "export_nma_user_day_classification", "export_nma_user_day_analysis_ready",
    "export_stable_cohort", "export_transition_cohort", "export_transition_activation_cohort",
    "export_extreme_preset_cohort", "export_dose_response_episodes",
    "export_insulin_type_by_day", "export_dosing_day_insulin_cohort", "export_cbg_from_dosing_days",
    "export_transition_insulin_cohort",
    "export_exercise_overrides", "export_exercise_sessions", "export_exercise_endpoints",
]
# The PLN-1008 chain, in the job file's Phase 6 order.
NMA_CHAIN = [
    "compute_nma_user_day_glycemic_endpoints",
    "export_nma_user_day_bolus_classification", "export_nma_user_day_bolus_counts",
    "export_nma_user_day_carbs", "export_nma_user_day_tdd", "export_nma_user_day_age",
    "export_nma_user_day_classification", "export_nma_user_day_analysis_ready",
]
# The scripts of a day-shifted build that assign a record to a day; the others only join on the day.
TAKES_THE_DAY_SHIFT = {"export_loop_recommendations", "export_pump_settings_in_effect", "export_ab_day_cohort",
                       "compute_nma_user_day_glycemic_endpoints", "export_nma_user_day_bolus_classification",
                       "export_nma_user_day_carbs", "export_nma_user_day_tdd"}
# The two tables of the first step (export_loop_user_records.py), each built by its own function.
EXTRACT_BUILDS = ["build_loop_user_records", "build_jaeb_user_link"]
# The staging runs whose kwargs are not the production defaults.
PARAMETERISED_RUNS = ("run_all_boxes", "run_all_coverages", "compute_glycemic_endpoints",
                      "export_segments_within_guardrails", "export_transition_cohort",
                      "export_transition_activation_cohort", *EXTRACT_BUILDS)


def _with_recorders(fn):
    calls = []
    originals = {}

    def recorder(name):
        def fake_run(spark, **kwargs):
            calls.append((name, kwargs))
        return fake_run

    def extract_recorder(name):
        def fake_build(spark, **kwargs):
            calls.append((name, kwargs))
            return {"built": True, "source_version": 1, "reason": "a stub"}
        return fake_build

    # The replacing is inside the try, and only what was replaced is put back: a
    # driver without one of the scripts (a kernel that loaded the driver before a
    # sync, 2026-12-05) stopped the replacing halfway and left the scripts already
    # replaced as recorders for every later test of the run.
    try:
        for name in STAGING_RUNS:
            module = getattr(driver, name)
            originals[name] = module.run
            module.run = recorder(name)
        for name in EXTRACT_BUILDS:
            originals[name] = getattr(driver.export_loop_user_records, name)
            setattr(driver.export_loop_user_records, name, extract_recorder(name))
        originals["boxes"] = driver.run_all_boxes.run
        driver.run_all_boxes.run = lambda spark, run_analysis, only: calls.append(("run_all_boxes", {"run_analysis": run_analysis, "only": only}))
        originals["coverages"] = driver.run_all_coverages.run
        driver.run_all_coverages.run = lambda spark, run_analysis, only: calls.append(("run_all_coverages", {"run_analysis": run_analysis, "only": only}))
        fn(calls)
    finally:
        for name in STAGING_RUNS:
            if name in originals:
                getattr(driver, name).run = originals[name]
        for name in EXTRACT_BUILDS:
            if name in originals:
                setattr(driver.export_loop_user_records, name, originals[name])
        if "boxes" in originals:
            driver.run_all_boxes.run = originals["boxes"]
        if "coverages" in originals:
            driver.run_all_coverages.run = originals["coverages"]


def test_every_step_in_dependency_order():
    def check(calls):
        driver.run(spark=object(), steps=[name for name, _ in driver.STEPS])
        names = [name for name, _ in calls]
        assert names == [
            # the copy of the Loop users' records and the link table, before anything reads them
            "build_loop_user_records", "build_jaeb_user_link",
            "export_loop_dose_classification", "export_loop_recommendations", "export_cbg_from_loop",
            "export_user_diagnosis_type", "export_pump_settings_in_effect",
            "run_all_boxes",
            "export_stable_autobolus_segments", "export_cbg_from_stable", "compute_glycemic_endpoints",
            "export_segments_within_guardrails",
            "run_all_coverages",
            "export_overrides_all", "export_correction_range_history", "export_ab_day_cohort",
            "export_override_guardrail_flags", "export_cbg_from_ab_days", "compute_glycemic_endpoints",
            # the NMA chain (2026-11-06), in the job file's Phase 6 order
            "compute_nma_user_day_glycemic_endpoints",
            "export_nma_user_day_bolus_classification", "export_nma_user_day_bolus_counts",
            "export_nma_user_day_carbs", "export_nma_user_day_tdd", "export_nma_user_day_age",
            "export_nma_user_day_classification", "export_nma_user_day_analysis_ready",
            # the day boundary sensitivity (NMA decision D45): for each shift, the day table, the
            # settings in effect, the day cohort table, then the NMA chain on them
            *(["export_loop_recommendations", "export_pump_settings_in_effect", "export_ab_day_cohort"] + NMA_CHAIN) * 2,
            # the cohort tables (Step 3): the stable cohort, then the primary build's pair,
            # then the interactive-review populations
            "export_stable_cohort", "export_transition_cohort", "export_transition_activation_cohort",
            "export_extreme_preset_cohort", "export_dose_response_episodes",
            # the issued vintage's cohort table beside the primary build's
            "export_transition_cohort",
            # the insulin class analysis, last: the insulin type of each day, the dosing days by insulin
            # type with their readings and endpoints, then the transition windows by insulin type
            "export_insulin_type_by_day", "export_dosing_day_insulin_cohort", "export_cbg_from_dosing_days",
            "compute_glycemic_endpoints", "export_transition_insulin_cohort",
            # the exercise presets analysis, after the insulin step whose day table its sessions read:
            # the overrides with their effective ends, the sessions, then their endpoints and trace
            "export_exercise_overrides", "export_exercise_sessions", "export_exercise_endpoints",
        ], names
        by_name = {}
        for name, kwargs in calls:
            by_name.setdefault(name, []).append(kwargs)
        # the first step passes the script's own force switch, which is off
        assert by_name["build_loop_user_records"] == [{"force": False}] == by_name["build_jaeb_user_link"]
        assert [name for name, _ in driver.STEPS][:2] == ["loop_user_records", "base"]
        # the default window build is the primary only (MC, 2026-11-05); the coverage builds stay all three
        assert by_name["run_all_boxes"] == [{"run_analysis": False, "only": [""]}]
        assert by_name["run_all_coverages"] == [{"run_analysis": False, "only": None}]
        assert [k["mode"] for k in by_name["compute_glycemic_endpoints"]] == ["stable", "ab_days", "dosing_days_insulin"]
        assert by_name["export_segments_within_guardrails"] == [{"mode": "stable"}]
        # the cohort pair of the primary build, then the issued build from the
        # _box080 vintage copies under the issued vintage's version gate
        current, issued = by_name["export_transition_cohort"]
        assert current == {"suffix": ""}, current
        assert by_name["export_transition_activation_cohort"] == [{"suffix": ""}]
        assert issued["zero_version_is_missing"] is False, issued
        assert issued["output_table"] == "dev.fda_510k_rwd.transition_cohort_issued"
        assert issued["segments_table"] == "dev.fda_510k_rwd.valid_transition_segments_box080_vintage_2026_10_29"
        assert issued["carbs_table"] == "dev.fda_510k_rwd.valid_transition_carbs_box080_vintage_2026_10_29"
        assert issued["diagnosis_table"] == "dev.fda_510k_rwd.user_diagnosis_type_vintage_2026_10_29"
        # the two day-shifted builds: every table carries the shift's suffix, every script that
        # assigns a record to a day takes the shift, and no production table is written
        assert driver.DAY_BOUNDARY_SHIFT_HOURS == (3, 6)
        for position, hours in enumerate(driver.DAY_BOUNDARY_SHIFT_HOURS, 1):
            suffix = f"_dayshift{hours}h"
            day_table = by_name["export_loop_recommendations"][position]
            assert day_table == {"output_table": f"dev.fda_510k_rwd.loop_recommendations{suffix}", "day_shift_hours": hours}, day_table
            for name in ["export_pump_settings_in_effect", "export_ab_day_cohort"] + NMA_CHAIN:
                shifted = by_name[name][position]
                assert shifted["output_table"].endswith(suffix), (name, shifted)
                assert all(value.endswith(suffix) for key, value in shifted.items() if key.endswith("_table")), (name, shifted)
                assert ("day_shift_hours" in shifted) == (name in TAKES_THE_DAY_SHIFT), (name, shifted)
                assert shifted.get("day_shift_hours", hours) == hours, (name, shifted)
        # every other staging run() takes its production defaults
        for name, kwargs in calls:
            if name not in PARAMETERISED_RUNS and not any(str(value).endswith(("_dayshift3h", "_dayshift6h")) for value in kwargs.values()):
                assert kwargs == {}, (name, kwargs)
    _with_recorders(check)
    print("PASS: test_every_step_in_dependency_order")


def test_a_held_back_step_runs_only_when_named():
    """With no steps named, a step in HELD_BACK_STEPS is left out; naming it runs it alone."""
    held = driver.HELD_BACK_STEPS
    every_step = [name for name, _ in driver.STEPS]
    last = every_step[-1]

    def check(calls):
        driver.run(spark=object(), steps=every_step)
        everything = list(calls)
        del calls[:]
        driver.run(spark=object(), steps=[last])
        last_alone = list(calls)
        del calls[:]
        driver.HELD_BACK_STEPS = [last]
        driver.run(spark=object())
        assert last_alone and calls + last_alone == everything, (len(calls), len(last_alone), len(everything))
    try:
        _with_recorders(check)
    finally:
        driver.HELD_BACK_STEPS = held
    print("PASS: test_a_held_back_step_runs_only_when_named")


def test_steps_subset_and_build_selection():
    def check(calls):
        driver.run(spark=object(), steps=["transition", "base"], boxes=[""], coverages=["_cov070"])
        names = [name for name, _ in calls]
        assert names == ["export_loop_dose_classification", "export_loop_recommendations", "export_cbg_from_loop",
                         "export_user_diagnosis_type", "export_pump_settings_in_effect", "run_all_boxes"], names
        assert calls[-1][1] == {"run_analysis": False, "only": [""]}, calls[-1]
        # 'all' hands every build to the family driver (None = all of them)
        calls.clear()
        driver.run(spark=object(), steps=["transition", "durability"], boxes=driver.ALL_TOKEN, coverages=driver.ALL_TOKEN)
        assert [c for c in calls if c[0] == "run_all_boxes"][0][1] == {"run_analysis": False, "only": None}
        assert [c for c in calls if c[0] == "run_all_coverages"][0][1] == {"run_analysis": False, "only": None}
        # the cohort and issued steps follow the window builds asked for
        calls.clear()
        driver.run(spark=object(), steps=["cohorts", "issued"], boxes=["", "_box090"])
        names = [name for name, _ in calls]
        assert names == ["export_stable_cohort",
                         "export_transition_cohort", "export_transition_activation_cohort",
                         "export_transition_cohort", "export_transition_activation_cohort",
                         "export_extreme_preset_cohort", "export_dose_response_episodes",
                         "export_transition_cohort", "export_transition_cohort"], names
        suffixes = [k["suffix"] for n, k in calls if n == "export_transition_activation_cohort"]
        assert suffixes == ["", "_box090"], suffixes
        issued = [k for n, k in calls if n == "export_transition_cohort" and "output_table" in k]
        assert [k["output_table"] for k in issued] == ["dev.fda_510k_rwd.transition_cohort_issued",
                                                        "dev.fda_510k_rwd.transition_cohort_issued_box090"]
        assert issued[1]["segments_table"] == "dev.fda_510k_rwd.valid_transition_segments_box090_vintage_2026_10_29"
    _with_recorders(check)
    print("PASS: test_steps_subset_and_build_selection")


def test_unknown_step_raises():
    def check(calls):
        try:
            driver.run(spark=object(), steps=["base", "analyses"])
        except ValueError as exc:
            assert "analyses" in str(exc), exc
        else:
            raise AssertionError("an unknown step must raise")
        assert calls == [], "nothing may run before the step list is checked"
    _with_recorders(check)
    print("PASS: test_unknown_step_raises")


def test_cli_suffix_spelling():
    assert driver._suffixes(None) is None
    assert driver._suffixes("prod,_box070") == ["", "_box070"]
    assert driver._suffixes("_cov090") == ["_cov090"]
    assert driver._suffixes("all") == driver.ALL_TOKEN
    assert driver.DEFAULT_BOXES == [""], "the default window build is the primary only"
    print("PASS: test_cli_suffix_spelling")


def _run_and_capture(**arguments):
    printed = io.StringIO()
    with contextlib.redirect_stdout(printed):
        driver.run(spark=object(), **arguments)
    return printed.getvalue()


def test_the_first_step_follows_the_switch_and_the_force_constant():
    def check(calls):
        switch = driver.cohort_constants.READ_LOOP_USER_RECORDS
        force = driver.export_loop_user_records.FORCE_EXTRACT
        try:
            driver.cohort_constants.READ_LOOP_USER_RECORDS = True
            driver.export_loop_user_records.FORCE_EXTRACT = True
            printed = _run_and_capture(steps=["loop_user_records"])
            assert calls == [("build_loop_user_records", {"force": True}), ("build_jaeb_user_link", {"force": True})], calls
            assert "is skipped" not in printed, printed
            assert driver.device_data_source() == driver.run_progress.SOURCE_LOOP_USER_RECORDS

            # the switch off: the copy is skipped and said to be, the link table is still built
            calls.clear()
            driver.cohort_constants.READ_LOOP_USER_RECORDS = False
            driver.export_loop_user_records.FORCE_EXTRACT = False
            printed = _run_and_capture(steps=["loop_user_records"])
            assert calls == [("build_jaeb_user_link", {"force": False})], calls
            assert "loop_user_records is skipped" in printed and "READ_LOOP_USER_RECORDS is False" in printed, printed
            assert driver.device_data_source() == driver.run_progress.SOURCE_RAW
        finally:
            driver.cohort_constants.READ_LOOP_USER_RECORDS = switch
            driver.export_loop_user_records.FORCE_EXTRACT = force
    _with_recorders(check)
    print("PASS: test_the_first_step_follows_the_switch_and_the_force_constant")


def test_a_run_records_its_source_and_closes_with_the_comparison():
    def check(calls):
        switch = driver.cohort_constants.READ_LOOP_USER_RECORDS
        history = driver.run_progress.HISTORY_PATH
        driver.run_progress.HISTORY_PATH = os.path.join(tempfile.mkdtemp(), "run_times.csv")
        try:
            # an earlier run with the switch off: its rows carry the raw-source marker
            driver.cohort_constants.READ_LOOP_USER_RECORDS = False
            printed = _run_and_capture(steps=["base"])
            assert "which read the raw device-data table" in printed and "no earlier build recorded" in printed, printed
            rows = driver.run_progress.read_history()
            assert rows and {row["device_data_source"] for row in rows} == {driver.run_progress.SOURCE_RAW}, rows

            # then a later run (a run's start is recorded to the second) with the switch on: its rows
            # carry the copy's marker, and every base table
            # is set beside its raw-source build; the copy's step has its own line
            time.sleep(1.1)
            driver.cohort_constants.READ_LOOP_USER_RECORDS = True
            printed = _run_and_capture(steps=["loop_user_records", "base"])
            assert "which read the copy of the Loop users' records" in printed, printed
            assert "the loop_user_records step, outside the totals" in printed and "built in this run" in printed, printed
            closing = printed[printed.index("build times of this run"):]
            base_lines = [line for line in closing.splitlines() if line.strip().startswith("base | ")]
            assert len(base_lines) == 5 and all("(built " in line for line in base_lines), base_lines
            assert not any(line.strip().startswith("loop_user_records | ") for line in closing.splitlines()), closing
            sources = {row["run_label"]: row["device_data_source"] for row in driver.run_progress.read_history()}
            assert sources == {"production_staging:base": driver.run_progress.SOURCE_RAW,
                               "production_staging:loop_user_records,base": driver.run_progress.SOURCE_LOOP_USER_RECORDS}, sources
        finally:
            driver.cohort_constants.READ_LOOP_USER_RECORDS = switch
            driver.run_progress.HISTORY_PATH = history
    _with_recorders(check)
    print("PASS: test_a_run_records_its_source_and_closes_with_the_comparison")


if __name__ == "__main__":
    test_every_step_in_dependency_order()
    test_a_held_back_step_runs_only_when_named()
    test_steps_subset_and_build_selection()
    test_unknown_step_raises()
    test_cli_suffix_spelling()
    test_the_first_step_follows_the_switch_and_the_force_constant()
    test_a_run_records_its_source_and_closes_with_the_comparison()
    print("test_run_production_staging: all checks passed")

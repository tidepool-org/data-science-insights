"""Unit test for production_runs/run_production_analyses.py (no Spark).

A stub loader records which analysis file is loaded and how it is called;
the test checks the run order, the build suffixes handed to each analysis,
the subset and build selection, the refusal of an unknown name, the analyses
left out while their tables are not staged (the comparison across the window
builds among them), and the manifest written with the code tree's hash.
"""

import json
import os
import sys
import tempfile

try:
    _here = os.path.dirname(os.path.abspath(__file__))
except NameError:
    _here = ("/Workspace/Users/mark.connolly@tidepool.org/data-science-insights/"
             "FDA_real_world_data/testing/production_runs")
sys.path.insert(0, os.path.join(_here, "..", "..", "production_runs"))

import run_production_analyses as driver  # noqa: E402
import run_reuse  # noqa: E402

# The driver is run here with stand-in steps and no Spark. The record of earlier builds is
# tested in test_run_reuse.py and is off in this file.
run_reuse.REUSE_UNCHANGED = False

# The stub runs take no time; send their durations to a throwaway file, away from the record of
# real runs (outputs/run_times/run_times.csv) that the estimates and the summary read.
driver.run_progress.HISTORY_PATH = os.path.join(tempfile.mkdtemp(), "run_times.csv")


class _EveryTable:
    def tableExists(self, name):  # noqa: N802  (the Spark name the driver calls)
        return True


class StubSpark:
    version = "stub"
    catalog = _EveryTable()


def make_loader(calls):
    class Module:
        def __init__(self, filename):
            self.filename = filename

        def run_in_databricks(self, spark, **kwargs):
            calls.append((self.filename, kwargs))

        def main(self, spark, **kwargs):  # the PLN-1008 analyses' entry point
            calls.append((self.filename, {"entry": "main", **kwargs}))

    def load(filename):
        return Module(filename)
    return load


def test_a_durability_build_that_is_not_staged_is_left_out_and_recorded():
    calls = []
    with tempfile.TemporaryDirectory() as scratch:
        manifest = driver.run(StubSpark(), load=make_loader(calls), manifest_path=os.path.join(scratch, "outputs", "m.json"),
                              analyses=[driver.DURABILITY_ANALYSIS[0], driver.STABLE_ANALYSIS[0]],
                              is_staged=lambda spark, suffix: suffix != "_allversions")
    durability = [k["suffix"] for f, k in calls if f == driver.DURABILITY_ANALYSIS[1]]
    assert durability == ["", "_cov070", "_cov090"], durability
    assert calls[-1][0] == driver.STABLE_ANALYSIS[1], "the analyses after the durability builds still run"
    assert manifest["durability_builds_not_staged"] == ["_allversions"], manifest["durability_builds_not_staged"]
    print("PASS: test_a_durability_build_that_is_not_staged_is_left_out_and_recorded")


def test_the_insulin_analysis_is_left_out_and_recorded_until_its_tables_are_staged():
    asked = []

    def staged(spark):
        asked.append(True)
        return False

    calls = []
    with tempfile.TemporaryDirectory() as scratch:
        manifest = driver.run(StubSpark(), load=make_loader(calls), manifest_path=os.path.join(scratch, "outputs", "m.json"),
                              analyses=["ir-2", "rfai-insulin"], insulin_is_staged=staged)
        # a run that does not select it never asks
        driver.run(StubSpark(), load=make_loader([]), manifest_path=os.path.join(scratch, "outputs", "n.json"),
                   analyses=["ir-2"], insulin_is_staged=staged)
    assert [f[:13] for f, _ in calls] == ["analysis_ir-2"], "the analyses before it still run"
    assert manifest["analyses_not_staged"] == ["rfai-insulin"], manifest["analyses_not_staged"]
    assert len(asked) == 1, "the tables are looked up only when the analysis is selected"
    missing_one = type("Catalog", (), {"tableExists": lambda self, name: not name.endswith("transition_insulin_cohort")})()
    assert not driver.insulin_tables_are_staged(type("Spark", (), {"catalog": missing_one})())
    assert driver.insulin_tables_are_staged(StubSpark())
    print("PASS: the insulin analysis is left out and recorded until its tables are staged")


def test_the_exercise_analyses_are_left_out_and_recorded_until_their_tables_are_staged():
    asked = []

    def staged(spark):
        asked.append(True)
        return False

    calls = []
    with tempfile.TemporaryDirectory() as scratch:
        manifest = driver.run(StubSpark(), load=make_loader(calls), manifest_path=os.path.join(scratch, "outputs", "m.json"),
                              analyses=["ir-2", "rfai-insulin", "exercise-8-1", "exercise-8-3"], exercise_is_staged=staged)
        # a run that does not select them never asks
        driver.run(StubSpark(), load=make_loader([]), manifest_path=os.path.join(scratch, "outputs", "n.json"),
                   analyses=["rfai-insulin"], exercise_is_staged=staged)
    assert [f[:16] for f, _ in calls] == ["analysis_ir-2_gu", "analysis_rfai_in"], "the analyses before them still run"
    assert manifest["analyses_not_staged"] == ["exercise-8-1", "exercise-8-3"], manifest["analyses_not_staged"]
    assert len(asked) == 1, "the tables are looked up only when an exercise analysis is selected"
    for table in driver.EXERCISE_STAGED_TABLES:
        missing_one = type("Catalog", (), {"tableExists": lambda self, name, table=table: name != table})()
        assert not driver.exercise_tables_are_staged(type("Spark", (), {"catalog": missing_one})()), table
    assert driver.exercise_tables_are_staged(StubSpark())
    # the insulin and exercise analyses left out together are both recorded
    with tempfile.TemporaryDirectory() as scratch:
        both = driver.run(StubSpark(), load=make_loader([]), manifest_path=os.path.join(scratch, "b.json"),
                          analyses=["rfai-insulin", "exercise-8-2"], insulin_is_staged=lambda spark: False,
                          exercise_is_staged=lambda spark: False)
    assert both["analyses_not_staged"] == ["rfai-insulin", "exercise-8-2"], both["analyses_not_staged"]
    print("PASS: the exercise analyses are left out and recorded until their tables are staged")


def test_the_comparison_across_window_builds_is_left_out_and_recorded_until_every_build_is_staged():
    name = "8-1-segment-quality-filter-comparison"
    file, argument = next((f, a) for n, f, a in driver.TRANSITION_SENSITIVITY_ANALYSES if n == name)
    assert argument == {"comparison": "segment_quality_filter"}, argument
    assert driver.SENSITIVITY_ANALYSES_ACROSS_WINDOW_BUILDS == {name: ["", "_box070", "_box090"]}
    asked = []

    def only_the_primary_is_staged(spark, suffix):
        asked.append(suffix)
        return suffix == ""

    calls = []
    with tempfile.TemporaryDirectory() as scratch:
        # the Run button's window builds, the variants not staged: the comparison is left out, the others run
        manifest = driver.run(StubSpark(), load=make_loader(calls), manifest_path=os.path.join(scratch, "outputs", "m.json"),
                              boxes=[""], analyses=["11-7", "8-1-daily-glucose-coverage-comparison", name, "ir-2"],
                              window_is_staged=only_the_primary_is_staged)
        # a run that does not select it never asks
        driver.run(StubSpark(), load=make_loader([]), manifest_path=os.path.join(scratch, "outputs", "n.json"),
                   analyses=["11-7"], window_is_staged=only_the_primary_is_staged)
        # staged, it runs once whatever the window builds selected, with no build of its own
        staged_calls = []
        staged = driver.run(StubSpark(), load=make_loader(staged_calls), manifest_path=os.path.join(scratch, "outputs", "s.json"),
                            boxes=[""], analyses=[name])
    assert manifest["analyses_not_staged"] == [name], manifest["analyses_not_staged"]
    assert asked == ["", "_box070", "_box090"], "each build it reads is looked up once, and only when it is selected"
    assert [(f, k) for f, k in calls[:2]] == [
        (driver.TRANSITION_ANALYSES[1][1], {"suffix": "", "coverage_rule": "daily"}),
        (file, {"suffix": "", "comparison": "daily_glucose_coverage"})], calls
    assert calls[2][0].startswith("analysis_ir-2") and len(calls) == 3, "the analyses around it still run"
    assert [line["analysis"] for line in manifest["runs"]] == ["11-7", "8-1-daily-glucose-coverage-comparison", "ir-2"]
    assert staged_calls == [(file, {"suffix": "", "comparison": "segment_quality_filter"})], staged_calls
    assert staged["analyses_not_staged"] == [] and [line["build"] for line in staged["runs"]] == [""]
    # a build is staged when both tables the transition loader reads exist
    for table in driver.WINDOW_BUILD_TABLES:
        missing_one = type("Catalog", (), {"tableExists": lambda self, found, table=table: found != table.format(suffix="_box090")})()
        spark = type("Spark", (), {"catalog": missing_one})()
        assert not driver.window_build_is_staged(spark, "_box090") and driver.window_build_is_staged(spark, ""), table
    assert driver.window_build_is_staged(StubSpark(), "_box070")
    # the builds the driver looks up are the builds the comparison's analyses name
    module = driver.load_analysis(file)
    named = module.builds_named(module.COMPARISONS[argument["comparison"]]["analyses"])
    assert sorted(named) == sorted(driver.SENSITIVITY_ANALYSES_ACROSS_WINDOW_BUILDS[name]), named
    for other, other_file, other_argument in driver.TRANSITION_SENSITIVITY_ANALYSES:
        if other_file == file and other != name:
            assert module.builds_named(module.COMPARISONS[other_argument["comparison"]]["analyses"]) == [], other
    print("PASS: the comparison across the window builds is left out and recorded until every build is staged")


def test_default_run_order_and_manifest():
    calls = []
    with tempfile.TemporaryDirectory() as scratch:
        manifest_path = os.path.join(scratch, "outputs", "run_manifest.json")
        manifest = driver.run(StubSpark(), is_staged=lambda spark, suffix: True, load=make_loader(calls), manifest_path=manifest_path)
        files = [f for f, _ in calls]
        transition = [f for _, f in driver.TRANSITION_ANALYSES]
        interactive = [f for _, f in driver.INTERACTIVE_REVIEW_ANALYSES]
        nma = [f for _, f in driver.NMA_ANALYSES]
        rfai = [f for _, f in driver.RFAI_ANALYSES]
        exercise = [f for _, f in driver.EXERCISE_ANALYSES]
        sensitivity = [f for _, f, _ in driver.TRANSITION_SENSITIVITY_ANALYSES]
        assert files == (transition + sensitivity + [driver.DURABILITY_ANALYSIS[1]] * 4 + [driver.STABLE_ANALYSIS[1]]
                         + interactive + nma + rfai + exercise), files
        # the comparison of the dosing strategies a second time, with every day of the window at the day floor
        assert calls[len(transition)] == (transition[1], {"suffix": "", "coverage_rule": "daily"}), calls[len(transition)]
        assert manifest["runs"][len(transition)]["analysis"] == "11-7" and manifest["runs"][len(transition)]["build"] == ""
        # the comparisons in figures come after the repetitions they draw, each once with the primary build's suffix
        comparisons = [(f, k) for f, k in calls if f == "analysis_8-1_sensitivity_comparison.py"]
        assert comparisons == [("analysis_8-1_sensitivity_comparison.py", {"suffix": "", "comparison": name})
                               for name in ("pump_settings", "daily_glucose_coverage", "segment_quality_filter")], comparisons
        assert [n for n, _, _ in driver.TRANSITION_SENSITIVITY_ANALYSES] == [
            "11-7", "8-1-no-settings-criterion", "8-1-settings-record-required", "8-1-pump-settings-comparison",
            "8-1-daily-glucose-coverage-comparison", "8-1-segment-quality-filter-comparison"]
        assert files[0].startswith("analysis_6-3a"), "the flow tables come first"
        assert all(k == {"suffix": ""} for f, k in calls[:len(transition)]), "the primary build only by default"
        durability = [k for f, k in calls if f == driver.DURABILITY_ANALYSIS[1]]
        assert durability == [{"suffix": s, "table_suffix": s} for s in ("", "_cov070", "_cov090", "_allversions")], durability
        before_stable = len(transition) + len(sensitivity) + 4
        assert calls[before_stable] == (driver.STABLE_ANALYSIS[1], {}), "8-6 takes no build"
        interactive_calls = calls[before_stable + 1:before_stable + 1 + len(interactive)]
        assert all(k == {} for f, k in interactive_calls), "the interactive-review analyses take no build"
        assert [f[:15] for f in interactive] == ["analysis_ir-2_g", "analysis_ir-3_p", "analysis_ir-6_e", "analysis_ir-6b_"]
        after_nma = len(rfai) + len(exercise)
        nma_calls = calls[-len(nma) - after_nma:-after_nma]
        assert all(f.startswith("analysis_nma_") and k == {"entry": "main"} for f, k in nma_calls), (
            "the PLN-1008 analyses run after the interactive-review ones, each through main(spark)")
        assert calls[-after_nma:-len(exercise)] == [(f, {}) for f in rfai], (
            "the insulin class analysis runs after the PLN-1008 ones and takes no build")
        assert calls[-len(exercise):] == [(f, {}) for f in exercise], "the exercise analyses run last and take no build"
        assert [n for n, _ in driver.EXERCISE_ANALYSES] == ["exercise-8-1", "exercise-8-2", "exercise-8-3"]
        assert manifest["analyses_not_staged"] == []
        assert [n for n, _ in driver.NMA_ANALYSES][0] == "nma-7-1", "the PLN-1008 flow comes first in its group"
        with open(manifest_path) as handle:
            on_disk = json.load(handle)
        assert on_disk["tree_sha256"] == manifest["tree_sha256"] and len(on_disk["tree_sha256"]) == 64
        assert on_disk["code_files"] > 0 and on_disk["spark_version"] == "stub"
        assert len(on_disk["runs"]) == len(calls)
    print("PASS: default run order and manifest")


def test_a_held_back_analysis_runs_last_when_named():
    assert driver.HELD_BACK_ANALYSES == [], driver.HELD_BACK_ANALYSES
    assert "rfai-insulin" in driver.RUN_BUTTON_ANALYSES, "the Run button runs the insulin class analysis"
    held = driver.HELD_BACK_ANALYSES
    calls, named = [], []
    try:
        driver.HELD_BACK_ANALYSES = ["rfai-insulin"]
        with tempfile.TemporaryDirectory() as scratch:
            driver.run(StubSpark(), is_staged=lambda spark, suffix: True, load=make_loader(calls),
                       manifest_path=os.path.join(scratch, "d.json"))
            manifest = driver.run(StubSpark(), load=make_loader(named), manifest_path=os.path.join(scratch, "m.json"),
                                  analyses=["rfai-insulin", "ir-2"])
    finally:
        driver.HELD_BACK_ANALYSES = held
    rfai = [f for _, f in driver.RFAI_ANALYSES]
    assert calls and not any(f in rfai for f, _ in calls), "a held-back analysis is left out of the default run"
    assert [f[:13] for f, _ in named[:-1]] == ["analysis_ir-2"], named
    assert named[-1:] == [(f, {}) for f in rfai], "named, the insulin class analysis runs last and takes no build"
    assert manifest["analyses_not_staged"] == []
    print("PASS: a held-back analysis runs last when named")


def test_build_and_analysis_selection():
    calls = []
    with tempfile.TemporaryDirectory() as scratch:
        driver.run(StubSpark(), is_staged=lambda spark, suffix: True, boxes=["", "_box070"], coverages=[""], analyses=["6-3a", "8-1", "8-7"],
                   load=make_loader(calls), manifest_path=os.path.join(scratch, "m.json"))
        # the sensitivity run is chosen by its own name and runs once, whatever the window builds chosen
        sensitivity_calls = []
        driver.run(StubSpark(), is_staged=lambda spark, suffix: True, boxes=["", "_box070"], analyses=["11-7"],
                   load=make_loader(sensitivity_calls), manifest_path=os.path.join(scratch, "s.json"))
    assert [(f[:13], k) for f, k in sensitivity_calls] == [("analysis_8-1_", {"suffix": "", "coverage_rule": "daily"})], sensitivity_calls
    assert [(f[:13], k) for f, k in calls] == [
        ("analysis_6-3a", {"suffix": ""}), ("analysis_8-1_", {"suffix": ""}),
        ("analysis_6-3a", {"suffix": "_box070"}), ("analysis_8-1_", {"suffix": "_box070"}),
        ("analysis_8-7_", {"suffix": "", "table_suffix": ""}),
    ], calls
    for bad in ({"boxes": ["_box075"]}, {"coverages": ["_cov050"]}, {"analyses": ["8-9"]}):
        try:
            driver.run(StubSpark(), is_staged=lambda spark, suffix: True, load=make_loader([]), **bad)
        except ValueError as error:
            assert "unknown" in str(error), error
        else:
            raise AssertionError(f"{bad} must be refused")
    print("PASS: build and analysis selection, unknown names refused")


def test_cli_spelling():
    assert driver._suffixes(None, driver.BOX_SUFFIXES) is None
    assert driver._suffixes("all", driver.BOX_SUFFIXES) == ["", "_box070", "_box090"]
    assert driver._suffixes("prod,_cov090", driver.COVERAGE_SUFFIXES) == ["", "_cov090"]
    assert driver.DEFAULT_BOXES == [""]
    print("PASS: CLI spelling")


if __name__ == "__main__":
    test_default_run_order_and_manifest()
    test_a_durability_build_that_is_not_staged_is_left_out_and_recorded()
    test_the_insulin_analysis_is_left_out_and_recorded_until_its_tables_are_staged()
    test_the_exercise_analyses_are_left_out_and_recorded_until_their_tables_are_staged()
    test_the_comparison_across_window_builds_is_left_out_and_recorded_until_every_build_is_staged()
    test_a_held_back_analysis_runs_last_when_named()
    test_build_and_analysis_selection()
    test_cli_spelling()
    print("test_run_production_analyses: all checks passed")

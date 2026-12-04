"""Unit test for production_runs/run_production_analyses.py (no Spark).

A stub loader records which analysis file is loaded and how it is called;
the test checks the run order, the build suffixes handed to each analysis,
the subset and build selection, the refusal of an unknown name, and the
manifest written with the code tree's hash.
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

# The stub runs take no time; send their durations to a throwaway file, away from the record of
# real runs (outputs/run_times/run_times.csv) that the estimates and the summary read.
driver.run_progress.HISTORY_PATH = os.path.join(tempfile.mkdtemp(), "run_times.csv")


class StubSpark:
    version = "stub"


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


def test_default_run_order_and_manifest():
    calls = []
    with tempfile.TemporaryDirectory() as scratch:
        manifest_path = os.path.join(scratch, "outputs", "run_manifest.json")
        manifest = driver.run(StubSpark(), is_staged=lambda spark, suffix: True, load=make_loader(calls), manifest_path=manifest_path)
        files = [f for f, _ in calls]
        transition = [f for _, f in driver.TRANSITION_ANALYSES]
        interactive = [f for _, f in driver.INTERACTIVE_REVIEW_ANALYSES]
        nma = [f for _, f in driver.NMA_ANALYSES]
        sensitivity = [f for _, f, _ in driver.TRANSITION_SENSITIVITY_ANALYSES]
        assert files == (transition + sensitivity + [driver.DURABILITY_ANALYSIS[1]] * 4 + [driver.STABLE_ANALYSIS[1]]
                         + interactive + nma), files
        # the comparison of the dosing strategies a second time, with every day of the window at the day floor
        assert calls[len(transition)] == (transition[1], {"suffix": "", "coverage_rule": "daily"}), calls[len(transition)]
        assert manifest["runs"][len(transition)]["analysis"] == "11-7" and manifest["runs"][len(transition)]["build"] == ""
        assert files[0].startswith("analysis_6-3a"), "the flow tables come first"
        assert all(k == {"suffix": ""} for f, k in calls[:len(transition)]), "the primary build only by default"
        durability = [k for f, k in calls if f == driver.DURABILITY_ANALYSIS[1]]
        assert durability == [{"suffix": s, "table_suffix": s} for s in ("", "_cov070", "_cov090", "_allversions")], durability
        before_stable = len(transition) + len(sensitivity) + 4
        assert calls[before_stable] == (driver.STABLE_ANALYSIS[1], {}), "8-6 takes no build"
        interactive_calls = calls[before_stable + 1:before_stable + 1 + len(interactive)]
        assert all(k == {} for f, k in interactive_calls), "the interactive-review analyses take no build"
        assert [f[:15] for f in interactive] == ["analysis_ir-2_g", "analysis_ir-3_p", "analysis_ir-6_e", "analysis_ir-6b_"]
        assert all(f.startswith("analysis_nma_") and k == {"entry": "main"} for f, k in calls[-len(nma):]), (
            "the PLN-1008 analyses run last, each through main(spark)")
        assert [n for n, _ in driver.NMA_ANALYSES][0] == "nma-7-1", "the PLN-1008 flow comes first in its group"
        with open(manifest_path) as handle:
            on_disk = json.load(handle)
        assert on_disk["tree_sha256"] == manifest["tree_sha256"] and len(on_disk["tree_sha256"]) == 64
        assert on_disk["code_files"] > 0 and on_disk["spark_version"] == "stub"
        assert len(on_disk["runs"]) == len(calls)
    print("PASS: default run order and manifest")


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
    test_build_and_analysis_selection()
    test_cli_spelling()
    print("test_run_production_analyses: all checks passed")

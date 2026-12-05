"""
Local test of production_runs/run_everything.py. Stub steps, no Spark.

Checked:
  - the five steps run in their order whatever order they are named in
  - a failing test stops the run before the production steps and the output checks, which are recorded as not run
  - a failing output check is recorded and stops nothing; the tests step leaves the output checks out
  - with the stop turned off the production steps run and the failure stays in the record
  - an unknown step is refused
  - the first estimates come from the longest recorded run of each step, and a step with no record has none
  - a run records its steps, and the next run of the same steps is estimated from it

The run times go to a file in a temp folder (run_progress.HISTORY_PATH), never to outputs/.
"""

import os
import sys
import tempfile
import time

_here = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.normpath(os.path.join(_here, "..", "..", "production_runs")))
sys.path.insert(0, os.path.normpath(os.path.join(_here, "..")))
from offline_test_helpers import run_tests  # noqa: E402
import run_everything  # noqa: E402
import run_progress  # noqa: E402

run_progress.HISTORY_PATH = os.path.join(tempfile.mkdtemp(), "run_times.csv")


def stub_runners(calls, tests_pass=True, checks_pass=True):
    def runner(name):
        def step(spark):
            calls.append(name)
            if name == run_everything.OUTPUT_CHECKS_STEP:
                return checks_pass
            return tests_pass if name == run_everything.TESTS_STEP else True
        return step
    return {name: runner(name) for name in run_everything.STEP_NAMES}


def test_the_steps_run_in_their_order():
    calls = []
    records = run_everything.run(None, steps=["output_checks", "production_analyses", "test_catalog", "tests",
                                              "production_staging"], runners=stub_runners(calls))
    assert calls == ["test_catalog", "tests", "production_staging", "production_analyses", "output_checks"], calls
    assert [record["passed"] for record in records] == [True] * 5, records


def test_a_failing_test_stops_the_run_before_the_production_steps():
    calls = []
    records = run_everything.run(None, runners=stub_runners(calls, tests_pass=False))
    assert calls == ["test_catalog", "tests"], calls
    assert [record["passed"] for record in records] == [True, False, None, None, None, None], records


def test_a_failing_output_check_is_recorded_and_stops_nothing():
    calls = []
    records = run_everything.run(None, runners=stub_runners(calls, checks_pass=False))
    assert calls == run_everything.STEP_NAMES, calls
    assert [record["passed"] for record in records] == [True, True, True, True, False, True], records


def test_the_tests_step_leaves_out_what_the_output_checks_run():
    seen = []
    original = run_everything.run_test_suite
    run_everything.run_test_suite = lambda only=(), exclude=(): seen.append((list(only), list(exclude))) or True
    try:
        run_everything.run_tests(None)
        run_everything.run_output_checks(None)
    finally:
        run_everything.run_test_suite = original
    folders = run_everything.OUTPUT_CHECK_FOLDERS
    assert seen == [([], folders), (folders, [])], seen
    for folder in folders:
        assert os.path.isdir(os.path.join(run_everything._FDA_ROOT, "testing", folder)), folder


def test_the_stop_can_be_turned_off():
    calls = []
    records = run_everything.run(None, stop_when_tests_fail=False, runners=stub_runners(calls, tests_pass=False))
    assert calls == run_everything.STEP_NAMES, calls
    assert [record["passed"] for record in records] == [True, False, True, True, True, True], records


def test_an_unknown_step_is_refused():
    try:
        run_everything.run(None, steps=["staging"], runners=stub_runners([]))
    except ValueError as error:
        assert "unknown" in str(error), error
    else:
        raise AssertionError("an unknown step must be refused")


def test_every_step_has_its_file_and_its_runner():
    for name, relative_path in run_everything.STEP_FILES:
        assert os.path.exists(os.path.join(run_everything._FDA_ROOT, relative_path)), relative_path
        assert name in run_everything.STEP_RUNNERS, name


def test_first_estimates_take_the_longest_recorded_run_of_each_step():
    def row(started, label, step, seconds):
        return {"run_started_utc": started, "run_label": label, "step": step, "seconds": seconds, "passed": True}
    rows = [
        row("2026-01-01T00:00:00+00:00", "integration_harness", "a", 60.0),
        row("2026-01-01T00:00:00+00:00", "integration_harness", "b", 30.0),
        row("2026-01-02T00:00:00+00:00", "production_staging:primary,nma", "primary", 500.0),
        row("2026-01-03T00:00:00+00:00", "production_staging:nma", "nma", 40.0),
        row("2026-01-04T00:00:00+00:00", "test_suite:integration", "t", 999.0),
    ]
    estimates = run_everything.first_estimates(run_everything.STEP_NAMES, rows)
    assert estimates == {"test_catalog": 90.0, "production_staging": 500.0}, estimates


def test_a_run_is_recorded_and_estimates_the_next():
    run_progress.HISTORY_PATH = os.path.join(tempfile.mkdtemp(), "run_times.csv")
    run_everything.run(None, runners=stub_runners([]))
    runs = run_progress.runs_by_label(run_progress.read_history())
    label = "run_everything:" + ",".join(run_everything.STEP_NAMES)
    assert list(runs) == [label], list(runs)
    assert list(runs[label][0]["steps"]) == run_everything.STEP_NAMES, runs[label][0]["steps"]
    time.sleep(1.1)  # a run is keyed by its start time to the second
    run_everything.run(None, runners=stub_runners([], tests_pass=False))
    runs = run_progress.runs_by_label(run_progress.read_history())[label]
    assert len(runs) == 2 and list(runs[1]["steps"]) == ["test_catalog", "tests"], runs
    assert runs[1]["passed"] is False, runs[1]


def test_forgetting_the_project_modules_keeps_the_file_being_run():
    """runpy removes `__main__` itself after a test file; with the entry already gone it fails."""
    import types
    held = sys.modules.get("__main__")
    under_the_project = types.ModuleType("__main__")
    under_the_project.__file__ = os.path.join(run_everything._FDA_ROOT, "testing", "invented_test.py")
    other = types.ModuleType("invented_project_module")
    other.__file__ = os.path.join(run_everything._FDA_ROOT, "data_staging", "invented_project_module.py")
    sys.modules["__main__"], sys.modules["invented_project_module"] = under_the_project, other
    try:
        run_everything.forget_project_modules()
        assert sys.modules.get("__main__") is under_the_project
        assert "invented_project_module" not in sys.modules
    finally:
        sys.modules.pop("invented_project_module", None)
        if held is not None:
            sys.modules["__main__"] = held


if __name__ == "__main__":
    run_tests([
        test_forgetting_the_project_modules_keeps_the_file_being_run,
        test_a_failing_output_check_is_recorded_and_stops_nothing,
        test_the_tests_step_leaves_out_what_the_output_checks_run,
        test_first_estimates_take_the_longest_recorded_run_of_each_step,
        test_a_run_is_recorded_and_estimates_the_next,
        test_the_steps_run_in_their_order,
        test_a_failing_test_stops_the_run_before_the_production_steps,
        test_the_stop_can_be_turned_off,
        test_an_unknown_step_is_refused,
        test_every_step_has_its_file_and_its_runner,
    ], "test_run_everything")

"""
Local test of production_runs/run_everything.py. Stub steps, no Spark.

Checked:
  - the four steps run in their order whatever order they are named in
  - a failing test stops the run before the production steps, which are recorded as not run
  - with the stop turned off the production steps run and the failure stays in the record
  - an unknown step is refused
"""

import os
import sys

_here = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.normpath(os.path.join(_here, "..", "..", "production_runs")))
sys.path.insert(0, os.path.normpath(os.path.join(_here, "..")))
from offline_test_helpers import run_tests  # noqa: E402
import run_everything  # noqa: E402


def stub_runners(calls, tests_pass=True):
    def runner(name):
        def step(spark):
            calls.append(name)
            return tests_pass if name == run_everything.TESTS_STEP else True
        return step
    return {name: runner(name) for name in run_everything.STEP_NAMES}


def test_the_steps_run_in_their_order():
    calls = []
    records = run_everything.run(None, steps=["production_analyses", "test_catalog", "tests", "production_staging"],
                                 runners=stub_runners(calls))
    assert calls == ["test_catalog", "tests", "production_staging", "production_analyses"], calls
    assert [record["passed"] for record in records] == [True] * 4, records


def test_a_failing_test_stops_the_run_before_the_production_steps():
    calls = []
    records = run_everything.run(None, runners=stub_runners(calls, tests_pass=False))
    assert calls == ["test_catalog", "tests"], calls
    assert [record["passed"] for record in records] == [True, False, None, None], records


def test_the_stop_can_be_turned_off():
    calls = []
    records = run_everything.run(None, stop_when_tests_fail=False, runners=stub_runners(calls, tests_pass=False))
    assert calls == run_everything.STEP_NAMES, calls
    assert [record["passed"] for record in records] == [True, False, True, True], records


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


if __name__ == "__main__":
    run_tests([
        test_the_steps_run_in_their_order,
        test_a_failing_test_stops_the_run_before_the_production_steps,
        test_the_stop_can_be_turned_off,
        test_an_unknown_step_is_refused,
        test_every_step_has_its_file_and_its_runner,
    ], "test_run_everything")

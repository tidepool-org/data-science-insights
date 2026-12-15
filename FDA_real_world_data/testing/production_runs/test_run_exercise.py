"""
Local test of production_runs/run_exercise.py. Stub steps, no Spark.

Checked:
  - the five steps run in their order whatever order they are named in
  - a failing test stops the run before the production steps, which are recorded as not run
  - an unknown step is refused, and every step has its file and its runner
  - the tests step selects the exercise tests and the tests of the files the pipeline goes
    through, and each selection names at least one test file
  - the staging step runs the exercise step only, and the analyses step the three exercise
    analyses with their own manifest
  - the package takes the exercise result folders from where they changed last, leaves out a
    CSV with an identifier column and names it, holds the run records, and wipes its folder

The run times go to a file in a temp folder (run_progress.HISTORY_PATH), never to outputs/.
"""

import os
import sys
import tempfile
import time
import zipfile

_here = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.normpath(os.path.join(_here, "..", "..", "production_runs")))
sys.path.insert(0, os.path.normpath(os.path.join(_here, "..")))
from offline_test_helpers import raises, run_tests  # noqa: E402
import run_everything  # noqa: E402
import run_exercise  # noqa: E402
import run_progress  # noqa: E402

run_progress.HISTORY_PATH = os.path.join(tempfile.mkdtemp(), "run_times.csv")


def stub_runners(calls, tests_pass=True):
    def runner(name):
        def step(spark):
            calls.append(name)
            return tests_pass if name == run_exercise.TESTS_STEP else True
        return step
    return {name: runner(name) for name in run_exercise.STEP_NAMES}


def test_the_steps_run_in_their_order():
    calls = []
    records = run_exercise.run(None, steps=["package", "analyses", "test_catalog", "tests", "staging"],
                               runners=stub_runners(calls))
    assert calls == ["test_catalog", "tests", "staging", "analyses", "package"], calls
    assert [record["passed"] for record in records] == [True] * 5, records


def test_a_failing_test_stops_the_run_before_the_production_steps():
    calls = []
    records = run_exercise.run(None, runners=stub_runners(calls, tests_pass=False))
    assert calls == ["test_catalog", "tests"], calls
    assert [record["passed"] for record in records] == [True, False, None, None, None], records


def test_an_unknown_step_is_refused():
    raises(ValueError, "unknown step", lambda: run_exercise.run(None, steps=["exercise"], runners=stub_runners([])))


def test_every_step_has_its_file_and_its_runner():
    assert set(run_exercise.STEP_RUNNERS) == set(run_exercise.STEP_NAMES)
    for _, relative_path in run_exercise.STEP_FILES:
        assert os.path.isfile(os.path.join(run_exercise._FDA_ROOT, relative_path)), relative_path


def test_the_tests_step_selects_the_exercise_tests():
    seen = []
    original = run_everything.run_test_suite
    run_everything.run_test_suite = lambda only=(), exclude=(): seen.append((list(only), list(exclude))) or True
    try:
        run_exercise.run_tests(None)
    finally:
        run_everything.run_test_suite = original
    assert seen == [(run_exercise.EXERCISE_TESTS, [])], seen
    testing = os.path.join(run_exercise._FDA_ROOT, "testing")
    files = [os.path.relpath(os.path.join(root, name), testing)
             for root, _, names in os.walk(testing) for name in names if name.startswith("test_") and name.endswith(".py")]
    for selection in run_exercise.EXERCISE_TESTS:
        assert any(selection in path for path in files), f"no test file matches {selection!r}"
    for needed in ("test_exercise_staging_tables", "test_analysis_exercise_end_to_end", "test_run_exercise"):
        assert any(needed in path for path in files if any(s in path for s in run_exercise.EXERCISE_TESTS)), needed


def test_the_staging_and_analyses_steps_run_the_exercise_parts_only():
    seen = []
    original = run_everything.load_step_module

    class Driver:
        EXERCISE_ANALYSES = [("exercise-8-1", "a.py"), ("exercise-8-2", "b.py"), ("exercise-8-3", "c.py")]

        @staticmethod
        def run(spark, **arguments):
            seen.append(arguments)

    run_everything.load_step_module = lambda path: Driver
    try:
        run_exercise.run_staging(None)
        run_exercise.run_analyses(None)
    finally:
        run_everything.load_step_module = original
    assert seen == [{"steps": [run_exercise.STAGING_STEP]},
                    {"analyses": ["exercise-8-1", "exercise-8-2", "exercise-8-3"],
                     "manifest_path": run_exercise.EXERCISE_MANIFEST_PATH}], seen
    # the names are the real drivers'
    staging = original(os.path.join("production_runs", "run_production_staging.py"))
    assert run_exercise.STAGING_STEP in [name for name, _ in staging.STEPS], staging.STEPS
    analyses = original(os.path.join("production_runs", "run_production_analyses.py"))
    assert len(run_exercise.exercise_analysis_names(analyses)) == 3, analyses.EXERCISE_ANALYSES
    assert run_exercise.EXERCISE_MANIFEST_PATH != analyses.MANIFEST_PATH


def _write(path, text, when=None):
    os.makedirs(os.path.dirname(path), exist_ok=True)
    with open(path, "w") as handle:
        handle.write(text)
    if when is not None:
        os.utime(path, (when, when))


def test_the_package_takes_the_newest_exercise_results_and_leaves_out_identifiers():
    root = tempfile.mkdtemp()
    production = os.path.join(root, "production_runs", "outputs")
    local = os.path.join(root, "analysis", "outputs")
    now = time.time()
    # analysis 8-1 in both places: the production copy changed last and is taken
    _write(os.path.join(production, "exercise", "analysis_8_1", "table_8_1b.csv"), "group,n\nnew,1\n", now)
    _write(os.path.join(local, "exercise", "analysis_8_1", "table_8_1b.csv"), "group,n\nold,1\n", now - 3600)
    _write(os.path.join(production, "exercise", "analysis_8_2", "figure_8_2a.png"), "picture", now)
    _write(os.path.join(production, "exercise", "analysis_8_3", "per_user.csv"), "_userId,tir\nx,1\n", now)
    # results of other analyses are not this package's
    _write(os.path.join(production, "analysis_8_1", "table_8_1a_parametric.csv"), "Endpoint,N\nTIR,1\n", now)
    _write(os.path.join(production, "nma", "analysis_8_1", "table.csv"), "a,b\n1,2\n", now)
    _write(os.path.join(root, "production_runs", run_exercise.EXERCISE_MANIFEST_PATH), "{}", now)
    package_folder = os.path.join(root, "outputs", "exercise_package")
    _write(os.path.join(package_folder, "stale.zip"), "old package")

    result = run_exercise.package_exercise_results(fda_root=root, package_folder=package_folder)
    assert sorted(result["taken"]) == [os.path.join("exercise", "analysis_8_1", "table_8_1b.csv"),
                                       os.path.join("exercise", "analysis_8_2", "figure_8_2a.png")], result["taken"]
    assert [path for path, _ in result["left_out"]] == [os.path.join("exercise", "analysis_8_3", "per_user.csv")]
    assert sorted(os.listdir(package_folder)) == sorted([run_exercise.INDEX_NAME, os.path.basename(result["zips"][0])])
    with zipfile.ZipFile(result["zips"][0]) as archive:
        names = archive.namelist()
        assert archive.read("results/exercise/analysis_8_1/table_8_1b.csv").decode() == "group,n\nnew,1\n"
        index = archive.read(run_exercise.INDEX_NAME).decode()
    assert "run_records/production_runs__outputs__exercise__run_manifest.json" in names, names
    assert not any("nma" in name or "table_8_1a" in name for name in names), names
    assert "per_user.csv" in index and "production_runs/outputs" in index, index


def test_the_package_refuses_a_run_with_no_exercise_result():
    root = tempfile.mkdtemp()
    _write(os.path.join(root, "production_runs", "outputs", "analysis_8_1", "table.csv"), "a,b\n1,2\n")
    raises(FileNotFoundError, "no exercise result", lambda: run_exercise.package_exercise_results(
        fda_root=root, package_folder=os.path.join(root, "outputs", "exercise_package")))


if __name__ == "__main__":
    run_tests([
        test_the_steps_run_in_their_order,
        test_a_failing_test_stops_the_run_before_the_production_steps,
        test_an_unknown_step_is_refused,
        test_every_step_has_its_file_and_its_runner,
        test_the_tests_step_selects_the_exercise_tests,
        test_the_staging_and_analyses_steps_run_the_exercise_parts_only,
        test_the_package_takes_the_newest_exercise_results_and_leaves_out_identifiers,
        test_the_package_refuses_a_run_with_no_exercise_result,
    ], "test_run_exercise")
